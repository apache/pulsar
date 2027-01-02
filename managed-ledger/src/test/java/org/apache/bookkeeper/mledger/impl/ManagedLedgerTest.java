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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.bookkeeper.mledger.impl.ManagedCursorCloseDuringLedgerSwitchTest.openWithOwnershipCheck;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerUtils.NO_MAX_SIZE_LIMIT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.AdditionalMatchers.geq;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.util.concurrent.DefaultThreadFactory;
import it.unimi.dsi.fastutil.longs.LongLongPair;
import java.lang.reflect.Field;
import java.nio.ReadOnlyBufferException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongPredicate;
import java.util.function.Predicate;
import java.util.function.Supplier;
import lombok.Cleanup;
import lombok.CustomLog;
import lombok.Data;
import org.apache.bookkeeper.client.AsyncCallback;
import org.apache.bookkeeper.client.AsyncCallback.AddCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.BookKeeper.DigestType;
import org.apache.bookkeeper.client.EnsemblePlacementPolicy;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.LedgerMetadataBuilder;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.client.PulsarMockLedgerHandle;
import org.apache.bookkeeper.client.PulsarMockReadHandleInterceptor;
import org.apache.bookkeeper.client.api.CreateBuilder;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.client.api.LedgerMetadata;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.client.api.WriteHandle;
import org.apache.bookkeeper.common.util.BoundedScheduledExecutorService;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.conf.ClientConfiguration;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursor.IndividualDeletedEntries;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.LedgerNotExistException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.NoMoreEntriesToReadException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryMXBean;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionBound;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.PublishTrace;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl.VoidCallback;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.impl.cache.EntryCache;
import org.apache.bookkeeper.mledger.impl.cache.EntryCacheManager;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.util.CallbackMutex;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.mledger.util.MockClock;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.net.BookieSocketAddress;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.mutable.MutableBoolean;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.policies.data.EnsemblePlacementPolicyConfig;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.awaitility.reflect.WhiteboxImpl;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class ManagedLedgerTest extends MockedBookKeeperTestCase {
    private static final Charset Encoding = StandardCharsets.UTF_8;

    @DataProvider(name = "checkOwnershipFlag")
    public Object[][] checkOwnershipFlagProvider() {
        return new Object[][] { { Boolean.TRUE }, { Boolean.FALSE } };
    }

    public static void makeAddEntryTimeout(ManagedLedgerImpl ml, AtomicBoolean addEntryFinished) throws Exception {
        LedgerHandle currentLedger = ml.currentLedger;
        final LedgerHandle spyLedgerHandle = spy(currentLedger);
        doAnswer(invocation -> {
            ByteBuf bs = (ByteBuf) invocation.getArguments()[0];
            AddCallback addCallback = (AddCallback) invocation.getArguments()[1];
            Object originalContext = invocation.getArguments()[2];
            currentLedger.asyncAddEntry(bs, (rc, lh, entryId, ctx) -> {
                addEntryFinished.set(true);
                addCallback.addComplete(BKException.Code.TimeoutException, spyLedgerHandle,  -1, ctx);
            }, originalContext);
            return null;
        }).when(spyLedgerHandle).asyncAddEntry(any(ByteBuf.class), any(AddCallback.class), any());
        ml.currentLedger = spyLedgerHandle;
    }

    public static void makeReadEntryProbFail(ManagedLedgerImpl ml, Supplier<ManagedLedgerException> errorOrNot,
                                             Executor errorSupplierExecutor) throws Exception {
        ml.entryCache.clear();
        LedgerHandle currentLedger = ml.currentLedger;
        final LedgerHandle spyLedgerHandle = spy(currentLedger);
        // Storage reads go through batchReadUnconfirmedAsync when batch read is enabled and through
        // readUnconfirmedAsync otherwise: intercept both entry points.
        doAnswer(invocation -> {
            long firstEntry = invocation.getArgument(0);
            long lastEntry = invocation.getArgument(1);
            return readOrFail(errorOrNot, errorSupplierExecutor,
                    () -> currentLedger.readUnconfirmedAsync(firstEntry, lastEntry));
        }).when(spyLedgerHandle).readUnconfirmedAsync(anyLong(), anyLong());
        doAnswer(invocation -> {
            long startEntry = invocation.getArgument(0);
            int maxCount = invocation.getArgument(1);
            long maxSize = invocation.getArgument(2);
            return readOrFail(errorOrNot, errorSupplierExecutor,
                    () -> currentLedger.batchReadUnconfirmedAsync(startEntry, maxCount, maxSize));
        }).when(spyLedgerHandle).batchReadUnconfirmedAsync(anyLong(), anyInt(), anyLong());
        ml.currentLedger = spyLedgerHandle;
    }

    /**
     * Evaluates {@code errorOrNot} on {@code errorSupplierExecutor} and either fails the read with the error it
     * supplies or performs {@code read}. Pass a single-threaded executor when errorOrNot may block (e.g. it waits on
     * a CountDownLatch) so it doesn't block the calling read thread; pass MoreExecutors.directExecutor() to evaluate
     * it inline on the calling thread.
     */
    private static CompletableFuture<LedgerEntries> readOrFail(Supplier<ManagedLedgerException> errorOrNot,
                                                               Executor errorSupplierExecutor,
                                                               Supplier<CompletableFuture<LedgerEntries>> read) {
        return CompletableFuture.supplyAsync(errorOrNot, errorSupplierExecutor)
                .thenCompose(mightError -> mightError != null
                        ? CompletableFuture.<LedgerEntries>failedFuture(mightError)
                        : read.get());
    }

    @Data
    private static class DeleteLedgerInfo{
        volatile boolean hasCalled;
        volatile CompletableFuture<Void> future = new CompletableFuture<>();
    }

    private DeleteLedgerInfo makeDelayIfDoLedgerDelete(LedgerHandle ledger, final AtomicBoolean signal,
                                                              BookKeeper spyBookKeeper) {
        DeleteLedgerInfo deleteLedgerInfo = new DeleteLedgerInfo();
        doAnswer(invocation -> {
            long ledgerId = (long) invocation.getArguments()[0];
            AsyncCallback.DeleteCallback originalCb = (AsyncCallback.DeleteCallback) invocation.getArguments()[1];
            AsyncCallback.DeleteCallback cb = (rc, ctx) -> {
                if (deleteLedgerInfo.hasCalled) {
                    deleteLedgerInfo.future.complete(null);
                }
                originalCb.deleteComplete(rc, ctx);
            };
            Object ctx = invocation.getArguments()[2];
            if (ledgerId != ledger.getId()){
                bkc.asyncDeleteLedger(ledgerId, originalCb, ctx);
            } else {
                deleteLedgerInfo.hasCalled = true;
                cachedExecutor.submit(() -> {
                    Awaitility.await().atMost(Duration.ofSeconds(60)).until(signal::get);
                    bkc.asyncDeleteLedger(ledgerId, cb, ctx);
                });
            }
            return null;
        }).when(spyBookKeeper).asyncDeleteLedger(any(long.class), any(AsyncCallback.DeleteCallback.class), any());
        return deleteLedgerInfo;
    }

    /***
     * This test simulates the following problems that can occur when ZK connections are unstable:
     *  - add entry timeout
     *  - write ZK fail when update ledger info of ML
     * and verifies that ledger info of ML is still correct when the above problems occur.
     */
    @Test
    public void testLedgerInfoMetaCorrectIfAddEntryTimeOut() throws Exception {
        String mlName = "testLedgerInfoMetaCorrectIfAddEntryTimeOut";
        BookKeeper spyBookKeeper = spy(bkc);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(metadataStore, spyBookKeeper);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, defaultConfig());

        // Make add entry timeout(The data write was actually successful).
        AtomicBoolean addEntryFinished = new AtomicBoolean(false);
        makeAddEntryTimeout(ml, addEntryFinished);

        // Make the update operation of ledger info failure when switch ledger.
        metadataStore.failConditional(new MetadataStoreException.BadVersionException(""), (opType, path) -> {
            if (opType == FaultInjectionMetadataStore.OperationType.PUT && addEntryFinished.get()
                    && "/managed-ledgers/testLedgerInfoMetaCorrectIfAddEntryTimeOut".equals(path)) {
                return true;
            }
            return false;
        });

        // Make delete ledger is delayed if delete is called.
        AtomicBoolean deleteLedgerDelaySignal = new AtomicBoolean(false);
        DeleteLedgerInfo deleteLedgerInfo =
                makeDelayIfDoLedgerDelete(ml.currentLedger, deleteLedgerDelaySignal, spyBookKeeper);

        // Add one entry.
        // - it will fail and trigger ledger switch(we mocked the error).
        // - ledger switch will also fail(we mocked the error).
        try {
            ml.addEntry("1".getBytes(Charset.defaultCharset()));
            fail("Expected the operation of add entry will fail by timeout or ledger fenced.");
        } catch (Exception e){
            // expected ex.
        }

        // Reopen ML.
        try {
            ml.close();
            fail("Expected the operation of ml close will fail by fenced state.");
        } catch (Exception e){
            // expected ex.
        }
        ManagedLedgerImpl mlReopened = (ManagedLedgerImpl) factory.open(mlName, defaultConfig());
        deleteLedgerDelaySignal.set(true);
        if (deleteLedgerInfo.hasCalled){
            deleteLedgerInfo.future.join();
        }
        mlReopened.close();

        // verify: all ledgers in ledger info is worked.
        for (long ledgerId : mlReopened.getLedgersInfo().keySet()){
            LedgerHandle lh = bkc.openLedger(ledgerId, ml.digestType, ml.getConfig().getPassword());
            lh.close();
        }
    }

    @Test
    public void managedLedgerApi() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursor cursor = ledger.openCursor("c1");

        for (int i = 0; i < 100; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }

        // Reads all the entries in batches of 20
        while (cursor.hasMoreEntries()) {

            List<Entry> entries = cursor.readEntries(20);
            log.debug().attr("count", entries.size()).log("Read entries");

            // Acknowledge only on last entry
            Entry lastEntry = entries.get(entries.size() - 1);
            cursor.markDelete(lastEntry.getPosition());

            for (Entry entry : entries) {
                log.info().attr("position", entry.getPosition()).attr("content", new String(entry.getData()))
                        .log("Read entry");
                entry.release();
            }

            log.info("-----------------------");
        }

        log.info("Finished reading entries");

        ledger.close();
    }

    @Test(timeOut = 20000)
    public void simple() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        assertEquals(ledger.getNumberOfEntries(), 0);
        assertEquals(ledger.getNumberOfActiveEntries(), 0);
        assertEquals(ledger.getTotalSize(), 0);

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));

        assertEquals(ledger.getNumberOfEntries(), 1);
        assertEquals(ledger.getNumberOfActiveEntries(), 0);
        assertEquals(ledger.getTotalSize(), "dummy-entry-1".getBytes(Encoding).length);

        ManagedCursor cursor = ledger.openCursor("c1");

        assertFalse(cursor.hasMoreEntries());
        assertEquals(cursor.getNumberOfEntries(), 0);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 0);
        assertEquals(cursor.readEntries(100), new ArrayList<Entry>());

        ledger.addEntry("dummy-entry-2".getBytes(Encoding));

        assertTrue(cursor.hasMoreEntries());
        assertEquals(cursor.getNumberOfEntries(), 1);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 1);
        assertEquals(ledger.getNumberOfActiveEntries(), 1);

        List<Entry> entries = cursor.readEntries(100);
        assertEquals(entries.size(), 1);
        entries.forEach(Entry::release);

        entries = cursor.readEntries(100);
        assertEquals(entries.size(), 0);

        ledger.close();
        factory.shutdown();
    }

    @Test(timeOut = 20000)
    public void closeAndReopen() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));

        ManagedCursor cursor = ledger.openCursor("c1");

        ledger.addEntry("dummy-entry-2".getBytes(Encoding));

        ledger.close();

        log.info("Closing ledger and reopening");

        // / Reopen the same managed-ledger
        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = factory2.open("my_test_ledger", defaultConfig());

        cursor = ledger.openCursor("c1");

        assertEquals(ledger.getNumberOfEntries(), 2);
        assertEquals(ledger.getTotalSize(), "dummy-entry-1".getBytes(Encoding).length * 2);

        List<Entry> entries = cursor.readEntries(100);
        assertEquals(entries.size(), 1);
        entries.forEach(Entry::release);

        ledger.close();
    }

    @Test(timeOut = 20000)
    public void acknowledge1() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ManagedCursor cursor = ledger.openCursor("c1");

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));

        assertTrue(cursor.hasMoreEntries());

        List<Entry> entries = cursor.readEntries(2);
        assertEquals(entries.size(), 2);

        assertEquals(cursor.getNumberOfEntries(), 0);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 2);
        assertFalse(cursor.hasMoreEntries());

        assertEquals(ledger.getNumberOfEntries(), 2);
        assertEquals(ledger.getNumberOfActiveEntries(), 2);
        cursor.markDelete(entries.get(0).getPosition());
        entries.forEach(Entry::release);

        assertEquals(cursor.getNumberOfEntries(), 0);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 1);
        assertFalse(cursor.hasMoreEntries());
        assertEquals(ledger.getNumberOfActiveEntries(), 1);

        ledger.close();

        // / Reopen the same managed-ledger

        ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        cursor = ledger.openCursor("c1");

        assertEquals(ledger.getNumberOfEntries(), 2);
        assertEquals(ledger.getTotalSize(), "dummy-entry-1".getBytes(Encoding).length * 2);

        assertEquals(cursor.getNumberOfEntries(), 1);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 1);
        assertTrue(cursor.hasMoreEntries());

        entries = cursor.readEntries(100);
        assertEquals(entries.size(), 1);
        entries.forEach(Entry::release);

        ledger.close();
    }

    @Test
    public void shouldKeepEntriesInCacheByEarliestReadPosition() throws ManagedLedgerException, InterruptedException {
        // This test case reproduces issue #16054

        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        factory.updateCacheEvictionTimeThreshold(TimeUnit.MILLISECONDS
                .toNanos(30000));

        // GIVEN an opened ledger with 10 opened cursors

        ManagedLedger ledger = factory.open("test_ledger_for_shouldKeepEntriesInCacheByEarliestReadPosition",
                config);
        List<ManagedCursor> cursors = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            ManagedCursor cursor = ledger.openCursor("c" + i);
            cursors.add(cursor);
        }

        ManagedLedgerFactoryMXBean cacheStats = factory.getCacheStats();
        int insertedEntriesCountBefore = (int) cacheStats.getCacheInsertedEntriesCount();

        // AND 100 added entries

        for (int i = 0; i < 100; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }

        int insertedEntriesCount =
                (int) cacheStats.getCacheInsertedEntriesCount() - insertedEntriesCountBefore;
        // EXPECT that 100 entries should have been inserted to the cache
        assertEquals(insertedEntriesCount, 100);

        int evictedEntriesCountBefore = (int) cacheStats.getCacheEvictedEntriesCount();

        // WHEN entries are read for the cursors so that the farthest cursor has most entries read
        for (int i = 0; i < 10; i++) {
            ManagedCursor cursor = cursors.get(i);
            // read entries farther of the  earliest cursor
            List<Entry> entries = cursor.readEntries(20 - i);
            // mark delete the least for the earliest cursor
            cursor.markDelete(entries.get(i).getPosition());
            entries.forEach(Entry::release);
        }

        // THEN it is expected that the cache evicts entries to the earliest read position
        Thread.sleep(2 * factory.getConfig().getCacheEvictionIntervalMs());
        int evictedEntriesCount =
                (int) cacheStats.getCacheEvictedEntriesCount() - evictedEntriesCountBefore;
        assertEquals(evictedEntriesCount, 11,
                "It is expected that the cache evicts entries to the earliest read position");

        ledger.close();
    }

    @Test
    public void shouldKeepEntriesInCacheByEarliestMarkDeletePosition()
            throws ManagedLedgerException, InterruptedException {
        // This test case reproduces issue #16054

        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setCacheEvictionByMarkDeletedPosition(true);
        factory.updateCacheEvictionTimeThreshold(TimeUnit.MILLISECONDS
                .toNanos(30000));

        // GIVEN an opened ledger with 10 opened cursors

        ManagedLedger ledger = factory.open("test_ledger_for_shouldKeepEntriesInCacheByEarliestMarkDeletePosition",
                config);
        List<ManagedCursor> cursors = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            ManagedCursor cursor = ledger.openCursor("c" + i);
            cursors.add(cursor);
        }

        ManagedLedgerFactoryMXBean cacheStats = factory.getCacheStats();
        int insertedEntriesCountBefore = (int) cacheStats.getCacheInsertedEntriesCount();

        // AND 100 added entries

        for (int i = 0; i < 100; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }

        int insertedEntriesCount =
                (int) cacheStats.getCacheInsertedEntriesCount() - insertedEntriesCountBefore;
        // EXPECT that 100 entries should have been inserted to the cache
        assertEquals(insertedEntriesCount, 100);

        int evictedEntriesCountBefore = (int) cacheStats.getCacheEvictedEntriesCount();

        // WHEN entries are read for the cursors so that the farthest cursor has most entries read
        Position lastMarkDeletePos = null;
        for (int i = 0; i < 10; i++) {
            ManagedCursor cursor = cursors.get(i);
            // read 50 (+ index) entries for each cursor
            List<Entry> entries = cursor.readEntries(50 + (5 * i));
            // mark delete the most for the earliest cursor
            lastMarkDeletePos = entries.get(20 - i).getPosition();
            cursor.markDelete(lastMarkDeletePos);
            entries.forEach(Entry::release);
        }

        Thread.sleep(1000 + 2 * factory.getConfig().getCacheEvictionIntervalMs());

        ManagedCursorContainer activeCursors = (ManagedCursorContainer) ledger.getActiveCursors();
        assertEquals(activeCursors.getSlowestCursorPosition(), lastMarkDeletePos);

        // THEN it is expected that the cache evicts entries to the earliest read position
        int evictedEntriesCount =
                (int) cacheStats.getCacheEvictedEntriesCount() - evictedEntriesCountBefore;
        assertEquals(evictedEntriesCount, 11,
                "It is expected that the cache evicts entries to the earliest read position");

        ledger.close();
    }

    @DataProvider
    public Object[][] addEntryHandoverBatchingDisabledSizes() {
        return new Object[][] {{0}, {1}};
    }

    @Test(timeOut = 20000, dataProvider = "addEntryHandoverBatchingDisabledSizes")
    public void testAddEntryWithAddEntryHandoverBatchingDisabled(int maxBatchItems) throws Exception {
        ManagedLedger ledger = factory.open("add_entry_handover_disabled_" + maxBatchItems,
                initManagedLedgerConfig(defaultConfig().setAddEntryHandoverMaxBatchItems(maxBatchItems)));

        Position position = ledger.addEntry("entry".getBytes(Encoding));

        assertEquals(ledger.getLastConfirmedEntry(), position);
        ledger.close();
    }

    @Test(timeOut = 20000)
    public void testAsyncAddEntriesWithSmallAddEntryHandoverMaxBatchBytesSize() throws Exception {
        // Each entry reaches the byte limit on its own, so every handover batch runs a single add.
        ManagedLedger ledger = factory.open("add_entry_handover_small_bytes_size",
                initManagedLedgerConfig(defaultConfig().setAddEntryHandoverMaxBatchBytesSize(1)));
        int entries = 100;
        List<CompletableFuture<Position>> positions = new ArrayList<>();
        for (int i = 0; i < entries; i++) {
            CompletableFuture<Position> position = new CompletableFuture<>();
            positions.add(position);
            ledger.asyncAddEntry(("entry-" + i).getBytes(Encoding), new AddEntryCallback() {
                @Override
                public void addComplete(Position addedPosition, ByteBuf entryData, Object ctx) {
                    position.complete(addedPosition);
                }

                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                    position.completeExceptionally(exception);
                }
            }, null);
        }

        List<Position> added = new ArrayList<>();
        for (CompletableFuture<Position> position : positions) {
            added.add(position.get(10, TimeUnit.SECONDS));
        }
        assertThat(added).isSorted().doesNotHaveDuplicates();
        assertEquals(ledger.getNumberOfEntries(), entries);
        ledger.close();
    }

    @Test(timeOut = 20000)
    public void testAddEntryHandoverLimitsAreCapturedWhenOpened() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("add_entry_handover_limits",
                initManagedLedgerConfig(defaultConfig().setAddEntryHandoverMaxBatchItems(16)
                        .setAddEntryHandoverMaxBatchBytesSize(4096)));
        Executor addEntryExecutor = ledger.getAddEntryBatchingExecutor();
        assertThat(addEntryExecutor).isInstanceOfSatisfying(BatchingExecutorWrapper.class, wrapper -> {
            assertEquals(wrapper.getMaxItems(), 16);
            assertEquals(wrapper.getMaxWeight(), 4096);
        });

        ledger.setConfig(initManagedLedgerConfig(defaultConfig().setAddEntryHandoverMaxBatchItems(0)
                .setAddEntryHandoverMaxBatchBytesSize(0)));

        assertThat(ledger.getAddEntryBatchingExecutor()).isSameAs(addEntryExecutor);
        ledger.close();
    }

    @Test(timeOut = 20000)
    public void testAddEntryHandoverWithoutByteLimit() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("add_entry_handover_no_byte_limit",
                initManagedLedgerConfig(defaultConfig().setAddEntryHandoverMaxBatchBytesSize(0)));

        assertThat(ledger.getAddEntryBatchingExecutor()).isInstanceOfSatisfying(BatchingExecutorWrapper.class,
                wrapper -> assertEquals(wrapper.getMaxWeight(), Long.MAX_VALUE));
        ledger.close();
    }

    @Test(timeOut = 20000, dataProvider = "addEntryHandoverBatchingDisabledSizes")
    public void testAddEntryHandoverBatchingDisabledUsesTheExecutor(int maxBatchItems) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("add_entry_handover_executor_" + maxBatchItems,
                initManagedLedgerConfig(defaultConfig().setAddEntryHandoverMaxBatchItems(maxBatchItems)));

        assertThat(ledger.getAddEntryBatchingExecutor()).isSameAs(ledger.getExecutor());
        ledger.close();
    }

    @DataProvider
    public Object[][] addEntryHandoverMaxBatchItems() {
        return new Object[][] {{0}, {1024}};
    }

    @Test(timeOut = 30000, dataProvider = "addEntryHandoverMaxBatchItems")
    public void testRejectedAddEntryReleasesTheRetainedBuffer(int maxBatchItems) throws Exception {
        OrderedExecutor workerPool = OrderedExecutor.newBuilder().numThreads(1).name("rejecting-bk").build();
        BookKeeper bookKeeper = spy(bkc);
        doReturn(workerPool).when(bookKeeper).getMainWorkerPool();
        ManagedLedgerFactoryImpl rejectingFactory = new ManagedLedgerFactoryImpl(metadataStore, bookKeeper);
        ByteBuf buffer = Unpooled.buffer();
        buffer.writeBytes("entry".getBytes(Encoding));
        try {
            ManagedLedger ledger = rejectingFactory.open("add_entry_rejected_" + maxBatchItems,
                    initManagedLedgerConfig(defaultConfig().setAddEntryHandoverMaxBatchItems(maxBatchItems)));
            workerPool.shutdown();

            assertThatThrownBy(() -> ledger.asyncAddEntry(buffer, new AddEntryCallback() {
                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                }

                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                }
            }, null)).isInstanceOf(RejectedExecutionException.class);

            // Only the caller's reference is left: the one the managed ledger retained for the add was released.
            assertEquals(buffer.refCnt(), 1);
        } finally {
            buffer.release();
            workerPool.shutdownNow();
            try {
                rejectingFactory.shutdownAsync().get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                // The ledger cannot close on its shut down executor.
            }
        }
    }

    @Test
    public void testAddEntryHandoverMaxBatchLimitsRejectNegativeValues() {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        assertEquals(config.getAddEntryHandoverMaxBatchItems(), 1024);
        assertEquals(config.getAddEntryHandoverMaxBatchBytesSize(), 5 * 1024 * 1024);
        assertThatThrownBy(() -> config.setAddEntryHandoverMaxBatchItems(-1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> config.setAddEntryHandoverMaxBatchBytesSize(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test(timeOut = 20000)
    public void asyncAPI() throws Throwable {
        final CountDownLatch counter = new CountDownLatch(1);

        factory.asyncOpen("my_test_ledger", initManagedLedgerConfig(defaultConfig()),
                new OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                ledger.asyncOpenCursor("test-cursor", new OpenCursorCallback() {
                    @Override
                    public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                        ManagedLedger ledger = (ManagedLedger) ctx;

                        ledger.asyncAddEntry("test".getBytes(Encoding), new AddEntryCallback() {
                            @Override
                            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                                @SuppressWarnings("unchecked")
                                Pair<ManagedLedger, ManagedCursor> pair = (Pair<ManagedLedger, ManagedCursor>) ctx;
                                ManagedLedger ledger = pair.getLeft();
                                ManagedCursor cursor = pair.getRight();

                                assertEquals(ledger.getNumberOfEntries(), 1);
                                assertEquals(ledger.getTotalSize(), "test".getBytes(Encoding).length);

                                cursor.asyncReadEntries(2, new ReadEntriesCallback() {
                                    @Override
                                    public void readEntriesComplete(List<Entry> entries, Object ctx) {
                                        ManagedCursor cursor = (ManagedCursor) ctx;

                                        assertEquals(entries.size(), 1);
                                        Entry entry = entries.get(0);
                                        final Position position = entry.getPosition();
                                        assertEquals(new String(entry.getDataAndRelease(), Encoding), "test");

                                        log.debug().attr("position", position).log("Mark-Deleting");
                                        cursor.asyncMarkDelete(position, new MarkDeleteCallback() {
                                            @Override
                                            public void markDeleteComplete(Object ctx) {
                                                log.debug("Mark delete complete");
                                                ManagedCursor cursor = (ManagedCursor) ctx;
                                                assertFalse(cursor.hasMoreEntries());

                                                counter.countDown();
                                            }

                                            @Override
                                            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                                                fail(exception.getMessage());
                                            }

                                        }, cursor);
                                    }

                                    @Override
                                    public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                                        fail(exception.getMessage());
                                    }
                                }, cursor, PositionFactory.LATEST);
                            }

                            @Override
                            public void addFailed(ManagedLedgerException exception, Object ctx) {
                                fail(exception.getMessage());
                            }
                        }, Pair.of(ledger, cursor));
                    }

                    @Override
                    public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                        fail(exception.getMessage());
                    }

                }, ledger);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                fail(exception.getMessage());
            }
        }, null, null);

        counter.await();

        log.info("Test completed");
    }

    @Test(timeOut = 20000)
    public void spanningMultipleLedgers() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(10);
        ManagedLedger ledger = factory.open("my_test_ledger", config);

        assertEquals(ledger.getNumberOfEntries(), 0);
        assertEquals(ledger.getTotalSize(), 0);

        ManagedCursor cursor = ledger.openCursor("c1");

        for (int i = 0; i < 11; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        List<Entry> entries = cursor.readEntries(100);
        assertEquals(entries.size(), 11);
        assertFalse(cursor.hasMoreEntries());

        Position first = entries.get(0).getPosition();
        Position last = entries.get(entries.size() - 1).getPosition();
        entries.forEach(Entry::release);

        log.info().attr("first", first).attr("last", last).log("Position range");
        assertTrue(first.getLedgerId() < last.getLedgerId());
        assertEquals(first.getEntryId(), 0);
        assertEquals(last.getEntryId(), 0);

        // Read again, from next ledger id
        entries = cursor.readEntries(100);
        assertEquals(entries.size(), 0);
        assertFalse(cursor.hasMoreEntries());

        ledger.close();
    }

    @Test
    public void testStartReadOperationOnLedgerWithEmptyLedgers() throws ManagedLedgerException, InterruptedException {
        ManagedLedger ledger = factory.open("my_test_ledger_1", initManagedLedgerConfig(defaultConfig()));
        ManagedLedgerImpl ledgerImpl = (ManagedLedgerImpl) ledger;
        NavigableMap<Long, LedgerInfo> ledgers = ledgerImpl.getLedgersInfo();
        LedgerInfo ledgerInfo = ledgers.firstEntry().getValue();
        ledgers.clear();
        ManagedCursor c1 = ledger.openCursor("c1");
        Position position = PositionFactory.create(ledgerInfo.getLedgerId(), 0);
        Position maxPosition = PositionFactory.create(ledgerInfo.getLedgerId(), 99);
        OpReadEntry opReadEntry = OpReadEntry.create((ManagedCursorImpl) c1, position, 20, NO_MAX_SIZE_LIMIT,
                new ReadEntriesCallback() {

                    @Override
                    public void readEntriesComplete(List<Entry> entries, Object ctx) {

                    }

                    @Override
                    public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {

                    }
                }, null, maxPosition, null, false);
        Assert.assertEquals(opReadEntry.readPosition, position);
    }


    @Test(timeOut = 20000)
    public void spanningMultipleLedgersWithSize() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1000000);
        config.setMaxSizePerLedgerMb(1);
        config.setEnsembleSize(1);
        config.setWriteQuorumSize(1).setAckQuorumSize(1);
        ManagedLedger ledger = factory.open("my_test_ledger", config);

        assertEquals(ledger.getNumberOfEntries(), 0);
        assertEquals(ledger.getTotalSize(), 0);

        ManagedCursor cursor = ledger.openCursor("c1");

        byte[] content = new byte[1023 * 1024];

        for (int i = 0; i < 3; i++) {
            ledger.addEntry(content);
        }

        List<Entry> entries = cursor.readEntries(100);
        assertEquals(entries.size(), 3);
        assertFalse(cursor.hasMoreEntries());

        Position first = entries.get(0).getPosition();
        Position last = entries.get(entries.size() - 1).getPosition();
        entries.forEach(Entry::release);

        // Read again, from next ledger id
        entries = cursor.readEntries(100);
        assertEquals(entries.size(), 0);
        assertFalse(cursor.hasMoreEntries());
        entries.forEach(Entry::release);

        log.info().attr("first", first).attr("last", last).log("Position range");
        assertTrue(first.getLedgerId() < last.getLedgerId());
        assertEquals(first.getEntryId(), 0);
        assertEquals(last.getEntryId(), 0);
        ledger.close();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void invalidReadEntriesArg1() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");

        ledger.addEntry("entry".getBytes());
        cursor.readEntries(-1);

        fail("Should have thrown an exception in the above line");
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void invalidReadEntriesArg2() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("c1");

        ledger.addEntry("entry".getBytes());
        cursor.readEntries(0);

        fail("Should have thrown an exception in the above line");
    }

    @Test(timeOut = 30000)
    public void testReadWaitsForManagedLedgerConfirmationAfterRollover() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("read-confirmation-after-rollover",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2));
        ManagedCursor cursor = ledger.openCursor("cursor");
        ledger.addEntry(new byte[] {0});
        Position previousTail = ledger.addEntry(new byte[] {1});
        Awaitility.await().until(() -> ledger.getCurrentLedger().getId() > previousTail.getLedgerId());
        cursor.markDelete(previousTail);
        cursor.rewind();
        Position first = PositionFactory.create(ledger.getCurrentLedger().getId(), 0);
        assertThat(cursor.getReadPosition()).isEqualTo(first);

        // Hold the add response after BookKeeper stores the entry, before it reaches the cache.
        CompletableFuture<Void> responseGate = bkc.addEntryResponseGate();
        CompletableFuture<List<Entry>> waitingRead;
        var add = cachedExecutor.submit(() -> ledger.addEntry(new byte[] {2}));
        try {
            Awaitility.await().until(() -> responseGate.getNumberOfDependents() > 0);
            assertThat(ledger.getCurrentLedger().getLastAddConfirmed()).isZero();
            assertThat(ledger.getLastConfirmedEntry()).isEqualTo(previousTail);
            List<Entry> entries = cursor.readEntries(1);
            try {
                assertThat(entries).extracting(Entry::getPosition).isEmpty();
            } finally {
                entries.forEach(Entry::release);
            }
            assertThat(cursor.getReadPosition()).isEqualTo(first);
            waitingRead = ManagedLedgerUtils.readEntriesWithSkipOrWait(
                    cursor, 1, NO_MAX_SIZE_LIMIT, PositionFactory.LATEST, null);
            assertThat(waitingRead).isNotDone();
        } finally {
            responseGate.complete(null);
        }

        List<Entry> entries = waitingRead.get(5, TimeUnit.SECONDS);
        try {
            assertThat(add.get(5, TimeUnit.SECONDS)).isEqualTo(first);
            assertThat(entries).extracting(Entry::getPosition).containsExactly(first);
        } finally {
            entries.forEach(Entry::release);
        }
        cursor.delete(first);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
    }

    @Test(timeOut = 30000)
    public void testCloseManagedLedgerAfterRollover() throws Exception {
        ManagedLedgerFactoryConfig config = new ManagedLedgerFactoryConfig();
        config.setMaxCacheSize(0);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(metadataStore, bkc, config);
        ManagedLedgerImpl realLedger = (ManagedLedgerImpl) factory.open("my_test_ledger", defaultConfig());
        ManagedLedgerImpl ledger = Mockito.spy(realLedger);
        AtomicBoolean onlyOnce = new AtomicBoolean(false);
        when(ledger.currentLedgerIsFull()).thenAnswer(invocation -> onlyOnce.compareAndSet(false, true));
        OpAddEntry realOp = OpAddEntry.createNoRetainBuffer(ledger,
                    ByteBufAllocator.DEFAULT.buffer(128), null, null, new AtomicBoolean());
        OpAddEntry op = spy(realOp);
        CountDownLatch createLatch = new CountDownLatch(1);
        CountDownLatch closeLatch = new CountDownLatch(1);
        doAnswer(invocationOnMock -> {
            // Simulate that before the rollover is completed, new write requests arrive,
            // and after these write requests are added to pendingAddEntries, the ledger is closed.
            log.info("before add, ledger state: " + ledger.getState());
            for (int i = 0; i < 10; ++i) {
                ledger.internalAsyncAddEntry(OpAddEntry.createNoRetainBuffer(ledger,
                        ByteBufAllocator.DEFAULT.buffer(128), null, null, new AtomicBoolean()));
            }
            ledger.asyncClose(new CloseCallback() {
                @Override
                public void closeComplete(Object ctx) {
                    log.info("closeComplete finished, ledger state: " + ledger.getState());
                    closeLatch.countDown();
                }

                @Override
                public void closeFailed(ManagedLedgerException exception, Object ctx) {
                    log.info("closeFailed, ex: " + exception.getMessage() + ", state: " + ledger.getState());
                    closeLatch.countDown();
                }
            }, null);
            log.info("after add, ledger state: " + ledger.getState());
            return invocationOnMock.callRealMethod();
        }).when(ledger).asyncCreateLedger(any(), any(), any(), any(), any(), any());
        doAnswer(invocationOnMock -> {
            Object o = invocationOnMock.callRealMethod();
            log.info("createComplete finished, state: " + ledger.getState());
            ledger.executor.execute(createLatch::countDown);
            return o;
        }).when(ledger).createComplete(anyInt(), any(), any(), anyLong());
        ledger.internalAsyncAddEntry(op);
        createLatch.await();
        closeLatch.await();
        Assert.assertEquals(ledger.pendingAddEntries.size(), 0);
    }

    @Test(timeOut = 20000)
    public void testFencedManagedLedgerAfterAdd() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactory factory1 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerImpl realLedger = (ManagedLedgerImpl) factory1.open("my_test_ledger", defaultConfig());
        ManagedLedgerImpl ledger = spy(realLedger);

        int sendNum = 10;
        CountDownLatch sendLatch = new CountDownLatch(sendNum);
        CountDownLatch fencedLatch = new CountDownLatch(1);
        doAnswer(invocationOnMock -> {
            stopBookKeeper();
            stopMetadataStore();
            for (int i = 0; i < sendNum; ++i) {
                ledger.internalAsyncAddEntry(OpAddEntry.createNoRetainBuffer(ledger,
                    ByteBufAllocator.DEFAULT.buffer(128), new AddEntryCallback() {
                    @Override
                    public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                        sendLatch.countDown();
                    }

                    @Override
                    public void addFailed(ManagedLedgerException exception, Object ctx) {
                        sendLatch.countDown();
                    }
                }, null, new AtomicBoolean()));
            }
            Object o = invocationOnMock.callRealMethod();
            fencedLatch.countDown();
            return o;
        }).when(ledger).setFenced();
        ledger.setFenced();
        fencedLatch.await();
        sendLatch.await();
        assertEquals(ledger.pendingAddEntries.size(), 0);
    }

    @Test(timeOut = 20000)
    public void deleteAndReopen() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        assertEquals(ledger.getNumberOfEntries(), 1);
        ledger.close();

        // Reopen
        ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        assertEquals(ledger.getNumberOfEntries(), 1);

        // Delete and reopen
        ledger.delete();
        ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        assertEquals(ledger.getNumberOfEntries(), 0);
        ledger.close();
    }

    @Test(timeOut = 20000)
    public void deleteAndReopenWithCursors() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor("test-cursor");

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        assertEquals(ledger.getNumberOfEntries(), 1);
        ledger.close();

        // Reopen
        ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        assertEquals(ledger.getNumberOfEntries(), 1);

        // Delete and reopen
        ledger.delete();
        ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        assertEquals(ledger.getNumberOfEntries(), 0);
        ManagedCursor cursor = ledger.openCursor("test-cursor");
        assertFalse(cursor.hasMoreEntries());
        ledger.close();
    }

    @DataProvider
    public Object[][] asyncDeleteWithCursor() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 20000, dataProvider = "asyncDeleteWithCursor")
    public void testAsyncDeletePreservesCallbackContext(boolean withCursor) throws Exception {
        ManagedLedger ledger = factory.open("async-delete-context", initManagedLedgerConfig(defaultConfig()));
        if (withCursor) {
            ledger.openCursor("test-cursor");
        }
        ledger.addEntry("entry".getBytes(UTF_8));

        Object expectedCtx = new Object();
        CompletableFuture<Object> callbackContext = new CompletableFuture<>();
        ledger.asyncDelete(new DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                callbackContext.complete(ctx);
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                callbackContext.completeExceptionally(exception);
            }
        }, expectedCtx);

        assertThat(callbackContext.get(5, TimeUnit.SECONDS)).isSameAs(expectedCtx);
    }

    @Test(timeOut = 20000)
    public void testAsyncDeletePreservesContextOnCursorRemovalFailure() throws Exception {
        String name = "async-delete-cursor-failure";
        String cursorName = "test-cursor";
        MetadataStoreException removalFailure = new MetadataStoreException("cursor removal failed");
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(
                gateCursorRemoval(name, cursorName, CompletableFuture.failedFuture(removalFailure)), bkc);
        ManagedLedger ledger = factory.open(name, initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor(cursorName);
        Object expectedCtx = new Object();
        DeleteLedgerCallback callback = mock(DeleteLedgerCallback.class);

        ledger.asyncDelete(callback, expectedCtx);

        ArgumentCaptor<MetaStoreException> failure = ArgumentCaptor.forClass(MetaStoreException.class);
        ArgumentCaptor<Object> context = ArgumentCaptor.forClass(Object.class);
        verify(callback, timeout(5000)).deleteLedgerFailed(failure.capture(), context.capture());
        assertThat(failure.getValue()).hasRootCause(removalFailure);
        assertThat(context.getValue()).isSameAs(expectedCtx);
        verifyNoMoreInteractions(callback);
    }

    @Test(timeOut = 20000)
    public void asyncDeleteWithError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor("test-cursor");

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        assertEquals(ledger.getNumberOfEntries(), 1);
        ledger.close();

        // Reopen
        ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        assertEquals(ledger.getNumberOfEntries(), 1);

        final CountDownLatch counter = new CountDownLatch(1);
        stopBookKeeper();
        stopMetadataStore();

        // Delete and reopen
        factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()))
                .asyncDelete(new DeleteLedgerCallback() {

            @Override
            public void deleteLedgerComplete(Object ctx) {
                assertNull(ctx);
                fail("The async-call should have failed");
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                counter.countDown();
            }

        }, null);

        counter.await();
    }

    private byte[] copyBytesFromByteBuf(final ByteBuf buf) {
        final int index = buf.readerIndex();
        final byte[] bytes = new byte[buf.readableBytes()];
        buf.getBytes(index, bytes);
        buf.readerIndex(index);
        return bytes;
    }

    @Test(timeOut = 20000)
    public void asyncAddEntryWithoutError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2));
        ledger.openCursor("test-cursor");

        final int count = 4;
        final CountDownLatch counter = new CountDownLatch(count);

        final byte[] bytes = "dummy-entry-1".getBytes(Encoding);
        AddEntryCallback callback = new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                assertNull(ctx);
                assertEquals(copyBytesFromByteBuf(entryData), bytes);

                // `entryData` is read-only so that write related methods will throw ReadOnlyBufferException
                try {
                    entryData.array();
                } catch (Exception e) {
                    assertTrue(e instanceof ReadOnlyBufferException);
                }

                counter.countDown();
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                fail(exception.getMessage());
            }

        };
        for (int i = 0; i < count; i++) {
            ledger.asyncAddEntry(bytes, callback, null);
        }

        counter.await();
        assertEquals(ledger.getNumberOfEntries(), count);
        assertEquals(ledger.getTotalSize(), "dummy-entry-1".getBytes(Encoding).length * count);
    }

    @Test(timeOut = 20000)
    public void doubleAsyncAddEntryWithoutError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor("test-cursor");

        final CountDownLatch done = new CountDownLatch(10);

        for (int i = 0; i < 10; i++) {
            final String content = "dummy-entry-" + i;
            ledger.asyncAddEntry(content.getBytes(Encoding), new AddEntryCallback() {
                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    assertNotNull(ctx);
                    assertEquals(copyBytesFromByteBuf(entryData), content.getBytes(Encoding));

                    log.info().attr("content", content).log("Successfully added");
                    done.countDown();
                }

                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                    fail(exception.getMessage());
                }

            }, this);
        }

        done.await();
        assertEquals(ledger.getNumberOfEntries(), 10);
    }

    @Test(timeOut = 20000)
    public void asyncAddEntryWithError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor("test-cursor");

        final CountDownLatch counter = new CountDownLatch(1);
        stopBookKeeper();
        stopMetadataStore();

        ledger.asyncAddEntry("dummy-entry-1".getBytes(Encoding), new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                fail("Should have failed");
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                counter.countDown();
            }

        }, null);

        counter.await();
    }

    @Test(timeOut = 20000)
    public void asyncCloseWithoutError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor("test-cursor");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));

        final CountDownLatch counter = new CountDownLatch(1);

        ledger.asyncClose(new CloseCallback() {
            @Override
            public void closeComplete(Object ctx) {
                assertNull(ctx);
                counter.countDown();
            }

            @Override
            public void closeFailed(ManagedLedgerException exception, Object ctx) {
                fail(exception.getMessage());
            }

        }, null);

        counter.await();
    }

    @Test(timeOut = 20000)
    public void asyncOpenCursorWithoutError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        final CountDownLatch counter = new CountDownLatch(1);

        ledger.asyncOpenCursor("test-cursor", new OpenCursorCallback() {
            @Override
            public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                assertNull(ctx);
                assertNotNull(cursor);

                counter.countDown();
            }

            @Override
            public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                fail(exception.getMessage());
            }

        }, null);

        counter.await();
    }

    @Test(timeOut = 20000)
    public void asyncOpenCursorWithError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        final CountDownLatch counter = new CountDownLatch(1);

        stopBookKeeper();
        stopMetadataStore();

        ledger.asyncOpenCursor("test-cursor", new OpenCursorCallback() {
            @Override
            public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                fail("The async-call should have failed");
            }

            @Override
            public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                counter.countDown();
            }
        }, null);

        counter.await();
    }

    @Test(timeOut = 20000)
    public void readFromOlderLedger() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1);
        ManagedLedger ledger = factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("test");

        ledger.addEntry("entry-1".getBytes(Encoding));
        ledger.addEntry("entry-2".getBytes(Encoding));

        assertTrue(cursor.hasMoreEntries());
    }

    @Test(timeOut = 20000)
    public void readFromOlderLedgers() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1);
        ManagedLedger ledger = factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("test");

        ledger.addEntry("entry-1".getBytes(Encoding));
        ledger.addEntry("entry-2".getBytes(Encoding));
        ledger.addEntry("entry-3".getBytes(Encoding));

        assertTrue(cursor.hasMoreEntries());
        cursor.readEntries(1).forEach(Entry::release);

        assertTrue(cursor.hasMoreEntries());
        cursor.readEntries(1).forEach(Entry::release);
        assertTrue(cursor.hasMoreEntries());
        cursor.readEntries(1).forEach(Entry::release);
        assertFalse(cursor.hasMoreEntries());
    }

    @Test(timeOut = 20000)
    public void triggerLedgerDeletion() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1);
        ManagedLedger ledger = factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("test");

        ledger.addEntry("entry-1".getBytes(Encoding));
        ledger.addEntry("entry-2".getBytes(Encoding));
        ledger.addEntry("entry-3".getBytes(Encoding));

        assertTrue(cursor.hasMoreEntries());
        List<Entry> entries = cursor.readEntries(1);
        assertEquals(entries.size(), 1);
        assertEquals(ledger.getNumberOfEntries(), 3);
        entries.forEach(Entry::release);

        assertTrue(cursor.hasMoreEntries());
        entries = cursor.readEntries(1);
        assertTrue(cursor.hasMoreEntries());

        cursor.markDelete(entries.get(0).getPosition());
        entries.forEach(Entry::release);
    }

    @Test(timeOut = 20000)
    public void testEmptyManagedLedgerContent() throws Exception {
        metadataStore.put("/managed-ledger/my_test_ledger", " ".getBytes(), Optional.empty()).join();

        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor("test");

        ledger.addEntry("entry-1".getBytes(Encoding));
        assertEquals(ledger.getNumberOfEntries(), 1);
    }

    @Test(timeOut = 20000)
    public void testProducerAndNoConsumer() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1);
        ManagedLedger ledger = factory.open("my_test_ledger", config);

        assertEquals(ledger.getNumberOfEntries(), 0);

        ledger.addEntry("entry-1".getBytes(Encoding));
        assertEquals(ledger.getNumberOfEntries(), 1);

        // Since there are no consumers, older ledger will be deleted
        // in a short time (in a background thread)
        ledger.addEntry("entry-2".getBytes(Encoding));
        while (ledger.getNumberOfEntries() > 1) {
            log.debug().attr("entries", ledger.getNumberOfEntries()).log("Waiting for cleanup");
            Thread.sleep(100);
        }

        ledger.addEntry("entry-3".getBytes(Encoding));
        while (ledger.getNumberOfEntries() > 1) {
            log.debug().attr("entries", ledger.getNumberOfEntries()).log("Waiting for cleanup");
            Thread.sleep(100);
        }
    }

    @Test(timeOut = 20000)
    public void testTrimmer() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1);
        ManagedLedger ledger = factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("c1");

        assertEquals(ledger.getNumberOfEntries(), 0);

        ledger.addEntry("entry-1".getBytes(Encoding));
        ledger.addEntry("entry-2".getBytes(Encoding));
        ledger.addEntry("entry-3".getBytes(Encoding));
        ledger.addEntry("entry-4".getBytes(Encoding));
        assertEquals(ledger.getNumberOfEntries(), 4);

        cursor.readEntries(1).forEach(Entry::release);
        cursor.readEntries(1).forEach(Entry::release);
        List<Entry> entries = cursor.readEntries(1);
        Position lastPosition = entries.get(0).getPosition();
        entries.forEach(Entry::release);

        assertEquals(ledger.getNumberOfEntries(), 4);

        cursor.markDelete(lastPosition);

        Awaitility.await().untilAsserted(() -> {
            // The number of entries in the ledger should not contain the entry in the mark delete position.
            // last position is the position of entry-3.
            // cursor.markDelete(lastPosition);
            // only entry-4 is left in the ledger.
            assertEquals(ledger.getNumberOfEntries(), 1);
        });
    }

    @Test(timeOut = 20000)
    public void testAsyncAddEntryAndSyncClose() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(10);
        ManagedLedger ledger = factory.open("my_test_ledger", config);
        ledger.openCursor("c1");

        assertEquals(ledger.getNumberOfEntries(), 0);

        final CountDownLatch counter = new CountDownLatch(100);

        for (int i = 0; i < 100; i++) {
            String content = "entry-" + i;
            ledger.asyncAddEntry(content.getBytes(Encoding), new AddEntryCallback() {
                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    counter.countDown();
                }

                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                    fail(exception.getMessage());
                }

            }, null);
        }

        counter.await();

        assertEquals(ledger.getNumberOfEntries(), 100);
    }

    @Test(timeOut = 20000)
    public void moveCursorToNextLedger() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1);
        ManagedLedger ledger = factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("test");

        ledger.addEntry("entry-1".getBytes(Encoding));
        log.debug("Added 1st message");
        List<Entry> entries = cursor.readEntries(1);
        log.debug("read message ok");
        assertEquals(entries.size(), 1);
        entries.forEach(Entry::release);

        ledger.addEntry("entry-2".getBytes(Encoding));
        log.debug("Added 2nd message");
        ledger.addEntry("entry-3".getBytes(Encoding));
        log.debug("Added 3nd message");

        assertTrue(cursor.hasMoreEntries());
        assertEquals(cursor.getNumberOfEntries(), 2);

        entries = cursor.readEntries(2);
        assertEquals(entries.size(), 2);
        entries.forEach(Entry::release);

        entries = cursor.readEntries(2);
        assertEquals(entries.size(), 0);

        entries = cursor.readEntries(2);
        assertEquals(entries.size(), 0);
    }

    @Test(timeOut = 20000)
    public void differentSessions() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        assertEquals(ledger.getNumberOfEntries(), 0);
        assertEquals(ledger.getTotalSize(), 0);

        ManagedCursor cursor = ledger.openCursor("c1");

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));

        assertEquals(ledger.getNumberOfEntries(), 1);
        assertEquals(ledger.getTotalSize(), "dummy-entry-1".getBytes(Encoding).length);

        assertTrue(cursor.hasMoreEntries());
        assertEquals(cursor.getNumberOfEntries(), 1);

        ledger.close();

        // Create a new factory and re-open the same managed ledger
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        ledger = factory2.open("my_test_ledger", defaultConfig());

        assertEquals(ledger.getNumberOfEntries(), 1);
        assertEquals(ledger.getTotalSize(), "dummy-entry-1".getBytes(Encoding).length);

        cursor = ledger.openCursor("c1");

        assertTrue(cursor.hasMoreEntries());
        assertEquals(cursor.getNumberOfEntries(), 1);

        ledger.addEntry("dummy-entry-2".getBytes(Encoding));

        assertEquals(ledger.getNumberOfEntries(), 2);
        assertEquals(ledger.getTotalSize(), "dummy-entry-1".getBytes(Encoding).length * 2);

        assertTrue(cursor.hasMoreEntries());
        assertEquals(cursor.getNumberOfEntries(), 2);

        ledger.close();
    }

    @Test(enabled = false)
    public void fenceManagedLedger() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactory factory1 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedger ledger1 = factory1.open("my_test_ledger", defaultConfig());
        ManagedCursor cursor1 = ledger1.openCursor("c1");
        ledger1.addEntry("entry-1".getBytes(Encoding));

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedger ledger2 = factory2.open("my_test_ledger", defaultConfig());
        ManagedCursor cursor2 = ledger2.openCursor("c1");

        // At this point ledger1 must have been fenced
        try {
            ledger1.addEntry("entry-1".getBytes(Encoding));
            fail("Expecting exception");
        } catch (ManagedLedgerFencedException e) {
        }

        try {
            ledger1.addEntry("entry-2".getBytes(Encoding));
            fail("Expecting exception");
        } catch (ManagedLedgerFencedException e) {
        }

        try {
            cursor1.readEntries(10);
            fail("Expecting exception");
        } catch (ManagedLedgerFencedException e) {
        }

        try {
            ledger1.openCursor("new cursor");
            fail("Expecting exception");
        } catch (ManagedLedgerFencedException e) {
        }

        ledger2.addEntry("entry-2".getBytes(Encoding));

        assertEquals(cursor2.getNumberOfEntries(), 2);
    }

    @Test
    public void forceCloseLedgers() throws Exception {
        ManagedLedger ledger1 = factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1));
        ledger1.openCursor("c1");
        ManagedCursor c2 = ledger1.openCursor("c2");
        ledger1.addEntry("entry-1".getBytes(Encoding));
        ledger1.addEntry("entry-2".getBytes(Encoding));
        ledger1.addEntry("entry-3".getBytes(Encoding));

        c2.readEntries(1).forEach(Entry::release);
        c2.readEntries(1).forEach(Entry::release);
        c2.readEntries(1).forEach(Entry::release);

        ledger1.close();

        try {
            ledger1.addEntry("entry-3".getBytes(Encoding));
            fail("should not have reached this point");
        } catch (ManagedLedgerException e) {
            // ok
        }

        try {
            ledger1.openCursor("new-cursor");
            fail("should not have reached this point");
        } catch (ManagedLedgerException e) {
            // ok
        }
    }

    @Test
    public void closeLedgerWithError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.addEntry("entry-1".getBytes(Encoding));

        stopMetadataStore();
        stopBookKeeper();

        try {
            ledger.close();
            // fail("should have thrown exception");
        } catch (ManagedLedgerException e) {
            // Ok
        }
    }

    @Test(timeOut = 20000)
    public void deleteWithErrors1() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        Position position = ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        assertEquals(ledger.getNumberOfEntries(), 1);

        // Force delete a ledger and test that deleting the ML still happens
        // without errors
        bkc.deleteLedger(position.getLedgerId());
        ledger.delete();
    }

    @Test(timeOut = 20000)
    public void deleteWithErrors2() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));

        stopMetadataStore();

        try {
            ledger.delete();
            fail("should have failed");
        } catch (ManagedLedgerException e) {
            // ok
        } catch (RejectedExecutionException e) {
            // ok
        }
    }

    @Test(timeOut = 20000)
    public void readWithErrors1() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1));
        ManagedCursor cursor = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));

        stopMetadataStore();
        stopBookKeeper();

        try {
            cursor.readEntries(10);
            fail("should have failed");
        } catch (ManagedLedgerException e) {
            // ok
        }

        try {
            ledger.addEntry("dummy-entry-3".getBytes(Encoding));
            fail("should have failed");
        } catch (ManagedLedgerException e) {
            // ok
        }
    }

    @Test(timeOut = 20000, enabled = false)
    void concurrentAsyncOpen() throws Exception {
        final CountDownLatch counter = new CountDownLatch(2);

        class Result {
            ManagedLedger instance1 = null;
            ManagedLedger instance2 = null;
        }

        final Result result = new Result();
        factory.asyncOpen("my-test-ledger", new OpenLedgerCallback() {

            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                result.instance1 = ledger;
                counter.countDown();
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
            }
        }, null);

        factory.asyncOpen("my-test-ledger", new OpenLedgerCallback() {

            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                result.instance2 = ledger;
                counter.countDown();
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
            }
        }, null);

        counter.await();
        assertEquals(result.instance1, result.instance2);
        assertNotNull(result.instance1);
    }

    @Test // (timeOut = 20000)
    public void asyncOpenClosedLedger() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my-closed-ledger",
                initManagedLedgerConfig(defaultConfig()));

        ManagedCursor c1 = ledger.openCursor("c1");
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        c1.close();

        assertEquals(ledger.getNumberOfEntries(), 1);

        ledger.setFenced();

        final CountDownLatch counter = new CountDownLatch(1);
        class Result {
            ManagedLedger instance1 = null;
        }

        final Result result = new Result();
        factory.asyncOpen("my-closed-ledger", initManagedLedgerConfig(defaultConfig()), new OpenLedgerCallback() {

            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                result.instance1 = ledger;
                counter.countDown();
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
            }
        }, null, null);
        counter.await();
        assertNotNull(result.instance1);

        ManagedCursor c2 = result.instance1.openCursor("c1");
        List<Entry> entries = c2.readEntries(1);
        assertEquals(entries.size(), 1);
        entries.forEach(Entry::release);

    }

    @Test
    public void getCursors() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");
        ManagedCursor c2 = ledger.openCursor("c2");

        assertEquals(Sets.newHashSet(ledger.getCursors()), Sets.newHashSet(c1, c2));

        c1.close();
        ledger.deleteCursor("c1");
        assertEquals(Sets.newHashSet(ledger.getCursors()), Sets.newHashSet(c2));

        c2.close();
        ledger.deleteCursor("c2");
        assertEquals(Sets.newHashSet(ledger.getCursors()), new HashSet<>());
    }

    @Test
    public void testUpdateProperties() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        Map<String, String> properties = new HashMap<>();
        properties.put("key1", "value1");
        properties.put("key2", "value2");
        properties.put("key3", "value3");
        ledger.setProperties(properties);
        assertEquals(ledger.getProperties(), properties);

        properties.put("key4", "value4");
        ledger.setProperty("key4", "value4");
        assertEquals(ledger.getProperties(), properties);

        ledger.deleteProperty("key4");
        properties.remove("key4");
        assertEquals(ledger.getProperties(), properties);

        Map<String, String> newProperties = new HashMap<>();
        newProperties.put("key5", "value5");
        newProperties.put("key1", "value6");
        newProperties.putAll(properties);
        ledger.setProperties(newProperties);
        assertEquals(ledger.getProperties(), newProperties);
    }

    @Test
    public void testAsyncUpdateProperties() throws Exception {

        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        Map<String, String> prop = new HashMap<>();
        prop.put("key1", "value1");
        prop.put("key2", "value2");
        prop.put("key3", "value3");

        final CountDownLatch latch1 = new CountDownLatch(1);
        ledger.asyncSetProperties(prop, new AsyncCallbacks.UpdatePropertiesCallback() {
            @Override
            public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                assertEquals(prop, properties);
                latch1.countDown();
            }

            @Override
            public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
            }
        }, null);
        assertTrue(latch1.await(5, TimeUnit.SECONDS));

        final CountDownLatch latch2 = new CountDownLatch(1);
        ledger.asyncSetProperty("key4", "value4", new AsyncCallbacks.UpdatePropertiesCallback() {
            @Override
            public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                assertNotNull(properties.get("key4"));
                assertEquals("value4", properties.get("key4"));
                latch2.countDown();
            }

            @Override
            public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
            }
        }, null);
        assertTrue(latch2.await(5, TimeUnit.SECONDS));

        prop.remove("key1");

        final CountDownLatch latch3 = new CountDownLatch(1);
        ledger.asyncDeleteProperty("key1", new AsyncCallbacks.UpdatePropertiesCallback() {
            @Override
            public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                assertNull(properties.get("key1"));
                latch3.countDown();
            }

            @Override
            public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
            }
        }, null);
        assertTrue(latch3.await(5, TimeUnit.SECONDS));
    }

    @Test
    public void testPropertiesSnapshotsAreDetached() throws Exception {
        ManagedLedger ledger = factory.open("properties-snapshot-test");
        ledger.setProperties(Map.of("key1", "value1"));

        Map<String, String> firstSnapshot = ledger.getProperties();
        firstSnapshot.put("external", "value");
        assertEquals(ledger.getProperties(), Map.of("key1", "value1"));

        ledger.close();
        ledger = factory.open("properties-snapshot-test");
        assertEquals(ledger.getProperties(), Map.of("key1", "value1"));

        CountDownLatch callbackCompleted = new CountDownLatch(1);
        ledger.asyncSetProperty("key2", "value2", new AsyncCallbacks.UpdatePropertiesCallback() {
            @Override
            public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                properties.put("callback", "value");
                callbackCompleted.countDown();
            }

            @Override
            public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                callbackCompleted.countDown();
            }
        }, null);

        assertTrue(callbackCompleted.await(5, TimeUnit.SECONDS));
        assertEquals(ledger.getProperties(), Map.of("key1", "value1", "key2", "value2"));
        assertEquals(firstSnapshot, Map.of("key1", "value1", "external", "value"));
    }

    @Test
    public void testFailedPropertiesUpdateDoesNotChangeInMemoryState() throws Exception {
        String ledgerName = "properties-failure-test";
        ManagedLedger ledger = factory.open(ledgerName);
        ledger.setProperty("existing", "value");

        metadataStore.failConditional(new MetadataStoreException("injected failure"),
                (operation, path) -> operation == FaultInjectionMetadataStore.OperationType.PUT
                        && path.equals("/managed-ledgers/" + ledgerName));

        CompletableFuture<ManagedLedgerException> failure = new CompletableFuture<>();
        ledger.asyncSetProperty("failed", "value", new AsyncCallbacks.UpdatePropertiesCallback() {
            @Override
            public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                failure.completeExceptionally(new AssertionError("The properties update should fail"));
            }

            @Override
            public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                failure.complete(exception);
            }
        }, null);

        assertNotNull(failure.get(5, TimeUnit.SECONDS));
        assertEquals(ledger.getProperties(), Map.of("existing", "value"));

        ledger.setProperty("after-failure", "value");
        assertEquals(ledger.getProperties(), Map.of("existing", "value", "after-failure", "value"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testPropertiesRemainUnchangedUntilMetadataUpdateCompletes() throws Exception {
        String ledgerName = "properties-pending-update-test";
        String ledgerPath = "/managed-ledgers/" + ledgerName;
        CompletableFuture<Void> releaseUpdate = new CompletableFuture<>();
        CountDownLatch updateIntercepted = new CountDownLatch(1);
        AtomicBoolean interceptNextPut = new AtomicBoolean(false);

        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (ledgerPath.equals(invocation.getArgument(0))
                    && interceptNextPut.compareAndSet(true, false)) {
                updateIntercepted.countDown();
                CompletableFuture<Stat> realResult = (CompletableFuture<Stat>) invocation.callRealMethod();
                CompletableFuture<Stat> gatedResult = new CompletableFuture<>();
                realResult.whenComplete((stat, error) -> releaseUpdate.whenComplete((ignored, releaseError) -> {
                    if (error != null) {
                        gatedResult.completeExceptionally(error);
                    } else {
                        gatedResult.complete(stat);
                    }
                }));
                return gatedResult;
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(ledgerPath), any(byte[].class), any());

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        try {
            ManagedLedger ledger = gatedFactory.open(ledgerName);
            ledger.setProperties(Map.of("key1", "old", "key2", "old"));

            Map<String, String> update = new HashMap<>();
            update.put("key1", "new");
            update.put("key2", "new");
            CompletableFuture<Void> updateResult = new CompletableFuture<>();
            interceptNextPut.set(true);
            ledger.asyncSetProperties(update, new AsyncCallbacks.UpdatePropertiesCallback() {
                @Override
                public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                    updateResult.complete(null);
                }

                @Override
                public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                    updateResult.completeExceptionally(exception);
                }
            }, null);

            assertTrue(updateIntercepted.await(5, TimeUnit.SECONDS));
            update.put("late-change", "value");
            assertEquals(ledger.getProperties(), Map.of("key1", "old", "key2", "old"));

            releaseUpdate.complete(null);
            updateResult.get(5, TimeUnit.SECONDS);
            assertEquals(ledger.getProperties(), Map.of("key1", "new", "key2", "new"));
        } finally {
            releaseUpdate.complete(null);
            gatedFactory.shutdown();
        }
    }

    @Test
    public void testPropertiesCallbackExceptionDoesNotKeepMetadataMutexLocked() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("properties-callback-exception-test");
        CountDownLatch firstCallbackInvoked = new CountDownLatch(1);
        ledger.asyncSetProperty("key1", "value1", new AsyncCallbacks.UpdatePropertiesCallback() {
            @Override
            public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                firstCallbackInvoked.countDown();
                throw new RuntimeException("injected callback failure");
            }

            @Override
            public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                firstCallbackInvoked.countDown();
            }
        }, null);

        assertTrue(firstCallbackInvoked.await(5, TimeUnit.SECONDS));

        CountDownLatch secondCallbackCompleted = new CountDownLatch(1);
        AtomicReference<ManagedLedgerException> secondFailure = new AtomicReference<>();
        ledger.asyncSetProperty("key2", "value2", new AsyncCallbacks.UpdatePropertiesCallback() {
            @Override
            public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                secondCallbackCompleted.countDown();
            }

            @Override
            public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                secondFailure.set(exception);
                secondCallbackCompleted.countDown();
            }
        }, null);

        assertTrue(secondCallbackCompleted.await(5, TimeUnit.SECONDS));
        assertNull(secondFailure.get());
        assertEquals(ledger.getProperties(), Map.of("key1", "value1", "key2", "value2"));
        assertTrue(ledger.metadataMutex.tryLock());
        assertFalse(ledger.metadataMutex.tryLock());
        ledger.metadataMutex.unlock();
    }

    @Test
    public void testPropertiesFailureCallbackExceptionDoesNotEscape() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("properties-failure-callback-exception-test");
        ManagedLedgerInterceptor originalInterceptor = ledger.managedLedgerInterceptor;
        ManagedLedgerInterceptor failingInterceptor = mock(ManagedLedgerInterceptor.class);
        RuntimeException buildFailure = new RuntimeException("injected build failure");
        doThrow(buildFailure).when(failingInterceptor).onUpdateManagedLedgerInfo(anyMap());
        AtomicBoolean successCalled = new AtomicBoolean();
        AtomicReference<ManagedLedgerException> callbackFailure = new AtomicReference<>();

        try {
            ledger.managedLedgerInterceptor = failingInterceptor;
            ledger.asyncSetProperty("key", "value", new AsyncCallbacks.UpdatePropertiesCallback() {
                @Override
                public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                    successCalled.set(true);
                }

                @Override
                public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                    callbackFailure.set(exception);
                    throw new RuntimeException("injected callback failure");
                }
            }, null);
        } finally {
            ledger.managedLedgerInterceptor = originalInterceptor;
        }

        assertFalse(successCalled.get());
        assertNotNull(callbackFailure.get());
        assertSame(callbackFailure.get().getCause(), buildFailure);
        assertEquals(ledger.getProperties(), Map.of());
        assertTrue(ledger.metadataMutex.tryLock());
        ledger.metadataMutex.unlock();

        ledger.setProperty("after-failure", "value");
        assertEquals(ledger.getProperties(), Map.of("after-failure", "value"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testConcurrentPropertyUpdateDoesNotFenceMigrationTermination() throws Exception {
        String ledgerName = "properties-migration-termination-race-test";
        String ledgerPath = "/managed-ledgers/" + ledgerName;
        CompletableFuture<Void> releasePropertyUpdate = new CompletableFuture<>();
        CountDownLatch propertyMetadataStored = new CountDownLatch(1);
        AtomicBoolean interceptNextPut = new AtomicBoolean(false);
        AtomicBoolean countMetadataPuts = new AtomicBoolean(false);
        AtomicInteger metadataPuts = new AtomicInteger();
        AtomicReference<byte[]> propertyMetadata = new AtomicReference<>();

        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (ledgerPath.equals(invocation.getArgument(0))) {
                if (countMetadataPuts.get()) {
                    metadataPuts.incrementAndGet();
                }
                if (interceptNextPut.compareAndSet(true, false)) {
                    byte[] metadata = invocation.getArgument(1);
                    propertyMetadata.set(Arrays.copyOf(metadata, metadata.length));
                    CompletableFuture<Stat> realResult = (CompletableFuture<Stat>) invocation.callRealMethod();
                    CompletableFuture<Stat> gatedResult = new CompletableFuture<>();
                    realResult.whenComplete((stat, error) -> {
                        propertyMetadataStored.countDown();
                        releasePropertyUpdate.whenComplete((ignored, releaseError) -> {
                            if (error != null) {
                                gatedResult.completeExceptionally(error);
                            } else {
                                gatedResult.complete(stat);
                            }
                        });
                    });
                    return gatedResult;
                }
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(ledgerPath), any(byte[].class), any());

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        CompletableFuture<Void> releaseLedgerClose = new CompletableFuture<>();
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName);
            ledger.setProperty("existing", "value");
            Position expectedPosition = ledger.addEntry("entry".getBytes(UTF_8));
            countMetadataPuts.set(true);

            LedgerHandle currentLedger = ledger.currentLedger;
            LedgerHandle spyLedgerHandle = spy(currentLedger);
            CountDownLatch ledgerCloseIntercepted = new CountDownLatch(1);
            doAnswer(invocation -> {
                AsyncCallback.CloseCallback callback = invocation.getArgument(0);
                Object closeContext = invocation.getArgument(1);
                currentLedger.asyncClose((rc, lh, ctx) -> {
                    ledgerCloseIntercepted.countDown();
                    releaseLedgerClose.whenComplete((ignored, error) ->
                            callback.closeComplete(rc, spyLedgerHandle, closeContext));
                }, closeContext);
                return null;
            }).when(spyLedgerHandle).asyncClose(any(AsyncCallback.CloseCallback.class), any());
            ledger.currentLedger = spyLedgerHandle;

            CompletableFuture<Position> migrationResult = ledger.asyncMigrate();
            assertTrue(ledgerCloseIntercepted.await(5, TimeUnit.SECONDS));
            assertEquals(metadataPuts.get(), 0);
            assertEquals(ledger.getProperties(), Map.of("existing", "value"));

            CompletableFuture<Position> concurrentMigrationResult = ledger.asyncMigrate();
            assertThat(ledger.asyncMigrate().cancel(false)).isTrue();
            assertEquals(metadataPuts.get(), 0);
            assertFalse(migrationResult.isDone());
            assertFalse(concurrentMigrationResult.isDone());

            CompletableFuture<Void> propertyResult = new CompletableFuture<>();
            interceptNextPut.set(true);
            ledger.asyncSetProperty("during-close", "value", new AsyncCallbacks.UpdatePropertiesCallback() {
                @Override
                public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                    propertyResult.complete(null);
                }

                @Override
                public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                    propertyResult.completeExceptionally(exception);
                }
            }, null);

            assertTrue(propertyMetadataStored.await(5, TimeUnit.SECONDS));
            assertEquals(metadataPuts.get(), 1);
            ManagedLedgerInfo storedPropertyMetadata =
                    ((MetaStoreImpl) gatedFactory.getMetaStore()).parseManagedLedgerInfo(propertyMetadata.get());
            assertFalse(storedPropertyMetadata.hasTerminatedPosition());
            assertThat(gatedFactory.getManagedLedgerInfo(ledgerName).properties).doesNotContainKey("migrated");
            assertFalse(propertyResult.isDone());
            boolean metadataMutexAcquired = ledger.metadataMutex.tryLock();
            if (metadataMutexAcquired) {
                ledger.metadataMutex.unlock();
            }
            assertFalse(metadataMutexAcquired);
            releaseLedgerClose.complete(null);
            assertFalse(migrationResult.isDone());

            releasePropertyUpdate.complete(null);
            propertyResult.get(5, TimeUnit.SECONDS);
            assertEquals(migrationResult.get(5, TimeUnit.SECONDS), expectedPosition);
            assertEquals(concurrentMigrationResult.get(5, TimeUnit.SECONDS), expectedPosition);
            assertEquals(metadataPuts.get(), 2);
            assertTrue(ledger.isTerminated());
            assertFalse(ledger.state.isFenced());

            ledger.close();
            ManagedLedger reopenedLedger = gatedFactory.open(ledgerName);
            assertTrue(reopenedLedger.isMigrated());
            assertTrue(reopenedLedger.isTerminated());
            assertEquals(reopenedLedger.getLastConfirmedEntry(), expectedPosition);
            assertEquals(reopenedLedger.getProperties(),
                    Map.of("existing", "value", "migrated", "true", "during-close", "value"));
        } finally {
            releasePropertyUpdate.complete(null);
            releaseLedgerClose.complete(null);
            gatedFactory.shutdown();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAsyncMigrateCanRetryAfterMarkerFailureDuringConcurrentTermination() throws Exception {
        String ledgerName = "migration-marker-failure-during-termination-test";
        String ledgerPath = "/managed-ledgers/" + ledgerName;
        CompletableFuture<Stat> terminationMetadataStored = new CompletableFuture<>();
        CompletableFuture<Stat> terminationMetadataResult = new CompletableFuture<>();
        AtomicBoolean interceptTerminationPut = new AtomicBoolean();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            CompletableFuture<Stat> realResult = (CompletableFuture<Stat>) invocation.callRealMethod();
            if (!interceptTerminationPut.compareAndSet(true, false)) {
                return realResult;
            }
            realResult.whenComplete((stat, error) -> {
                if (error != null) {
                    terminationMetadataStored.completeExceptionally(error);
                } else {
                    terminationMetadataStored.complete(stat);
                }
            });
            return terminationMetadataResult;
        }).when(spyStore).put(eq(ledgerPath), any(byte[].class), any());

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        CompletableFuture<Integer> closeResult = new CompletableFuture<>();
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName);
            ledger.setProperty("existing", "value");
            Position expectedPosition = ledger.addEntry("entry".getBytes(UTF_8));
            CompletableFuture<Position> terminationResult = asyncTerminateWithBlockedLedgerClose(ledger, closeResult);
            interceptTerminationPut.set(true);
            closeResult.complete(BKException.Code.OK);
            Stat terminationStat = terminationMetadataStored.get(5, TimeUnit.SECONDS);

            // Termination has already built and stored its metadata, but has not observed the PUT result.
            assertThat(gatedFactory.getManagedLedgerInfo(ledgerName).properties)
                    .containsEntry("existing", "value").doesNotContainKey("migrated");
            CompletableFuture<Position> migrationResult = ledger.asyncMigrate();
            assertThat(terminationResult).isNotDone();
            assertThat(migrationResult).isNotDone();
            assertThat(ledger.isMigrated()).isFalse();

            MetadataStoreException markerFailure = new MetadataStoreException("injected marker failure");
            metadataStore.failConditional(markerFailure,
                    (operation, path) -> operation == FaultInjectionMetadataStore.OperationType.PUT
                            && path.equals(ledgerPath));
            terminationMetadataResult.complete(terminationStat);
            assertThat(terminationResult.get(5, TimeUnit.SECONDS)).isEqualTo(expectedPosition);
            assertThatThrownBy(() -> migrationResult.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasRootCause(markerFailure);
            assertThat(ledger.isMigrated()).isFalse();
            assertThat(ledger.getProperties()).doesNotContainKey("migrated");

            assertThat(ledger.asyncMigrate().get(5, TimeUnit.SECONDS)).isEqualTo(expectedPosition);

            ledger.close();
            ManagedLedger reopenedLedger = gatedFactory.open(ledgerName);
            assertThat(reopenedLedger.isMigrated()).isTrue();
            assertThat(reopenedLedger.isTerminated()).isTrue();
            assertThat(reopenedLedger.getLastConfirmedEntry()).isEqualTo(expectedPosition);
            assertThat(reopenedLedger.getProperties()).containsEntry("migrated", "true");
        } finally {
            terminationMetadataResult.completeExceptionally(new MetadataStoreException("test cleanup"));
            closeResult.complete(BKException.Code.OK);
            gatedFactory.shutdown();
        }
    }

    @DataProvider(name = "concurrentTerminationResults")
    public Object[][] concurrentTerminationResults() {
        return new Object[][]{
                {"success", BKException.Code.OK, false, false},
                {"close-failure", BKException.Code.UnexpectedConditionException, false, false},
                {"metadata-failure", BKException.Code.OK, true, false},
                {"synchronous-metadata-failure", BKException.Code.OK, true, true}
        };
    }

    @Test(dataProvider = "concurrentTerminationResults")
    @SuppressWarnings("unchecked")
    public void testAsyncMigrateWaitsForConcurrentTermination(String scenario, int closeRc,
                                                             boolean failTerminationMetadata,
                                                             boolean throwTerminationMetadata) throws Exception {
        String ledgerName = "migration-during-termination-" + scenario;
        String ledgerPath = "/managed-ledgers/" + ledgerName;
        CompletableFuture<Stat> terminationMetadataStored = new CompletableFuture<>();
        CompletableFuture<Stat> terminationMetadataResult = new CompletableFuture<>();
        AtomicBoolean interceptTerminationPut = new AtomicBoolean();
        AtomicBoolean throwNextPut = new AtomicBoolean();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (throwNextPut.compareAndSet(true, false)) {
                throw new IllegalStateException("injected synchronous termination metadata failure");
            }
            if (interceptTerminationPut.compareAndSet(true, false)) {
                CompletableFuture<Stat> realResult = (CompletableFuture<Stat>) invocation.callRealMethod();
                realResult.whenComplete((stat, error) -> {
                    if (error != null) {
                        terminationMetadataStored.completeExceptionally(error);
                    } else {
                        terminationMetadataStored.complete(stat);
                    }
                });
                return terminationMetadataResult;
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(ledgerPath), any(byte[].class), any());

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        CompletableFuture<Integer> closeResult = new CompletableFuture<>();
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName);
            Position expectedPosition = ledger.addEntry("entry".getBytes(UTF_8));
            CompletableFuture<Position> terminationResult = asyncTerminateWithBlockedLedgerClose(ledger, closeResult);

            CompletableFuture<Position> migrationResult = ledger.asyncMigrate();
            assertThat(ledger.getProperties()).doesNotContainKey("migrated");
            assertThat(terminationResult).isNotDone();
            assertThat(migrationResult).as("Migration must wait for the pending ledger close").isNotDone();
            assertThat(ledger.isMigrated()).isFalse();

            if (throwTerminationMetadata) {
                throwNextPut.set(true);
            } else if (failTerminationMetadata) {
                metadataStore.failConditional(new MetadataStoreException("injected termination metadata failure"),
                        (operation, path) -> operation == FaultInjectionMetadataStore.OperationType.PUT
                                && path.equals(ledgerPath));
            } else if (closeRc == BKException.Code.OK) {
                interceptTerminationPut.set(true);
            }
            closeResult.complete(closeRc);

            if (closeRc != BKException.Code.OK || failTerminationMetadata) {
                assertThatThrownBy(() -> terminationResult.get(5, TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class)
                        .hasCauseInstanceOf(ManagedLedgerException.class);
                assertThatThrownBy(() -> migrationResult.get(5, TimeUnit.SECONDS))
                        .isInstanceOf(ExecutionException.class)
                        .hasCauseInstanceOf(ManagedLedgerException.class);
                assertThat(ledger.isMigrated()).isFalse();
                assertThat(ledger.asyncMigrate().get(5, TimeUnit.SECONDS)).isEqualTo(expectedPosition);
            } else {
                Stat terminationStat = terminationMetadataStored.get(5, TimeUnit.SECONDS);
                var storedInfo = gatedFactory.getManagedLedgerInfo(ledgerName);
                assertThat(storedInfo.terminatedPosition).isNotNull();
                assertThat(storedInfo.properties).containsEntry("migrated", "true");
                assertThat(ledger.isMigrated()).isFalse();
                AsyncCallbacks.TerminateCallback concurrentTermination = mock(AsyncCallbacks.TerminateCallback.class);
                ledger.asyncTerminate(concurrentTermination, null);
                verifyNoInteractions(concurrentTermination);
                assertThat(terminationResult).isNotDone();
                assertThat(migrationResult).as("Migration must wait for termination metadata completion").isNotDone();
                terminationMetadataResult.complete(terminationStat);
                assertThat(terminationResult.get(5, TimeUnit.SECONDS)).isEqualTo(expectedPosition);
                assertThat(migrationResult.get(5, TimeUnit.SECONDS)).isEqualTo(expectedPosition);
                verify(concurrentTermination, Mockito.timeout(5000)).terminateComplete(expectedPosition, null);
            }

            ledger.close();
            ManagedLedger reopenedLedger = gatedFactory.open(ledgerName);
            assertThat(reopenedLedger.isMigrated()).isTrue();
            assertThat(reopenedLedger.isTerminated()).isTrue();
            assertThat(reopenedLedger.getLastConfirmedEntry()).isEqualTo(expectedPosition);
            assertThat(reopenedLedger.getProperties()).containsEntry("migrated", "true");
        } finally {
            terminationMetadataResult.completeExceptionally(new MetadataStoreException("test cleanup"));
            closeResult.complete(BKException.Code.OK);
            gatedFactory.shutdown();
        }
    }

    private CompletableFuture<Position> asyncTerminateWithBlockedLedgerClose(ManagedLedgerImpl ledger,
                                                                            CompletableFuture<Integer> closeResult)
            throws InterruptedException {
        LedgerHandle currentLedger = ledger.currentLedger;
        LedgerHandle spyLedgerHandle = spy(currentLedger);
        CountDownLatch closeIntercepted = new CountDownLatch(1);
        doAnswer(invocation -> {
            AsyncCallback.CloseCallback callback = invocation.getArgument(0);
            Object closeContext = invocation.getArgument(1);
            closeResult.thenAccept(rc -> {
                if (rc == BKException.Code.OK) {
                    currentLedger.asyncClose((result, lh, ctx) ->
                            callback.closeComplete(result, spyLedgerHandle, closeContext), closeContext);
                } else {
                    callback.closeComplete(rc, spyLedgerHandle, closeContext);
                }
            });
            closeIntercepted.countDown();
            return null;
        }).when(spyLedgerHandle).asyncClose(any(AsyncCallback.CloseCallback.class), any());
        ledger.currentLedger = spyLedgerHandle;

        CompletableFuture<Position> result = asyncTerminate(ledger);
        assertThat(closeIntercepted.await(5, TimeUnit.SECONDS)).as("Termination must reach the ledger close").isTrue();
        return result;
    }

    private static CompletableFuture<Position> asyncTerminate(ManagedLedger ledger) {
        CompletableFuture<Position> result = new CompletableFuture<>();
        ledger.asyncTerminate(new AsyncCallbacks.TerminateCallback() {
            @Override
            public void terminateComplete(Position lastCommittedPosition, Object ctx) {
                result.complete(lastCommittedPosition);
            }

            @Override
            public void terminateFailed(ManagedLedgerException exception, Object ctx) {
                result.completeExceptionally(exception);
            }
        }, null);
        return result;
    }

    @Test(timeOut = 20000)
    public void testTerminationWakesReadRegisteredDuringClose() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setNewEntriesCheckDelayInMillis(0);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("termination-waiting-read", config);
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("cursor");
        CompletableFuture<Integer> closeResult = new CompletableFuture<>();
        RecordingReadEntriesCallback read = new RecordingReadEntriesCallback();
        try {
            CompletableFuture<Position> termination = asyncTerminateWithBlockedLedgerClose(ledger, closeResult);
            cursor.asyncReadEntriesOrWait(1, read, null, PositionFactory.LATEST);
            assertThat(ledger.getWaitingCursorsCount()).isOne();
            assertThat(read.latch.getCount()).isOne();

            closeResult.complete(BKException.Code.OK);
            termination.get(5, TimeUnit.SECONDS);
            assertThat(read.await()).as("No further add can wake the read after termination").isTrue();
            assertThat(read.failure.get()).isInstanceOf(NoMoreEntriesToReadException.class);
            assertThat(ledger.getWaitingCursorsCount()).isZero();
        } finally {
            closeResult.complete(BKException.Code.OK);
            read.entries.forEach(Entry::release);
        }
    }

    @DataProvider
    public Object[][] terminationRecoveryAddsEntry() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 60000, dataProvider = "terminationRecoveryAddsEntry")
    public void testTerminationRetryWakesWaitingRead(boolean recoverEntry) throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setNewEntriesCheckDelayInMillis(0);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("termination-recovery-read", config);
        Position first = ledger.addEntry("entry-0".getBytes(UTF_8));
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("cursor");
        // The add notifies the waiting cursors after its callback. Let that finish before the read starts to wait, or
        // it completes the read without entries.
        CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(5, TimeUnit.SECONDS);
        RecordingReadEntriesCallback read = new RecordingReadEntriesCallback();
        cursor.asyncReadEntriesOrWait(1, read, null, PositionFactory.LATEST);
        assertThat(ledger.getWaitingCursorsCount()).isOne();

        CompletableFuture<Void> responseGate = bkc.addEntryResponseGate();
        try {
            if (recoverEntry) {
                // Store the entry in BookKeeper without confirming it to the managed ledger.
                ledger.asyncAddEntry("entry-1".getBytes(UTF_8), mock(AddEntryCallback.class), null);
                Awaitility.await().until(() -> responseGate.getNumberOfDependents() > 0);
            }
            bkc.failNow(BKException.Code.WriteException);
            assertThatThrownBy(ledger::terminate).isInstanceOf(ManagedLedgerException.class);
            assertThat(ledger.getLastConfirmedEntry()).isEqualTo(first);
            assertThat(ledger.getWaitingCursorsCount()).isOne();
            assertThat(read.latch.getCount()).isOne();
            assertThat(ledger.terminate()).isEqualTo(recoverEntry ? first.getNext() : first);
            assertThat(read.await()).as("Termination must wake the read before the add callback").isTrue();
            if (recoverEntry) {
                assertThat(read.failure.get()).isNull();
                assertThat(read.entries).extracting(Entry::getPosition).containsExactly(first.getNext());
            } else {
                assertThat(read.failure.get()).isInstanceOf(NoMoreEntriesToReadException.class);
            }
        } finally {
            cursor.cancelPendingReadRequest();
            read.entries.forEach(Entry::release);
            responseGate.complete(null);
        }
    }

    @Test
    public void testOrdinaryTerminationRetryDoesNotCommitFailedMigration() throws Exception {
        String ledgerName = "ordinary-termination-retry-during-migration-failure";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName);
        Position lastPosition = ledger.addEntry("entry".getBytes(UTF_8));
        CompletableFuture<Integer> closeResult = new CompletableFuture<>();
        try {
            CompletableFuture<Position> firstTermination = asyncTerminateWithBlockedLedgerClose(ledger, closeResult);
            CompletableFuture<Position> migration = ledger.asyncMigrate();
            // Register the retry last. It can start as soon as termination fails, while migration is still completing.
            CompletableFuture<Position> retry = asyncTerminate(ledger)
                    .exceptionallyCompose(error -> asyncTerminate(ledger));

            MetadataStoreException failure = new MetadataStoreException("injected termination metadata failure");
            metadataStore.failConditional(failure,
                    (operation, path) -> operation == FaultInjectionMetadataStore.OperationType.PUT
                            && path.equals("/managed-ledgers/" + ledgerName));
            closeResult.complete(BKException.Code.OK);

            assertThatThrownBy(() -> firstTermination.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasRootCause(failure);
            assertThatThrownBy(() -> migration.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasRootCause(failure);
            assertThat(retry.get(5, TimeUnit.SECONDS)).isEqualTo(lastPosition);
        } finally {
            closeResult.complete(BKException.Code.OK);
            ledger.close();
        }

        ManagedLedger reopened = factory.open(ledgerName);
        try {
            assertThat(reopened.isTerminated()).isTrue();
            assertThat(reopened.getLastConfirmedEntry()).isEqualTo(lastPosition);
            assertThat(reopened.getProperties()).doesNotContainKey("migrated");
            assertThat(reopened.isMigrated()).isFalse();
        } finally {
            reopened.close();
        }
    }

    @Test
    public void testAsyncMigrateCanRetryAfterTerminationMetadataFailure() throws Exception {
        String ledgerName = "migration-termination-retry-test";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName);
        Position expectedPosition = ledger.addEntry("entry".getBytes(UTF_8));
        metadataStore.failConditional(new MetadataStoreException("injected failure"),
                (operation, path) -> operation == FaultInjectionMetadataStore.OperationType.PUT
                        && path.equals("/managed-ledgers/" + ledgerName));

        try {
            ledger.asyncMigrate().get(5, TimeUnit.SECONDS);
            fail("The first migration should fail");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof ManagedLedgerException);
        }

        assertFalse(ledger.isMigrated());
        assertTrue(ledger.isTerminated());
        assertEquals(ledger.getLastConfirmedEntry(), expectedPosition);
        assertThat(ledger.getProperties()).doesNotContainKey("migrated");

        // A property update after the BookKeeper close must not commit the failed termination.
        ledger.setProperty("after-failed-termination", "value");
        var storedInfo = factory.getManagedLedgerInfo(ledgerName);
        assertThat(storedInfo.properties).containsEntry("after-failed-termination", "value")
                .doesNotContainKey("migrated");
        assertThat(storedInfo.terminatedPosition).isNull();

        assertEquals(ledger.asyncMigrate().get(5, TimeUnit.SECONDS), expectedPosition);
        assertTrue(ledger.isMigrated());
        assertTrue(ledger.isTerminated());

        ledger.close();
        ManagedLedger reopenedLedger = factory.open(ledgerName);
        assertTrue(reopenedLedger.isMigrated());
        assertTrue(reopenedLedger.isTerminated());
        assertEquals(reopenedLedger.getLastConfirmedEntry(), expectedPosition);
        assertThat(reopenedLedger.getProperties()).containsEntry("after-failed-termination", "value")
                .containsEntry("migrated", "true");
    }

    @Test
    public void testFailedMigrationDoesNotMarkOrdinaryTerminationAsMigrated() throws Exception {
        String ledgerName = "failed-migration-before-ordinary-termination";
        ManagedLedger ledger = factory.open(ledgerName);
        ledger.addEntry("before-migration".getBytes(UTF_8));
        MetadataStoreException terminationFailure = new MetadataStoreException("injected termination metadata failure");
        metadataStore.failConditional(terminationFailure,
                (operation, path) -> operation == FaultInjectionMetadataStore.OperationType.PUT
                        && path.equals("/managed-ledgers/" + ledgerName));

        assertThatThrownBy(() -> ledger.asyncMigrate().get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class).hasRootCause(terminationFailure);
        assertThat(factory.getManagedLedgerInfo(ledgerName).terminatedPosition).isNull();
        ledger.close();

        ManagedLedger reopenedLedger = factory.open(ledgerName);
        assertThat(reopenedLedger.isTerminated()).isFalse();
        assertThat(reopenedLedger.isMigrated()).isFalse();
        Position lastPosition = reopenedLedger.addEntry("after-failed-migration".getBytes(UTF_8));
        assertThat(reopenedLedger.terminate()).isEqualTo(lastPosition);
        assertThat(reopenedLedger.isMigrated()).isFalse();
        reopenedLedger.close();

        ManagedLedger terminatedLedger = factory.open(ledgerName);
        assertThat(terminatedLedger.isTerminated()).isTrue();
        assertThat(terminatedLedger.getLastConfirmedEntry()).isEqualTo(lastPosition);
        assertThat(terminatedLedger.isMigrated()).isFalse();
        assertThat(terminatedLedger.getProperties()).doesNotContainKey("migrated");
    }

    @Test
    public void testConcurrentAsyncSetProperties() throws Exception {
        final CountDownLatch latch = new CountDownLatch(1000);
        ManagedLedger ledger = factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1));
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        for (int i = 0; i < 1000; i++) {
            final int finalI = i;
            executor.execute(() -> {
                Map<String, String> newProperties = new HashMap<>();
                newProperties.put("key0", String.valueOf(finalI));
                newProperties.put("key1", "value1");
                newProperties.put("key2", "value2");
                newProperties.put("key3", "value3");
                ledger.asyncSetProperties(newProperties, new AsyncCallbacks.UpdatePropertiesCallback() {
                    @Override
                    public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                        assertEquals(properties, newProperties);
                        latch.countDown();
                    }

                    @Override
                    public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                    }
                }, null);
            });
        }
        try {
            // Roll the ledger over, which updates the metadata too, while the property updates are in progress
            for (int i = 0; i < 100 && latch.getCount() > 0; i++) {
                ledger.addEntry("data".getBytes(Encoding));
                Thread.sleep(300);
            }
        } catch (Exception e) {
            fail(e.getMessage());
        }
        assertTrue(latch.await(300, TimeUnit.SECONDS));
        factory.shutdown();
    }

    @Test
    public void ledgersList() throws Exception {
        MetaStore store = factory.getMetaStore();

        assertEquals(Sets.newHashSet(store.getManagedLedgers()), new HashSet<>());
        ManagedLedger ledger1 = factory.open("ledger1", initManagedLedgerConfig(defaultConfig()));
        assertEquals(Sets.newHashSet(store.getManagedLedgers()), Sets.newHashSet("ledger1"));
        ManagedLedger ledger2 = factory.open("ledger2", initManagedLedgerConfig(defaultConfig()));
        assertEquals(Sets.newHashSet(store.getManagedLedgers()), Sets.newHashSet("ledger1", "ledger2"));
        ledger1.delete();
        assertEquals(Sets.newHashSet(store.getManagedLedgers()), Sets.newHashSet("ledger2"));
        ledger2.delete();
        assertEquals(Sets.newHashSet(store.getManagedLedgers()), new HashSet<>());
    }

    @Test
    public void testCleanup() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor("c1");

        ledger.addEntry("data".getBytes(Encoding));
        assertEquals(bkc.getLedgers().size(), 1);

        ledger.delete();
        assertEquals(bkc.getLedgers().size(), 0);
    }

    @Test(timeOut = 20000)
    public void testAsyncCleanup() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor("c1");

        ledger.addEntry("data".getBytes(Encoding));
        assertEquals(bkc.getLedgers().size(), 1);

        final CountDownLatch latch = new CountDownLatch(1);

        ledger.asyncDelete(new DeleteLedgerCallback() {
            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                fail("should have succeeded");
            }

            @Override
            public void deleteLedgerComplete(Object ctx) {
                latch.countDown();
            }
        }, null);

        latch.await();
        assertEquals(bkc.getLedgers().size(), 0);
    }

    @Test(timeOut = 20000)
    public void testReopenAndCleanup() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor("c1");

        ledger.addEntry("data".getBytes(Encoding));
        ledger.close();
        Thread.sleep(100);
        assertEquals(bkc.getLedgers().size(), 1);

        factory.shutdown();

        factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ledger = factory.open("my_test_ledger", defaultConfig());
        ledger.openCursor("c1");
        Thread.sleep(100);
        assertEquals(bkc.getLedgers().size(), 2);

        ledger.close();
        factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig())).delete();
        Thread.sleep(100);
        assertEquals(bkc.getLedgers().size(), 0);

        factory.shutdown();
    }

    @Test(timeOut = 20000)
    public void doubleOpen() throws Exception {
        ManagedLedger ledger1 = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedLedger ledger2 = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        assertSame(ledger1, ledger2);
    }

    @Test
    public void compositeNames() throws Exception {
        // Should not throw exception
        factory.open("my/test/ledger", initManagedLedgerConfig(defaultConfig()));
    }

    @Test
    public void previousPosition() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2));
        ManagedCursor cursor = ledger.openCursor("my_cursor");

        Position p0 = cursor.getMarkDeletedPosition();
        // This is expected because p0 is already an "invalid" position (since no entry has been mark-deleted yet)
        assertEquals(ledger.getPreviousPosition(p0), p0);

        // Force to close an empty ledger
        ledger.close();

        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2));
        // again
        ledger.close();

        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2));
        Position pBeforeWriting = ledger.getLastPosition();
        Position p1 = ledger.addEntry("entry".getBytes());
        ledger.close();

        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2));
        Position p2 = ledger.addEntry("entry".getBytes());
        Position p3 = ledger.addEntry("entry".getBytes());
        Position p4 = ledger.addEntry("entry".getBytes());

        assertEquals(ledger.getPreviousPosition(p1), pBeforeWriting);
        assertEquals(ledger.getPreviousPosition(p2), p1);
        assertEquals(ledger.getPreviousPosition(p3), p2);
        assertEquals(ledger.getPreviousPosition(p4), p3);
    }

    /**
     * Reproduce a race condition between opening cursors and concurrent mark delete operations.
     */
    @Test(timeOut = 20000)
    public void testOpenRaceCondition() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setEnsembleSize(2).setAckQuorumSize(2);
        final ManagedLedger ledger = factory.open("my-ledger", config);
        final ManagedCursor c1 = ledger.openCursor("c1");

        final int num = 1000;
        final Position position = ledger.addEntry("entry-0".getBytes());
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();
        final CountDownLatch counter = new CountDownLatch(2);
        executor.execute(() -> {
            try {
                for (int i = 0; i < num; i++) {
                    c1.markDelete(position);
                }
                counter.countDown();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        executor.execute(() -> {
            try {
                for (int i = 0; i < num; i++) {
                    ledger.openCursor("cursor-" + i);
                }
                counter.countDown();
            } catch (Exception e) {
                e.printStackTrace();
            }
        });

        // If there is the race condition, this method will not complete triggering the test timeout
        counter.await();
    }

    @Test
    public void invalidateConsumedEntriesFromCache() throws Exception {
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("my_test_ledger_for_invalidateConsumedEntriesFromCache",
                        initManagedLedgerConfig(defaultConfig()));

        EntryCacheManager cacheManager = factory.getEntryCacheManager();
        EntryCache entryCache = ledger.entryCache;
        entryCache.clear();

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ManagedCursorImpl c2 = (ManagedCursorImpl) ledger.openCursor("c2");

        Position p1 = ledger.addEntry("entry-1".getBytes());
        Position p2 = ledger.addEntry("entry-2".getBytes());
        Position p3 = ledger.addEntry("entry-3".getBytes());
        Position p4 = ledger.addEntry("entry-4".getBytes());

        assertEquals(entryCache.getSize(), 7 * 4);
        assertEquals(cacheManager.getSize(), entryCache.getSize());


        c2.setReadPosition(p3);


        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 7 * 4);
        assertEquals(cacheManager.getSize(), entryCache.getSize());

        c1.setReadPosition(p2);

        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 7 * 3);
        assertEquals(cacheManager.getSize(), entryCache.getSize());

        c1.setReadPosition(p3);

        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 7 * 2);
        assertEquals(cacheManager.getSize(), entryCache.getSize());


        ledger.deactivateCursor(c1);

        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 7 * 2); // as c2.readPosition=p3 => Cache contains p3,p4
        assertEquals(cacheManager.getSize(), entryCache.getSize());


        c2.setReadPosition(p4);

        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 7);
        assertEquals(cacheManager.getSize(), entryCache.getSize());


        ledger.deactivateCursor(c2);

        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 0);
        assertEquals(cacheManager.getSize(), entryCache.getSize());
    }

    @Test
    public void readAheadEntriesAreExpectedByTheCursorsBetweenTheReaderAndThem() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setCacheEvictionByExpectedReadCount(true);
        config.setReadAheadEnabled(true);
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("readAheadEntriesAreExpectedByTheCursorsBetween", config);
        ManagedCursor reader = ledger.openCursor("reader");
        ManagedCursor ahead = ledger.openCursor("ahead");
        Position fifth = null;
        for (int i = 0; i < 20; i++) {
            Position position = ledger.addEntry(("entry-" + i).getBytes());
            if (i == 5) {
                fifth = position;
            }
        }
        // a cursor between the reader's range and the range read ahead of it
        ahead.seek(fifth);
        ledger.entryCache.clear();
        CompletableFuture<Void> readerReadHeld = new CompletableFuture<>();
        CompletableFuture<Void> readAheadRead = new CompletableFuture<>();
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            if (firstEntry == 5) {
                readAheadRead.complete(null);
            }
            // the reader's read stays pending until the read ahead completes, so that the reader is still at the
            // first entry when the read ahead's entries are cached
            return firstEntry == 0
                    ? readerReadHeld.thenApply(__ -> entries) : CompletableFuture.completedFuture(entries);
        });
        try {
            CompletableFuture<List<Entry>> first = new CompletableFuture<>();
            reader.asyncReadEntries(5, new ReadEntriesCallback() {
                @Override
                public void readEntriesComplete(List<Entry> entries, Object ctx) {
                    first.complete(entries);
                }

                @Override
                public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                    first.completeExceptionally(exception);
                }
            }, null, PositionFactory.LATEST);
            Awaitility.await().until(() -> readAheadRead.isDone()
                    && !((ManagedCursorImpl) reader).isReadAheadInProgress());
            readerReadHeld.complete(null);
            first.get(10, TimeUnit.SECONDS).forEach(Entry::release);
        } finally {
            readerReadHeld.complete(null);
            bkc.setReadHandleInterceptor(null);
        }
        List<Entry> next = ahead.readEntries(5);
        try {
            assertThat(next.get(0).getPosition()).isEqualTo(fifth);
            // the reader reads them too: releasing the cursor's copies leaves them expected by the reader
            for (Entry entry : next) {
                assertThat(((EntryImpl) entry).getReadCountHandler().getExpectedReadCount()).isEqualTo(2);
            }
        } finally {
            next.forEach(Entry::release);
        }
        ledger.close();
    }

    @Test
    public void readsAheadTheRangeAfterACursorsReadIntoTheCache() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setCacheEvictionByExpectedReadCount(true);
        config.setReadAheadEnabled(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("readsAheadTheRangeAfterACursorsRead", config);
        ManagedCursor cursor = ledger.openCursor("c1");
        for (int i = 0; i < 20; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }
        // a cursor that is behind: its entries are no longer cached
        ledger.entryCache.clear();
        ManagedLedgerFactoryMBeanImpl stats = (ManagedLedgerFactoryMBeanImpl) factory.getCacheStats();

        List<Entry> first = cursor.readEntries(5);
        assertThat(first).hasSize(5);
        first.forEach(Entry::release);
        // the next 5 entries are read ahead into the cache
        Awaitility.await().until(() -> !((ManagedCursorImpl) cursor).isReadAheadInProgress());
        long hits = stats.getCacheHitsTotal();
        List<Entry> next = cursor.readEntries(5);
        try {
            assertThat(next).hasSize(5);
            assertThat(next.get(0).getEntryId()).isEqualTo(5);
            // read from the cache, where the read ahead put them for this cursor
            assertThat(stats.getCacheHitsTotal() - hits).isEqualTo(5);
            // the cursor's own read is still expected: releasing the read ahead's copies didn't count as one
            for (Entry entry : next) {
                assertThat(((EntryImpl) entry).getReadCountHandler().getExpectedReadCount()).isEqualTo(1);
            }
        } finally {
            next.forEach(Entry::release);
        }
        ledger.close();
    }

    @Test
    public void doesNotReadAheadWhenTheCursorSkipsTheNextEntry() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setCacheEvictionByExpectedReadCount(true);
        config.setReadAheadEnabled(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("doesNotReadAheadWhenTheCursorSkips", config);
        ManagedCursor cursor = ledger.openCursor("c1");
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes()));
        }
        // the entry after the cursor's first read is individually deleted
        cursor.delete(positions.get(5));
        ledger.entryCache.clear();
        List<Long> firstEntriesRead = new CopyOnWriteArrayList<>();
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            firstEntriesRead.add(firstEntry);
            return CompletableFuture.completedFuture(entries);
        });
        try {
            List<Entry> first = cursor.readEntries(5);
            assertThat(first).hasSize(5);
            first.forEach(Entry::release);
            assertThat(((ManagedCursorImpl) cursor).isReadAheadInProgress()).isFalse();
            List<Entry> next = cursor.readEntries(5);
            try {
                assertThat(next.get(0).getPosition()).isEqualTo(positions.get(6));
            } finally {
                next.forEach(Entry::release);
            }
            // nothing was read from the deleted entry on
            assertThat(firstEntriesRead).doesNotContain(positions.get(5).getEntryId());
        } finally {
            bkc.setReadHandleInterceptor(null);
        }
        ledger.close();
    }

    @Test
    public void cursorsAtTheSamePositionShareTheReadAhead() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setCacheEvictionByExpectedReadCount(true);
        config.setReadAheadEnabled(true);
        // Keep the shared ranges cached throughout the bounded waits below.
        factory.updateCacheEvictionTimeThreshold(TimeUnit.MINUTES.toNanos(1));
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("cursorsAtTheSamePositionShareReadAhead", config);
        CompletableFuture<Void> readAheadHeld = new CompletableFuture<>();
        try {
            ManagedCursorImpl first = (ManagedCursorImpl) ledger.openCursor("c1");
            ManagedCursorImpl second = (ManagedCursorImpl) ledger.openCursor("c2");
            // Only two ranges, so reading the prefetched entries does not start another read ahead.
            for (int i = 0; i < 10; i++) {
                ledger.addEntry(("entry-" + i).getBytes(UTF_8));
            }
            ledger.entryCache.clear();
            ManagedLedgerFactoryMXBean stats = factory.getCacheStats();
            List<Long> firstEntriesRead = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> readAheadStarted = new CompletableFuture<>();
            bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
                firstEntriesRead.add(firstEntry);
                if (firstEntry == 5) {
                    readAheadStarted.complete(null);
                    return readAheadHeld.thenApply(__ -> entries);
                }
                return CompletableFuture.completedFuture(entries);
            });

            assertReadAheadTestEntries(first, 0);
            readAheadStarted.get(10, TimeUnit.SECONDS);
            assertThat(first.isReadAheadInProgress()).as("the first cursor's read ahead is held").isTrue();

            // The second cursor reuses the first range while its read ahead overlaps the held storage read.
            long hits = stats.getCacheHitsTotal();
            assertReadAheadTestEntries(second, 0);
            assertThat(stats.getCacheHitsTotal() - hits).as("the second cursor reuses the first range").isEqualTo(5);

            readAheadHeld.complete(null);
            Awaitility.await().atMost(10, TimeUnit.SECONDS)
                    .until(() -> !first.isReadAheadInProgress() && !second.isReadAheadInProgress());
            for (ManagedCursor cursor : List.of(first, second)) {
                hits = stats.getCacheHitsTotal();
                assertReadAheadTestEntries(cursor, 5);
                assertThat(stats.getCacheHitsTotal() - hits)
                        .as("cursor %s reuses the prefetched range", cursor.getName()).isEqualTo(5);
            }
            // The demand read and read ahead run asynchronously, but each range reaches storage only once.
            assertThat(firstEntriesRead).containsExactlyInAnyOrder(0L, 5L);
        } finally {
            readAheadHeld.complete(null);
            bkc.setReadHandleInterceptor(null);
            ledger.close();
        }
    }

    private static void assertReadAheadTestEntries(ManagedCursor cursor, long firstEntryId) throws Exception {
        List<Entry> entries = cursor.readEntries(5);
        try {
            assertThat(entries).as("entries read by cursor %s", cursor.getName()).hasSize(5);
            for (int i = 0; i < entries.size(); i++) {
                Entry entry = entries.get(i);
                assertThat(entry.getEntryId()).isEqualTo(firstEntryId + i);
                assertThat(new String(entry.getData(), UTF_8)).isEqualTo("entry-" + (firstEntryId + i));
            }
        } finally {
            entries.forEach(Entry::release);
        }
    }

    @Test
    public void readAheadIsEnabledByDefaultAndCanBeDisabled() throws Exception {
        assertThat(new ManagedLedgerConfig().isReadAheadEnabled()).isTrue();
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setCacheEvictionByExpectedReadCount(true);
        config.setReadAheadEnabled(false);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("readAheadCanBeDisabled", config);
        ManagedCursor cursor = ledger.openCursor("c1");
        for (int i = 0; i < 20; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }
        ledger.entryCache.clear();
        ManagedLedgerFactoryMBeanImpl stats = (ManagedLedgerFactoryMBeanImpl) factory.getCacheStats();

        List<Entry> first = cursor.readEntries(5);
        assertThat(first).hasSize(5);
        first.forEach(Entry::release);
        assertThat(((ManagedCursorImpl) cursor).isReadAheadInProgress()).isFalse();
        long hits = stats.getCacheHitsTotal();
        List<Entry> next = cursor.readEntries(5);
        try {
            assertThat(next.get(0).getEntryId()).isEqualTo(5);
            // nothing was read ahead: the next range comes from the storage
            assertThat(stats.getCacheHitsTotal() - hits).isEqualTo(0);
        } finally {
            next.forEach(Entry::release);
        }
        ledger.close();
    }

    @Test
    public void testContinueCachingAddedEntriesWithoutActiveCursors() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setCacheEvictionByExpectedReadCount(true);
        config.setContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis(TimeUnit.SECONDS.toMillis(5));
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "my_test_ledger_for_testContinueCachingAddedEntriesWithoutActiveCursors", config);
        ledger.entryCache.clear();

        ledger.addEntry("entry-1".getBytes());

        assertThat(ledger.entryCache.getSize()).isEqualTo(7);
    }

    @Test
    public void testNoCachingOfAddedEntriesWithoutActiveCursorsWhenContinueCachingDisabled() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setCacheEvictionByExpectedReadCount(true);
        config.setContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis(0);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "my_test_ledger_for_testNoCachingOfAddedEntriesWithoutActiveCursorsWhenContinueCachingDisabled",
                config);
        ledger.entryCache.clear();

        ledger.addEntry("entry-1".getBytes());

        assertThat(ledger.entryCache.getSize()).isZero();
    }

    @Test
    public void testContinueCachingAddedEntriesStartsWhenLastActiveCursorLeaves() throws Exception {
        long continueCachingMillis = TimeUnit.SECONDS.toMillis(5);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setCacheEvictionByExpectedReadCount(true);
        config.setContinueCachingAddedEntriesAfterLastActiveCursorLeavesMillis(continueCachingMillis);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "my_test_ledger_for_testContinueCachingAddedEntriesStartsWhenLastActiveCursorLeaves", config);
        ManagedCursor c1 = ledger.openCursor("c1");
        ManagedCursor c2 = ledger.openCursor("c2");

        // one active cursor leaving while another one remains doesn't affect caching
        c2.setInactive();
        assertThat(ledger.getActiveCursors().isEmpty()).isFalse();
        assertThat(ledger.shouldCacheAddedEntry()).isTrue();

        // the last active cursor leaving starts the window
        c1.setInactive();
        assertThat(ledger.getActiveCursors().isEmpty()).isTrue();
        assertThat(ledger.shouldCacheAddedEntry()).isTrue();

        // added entries stop being cached once the window has passed
        Awaitility.await().atMost(continueCachingMillis * 2, TimeUnit.MILLISECONDS)
                .until(() -> !ledger.shouldCacheAddedEntry());

        // an active cursor leaving again starts a new window
        c1.setActive();
        assertThat(ledger.shouldCacheAddedEntry()).isTrue();
        c1.setInactive();
        assertThat(ledger.getActiveCursors().isEmpty()).isTrue();
        assertThat(ledger.shouldCacheAddedEntry()).isTrue();
    }

    @Test
    public void invalidateEntriesFromCacheByMarkDeletePosition() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setCacheEvictionByMarkDeletedPosition(true);
        config.setCacheEvictionByExpectedReadCount(false);
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("my_test_ledger_for_invalidateEntriesFromCacheByMarkDeletePosition",
                        config);

        EntryCacheManager cacheManager = factory.getEntryCacheManager();
        EntryCache entryCache = ledger.entryCache;
        entryCache.clear();

        ManagedCursorImpl c1 = (ManagedCursorImpl) ledger.openCursor("c1");
        ManagedCursorImpl c2 = (ManagedCursorImpl) ledger.openCursor("c2");

        Position p1 = ledger.addEntry("entry-1".getBytes());
        Position p2 = ledger.addEntry("entry-2".getBytes());
        Position p3 = ledger.addEntry("entry-3".getBytes());
        Position p4 = ledger.addEntry("entry-4".getBytes());

        assertEquals(entryCache.getSize(), 7 * 4);
        assertEquals(cacheManager.getSize(), entryCache.getSize());


        c2.setReadPosition(p4);
        c2.markDelete(p3);

        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 7 * 4);
        assertEquals(cacheManager.getSize(), entryCache.getSize());


        c1.setReadPosition(p3);
        c1.markDelete(p2);

        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 7 * 3);
        assertEquals(cacheManager.getSize(), entryCache.getSize());


        c1.setReadPosition(p4);
        c1.markDelete(p3);

        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 7 * 2);
        assertEquals(cacheManager.getSize(), entryCache.getSize());


        ledger.deactivateCursor(c1);

        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 7 * 2);
        assertEquals(cacheManager.getSize(), entryCache.getSize());


        c2.markDelete(p4);
        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 7);
        assertEquals(cacheManager.getSize(), entryCache.getSize());


        ledger.deactivateCursor(c2);
        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 0);
        assertEquals(cacheManager.getSize(), entryCache.getSize());
    }

    @Test
    public void discardEmptyLedgersOnClose() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        ledger.addEntry("entry".getBytes());

        assertEquals(ledger.getLedgersInfoAsList().size(), 1);

        c1.close();
        ledger.close();

        // re-open
        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        assertEquals(ledger.getLedgersInfoAsList().size(), 2); // 1 ledger with 1 entry and the current writing ledger

        c1.close();
        ledger.close();

        // re-open, now the previous empty ledger should have been discarded
        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        assertEquals(ledger.getLedgersInfoAsList().size(), 2); // 1 ledger with 1 entry, and the current
        // writing ledger
    }

    @Test
    public void discardEmptyLedgersOnError() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()));

        assertEquals(ledger.getLedgersInfoAsList().size(), 1);

        bkc.failNow(BKException.Code.NoBookieAvailableException);
        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger")
                        && op == FaultInjectionMetadataStore.OperationType.PUT
        );

        try {
            ledger.addEntry("entry".getBytes());
            fail("Should have received exception");
        } catch (ManagedLedgerException e) {
            // Ok
        }

        assertEquals(ledger.getLedgersInfoAsList().size(), 0);

        // Next write should fail as well
        bkc.failNow(BKException.Code.NoBookieAvailableException);
        try {
            ledger.addEntry("entry".getBytes());
            fail("Should have received exception");
        } catch (ManagedLedgerException e) {
            // Ok
        }

        assertEquals(ledger.getLedgersInfoAsList().size(), 0);
        assertEquals(ledger.getNumberOfEntries(), 0);
    }

    @Test
    public void cursorReadsWithDiscardedEmptyLedgers() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        Position p1 = c1.getReadPosition();

        c1.close();
        ledger.close();

        // re-open
        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        c1 = ledger.openCursor("c1");

        assertEquals(c1.getNumberOfEntries(), 0);
        assertFalse(c1.hasMoreEntries());

        ledger.addEntry("entry".getBytes());

        assertEquals(c1.getNumberOfEntries(), 1);
        assertTrue(c1.hasMoreEntries());

        assertEquals(ledger.getLedgersInfoAsList().size(), 1);

        List<Entry> entries = c1.readEntries(1);
        assertEquals(entries.size(), 1);
        entries.forEach(Entry::release);

        assertFalse(c1.hasMoreEntries());
        assertEquals(c1.readEntries(1).size(), 0);

        c1.seek(p1);
        assertTrue(c1.hasMoreEntries());
        assertEquals(c1.getNumberOfEntries(), 1);

        entries = c1.readEntries(1);
        assertEquals(entries.size(), 1);
        entries.forEach(Entry::release);
        assertEquals(c1.readEntries(1).size(), 0);
    }

    @Test
    public void testSetTopicMetadata() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put("key1", "value1");
        properties.put("key2", "value2");
        final MetaStore store = factory.getMetaStore();
        final CountDownLatch latch = new CountDownLatch(1);
        final ManagedLedgerInfo[] storedMLInfo = new ManagedLedgerInfo[1];
        store.getManagedLedgerInfo("my_test_ledger", true, properties, new MetaStoreCallback<ManagedLedgerInfo>() {
            @Override
            public void operationComplete(ManagedLedgerInfo result, Stat version) {
                storedMLInfo[0] = result;
                latch.countDown();
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                latch.countDown();
                fail("Should have failed here");
            }
        });
        latch.await();

        assertEquals(storedMLInfo[0].getPropertiesCount(), 2);
        assertEquals(storedMLInfo[0].getPropertiesList().get(0).getKey(), "key1");
        assertEquals(storedMLInfo[0].getPropertiesList().get(0).getValue(), "value1");
        assertEquals(storedMLInfo[0].getPropertiesList().get(1).getKey(), "key2");
        assertEquals(storedMLInfo[0].getPropertiesList().get(1).getValue(), "value2");
    }

    @Test
    public void cursorReadsWithDiscardedEmptyLedgersStillListed() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        ledger.addEntry("entry-1".getBytes());
        ledger.close();

        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        c1 = ledger.openCursor("c1");
        ledger.addEntry("entry-2".getBytes());

        final LedgerInfo l1info = ledger.getLedgersInfoAsList().get(0);
        final LedgerInfo l2info = ledger.getLedgersInfoAsList().get(1);

        ledger.close();

        // Add the deleted ledger back in the meta-data to simulate an empty ledger that was deleted but not removed
        // from the list of ledgers
        final CountDownLatch counter = new CountDownLatch(1);
        final MetaStore store = factory.getMetaStore();
        store.getManagedLedgerInfo("my_test_ledger", false, new MetaStoreCallback<ManagedLedgerInfo>() {
            @Override
            public void operationComplete(ManagedLedgerInfo result, Stat version) {
                // Update the list
                ManagedLedgerInfo info = new ManagedLedgerInfo().copyFrom(result);
                info.clearLedgerInfo();
                info.addLedgerInfo().setLedgerId(l1info.getLedgerId());
                info.addLedgerInfo().copyFrom(l2info);

                store.asyncUpdateLedgerIds("my_test_ledger", info, version, new MetaStoreCallback<Void>() {
                    @Override
                    public void operationComplete(Void result, Stat version) {
                        counter.countDown();
                    }

                    @Override
                    public void operationFailed(MetaStoreException e) {
                        counter.countDown();
                    }
                });
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                counter.countDown();
            }
        });

        // Wait for the change to be effective
        counter.await();

        // Delete the ledger and mantain it in the ledgers list
        bkc.deleteLedger(l1info.getLedgerId());

        // re-open
        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        c1 = ledger.openCursor("c1");

        assertEquals(c1.getNumberOfEntries(), 1);
        assertTrue(c1.hasMoreEntries());
        assertEquals(ledger.getLedgersInfoAsList().size(), 2);

        List<Entry> entries = c1.readEntries(10);
        assertEquals(entries.size(), 1);
        entries.forEach(Entry::release);

        assertFalse(c1.hasMoreEntries());
        entries = c1.readEntries(1);
        assertEquals(entries.size(), 0);
        entries.forEach(Entry::release);
    }

    @Test
    public void addEntryWithOffset() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        ledger.addEntry("012345678".getBytes(), 2, 3);

        List<Entry> entries = c1.readEntries(1);
        assertEquals(entries.get(0).getLength(), 3);
        Entry entry = entries.get(0);
        assertEquals(new String(entry.getData()), "234");
        entry.release();
    }

    @Test
    public void totalSizeTest() throws Exception {
        ManagedLedgerConfig conf = defaultConfig();
        initManagedLedgerConfig(conf);
        conf.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", conf);
        ManagedCursor c1 = ledger.openCursor("c1");

        ledger.addEntry(new byte[10], 1, 8);

        assertEquals(ledger.getTotalSize(), 8);

        Position p2 = ledger.addEntry(new byte[12], 2, 5);

        assertEquals(ledger.getTotalSize(), 13);
        c1.markDelete(PositionFactory.create(p2.getLedgerId(), -1));

        // Wait for background trimming
        Thread.sleep(400);
        assertEquals(ledger.getTotalSize(), 5);
    }

    @Test
    public void testMinimumRolloverTime() throws Exception {
        ManagedLedgerConfig conf = defaultConfig();
        initManagedLedgerConfig(conf);
        conf.setMaxEntriesPerLedger(1);
        conf.setMinimumRolloverTime(1, TimeUnit.SECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", conf);
        ledger.openCursor("c1");

        ledger.addEntry("data".getBytes());
        ledger.addEntry("data".getBytes());

        assertEquals(ledger.getLedgersInfoAsList().size(), 1);

        Thread.sleep(1000);

        ledger.addEntry("data".getBytes());
        ledger.addEntry("data".getBytes());

        assertEquals(ledger.getLedgersInfoAsList().size(), 2);
    }

    @Test
    public void testRolloverTimeExactBoundary() throws Exception {
        MockClock clock = new MockClock();
        ManagedLedgerConfig conf = defaultConfig();
        initManagedLedgerConfig(conf);
        conf.setClock(clock);
        conf.setMaxEntriesPerLedger(5);
        conf.setMinimumRolloverTime(60, TimeUnit.SECONDS);
        conf.setMaximumRolloverTime(60, TimeUnit.SECONDS);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_equal_rollover_boundary", conf);
        ledger.openCursor("c1");
        ledger.addEntry("data".getBytes());

        clock.advance(59_999, TimeUnit.MILLISECONDS);
        assertFalse(ledger.currentLedgerIsFull());

        clock.advance(1, TimeUnit.MILLISECONDS);
        assertTrue(ledger.currentLedgerIsFull());

        ledger.rollCurrentLedgerIfFull();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.getLedgersInfoAsList().size(), 2);
        });
        ledger.close();

        // Also verify space-quota rollover at the exact minimum rollover time boundary
        MockClock spaceQuotaClock = new MockClock();
        ManagedLedgerConfig spaceQuotaConf = defaultConfig();
        initManagedLedgerConfig(spaceQuotaConf);
        spaceQuotaConf.setClock(spaceQuotaClock);
        spaceQuotaConf.setMaxEntriesPerLedger(1);
        spaceQuotaConf.setMinimumRolloverTime(60, TimeUnit.SECONDS);
        spaceQuotaConf.setMaximumRolloverTime(240, TimeUnit.SECONDS);

        ManagedLedgerImpl spaceQuotaLedger =
                (ManagedLedgerImpl) factory.open("my_test_min_rollover_boundary", spaceQuotaConf);
        spaceQuotaLedger.openCursor("c1");
        spaceQuotaLedger.addEntry("data".getBytes());

        spaceQuotaClock.advance(59_999, TimeUnit.MILLISECONDS);
        assertFalse(spaceQuotaLedger.currentLedgerIsFull());

        spaceQuotaClock.advance(1, TimeUnit.MILLISECONDS);
        assertTrue(spaceQuotaLedger.currentLedgerIsFull());

        spaceQuotaLedger.rollCurrentLedgerIfFull();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(spaceQuotaLedger.getLedgersInfoAsList().size(), 2);
        });
        spaceQuotaLedger.close();
    }

    @Test
    public void testEqualRolloverTimeScheduledRollover() throws Exception {
        MockClock clock = new MockClock();
        ManagedLedgerConfig conf = defaultConfig();
        initManagedLedgerConfig(conf);
        conf.setClock(clock);
        conf.setMaxEntriesPerLedger(5);
        conf.setMinimumRolloverTime(1, TimeUnit.SECONDS);
        conf.setMaximumRolloverTime(1, TimeUnit.SECONDS);

        // Hold the one-shot rollover check until the mock clock reaches the exact boundary.
        ArgumentCaptor<Runnable> rollover = ArgumentCaptor.forClass(Runnable.class);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl testFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                                                            ManagedLedgerConfig config,
                                                            Supplier<CompletableFuture<Boolean>> mlOwnershipChecker) {
                OrderedScheduler scheduler = mock(OrderedScheduler.class, delegatesTo(scheduledExecutor));
                // The rollover delay includes non-negative jitter.
                doReturn(mock(ScheduledFuture.class)).when(scheduler).schedule(
                        rollover.capture(), geq(config.getMaximumRolloverTimeMs()), eq(TimeUnit.MILLISECONDS));
                return new ManagedLedgerImpl(this, bk, store, config, scheduler, name, mlOwnershipChecker);
            }
        };
        @Cleanup ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) testFactory.open("my_test_equal_rollover_scheduled", conf);
        ledger.openCursor("c1");
        ledger.addEntry("data".getBytes());

        assertThat(rollover.getAllValues()).hasSize(1);
        clock.advance(1, TimeUnit.SECONDS);
        rollover.getValue().run();

        Awaitility.await().untilAsserted(() -> assertThat(ledger.getLedgersInfoAsList()).hasSize(2));
    }

    @Test
    public void testMaximumRolloverTime() throws Exception {
        ManagedLedgerConfig conf = defaultConfig();
        initManagedLedgerConfig(conf);
        conf.setMaxEntriesPerLedger(5);
        conf.setMinimumRolloverTime(1, TimeUnit.SECONDS);
        conf.setMaximumRolloverTime(1, TimeUnit.SECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_maxtime_ledger", conf);
        ledger.openCursor("c1");

        ledger.addEntry("data".getBytes());
        ledger.addEntry("data".getBytes());

        assertEquals(ledger.getLedgersInfoAsList().size(), 1);

        ledger.addEntry("data".getBytes());
        ledger.addEntry("data".getBytes());

        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.getLedgersInfoAsList().size(), 2);
        });
    }

    @Test
    public void testNoRolloverIfNoMetadataSession() throws Exception {
        ManagedLedgerConfig conf = defaultConfig();
        initManagedLedgerConfig(conf);
        conf.setMaxEntriesPerLedger(1);
        conf.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testNoRolloverIfNoMetadataSession", conf);
        ledger.openCursor("c1");

        metadataStore.triggerSessionEvent(SessionEvent.SessionLost);

        for (int i = 1; i < 10; i++) {
            ledger.addEntry("data".getBytes());
        }

        // This should not have changed
        assertEquals(ledger.getLedgersInfoAsList().size(), 1);

        metadataStore.triggerSessionEvent(SessionEvent.SessionReestablished);
        ledger.addEntry("data".getBytes());
        ledger.addEntry("data".getBytes());
        ledger.addEntry("data".getBytes());

        // After the re-establishment, we'll be creating new ledgers
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(ledger.getLedgersInfoAsList().size(), 4);
        });
    }

    @Test
    public void testNoRolloverIfNoMetadataSessionWithExistingData() throws Exception {
        ManagedLedgerConfig conf = defaultConfig();
        initManagedLedgerConfig(conf);
        conf.setMaxEntriesPerLedger(2);
        conf.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testNoRolloverIfNoMetadataSession", conf);
        ledger.openCursor("c1");

        ledger.addEntry("data".getBytes());

        assertEquals(ledger.getLedgersInfoAsList().size(), 1);

        metadataStore.triggerSessionEvent(SessionEvent.SessionLost);

        for (int i = 1; i < 10; i++) {
            ledger.addEntry("data".getBytes());
        }

        // This should not have changed
        assertEquals(ledger.getLedgersInfoAsList().size(), 1);

        metadataStore.triggerSessionEvent(SessionEvent.SessionReestablished);
        ledger.addEntry("data".getBytes());
        ledger.addEntry("data".getBytes());

        // After the re-establishment, we'll be creating new ledgers
        assertEquals(ledger.getLedgersInfoAsList().size(), 2);
    }

    @Test
    public void testRetention() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setRetentionSizeInMB(10);
        config.setMaxEntriesPerLedger(1);
        config.setRetentionTime(1, TimeUnit.HOURS);

        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("retention_test_ledger", config);
        ManagedCursor c1 = ml.openCursor("c1");
        ml.addEntry("iamaverylongmessagethatshouldberetained".getBytes());
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        ml.close();

        // reopen ml
        ml = (ManagedLedgerImpl) factory.open("retention_test_ledger", config);
        c1 = ml.openCursor("c1");
        ml.addEntry("shortmessage".getBytes());
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        ml.close();
        assertTrue(ml.getLedgersInfoAsList().size() > 1);
        assertTrue(ml.getTotalSize() > "shortmessage".getBytes().length);
    }

    @Test
    public void testNoRetention() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setRetentionSizeInMB(0);
        config.setMaxEntriesPerLedger(1);
        // Default is no-retention

        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("noretention_test_ledger", config);
        ManagedCursor c1 = ml.openCursor("c1noretention");
        ml.addEntry("iamaverylongmessagethatshouldnotberetained".getBytes());
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        ml.close();

        // reopen ml
        ManagedLedgerImpl ml2 = (ManagedLedgerImpl) factory.open("noretention_test_ledger", config);
        ManagedCursor c1b = ml2.openCursor("c1noretention");
        ml2.addEntry("shortmessage".getBytes());
        c1b.skipEntries(1, IndividualDeletedEntries.Exclude);
        // Trigger trimming and use Awaitility to wait for the async trimming to fully complete,
        // since trimming may be deferred if a ledger roll is still in progress (CreatingLedger state).
        Awaitility.await().untilAsserted(() -> {
            CompletableFuture<Void> trimFuture = new CompletableFuture<>();
            ml2.trimConsumedLedgersInBackground(trimFuture);
            trimFuture.join();
            assertTrue(ml2.getLedgersInfoAsList().size() <= 1);
            assertTrue(ml2.getTotalSize() <= "shortmessage".getBytes().length);
        });
        ml2.close();
    }

    @Test
    public void testDeletionAfterRetention() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setRetentionSizeInMB(0);
        config.setMaxEntriesPerLedger(1);
        config.setRetentionTime(1, TimeUnit.SECONDS);

        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("deletion_after_retention_test_ledger", config);
        ManagedCursor c1 = ml.openCursor("c1noretention");
        ml.addEntry("iamaverylongmessagethatshouldnotberetained".getBytes());
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        ml.close();

        // reopen ml
        ml = (ManagedLedgerImpl) factory.open("deletion_after_retention_test_ledger", config);
        c1 = ml.openCursor("c1noretention");
        ml.addEntry("shortmessage".getBytes());
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        // let retention expire
        Thread.sleep(1000);
        ml.internalTrimConsumedLedgers(CompletableFuture.completedFuture(null));

        assertTrue(ml.getLedgersInfoAsList().size() <= 1);
        assertTrue(ml.getTotalSize() <= "shortmessage".getBytes().length);
        ml.close();
    }

    @Test
    public void testDeletionAfterLedgerClosedAndRetention() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setRetentionSizeInMB(0);
        config.setMaxEntriesPerLedger(1);
        config.setRetentionTime(1, TimeUnit.SECONDS);
        config.setMaximumRolloverTime(1, TimeUnit.SECONDS);

        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("deletion_after_retention_test_ledger", config);
        ManagedCursor c1 = ml.openCursor("testCursor1");
        ManagedCursor c2 = ml.openCursor("testCursor2");
        ml.addEntry("iamaverylongmessagethatshouldnotberetained".getBytes());
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        c2.skipEntries(1, IndividualDeletedEntries.Exclude);
        // let current ledger close
        Field stateUpdater = ManagedLedgerImpl.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(ml, ManagedLedgerImpl.State.LedgerOpened);
        ml.rollCurrentLedgerIfFull();
        // let retention expire
        Thread.sleep(1500);
        // delete the expired ledger
        ml.internalTrimConsumedLedgers(CompletableFuture.completedFuture(null));

        // the closed and expired ledger should be deleted
        assertTrue(ml.getLedgersInfoAsList().size() <= 1);
        assertEquals(ml.getTotalSize(), 0);
        ml.close();
    }

    /**
     * Set retention time = 0 and create a empty ledger,
     * first position can't higher than last after trim ledgers.
     */
    @Test
    public void testRetention0WithEmptyLedger() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setRetentionTime(0, TimeUnit.MINUTES);
        config.setMaxEntriesPerLedger(1);

        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("deletion_after_retention_test_ledger", config);
        ManagedCursor c1 = ml.openCursor("c1noretention");
        ml.addEntry("message1".getBytes());
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        ml.close();

        // reopen ml
        ml = (ManagedLedgerImpl) factory.open("deletion_after_retention_test_ledger", config);
        c1 = ml.openCursor("c1noretention");
        ml.deleteCursor(c1.getName());
        ml.internalTrimConsumedLedgers(CompletableFuture.completedFuture(null));

        assertTrue(ml.getFirstPosition().getLedgerId() <= ml.lastConfirmedEntry.getLedgerId());
        ml.close();
    }

    /**
     * Set retention time = 0 and create a empty ledger,
     * first position can't higher than last after trim ledgers.
     * Even if we do not have subscriptions the ledger
     * that contains the lastConfirmedEntry will be deleted anyway.
     */
    @Test
    public void testRetention0WithEmptyLedgerWithoutCursors() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setRetentionTime(0, TimeUnit.MINUTES);
        config.setMaxEntriesPerLedger(1);

        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("deletion_after_retention_test_ledger", config);
        ml.addEntry("message1".getBytes());
        ml.close();

        // reopen ml
        ml = (ManagedLedgerImpl) factory.open("deletion_after_retention_test_ledger", config);
        ml.internalTrimConsumedLedgers(CompletableFuture.completedFuture(null));

        assertTrue(ml.getFirstPosition().getLedgerId() <= ml.lastConfirmedEntry.getLedgerId());
        assertFalse(ml.getLedgersInfo().containsKey(ml.lastConfirmedEntry.getLedgerId()),
                "the ledger at lastConfirmedEntry has not been trimmed!");
        ml.close();
    }

    @Test
    public void testInfiniteRetention() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setRetentionSizeInMB(-1);
        config.setRetentionTime(-1, TimeUnit.HOURS);
        config.setMaxEntriesPerLedger(1);

        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("retention_test_ledger", config);
        ManagedCursor c1 = ml.openCursor("c1");
        ml.addEntry("iamaverylongmessagethatshouldberetained".getBytes());
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        ml.close();

        // reopen ml
        ml = (ManagedLedgerImpl) factory.open("retention_test_ledger", config);
        c1 = ml.openCursor("c1");
        ml.addEntry("shortmessage".getBytes());
        c1.skipEntries(1, IndividualDeletedEntries.Exclude);
        ml.close();
        assertTrue(ml.getLedgersInfoAsList().size() > 1);
        assertTrue(ml.getTotalSize() > "shortmessage".getBytes().length);
    }

    @Test
    public void testRetentionSize() throws Exception {
        final int retentionSizeInMB = 5;
        final int totalMessage = 10;

        // message size is 1MB
        final int messageSize = 1048576;
        char[] data = new char[messageSize];
        Arrays.fill(data, 'a');
        byte [] message = new String(data).getBytes(Encoding);

        @Cleanup("shutdown")
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setRetentionSizeInMB(retentionSizeInMB);
        config.setMaxEntriesPerLedger(1);
        config.setRetentionTime(1, TimeUnit.HOURS);


        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("retention_size_ledger", config);
        ManagedCursor c1 = ml.openCursor("c1");
        Position position = null;
        for (int i = 0; i < totalMessage; i++) {
            position = ml.addEntry(message);
        }
        // all ledgers are not deleted yet since no entry has been acked for c1
        // Use >= because the current (empty) ledger may or may not have been created yet
        assertTrue(ml.getLedgersInfoAsList().size() >= totalMessage);

        List<Entry> entryList = c1.readEntries(totalMessage);
        if (null != position) {
            c1.markDelete(position);
        }
        entryList.forEach(entry -> {
            log.info().attr("ledgerId", entry.getLedgerId())
                    .attr("entryId", entry.getEntryId())
                    .log("Read entry position");
            entry.release();
        });

        Awaitility.await().untilAsserted(() -> {
            assertTrue(ml.getTotalSize() <= retentionSizeInMB * 1024 * 1024);
            assertEquals(ml.getLedgersInfoAsList().size(), 6);
        });
    }

    @Test
    public void testTimestampOnWorkingLedger() throws Exception {
        ManagedLedgerConfig conf = defaultConfig();
        initManagedLedgerConfig(conf);
        conf.setMaxEntriesPerLedger(1);
        conf.setRetentionSizeInMB(10);
        conf.setRetentionTime(1, TimeUnit.HOURS);

        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("my_test_ledger", conf);
        ml.openCursor("c1");
        ml.addEntry("msg1".getBytes());
        Iterator<LedgerInfo> iter = ml.getLedgersInfoAsList().iterator();
        long ts = -1;
        while (iter.hasNext()) {
            LedgerInfo i = iter.next();
            if (iter.hasNext()) {
                assertTrue(ts <= i.getTimestamp(), i.toString());
                ts = i.getTimestamp();
            } else {
                // the last timestamp can be
                // 0 if it is still opened
                // >0 if it is closed after the addEntry see OpAddEntry#addComplete()
                assertTrue(i.getTimestamp() == 0 || ts <= i.getTimestamp(), i.toString());
            }
        }

        ml.addEntry("msg02".getBytes());

        // reopen a new ml2
        ml.close();
        ManagedLedgerImpl ml2 = (ManagedLedgerImpl) factory.open("my_test_ledger", conf);

        List<LedgerInfo> ledgers = ml2.getLedgersInfoAsList();
        // after reopen ledgers will be 2 + 1(new open, not contain any entries)
        assertEquals(ledgers.size(), 3);

        // the last closed ledger should be the penultimate one.
        LedgerInfo lastClosedLeger = ledgers.get(ledgers.size() - 2);
        assertTrue(lastClosedLeger.getTimestamp() > 0, "well closed LedgerInfo should set a timestamp > 0");
        ml2.close();
    }

    @Test
    public void testBackwardCompatiblityForMeta() throws Exception {
        final ManagedLedgerInfo[] storedMLInfo = new ManagedLedgerInfo[3];
        final Stat[] versions = new Stat[1];

        ManagedLedgerConfig conf = defaultConfig();
        initManagedLedgerConfig(conf);
        conf.setMaxEntriesPerLedger(1);
        conf.setRetentionSizeInMB(10);
        conf.setRetentionTime(1, TimeUnit.HOURS);

        ManagedLedger ml = factory.open("backward_test_ledger", conf);
        ml.openCursor("c1");
        ml.addEntry("msg1".getBytes());
        ml.addEntry("msg2".getBytes());
        ml.close();

        MetaStore store = new MetaStoreImpl(metadataStore, executor);
        CountDownLatch l1 = new CountDownLatch(1);

        // obtain the ledger info
        store.getManagedLedgerInfo("backward_test_ledger", false, new MetaStoreCallback<ManagedLedgerInfo>() {
            @Override
            public void operationComplete(ManagedLedgerInfo result, Stat version) {
                storedMLInfo[0] = result;
                versions[0] = version;
                l1.countDown();
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                fail("on get ManagedLedgerInfo backward_test_ledger");
            }
        });

        l1.await();
        ManagedLedgerInfo builder1 = new ManagedLedgerInfo();

        // simulate test for old ledger with no timestampl
        for (int i = 0; i < storedMLInfo[0].getLedgerInfosCount(); i++) {
            LedgerInfo info = storedMLInfo[0].getLedgerInfoAt(i);
            LedgerInfo noTimestamp = new LedgerInfo().copyFrom(info);
            noTimestamp.clearTimestamp();
            assertFalse(noTimestamp.hasTimestamp(), "expected old version info with no timestamp");
            builder1.addLedgerInfo().copyFrom(noTimestamp);
        }
        storedMLInfo[1] = builder1;

        // test timestamp on new ledger

        CountDownLatch l2 = new CountDownLatch(1);
        store.asyncUpdateLedgerIds("backward_test_ledger", storedMLInfo[1], versions[0], new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void result, Stat version) {
                l2.countDown();
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                fail("on asyncUpdateLedgerIds");
            }
        });

        // verify that after update ledgers have timestamp

        ManagedLedgerImpl newVersionLedger = (ManagedLedgerImpl) factory.open("backward_test_ledger", conf);
        List<LedgerInfo> mlInfo = newVersionLedger.getLedgersInfoAsList();

        assertTrue(mlInfo.stream().allMatch(ledgerInfo -> ledgerInfo.hasTimestamp()));
    }



    @Test
    public void testGetPositionAfterN() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        initManagedLedgerConfig(managedLedgerConfig);
        managedLedgerConfig.setMaxEntriesPerLedger(5);
        ManagedLedgerImpl managedLedger =
                (ManagedLedgerImpl) factory.open("testGetPositionAfterN", managedLedgerConfig);

        // open cursor to prevent ledger to be deleted when ledger rollover
        ManagedCursorImpl managedCursor = (ManagedCursorImpl) managedLedger.openCursor("cursor");
        Position positionMarkDelete = null;
        for (int i = 0; i < 10; i++) {
            if (i == 3) {
                positionMarkDelete = managedLedger.addEntry(("entry-" + i).getBytes(Encoding));
                continue;
            }
            managedLedger.addEntry(("entry-" + i).getBytes(Encoding));
        }

        managedCursor.markDelete(positionMarkDelete);

        //trigger ledger rollover and wait for the new ledger created
        Field stateUpdater = ManagedLedgerImpl.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(managedLedger, ManagedLedgerImpl.State.LedgerOpened);
        managedLedger.rollCurrentLedgerIfFull();
        Awaitility.await().untilAsserted(() -> assertEquals(managedLedger.getLedgersInfo().size(), 3));
        assertEquals(5, managedLedger.getLedgersInfoAsList().get(0).getEntries());
        assertEquals(5, managedLedger.getLedgersInfoAsList().get(1).getEntries());
        assertEquals(0, managedLedger.getLedgersInfoAsList().get(2).getEntries());
        log.info().attr("ledgers", managedLedger.getLedgersInfo()).log("### ledgers");

        long firstLedger = managedLedger.getLedgersInfo().firstKey();
        long secondLedger = managedLedger.getLedgersInfoAsList().get(1).getLedgerId();

        Position startPosition = PositionFactory.create(firstLedger, 0);

        Position targetPosition = managedLedger.getPositionAfterN(startPosition, 1, PositionBound.startExcluded);
        assertEquals(targetPosition.getLedgerId(), firstLedger);
        assertEquals(targetPosition.getEntryId(), 1);

        targetPosition = managedLedger.getPositionAfterN(startPosition, 4, PositionBound.startExcluded);
        assertEquals(targetPosition.getLedgerId(), firstLedger);
        assertEquals(targetPosition.getEntryId(), 4);

        // test for expiry situation
        Position searchPosition = managedLedger.getNextValidPosition(managedCursor.getMarkDeletedPosition());
        long length = managedCursor.getNumberOfEntriesInStorage();
        // return the last confirm entry position if searchPosition is exceed the last confirm entry
        targetPosition = managedLedger.getPositionAfterN(searchPosition, length, PositionBound.startExcluded);
        log.info().attr("targetPosition", targetPosition).log("Target position");
        assertEquals(targetPosition.getLedgerId(), secondLedger);
        assertEquals(targetPosition.getEntryId(), 4);

        // test for n > NumberOfEntriesInStorage
        searchPosition = PositionFactory.create(secondLedger, 0);
        targetPosition = managedLedger.getPositionAfterN(searchPosition, 100, PositionBound.startIncluded);
        assertEquals(targetPosition.getLedgerId(), secondLedger);
        assertEquals(targetPosition.getEntryId(), 4);

        // test for startPosition > current ledger
        searchPosition = PositionFactory.create(999, 0);
        targetPosition = managedLedger.getPositionAfterN(searchPosition, 0, PositionBound.startIncluded);
        assertEquals(targetPosition.getLedgerId(), secondLedger);
        assertEquals(targetPosition.getEntryId(), 4);

        searchPosition = PositionFactory.create(999, 0);
        targetPosition = managedLedger.getPositionAfterN(searchPosition, 10, PositionBound.startExcluded);
        assertEquals(targetPosition.getLedgerId(), secondLedger);
        assertEquals(targetPosition.getEntryId(), 4);
    }

    @Test
    public void testGetNumberOfEntriesInStorage() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        initManagedLedgerConfig(managedLedgerConfig);
        managedLedgerConfig.setMaxEntriesPerLedger(5);
        ManagedLedgerImpl managedLedger =
                (ManagedLedgerImpl) factory.open("testGetNumberOfEntriesInStorage", managedLedgerConfig);
        // open cursor to prevent ledger to be deleted when ledger rollover
        ManagedCursorImpl managedCursor = (ManagedCursorImpl) managedLedger.openCursor("cursor");
        int numberOfEntries = 10;
        for (int i = 0; i < numberOfEntries; i++) {
            managedLedger.addEntry(("entry-" + i).getBytes(Encoding));
        }

        // trigger ledger rollover and wait for the new ledger created
        Awaitility.await().untilAsserted(() -> {
           assertEquals("LedgerOpened", WhiteboxImpl.getInternalState(managedLedger, "state").toString());
        });
        managedLedger.rollCurrentLedgerIfFull();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(managedLedger.getLedgersInfo().size(), 3);
            assertEquals(managedLedger.getState(), ManagedLedgerImpl.State.LedgerOpened);
        });
        assertEquals(5, managedLedger.getLedgersInfoAsList().get(0).getEntries());
        assertEquals(5, managedLedger.getLedgersInfoAsList().get(1).getEntries());
        log.info().attr("ledgers", managedLedger.getLedgersInfo()).log("### ledgers");
        long length = managedCursor.getNumberOfEntriesInStorage();
        assertEquals(length, numberOfEntries);
    }

    @Test
    public void testGetNumberOfEntries() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        initManagedLedgerConfig(managedLedgerConfig);
        managedLedgerConfig.setMaxEntriesPerLedger(5);
        ManagedLedgerImpl managedLedger =
                (ManagedLedgerImpl) factory.open("testGetNumberOfEntries", managedLedgerConfig);
        // open cursor to prevent ledger to be deleted when ledger rollover
        ManagedCursorImpl managedCursor = (ManagedCursorImpl) managedLedger.openCursor("cursor");
        int numberOfEntries = 10;
        List<Position> positions = new ArrayList<>(numberOfEntries);
        for (int i = 0; i < numberOfEntries; i++) {
            positions.add(managedLedger.addEntry(("entry-" + i).getBytes(Encoding)));
        }
        Position mdPos = positions.get(numberOfEntries - 1);
        Position rdPos = PositionFactory.create(mdPos.getLedgerId(), mdPos.getEntryId() + 1);
        managedCursor.delete(positions);
        // trigger ledger rollover and wait for the new ledger created
        Awaitility.await().untilAsserted(() -> {
            assertEquals("LedgerOpened", WhiteboxImpl.getInternalState(managedLedger, "state").toString());
        });
        managedLedger.rollCurrentLedgerIfFull();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(managedLedger.getLedgersInfo().size(), 1);
            assertEquals(managedLedger.getState(), ManagedLedgerImpl.State.LedgerOpened);
        });

        long length = managedLedger.getNumberOfEntries(Range.closed(mdPos, rdPos));
        assertEquals(length, 0);
    }

    @Test
    public void testEstimatedBacklogSize() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testEstimatedBacklogSize",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        ledger.addEntry(new byte[1024]);
        Position position2 = ledger.addEntry(new byte[1024]);
        ledger.addEntry(new byte[1024]);
        ledger.addEntry(new byte[1024]);
        Position lastPosition = ledger.addEntry(new byte[1024]);

        long backlog = ledger.getEstimatedBacklogSize();
        assertEquals(backlog, 1024 * 5);

        List<Entry> entries = c1.readEntries(2);
        entries.forEach(Entry::release);
        c1.markDelete(position2);

        backlog = ledger.getEstimatedBacklogSize();
        assertEquals(backlog, 1024 * 3);

        entries = c1.readEntries(3);
        entries.forEach(Entry::release);
        c1.markDelete(lastPosition);

        backlog = ledger.getEstimatedBacklogSize();
        assertEquals(backlog, 0);
    }

    @Test
    public void testGetNextValidPosition() throws Exception {
        ManagedLedgerConfig conf = defaultConfig();
        initManagedLedgerConfig(conf);
        conf.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testGetNextValidPosition", conf);
        ManagedCursor c1 = ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry1".getBytes());
        Position p2 = ledger.addEntry("entry2".getBytes());
        Position p3 = ledger.addEntry("entry3".getBytes());

        assertEquals(ledger.getNextValidPosition(c1.getMarkDeletedPosition()), p1);
        assertEquals(ledger.getNextValidPosition(p1), p2);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.getNextValidPosition(p3), PositionFactory.create(p3.getLedgerId() + 1, 0));
        });
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.getNextValidPosition(PositionFactory.create(p3.getLedgerId(), p3.getEntryId() + 1)),
                    PositionFactory.create(p3.getLedgerId() + 1, 0));
        });
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.getNextValidPosition(PositionFactory.create(p3.getLedgerId() + 1, p3.getEntryId() + 1)),
                    PositionFactory.create(p3.getLedgerId() + 1, 0));
        });
    }

    /**
     * Validations:
     *
     * 1. openCursor : activates cursor 2. EntryCache keeps entries: till entry will be read by all active cursors a.
     * active cursor1 reads entry b. EntryCache keeps entry till cursor2 reads c. active cursor2 reads entry d.
     * EntryCache deletes all read entries by cursor1 and cursor2 3. EntryCache discard entries: deactivate slower
     * cursor a. active cursor1 read all entries b. EntryCache keeps entry till cursor2 reads c. deactivate cursor2 d.
     * EntryCache deletes all read entries by cursor1
     *
     * @throws Exception
     */
    @Test
    public void testActiveDeactiveCursorWithDiscardEntriesFromCache() throws Exception {
        ManagedLedgerFactoryConfig conf = new ManagedLedgerFactoryConfig();
        conf.setCacheEvictionIntervalMs(10000);
        conf.setCacheEvictionTimeThresholdMillis(10000);
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        initManagedLedgerConfig(managedLedgerConfig);

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(metadataStore, bkc, conf, managedLedgerConfig);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("cache_eviction_ledger");

        // Open Cursor also adds cursor into activeCursor-container
        ManagedCursor cursor1 = ledger.openCursor("c1");
        ManagedCursor cursor2 = ledger.openCursor("c2");
        Set<ManagedCursor> activeCursors = new HashSet<>();
        activeCursors.add(cursor1);
        activeCursors.add(cursor2);
        EntryCache entryCache = ledger.entryCache;

        Iterator<ManagedCursor> activeCursor = ledger.getActiveCursors().iterator();

        // (1) validate cursors are part of activeCursorContainer
        activeCursors.remove(activeCursor.next());
        activeCursors.remove(activeCursor.next());
        assertTrue(activeCursors.isEmpty());
        assertFalse(activeCursor.hasNext());

        final int totalInsertedEntries = 50;
        for (int i = 0; i < totalInsertedEntries; i++) {
            String content = "entry"; // 5 bytes
            ledger.addEntry(content.getBytes());
        }

        // (2) Validate: as ledger has active cursors: all entries have been cached
        assertEquals((5 * totalInsertedEntries), entryCache.getSize());

        // read 20 entries
        final int readEntries = 20;
        List<Entry> entries1 = cursor1.readEntries(readEntries);
        // Acknowledge only on last entry
        cursor1.markDelete(entries1.get(entries1.size() - 1).getPosition());
        for (Entry entry : entries1) {
            log.info().attr("position", entry.getPosition()).attr("content", new String(entry.getData()))
                    .log("Read entry");
            entry.release();
        }

        ledger.waitForPendingCacheEvictions();

        List<Entry> entries2 = cursor2.readEntries(readEntries);
        // Acknowledge only on last entry
        cursor2.markDelete((entries2.get(entries2.size() - 1)).getPosition());
        for (Entry entry : entries2) {
            log.info().attr("position", entry.getPosition()).attr("content", new String(entry.getData()))
                    .log("Read entry");
            entry.release();
        }

        ledger.waitForPendingCacheEvictions();

        // (3) Validate: cache should remove all entries read by both active cursors
        log.info().attr("expected", 5 * (totalInsertedEntries - readEntries)).attr("found", entryCache.getSize())
                .log("Cache size check");
        assertEquals(entryCache.getSize(), 5 * (totalInsertedEntries - readEntries));

        final int remainingEntries = totalInsertedEntries - readEntries;
        entries1 = cursor1.readEntries(remainingEntries);
        // Acknowledge only on last entry
        cursor1.markDelete(entries1.get(entries1.size() - 1).getPosition());

        for (Entry entry : entries1) {
            log.info().attr("position", entry.getPosition()).attr("content", new String(entry.getData()))
                    .log("Read entry");
            entry.release();
        }

        ledger.waitForPendingCacheEvictions();

        // (4) Validate: cursor2 is active cursor and has not read these entries yet: so, cache should not remove these
        // entries
        assertEquals(entryCache.getSize(), 5 * (totalInsertedEntries - readEntries));

        ledger.deactivateCursor(cursor1);
        ledger.deactivateCursor(cursor2);

        ledger.waitForPendingCacheEvictions();

        // (5) Validate: cursor2 is not active cursor now: cache should have removed all entries read by active cursor1
        assertEquals(entryCache.getSize(), 0);

        log.info("Finished reading entries");

        ledger.close();
    }

    @Test
    public void testActiveDeactiveCursor() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("cache_eviction_ledger",
                initManagedLedgerConfig(defaultConfig()));
        EntryCache entryCache = ledger.entryCache;

        final int totalInsertedEntries = 20;
        for (int i = 0; i < totalInsertedEntries; i++) {
            String content = "entry"; // 5 bytes
            ledger.addEntry(content.getBytes());
        }

        // (1) Validate: cache not stores entries as no active cursor
        assertEquals(entryCache.getSize(), 0);

        // Open Cursor also adds cursor into activeCursor-container
        ManagedCursor cursor1 = ledger.openCursor("c1");
        ManagedCursor cursor2 = ledger.openCursor("c2");
        ledger.deactivateCursor(cursor2);

        for (int i = 0; i < totalInsertedEntries; i++) {
            String content = "entry"; // 5 bytes
            ledger.addEntry(content.getBytes());
        }

        // (2) Validate: cache stores entries as active cursor has not read message
        assertEquals(entryCache.getSize(), 5 * totalInsertedEntries);

        // read 20 entries
        List<Entry> entries1 = cursor1.readEntries(totalInsertedEntries);
        for (Entry entry : entries1) {
            log.info().attr("position", entry.getPosition()).attr("content", new String(entry.getData()))
                    .log("Read entry");
            entry.release();
        }

        // (3) Validate: cache discards all entries after all cursors are deactivated
        ledger.deactivateCursor(cursor1);
        ledger.waitForPendingCacheEvictions();
        assertEquals(entryCache.getSize(), 0);

        ledger.close();
    }

    @Test
    public void testCursorRecoveryForEmptyLedgers() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testCursorRecoveryForEmptyLedgers",
                initManagedLedgerConfig(defaultConfig()));
        ManagedCursor c1 = ledger.openCursor("c1");

        assertEquals(ledger.getLedgersInfoAsList().size(), 1);
        assertEquals(c1.getMarkDeletedPosition(), ledger.lastConfirmedEntry);

        c1.close();
        ledger.close();

        ledger = (ManagedLedgerImpl) factory.open("testCursorRecoveryForEmptyLedgers",
                initManagedLedgerConfig(defaultConfig()));
        c1 = ledger.openCursor("c1");

        assertEquals(ledger.getLedgersInfoAsList().size(), 1);
        assertEquals(c1.getMarkDeletedPosition(), ledger.lastConfirmedEntry);
    }

    @Test
    public void testLazyRecoverCursor() throws Exception {
        ManagedLedger ledger = factory.open("testLedger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("testCursor");

        ledger.addEntry("entry-1".getBytes());
        Position p1 = ledger.addEntry("entry-2".getBytes());
        cursor.markDelete(p1);

        // Re-open from a different factory trigger recovery.
        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        // Simulating time consuming cursor recovery.
        CompletableFuture<Void> future = bkc.promiseAfter(2);
        @Cleanup("shutdownNow")
        ScheduledExecutorService scheduledExecutorService =
                Executors.newSingleThreadScheduledExecutor(new DefaultThreadFactory("lazyCursorRecovery"));
        scheduledExecutorService.schedule(() -> {
            future.complete(null);
        }, 10, TimeUnit.SECONDS);

        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        initManagedLedgerConfig(managedLedgerConfig);
        managedLedgerConfig.setLazyCursorRecovery(true);
        Long startLedgerRecovery = System.currentTimeMillis();

        // Check ledger recovered before time consuming cursor recovery complete.
        ledger = factory2.open("testLedger", managedLedgerConfig);
        assertTrue(System.currentTimeMillis() - startLedgerRecovery < 5000);

        // The ledger opened while the cursor recovery is held: let it complete now. The completion after 10 s only
        // ends the wait of a ledger open that waits for the cursor recovery
        future.complete(null);

        // Check cursor recovered successfully.
        cursor = ledger.openCursor("testCursor");
        assertEquals(cursor.getMarkDeletedPosition(), p1);
    }

    /**
     * Returns a factory whose managed ledgers recover each cursor once the future of its name in
     * {@code recoveryGates} completes, and fail its recovery if that future fails.
     */
    private ManagedLedgerFactoryImpl createFactoryWithGatedCursorRecovery(
            Map<String, CompletableFuture<Void>> recoveryGates) throws Exception {
        return new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                                                            ManagedLedgerConfig config,
                                                            Supplier<CompletableFuture<Boolean>> mlOwnershipChecker) {
                return new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name, mlOwnershipChecker) {
                    @Override
                    protected ManagedCursorImpl createCursor(BookKeeper bookKeeper, String cursorName) {
                        return new ManagedCursorImpl(bookKeeper, this, cursorName) {
                            @Override
                            void recover(VoidCallback callback) {
                                recoveryGates.get(cursorName).whenComplete((__, ex) -> {
                                    if (ex != null) {
                                        callback.operationFailed(new ManagedLedgerException(ex));
                                    } else {
                                        super.recover(callback);
                                    }
                                });
                            }
                        };
                    }
                };
            }
        };
    }

    @Test
    public void testLazyCursorRecoveryDefersTrimming() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2);
        ManagedLedger ledger = factory.open("testLazyCursorRecoveryDefersTrimming", config);
        ManagedCursor slowCursor = ledger.openCursor("slow-cursor");
        ManagedCursor fastCursor = ledger.openCursor("fast-cursor");
        Position lastPosition = null;
        for (int i = 0; i < 6; i++) {
            lastPosition = ledger.addEntry(("entry-" + i).getBytes());
        }
        Position slowPosition = slowCursor.getMarkDeletedPosition();
        fastCursor.markDelete(lastPosition);
        ledger.close();

        Map<String, CompletableFuture<Void>> recoveryGates = new ConcurrentHashMap<>();
        recoveryGates.put("slow-cursor", new CompletableFuture<>());
        recoveryGates.put("fast-cursor", new CompletableFuture<>());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory2 = createFactoryWithGatedCursorRecovery(recoveryGates);
        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory2.open("testLazyCursorRecoveryDefersTrimming",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2).setLazyCursorRecovery(true));
        List<Long> ledgerIds = new ArrayList<>(reopened.getLedgersInfo().keySet());

        // No cursor recovered yet: trimming must not see the managed ledger as having no durable cursors
        CompletableFuture<Void> trimmed = new CompletableFuture<>();
        reopened.trimConsumedLedgersInBackground(trimmed);
        Awaitility.await().during(500, TimeUnit.MILLISECONDS).atMost(5, TimeUnit.SECONDS)
                .until(() -> !trimmed.isDone());
        assertEquals(new ArrayList<>(reopened.getLedgersInfo().keySet()), ledgerIds);

        // Only the fast cursor recovered: its position alone must not decide the trimming
        recoveryGates.get("fast-cursor").complete(null);
        assertEquals(reopened.openCursor("fast-cursor").getMarkDeletedPosition(), lastPosition);
        Awaitility.await().during(500, TimeUnit.MILLISECONDS).atMost(5, TimeUnit.SECONDS)
                .until(() -> !trimmed.isDone());
        assertEquals(new ArrayList<>(reopened.getLedgersInfo().keySet()), ledgerIds);

        // Once the slow cursor recovered, the deferred trimming completes and keeps the ledgers it needs
        recoveryGates.get("slow-cursor").complete(null);
        trimmed.get(5, TimeUnit.SECONDS);
        ManagedCursor recoveredSlowCursor = reopened.openCursor("slow-cursor");
        assertEquals(recoveredSlowCursor.getMarkDeletedPosition(), slowPosition);
        assertEquals(new ArrayList<>(reopened.getLedgersInfo().keySet()), ledgerIds);
        assertEquals(recoveredSlowCursor.getNumberOfEntriesInBacklog(false), 6);

        // Trimming proceeds normally after the slow cursor acknowledges everything
        recoveredSlowCursor.markDelete(lastPosition);
        CompletableFuture<Void> trimmedAfterAck = new CompletableFuture<>();
        reopened.trimConsumedLedgersInBackground(trimmedAfterAck);
        trimmedAfterAck.get(5, TimeUnit.SECONDS);
        assertTrue(reopened.getLedgersInfo().size() < ledgerIds.size());
    }

    @DataProvider
    public Object[][] fencedCursorRecoveryOrder() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "fencedCursorRecoveryOrder")
    public void testDeleteReclaimsCursorLedgerAcrossFencedRecovery(boolean recoveryCompletesBeforeDelete)
            throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig())
                .setMaxUnackedRangesToPersistInMetadataStore(0);
        ManagedLedger ledger = factory.open("delete-during-lazy-cursor-recovery", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("cursor");
        ledger.addEntry(new byte[] {1});
        cursor.delete(ledger.addEntry(new byte[] {2}));
        long cursorLedgerId = cursor.getCursorLedger();
        ledger.close();
        assertThat(bkc.getLedgers()).contains(cursorLedgerId);
        String cursorPath = "/managed-ledgers/" + ledger.getName() + "/cursor";
        assertThat(metadataStore.exists(cursorPath).get(5, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<Void> resumeRecovery = new CompletableFuture<>();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory2 = createFactoryWithGatedCursorRecovery(Map.of("cursor", resumeRecovery));
        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory2.open(ledger.getName(),
                config.setLazyCursorRecovery(true));
        DeleteLedgerCallback deletion = mock(DeleteLedgerCallback.class);
        CompletableFuture<ManagedCursor> opening;
        try {
            opening = ManagedLedgerUtils.openCursor(reopened, "cursor");
            assertThat(opening).isNotDone();
            if (recoveryCompletesBeforeDelete) {
                reopened.setFenced();
                resumeRecovery.complete(null);
                assertThatThrownBy(() -> opening.get(5, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(ManagedLedgerFencedException.class);
                assertThat(reopened.getCursors()).isEmpty();
                assertThat(reopened.getActiveCursors()).isEmpty();
            }
            factory2.asyncDelete(ledger.getName(), deletion, null);
            assertThat(reopened.getState()).isEqualTo(ManagedLedgerImpl.State.FencedForDeletion);
        } finally {
            resumeRecovery.complete(null);
        }
        assertThatThrownBy(() -> opening.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ManagedLedgerFencedException.class);
        assertThat(reopened.getActiveCursors()).isEmpty();
        verify(deletion, timeout(5000)).deleteLedgerComplete(null);
        assertThat(metadataStore.exists(cursorPath).get(5, TimeUnit.SECONDS)).isFalse();
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertThat(bkc.getLedgers()).doesNotContain(cursorLedgerId));
    }

    @Test
    public void testFailedLazyCursorRecoveryBlocksTrimmingUntilRecovered() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2);
        ManagedLedger ledger = factory.open("testFailedLazyCursorRecovery", config);
        ManagedCursor cursor = ledger.openCursor("cursor");
        Position lastPosition = null;
        for (int i = 0; i < 6; i++) {
            lastPosition = ledger.addEntry(("entry-" + i).getBytes());
        }
        Position markDeletePosition = cursor.getMarkDeletedPosition();
        ledger.close();

        Map<String, CompletableFuture<Void>> recoveryGates = new ConcurrentHashMap<>();
        recoveryGates.put("cursor", CompletableFuture.failedFuture(new Exception("recovery failed")));
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory2 = createFactoryWithGatedCursorRecovery(recoveryGates);
        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory2.open("testFailedLazyCursorRecovery",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2).setLazyCursorRecovery(true));
        List<Long> ledgerIds = new ArrayList<>(reopened.getLedgersInfo().keySet());

        // The failed cursor isn't known to the managed ledger, but its position still protects the ledgers
        Awaitility.await().until(() -> {
            synchronized (reopened) {
                return reopened.uninitializedCursors.isEmpty();
            }
        });
        CompletableFuture<Void> trimmed = new CompletableFuture<>();
        reopened.trimConsumedLedgersInBackground(trimmed);
        try {
            trimmed.get(5, TimeUnit.SECONDS);
            fail("Trimming should fail while a cursor isn't recovered");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof ManagedLedgerException);
        }
        assertEquals(new ArrayList<>(reopened.getLedgersInfo().keySet()), ledgerIds);

        // Opening the cursor recovers it again instead of creating it at the end of the managed ledger
        recoveryGates.put("cursor", CompletableFuture.completedFuture(null));
        ManagedCursor recovered = reopened.openCursor("cursor");
        assertEquals(recovered.getMarkDeletedPosition(), markDeletePosition);
        assertEquals(recovered.getNumberOfEntriesInBacklog(false), 6);

        recovered.markDelete(lastPosition);
        CompletableFuture<Void> trimmedAfterAck = new CompletableFuture<>();
        reopened.trimConsumedLedgersInBackground(trimmedAfterAck);
        trimmedAfterAck.get(5, TimeUnit.SECONDS);
        assertTrue(reopened.getLedgersInfo().size() < ledgerIds.size());
    }

    @Test(timeOut = 20000)
    public void testConcurrentOpenCursorSharesFailedLazyRecoveryRetry() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        ManagedLedger ledger = factory.open("concurrent-failed-lazy-recovery-retry", config);
        ManagedCursor cursor = ledger.openCursor("cursor");
        Position markDeletePosition = cursor.getMarkDeletedPosition();
        ledger.addEntry(new byte[] {1});
        ledger.close();

        Map<String, CompletableFuture<Void>> recoveryGates = spy(new ConcurrentHashMap<>());
        recoveryGates.put("cursor", CompletableFuture.failedFuture(new Exception("initial recovery failed")));
        CompletableFuture<Void> retryGate = new CompletableFuture<>();
        ManagedLedgerFactoryImpl factory2 = createFactoryWithGatedCursorRecovery(recoveryGates);
        try {
            ManagedLedger reopened = factory2.open(ledger.getName(),
                    initManagedLedgerConfig(defaultConfig()).setLazyCursorRecovery(true));
            verify(recoveryGates).get("cursor");
            recoveryGates.put("cursor", retryGate);
            List<CompletableFuture<ManagedCursor>> openings = List.of(
                    new CompletableFuture<>(), new CompletableFuture<>());
            for (CompletableFuture<ManagedCursor> opening : openings) {
                reopened.asyncOpenCursor("cursor", new OpenCursorCallback() {
                    @Override
                    public void openCursorComplete(ManagedCursor recovered, Object ctx) {
                        opening.complete(recovered);
                    }

                    @Override
                    public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                        opening.completeExceptionally(exception);
                    }
                }, null);
                assertThat(opening).as("the retry must remain gated until both opens have joined").isNotDone();
                // The gate lookup records one initial failure and one shared retry.
                verify(recoveryGates, times(2)).get("cursor");
            }

            retryGate.complete(null);
            ManagedCursor recovered = openings.get(0).get(5, TimeUnit.SECONDS);
            assertThat(openings.get(1).get(5, TimeUnit.SECONDS)).isSameAs(recovered);
            assertThat(recovered.getMarkDeletedPosition()).isEqualTo(markDeletePosition);
            assertThat(recovered.getNumberOfEntriesInBacklog(false)).isEqualTo(1);
            verify(recoveryGates, times(2)).get("cursor");
        } finally {
            retryGate.complete(null);
            factory2.shutdownAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testLazyCursorRecoveryBacklogWithEntriesAddedBeforeRecovery() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        ManagedLedger ledger = factory.open("testLazyCursorRecoveryBacklog", config);
        ledger.openCursor("cursor");
        for (int i = 0; i < 3; i++) {
            ledger.addEntry(("entry-" + i).getBytes());
        }
        ledger.close();

        Map<String, CompletableFuture<Void>> recoveryGates = new ConcurrentHashMap<>();
        recoveryGates.put("cursor", new CompletableFuture<>());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory2 = createFactoryWithGatedCursorRecovery(recoveryGates);
        ManagedLedger reopened = factory2.open("testLazyCursorRecoveryBacklog",
                initManagedLedgerConfig(defaultConfig()).setLazyCursorRecovery(true));

        // The managed ledger accepts entries while the cursor is still recovering
        Position lastPosition = null;
        for (int i = 3; i < 5; i++) {
            lastPosition = reopened.addEntry(("entry-" + i).getBytes());
        }
        recoveryGates.get("cursor").complete(null);
        ManagedCursor cursor = reopened.openCursor("cursor");
        assertEquals(cursor.getNumberOfEntriesInBacklog(true), 5);
        assertEquals(cursor.getNumberOfEntriesInBacklog(false), cursor.getNumberOfEntriesInBacklog(true));

        // Once everything is acknowledged, the estimate must not report a backlog left
        cursor.markDelete(lastPosition);
        assertFalse(cursor.hasBacklog(false));
    }

    @Test
    public void testConcurrentOpenCursor() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testConcurrentOpenCursor",
                initManagedLedgerConfig(defaultConfig()));

        final AtomicReference<ManagedCursor> cursor1 = new AtomicReference<>(null);
        final AtomicReference<ManagedCursor> cursor2 = new AtomicReference<>(null);
        final CyclicBarrier barrier = new CyclicBarrier(2);
        final CountDownLatch latch = new CountDownLatch(2);

        cachedExecutor.execute(() -> {
            try {
                barrier.await();
            } catch (Exception e) {
            }
            ledger.asyncOpenCursor("c1", new OpenCursorCallback() {

                @Override
                public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                    latch.countDown();
                }

                @Override
                public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                    cursor1.set(cursor);
                    latch.countDown();
                }
            }, null);
        });

        cachedExecutor.execute(() -> {
            try {
                barrier.await();
            } catch (Exception e) {
            }
            ledger.asyncOpenCursor("c1", new OpenCursorCallback() {

                @Override
                public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                    latch.countDown();
                }

                @Override
                public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                    cursor2.set(cursor);
                    latch.countDown();
                }
            }, null);
        });

        latch.await();
        assertNotNull(cursor1.get());
        assertNotNull(cursor2.get());
        assertEquals(cursor1.get(), cursor2.get());

        ledger.close();
    }

    @Test
    public void testConcurrentOpenCursorShouldNotHaveConcurrentAccessOfUninitializedCursors() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("ConcurrentAccessOfUninitializedCursors",
                initManagedLedgerConfig(defaultConfig()));

        final CompletableFuture<ManagedCursor> cursorFuture = new CompletableFuture<>();
        final CompletableFuture<Void> removingFuture = new CompletableFuture<>();
        final CompletableFuture<Void> concurrentAccessFuture = new CompletableFuture<>();
        final Throwable concurrentAccessTimeout = new TimeoutException();

        final AtomicInteger removeInvocations = new AtomicInteger();

        cachedExecutor.execute(() -> {
            try {
                // Bounded wait so that this thread cannot hang forever if the stubbed remove is never invoked.
                removingFuture.get(30, TimeUnit.SECONDS);
            } catch (Exception ex) {
                return;
            }
            CompletableFuture<Void> lockingFuture = new CompletableFuture<>();
            cachedExecutor.execute(() -> {
                try {
                    lockingFuture.join();

                    // Gives `synchronized (ledger)` a chance to complete if it got lock immediately.
                    Thread.sleep(2);

                    // Normally, following code will process after success or failure contention of
                    // `synchronized (ledger)`. Theoretically, it is possible that following code
                    // complete before contention of `synchronized (ledger)` block, but it is rare
                    // in practice, and it is not harmful as it produces only false positive cases.
                    concurrentAccessFuture.completeExceptionally(concurrentAccessTimeout);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            });
            lockingFuture.complete(null);
            synchronized (ledger) {
                concurrentAccessFuture.complete(null);
            }
        });

        Map<String, CompletableFuture<ManagedCursor>> uninitializedCursors = ledger.uninitializedCursors;
        Map<String, CompletableFuture<ManagedCursor>> spyUninitializedCursors = spy(uninitializedCursors);
        Answer<Object> detectConcurrentAccess = mock -> {
            removeInvocations.incrementAndGet();
            removingFuture.complete(null);
            try {
                // Access of uninitializedCursors should guarded by synchronized(ledger),
                // so there are must be no concurrent accesses in this scope. If we get this
                // future successfully, then there is a concurrent access.
                concurrentAccessFuture.get();
                Throwable throwable = new IllegalStateException("Detecting concurrent access of uninitializedCursors");
                cursorFuture.completeExceptionally(throwable);
            } catch (Exception ex) {
                assertSame(ExceptionUtils.getRootCause(ex), concurrentAccessTimeout);
            }
            return mock.callRealMethod();
        };
        // ManagedLedgerImpl removes a newly created cursor with the two-arg remove(key, value) and a lazily
        // recovered cursor with the one-arg remove(key); intercept both.
        doAnswer(detectConcurrentAccess).when(spyUninitializedCursors).remove(anyString());
        doAnswer(detectConcurrentAccess).when(spyUninitializedCursors).remove(anyString(), any());
        setFieldValue(ManagedLedgerImpl.class, ledger, "uninitializedCursors", spyUninitializedCursors);

        cachedExecutor.execute(() -> {
            try {
                ledger.asyncOpenCursor("c1", new OpenCursorCallback() {
                    @Override
                    public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                        cursorFuture.completeExceptionally(exception);
                    }

                    @Override
                    public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                        cursorFuture.complete(cursor);
                    }
                }, null);
            } catch (Exception e) {
                cursorFuture.completeExceptionally(e);
            }
        });

        try {
            ManagedCursor cursor = cursorFuture.get(30, TimeUnit.SECONDS);
            assertNotNull(cursor);
        } catch (Exception ex) {
            fail(ExceptionUtils.getRootCauseMessage(ex));
        } finally {
            // Unblock the helper thread if the stub was never invoked, so that it cannot leak.
            removingFuture.completeExceptionally(new IllegalStateException("uninitializedCursors.remove not called"));
            ledger.close();
        }
        // Without this, the test would pass vacuously if the code under test stopped calling the stubbed method.
        assertThat(removeInvocations.get())
                .as("uninitializedCursors.remove invocations")
                .isPositive();
    }

    @Test
    public void testConsumerSubscriptionInitializePosition() throws Exception{
        final int maxEntryPerLedger = 2;
        ManagedLedgerConfig config =
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(maxEntryPerLedger);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("lastest_earliest_ledger", config);

        final int totalInsertedEntries = 20;
        for (int i = 0; i < totalInsertedEntries; i++) {
            String content = "entry" + i; // 5 bytes
            ledger.addEntry(content.getBytes());
        }
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.currentLedgerSize, 0);
            assertEquals(ledger.ledgers.size(), 1);
        });
        // Open Cursor also adds cursor into activeCursor-container
        ManagedCursor latestCursor = ledger.openCursor("c1", InitialPosition.Latest);
        ManagedCursor earliestCursor = ledger.openCursor("c2", InitialPosition.Earliest);

        // Since getReadPosition returns the next position, we decrease the entryId by 1
        Position p2 = earliestCursor.getReadPosition();

        Pair<Position, Long> latestPositionAndCounter = ledger.getLastPositionAndCounter();
        Pair<Position, Long> earliestPositionAndCounter = ledger.getFirstPositionAndCounter();
        // The read position is the valid next position of the last position instead of the next position.
        assertEquals(ledger.getNextValidPosition(latestPositionAndCounter.getLeft()), latestCursor.getReadPosition());
        assertEquals(ledger.getNextValidPosition(earliestPositionAndCounter.getLeft()), p2);

        assertEquals(latestPositionAndCounter.getRight().longValue(), totalInsertedEntries);
        assertEquals(earliestPositionAndCounter.getRight().longValue(),
                totalInsertedEntries - earliestCursor.getNumberOfEntriesInBacklog(false));

        ledger.close();

    }

    @Test(timeOut = 20000)
    public void testLastPositionAndCounterMatchWhileEntriesAreAdded() throws Exception {
        final int numEntries = 20_000;
        // Complete the adds without the mock's default delay, to add many entries while the reader runs
        bkc.setDefaultAddEntryDelayMillis(0);
        // A single data ledger, so the counter is the number of entries up to the last position
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("last_position_and_counter_while_adding",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(numEntries + 1));

        AtomicBoolean addsCompleted = new AtomicBoolean();
        AtomicReference<Pair<Position, Long>> mismatch = new AtomicReference<>();
        CompletableFuture<Void> reader = CompletableFuture.runAsync(() -> {
            while (!addsCompleted.get() && mismatch.get() == null) {
                Pair<Position, Long> positionAndCounter = ledger.getLastPositionAndCounter();
                if (positionAndCounter.getRight() != positionAndCounter.getLeft().getEntryId() + 1) {
                    mismatch.set(positionAndCounter);
                }
            }
        }, task -> new Thread(task, "last-position-and-counter-reader").start());

        CountDownLatch addsLatch = new CountDownLatch(numEntries);
        AtomicReference<ManagedLedgerException> addFailure = new AtomicReference<>();
        AddEntryCallback callback = new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                addsLatch.countDown();
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                addFailure.compareAndSet(null, exception);
                addsLatch.countDown();
            }
        };
        byte[] data = "entry".getBytes(Encoding);
        for (int i = 0; i < numEntries; i++) {
            ledger.asyncAddEntry(data, callback, null);
        }
        addsLatch.await();
        addsCompleted.set(true);
        // Rethrows a failure of the reader
        reader.join();

        assertThat(addFailure.get()).as("add failure").isNull();
        assertThat(ledger.getLedgersInfo()).as("data ledgers").hasSize(1);
        assertThat(mismatch.get()).as("last position and counter read while entries were being added").isNull();
        ledger.close();
    }

    @Test
    public void testManagedLedgerAutoCreate() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setCreateIfMissing(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("test", config);
        assertNotNull(ledger);
    }

    @Test
    public void testManagedLedgerWithoutAutoCreate() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setCreateIfMissing(false);

        try {
            factory.open("testManagedLedgerWithoutAutoCreate", config);
            fail("should have thrown ManagedLedgerNotFoundException");
        } catch (ManagedLedgerNotFoundException e) {
            // Expected
        }

        assertFalse(factory.getManagedLedgers().containsKey("testManagedLedgerWithoutAutoCreate"));
    }

    @Test
    public void testManagedLedgerWithCreateLedgerTimeOut() throws Exception {
        ManagedLedgerConfig config =
                initManagedLedgerConfig(defaultConfig()).setMetadataOperationsTimeoutSeconds(3);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("timeout_ledger_test", config);

        BookKeeper bk = mock(BookKeeper.class);
        CreateBuilder createBuilder = mock(CreateBuilder.class, Mockito.RETURNS_SELF);
        doReturn(new CompletableFuture<WriteHandle>()).when(createBuilder).execute();
        doReturn(createBuilder).when(bk).newCreateLedgerOp();
        AtomicInteger response = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Object> ctxHolder = new AtomicReference<>();
        ledger.asyncCreateLedger(bk, config, BookKeeper.DigestType.CRC32C, (rc, lh, ctx) -> {
            response.set(rc);
            ctxHolder.set(ctx);
            latch.countDown();
        }, Collections.emptyMap(), ledger.getLogger());

        assertTrue(latch.await(config.getMetadataOperationsTimeoutSeconds() + 2, TimeUnit.SECONDS));
        assertEquals(response.get(), BKException.Code.TimeoutException);
        assertTrue(ctxHolder.get() instanceof CompletableFuture);
        CompletableFuture<?> ledgerCreateHook = (CompletableFuture<?>) ctxHolder.get();
        assertTrue(ledgerCreateHook.isCompletedExceptionally());

        ledger.close();
    }

    /**
     * It verifies that asyncRead timesout if it doesn't receive response from bk-client in configured timeout.
     *
     * @throws Exception
     */
    @Test
    public void testManagedLedgerWithReadEntryTimeOut() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setReadEntryTimeoutSeconds(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("timeout_ledger_test", config);

        Position position = ledger.addEntry("entry-1".getBytes());

        // ensure that the read isn't cached
        factory.getEntryCacheManager().clear();

        bkc.setReadHandleInterceptor(new PulsarMockReadHandleInterceptor() {
            @Override
            public CompletableFuture<LedgerEntries> interceptReadAsync(long ledgerId, long firstEntry, long lastEntry,
                                                                       LedgerEntries entries) {
                return CompletableFuture.supplyAsync(() -> {
                    return entries;
                }, CompletableFuture.delayedExecutor(3, TimeUnit.SECONDS));
            }
        });

        AtomicReference<ManagedLedgerException> responseException1 = new AtomicReference<>();
        String ctxStr = "timeoutCtx";

        // (1) test read-timeout for: ManagedLedger.asyncReadEntry(..)
        ledger.asyncReadEntry(position, new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                responseException1.set(null);
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                assertEquals(ctxStr, (String) ctx);
                responseException1.set(exception);
            }
        }, ctxStr);

        Awaitility.await().untilAsserted(() -> {
            assertNotNull(responseException1.get());
            assertTrue(responseException1.get().getMessage()
                    .startsWith(BKException.getMessage(BKException.Code.TimeoutException)));
        });

        // ensure that the read isn't cached
        factory.getEntryCacheManager().clear();

        // (2) test read-timeout for: ManagedCursor.asyncReadEntries(..)
        AtomicReference<ManagedLedgerException> responseException2 = new AtomicReference<>();
        ManagedCursor cursor = ledger.openCursor("cursor1", InitialPosition.Earliest);
        cursor.asyncReadEntries(1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                assertEquals(ctxStr, (String) ctx);
                responseException2.set(exception);
            }
        }, ctxStr, PositionFactory.LATEST);

        Awaitility.await().untilAsserted(() -> {
            assertNotNull(responseException2.get());
            assertTrue(responseException2.get().getMessage()
                    .startsWith(BKException.getMessage(BKException.Code.TimeoutException)));
        });

        ledger.close();
    }

    @Test
    public void testManagedLedgerWithConcurrentReadEntryTimeOut() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setReadEntryTimeoutSeconds(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("concurrent_timeout_ledger_test", config);

        Position position1 = ledger.addEntry("entry-1".getBytes());
        Position position2 = ledger.addEntry("entry-2".getBytes());

        // ensure that the reads aren't cached
        factory.getEntryCacheManager().clear();

        bkc.setReadHandleInterceptor(new PulsarMockReadHandleInterceptor() {
            @Override
            public CompletableFuture<LedgerEntries> interceptReadAsync(long ledgerId, long firstEntry, long lastEntry,
                                                                       LedgerEntries entries) {
                return CompletableFuture.supplyAsync(() -> entries,
                        CompletableFuture.delayedExecutor(3, TimeUnit.SECONDS));
            }
        });

        AtomicReference<ManagedLedgerException> responseException1 = new AtomicReference<>();
        AtomicReference<ManagedLedgerException> responseException2 = new AtomicReference<>();
        String ctxStr = "timeoutCtx";

        ledger.asyncReadEntry(position1, new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                entry.release();
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                assertEquals(ctxStr, (String) ctx);
                responseException1.set(exception);
            }
        }, ctxStr);

        ledger.asyncReadEntry(position2, new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                entry.release();
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                assertEquals(ctxStr, (String) ctx);
                responseException2.set(exception);
            }
        }, ctxStr);

        Awaitility.await().untilAsserted(() -> {
            assertNotNull(responseException1.get());
            assertTrue(responseException1.get().getMessage()
                    .startsWith(BKException.getMessage(BKException.Code.TimeoutException)));
            assertNotNull(responseException2.get());
            assertTrue(responseException2.get().getMessage()
                    .startsWith(BKException.getMessage(BKException.Code.TimeoutException)));
        });

        ledger.close();
    }

    /**
     * A batched skip-read with multiple ranges must not hang when a range read hits the read-entry
     * timeout: the batch finalizes with the failure (empty contiguous prefix when the first range is
     * the one timing out), delivers the original read context, and ignores late completions.
     */
    @Test
    public void testBatchedSkipReadMultipleRangesTimeOut() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setReadEntryTimeoutSeconds(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("batched_skip_read_timeout_test", config);
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 6; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        // ensure that the reads aren't cached
        factory.getEntryCacheManager().clear();
        bkc.setReadHandleInterceptor(new PulsarMockReadHandleInterceptor() {
            @Override
            public CompletableFuture<LedgerEntries> interceptReadAsync(long ledgerId, long firstEntry,
                                                                       long lastEntry, LedgerEntries entries) {
                // Every range read stalls past the 1s read timeout.
                return CompletableFuture.supplyAsync(() -> entries,
                        CompletableFuture.delayedExecutor(3, TimeUnit.SECONDS));
            }
        });

        Object readCtx = new Object();
        AtomicInteger failureCount = new AtomicInteger();
        AtomicReference<ManagedLedgerException> failure = new AtomicReference<>();
        AtomicReference<Object> receivedCtx = new AtomicReference<>();
        cursor.asyncReadEntriesWithSkip(6, -1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                fail("expected readEntriesFailed after the read timeout");
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                failureCount.incrementAndGet();
                failure.set(exception);
                receivedCtx.set(ctx);
            }
        }, readCtx, PositionFactory.LATEST, position -> position.getEntryId() % 2 == 0);

        // The timeout fires after ~1s while every range read is stalled; the failure must arrive via
        // the read-timeout path, not from the delayed reads completing at ~3s.
        Awaitility.await().untilAsserted(() -> {
            assertNotNull(failure.get());
            assertTrue(failure.get().getMessage()
                    .startsWith(BKException.getMessage(BKException.Code.TimeoutException)));
            assertEquals(receivedCtx.get(), readCtx, "the timeout failure must carry the original read context");
        });
        // Late completions of the other ranges (at ~3s) must not re-finalize the batch. The during()
        // window must extend past the delayed reads' completion time, hence 3s.
        Awaitility.await().during(3, TimeUnit.SECONDS).atMost(8, TimeUnit.SECONDS)
                .untilAsserted(() -> assertEquals(failureCount.get(), 1));

        bkc.setReadHandleInterceptor(null);
    }

    /**
     * A later range that hits the read-entry timeout is a range that fails: the batch waits for the
     * ranges in flight instead of finalizing on its own, delivers the first range's entries as the
     * prefix, and leaves the cursor right after them, before the timed-out range.
     */
    @Test
    public void testBatchedSkipReadLaterRangeTimesOutDeliversFirstRange() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setReadEntryTimeoutSeconds(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("batched_skip_read_later_range_timeout",
                config);
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor", InitialPosition.Earliest);
        long ledgerId = -1;
        for (int i = 0; i < 20; i++) {
            ledgerId = ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding)).getLedgerId();
        }
        // Entries 4 to 15 are individually deleted: a 12-entry hole, so the window [0..19] is read as
        // the ranges [0..3] and [16..19]
        List<Position> hole = new ArrayList<>();
        for (long entryId = 4; entryId <= 15; entryId++) {
            hole.add(PositionFactory.create(ledgerId, entryId));
        }
        cursor.delete(hole);

        // The first range answers at once; the second one never does, so that it hits the 1s timeout.
        factory.getEntryCacheManager().clear();
        bkc.setReadHandleInterceptor(new PulsarMockReadHandleInterceptor() {
            @Override
            public CompletableFuture<LedgerEntries> interceptReadAsync(long bkLedgerId, long firstEntry,
                                                                       long lastEntry, LedgerEntries entries) {
                if (firstEntry == 0) {
                    return CompletableFuture.completedFuture(entries);
                }
                return new CompletableFuture<>();
            }
        });

        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        try {
            cursor.asyncReadEntries(20, -1, recording, null, PositionFactory.LATEST);

            // The second range's timeout makes the read succeed with the first range's entries
            assertTrue(recording.await());
            assertEquals(recording.failure.get(), null,
                    "a prefix was delivered, so the read reports the entries");
            assertEquals(recording.entries.size(), 4);
            for (int i = 0; i < 4; i++) {
                assertEquals(recording.entries.get(i).getEntryId(), i);
            }
            // The cursor waits right after the delivered prefix: on the individually deleted hole
            // before the timed-out range, which the next read's scan skips
            assertEquals(cursor.getReadPosition().getEntryId(), 4);
            recording.entries.forEach(Entry::release);
        } finally {
            bkc.setReadHandleInterceptor(null);
        }
    }

    @Test
    public void testReadEntryTimeoutCallbackRunsOnManagedLedgerExecutor() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setReadEntryTimeoutSeconds(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("timeout_executor_test", config);
        Position position = ledger.addEntry("entry-1".getBytes());

        factory.getEntryCacheManager().clear();

        bkc.setReadHandleInterceptor(new PulsarMockReadHandleInterceptor() {
            @Override
            public CompletableFuture<LedgerEntries> interceptReadAsync(long ledgerId, long firstEntry, long lastEntry,
                                                                       LedgerEntries entries) {
                return CompletableFuture.supplyAsync(() -> entries,
                        CompletableFuture.delayedExecutor(3, TimeUnit.SECONDS));
            }
        });

        CountDownLatch executorBlocked = new CountDownLatch(1);
        CountDownLatch releaseExecutor = new CountDownLatch(1);
        AtomicReference<ManagedLedgerException> responseException = new AtomicReference<>();
        try {
            ledger.getExecutor().execute(() -> {
                executorBlocked.countDown();
                try {
                    releaseExecutor.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertTrue(executorBlocked.await(5, TimeUnit.SECONDS));

            ledger.asyncReadEntry(position, new ReadEntryCallback() {
                @Override
                public void readEntryComplete(Entry entry, Object ctx) {
                    entry.release();
                }

                @Override
                public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                    responseException.set(exception);
                }
            }, null);

            Awaitility.await().untilAsserted(() -> {
                factory.getReadEntryTimeoutTracker().checkTimeouts();
                assertEquals(factory.getReadEntryTimeoutTracker().pendingTimeoutCount(), 0);
            });
            assertNull(responseException.get());

            releaseExecutor.countDown();
            Awaitility.await().untilAsserted(() -> {
                assertNotNull(responseException.get());
                assertTrue(responseException.get().getMessage()
                        .startsWith(BKException.getMessage(BKException.Code.TimeoutException)));
            });
        } finally {
            releaseExecutor.countDown();
            ledger.close();
        }
    }

    @Test
    public void testCompletedReadEntryTimeoutsAreRemovedFromSharedTracker() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setReadEntryTimeoutSeconds(60);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("completed_read_timeout_tracker_test", config);
        Position position = ledger.addEntry("entry-1".getBytes());

        CompletableFuture<Void> readComplete = new CompletableFuture<>();
        ledger.asyncReadEntry(position, new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                entry.release();
                readComplete.complete(null);
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                readComplete.completeExceptionally(exception);
            }
        }, null);

        readComplete.get(5, TimeUnit.SECONDS);
        factory.getReadEntryTimeoutTracker().checkTimeouts();
        assertEquals(factory.getReadEntryTimeoutTracker().pendingTimeoutCount(), 0);

        ledger.close();
    }

    @Test
    public void testCompletedReadEntryIsNotRegisteredForReadTimeout() throws Exception {
        Object expectedCtx = new Object();
        CompletableFuture<Object> callbackContext = new CompletableFuture<>();
        ReadEntryCallback callback = new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                callbackContext.complete(ctx);
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                callbackContext.complete(ctx);
            }
        };
        ManagedLedgerImpl.ReadEntryCallbackWrapper readCallback = ManagedLedgerImpl.ReadEntryCallbackWrapper.create(
                mock(ManagedLedgerImpl.class), 1L, 2L, callback, expectedCtx,
                System.nanoTime() + TimeUnit.SECONDS.toNanos(60));

        readCallback.readEntryFailed(new ManagedLedgerException("completed"), null);

        assertSame(callbackContext.get(5, TimeUnit.SECONDS), expectedCtx);
        assertTrue(readCallback.isCompleted());
        assertFalse(readCallback.registerTimeout());
        assertFalse(readCallback.triggerReadTimeout(new ManagedLedgerException("timeout")));
    }

    @Test(timeOut = 30000, dataProvider = "addEntryHandoverMaxBatchItems")
    public void traceHeadTimeoutAndSupersededSibling(int batchItems) throws Exception {
        var config = initManagedLedgerConfig(defaultConfig()).setAddEntryTimeoutSeconds(3600)
                .setAddEntryHandoverMaxBatchItems(batchItems);
        var ledger = (ManagedLedgerImpl) factory.open("trace_timeout_" + batchItems, config);
        record Pending(AddCallback callback, Object id) { }
        var pending = new CopyOnWriteArrayList<Pending>();
        var oldLedger = spy(ledger.currentLedger);
        doAnswer(call -> {
            ((ByteBuf) call.getArgument(0)).release();
            pending.add(new Pending(call.getArgument(1), call.getArgument(2)));
            return null;
        }).when(oldLedger).asyncAddEntry(any(ByteBuf.class), any(AddCallback.class), any());
        ledger.currentLedger = oldLedger;
        var callback = new CollectCtxAddEntryCallback();
        record Sample(PublishTrace getPublishTrace) implements PublishTrace.Context { }
        var first = new Sample(new PublishTrace(0));
        var second = new Sample(new PublishTrace(0));
        var release = new CompletableFuture<Void>();
        ledger.getExecutor().execute(release::join);
        try {
            for (var sample : List.of(first, second)) {
                ledger.asyncAddEntry(new byte[]{1}, callback, sample);
            }
        } finally {
            release.complete(null);
        }
        Awaitility.await().until(() -> pending.size() == 2);
        ledger.pendingAddEntries.peek().lastInitTime = System.nanoTime() - TimeUnit.HOURS.toNanos(2);
        ledger.scheduleAddTimeoutCheck();
        Awaitility.await().untilAsserted(() -> assertThat(callback.addCompleteCtxList).containsExactly(first, second));
        for (var old : pending) {
            old.callback().addComplete(BKException.Code.OK, oldLedger, 0, old.id());
        }
        long[] sharedBatch = new long[2];
        for (var sample : List.of(first, second)) {
            long now = System.nanoTime();
            var spans = ObjectMapperFactory.getMapper().reader().readTree(
                    sample.getPublishTrace().receipt(ledger.getName(), now, now)).get("spans");
            assertThat(spans.findValuesAsText("result")).containsExactly(sample == first ? "timeout" : "superseded",
                    "ok");
            assertThat(spans.findValuesAsText("stage")).contains(batchItems == 0 ? "ml_queue" : "ml_batch_drain_queue");
            if (batchItems > 1) {
                var batch = spans.findParents("shared").get(0);
                if (sample == first) {
                    sharedBatch[0] = batch.get("enqueue_ns").longValue();
                    sharedBatch[1] = batch.get("task_start_ns").longValue();
                } else {
                    assertThat(batch.get("enqueue_ns").longValue()).isEqualTo(sharedBatch[0]);
                    assertThat(batch.get("task_start_ns").longValue()).isEqualTo(sharedBatch[1]);
                }
            }
            if (sample == second) {
                var superseded = spans.findParents("result").get(0);
                assertThat(superseded.has("end_ns")).isFalse();
            }
        }
        ledger.close();
    }

    @Test
    public void testAddEntryResponseTimeout() throws Exception {
        // Create ML with feature Add Entry Timeout Check.
        final ManagedLedgerConfig config =
                initManagedLedgerConfig(defaultConfig()).setAddEntryTimeoutSeconds(2);
        final ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("ml1", config);
        final ManagedCursor cursor = ledger.openCursor("c1");
        final CollectCtxAddEntryCallback collectCtxAddEntryCallback = new CollectCtxAddEntryCallback();

        // Insert a response delay.
        bkc.addEntryResponseDelay(8, TimeUnit.SECONDS);

        // Add two entries.
        final byte[] msg1 = new byte[]{1};
        final byte[] msg2 = new byte[]{2};
        int ctx1 = 1;
        int ctx2 = 2;
        ledger.asyncAddEntry(msg1, collectCtxAddEntryCallback, ctx1);
        ledger.asyncAddEntry(msg2, collectCtxAddEntryCallback, ctx2);
        // Verify all write requests are completed.
        Awaitility.await().untilAsserted(() -> {
            assertEquals(collectCtxAddEntryCallback.addCompleteCtxList, Arrays.asList(1, 2));
        });
        Entry entry1 = cursor.readEntries(1).get(0);
        assertEquals(entry1.getData(), msg1);
        entry1.release();
        Entry entry2 = cursor.readEntries(1).get(0);
        assertEquals(entry2.getData(), msg2);
        entry2.release();

        // cleanup.
        factory.delete(ledger.name);
    }

    /**
     * The add timeout check runs on the managed ledger executor, after the add completions already queued there. The
     * check must not act on an add that has completed: once its completion runs, the add is recycled and may be
     * reused by another add, possibly of another managed ledger.
     */
    @Test(timeOut = 30000)
    public void testAddTimeoutCheckRunsAfterQueuedAddCompletion() throws Exception {
        // A timeout this long keeps the periodic check from running by itself: the test triggers it.
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setAddEntryTimeoutSeconds(3600);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("add_timeout_check_after_completion", config);

        // Hold the bookie's add response, to deliver it at a chosen moment.
        record BookieAdd(AddCallback callback, Object ctx) {
        }
        CompletableFuture<BookieAdd> bookieAdd = new CompletableFuture<>();
        LedgerHandle spyLedger = spy(ledger.currentLedger);
        doAnswer(invocation -> {
            ((ByteBuf) invocation.getArgument(0)).release();
            bookieAdd.complete(new BookieAdd(invocation.getArgument(1), invocation.getArgument(2)));
            return null;
        }).when(spyLedger).asyncAddEntry(any(ByteBuf.class), any(AddCallback.class), any());
        ledger.currentLedger = spyLedger;

        CompletableFuture<Position> addResult = new CompletableFuture<>();
        ledger.asyncAddEntry("entry".getBytes(UTF_8), new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                addResult.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                addResult.completeExceptionally(exception);
            }
        }, null);
        BookieAdd pendingBookieAdd = bookieAdd.get(10, TimeUnit.SECONDS);
        OpAddEntry op = ledger.pendingAddEntries.peek();
        assertThat(op).isNotNull();
        // Make the add older than the timeout.
        op.lastInitTime = System.nanoTime() - TimeUnit.HOURS.toNanos(2);

        CountDownLatch executorBlocked = new CountDownLatch(1);
        CountDownLatch releaseExecutor = new CountDownLatch(1);
        ledger.getExecutor().execute(() -> {
            executorBlocked.countDown();
            try {
                releaseExecutor.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(executorBlocked.await(10, TimeUnit.SECONDS)).isTrue();
        try {
            // The bookie confirms the add, whose completion queues on the managed ledger executor...
            pendingBookieAdd.callback().addComplete(BKException.Code.OK, spyLedger, 0, pendingBookieAdd.ctx());
            // ...and the periodic timeout check fires before that completion has run.
            ledger.scheduleAddTimeoutCheck();
            assertThat(ledger.currentLedgerTimeoutTriggered)
                    .as("timeout applied to an add whose completion is queued")
                    .isFalse();
        } finally {
            releaseExecutor.countDown();
        }

        assertThat(addResult.get(10, TimeUnit.SECONDS)).isEqualTo(PositionFactory.create(spyLedger.getId(), 0));
        // Wait for the timeout check queued after the completion.
        CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(10, TimeUnit.SECONDS);
        assertThat(ledger.currentLedgerTimeoutTriggered).isFalse();
        assertThat(ledger.pendingAddEntries).isEmpty();
        assertThat(ledger.currentLedger).isSameAs(spyLedger);
    }

    /**
     * An add that waits for a new ledger has not been sent to BookKeeper yet, so the add timeout check must skip it.
     */
    @Test(timeOut = 30000)
    public void testAddTimeoutCheckSkipsAddWaitingForLedger() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig())
                .setMaxEntriesPerLedger(1)
                .setAddEntryTimeoutSeconds(30);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("add_timeout_check_waiting_add", config);
        CollectCtxAddEntryCallback callback = new CollectCtxAddEntryCallback();

        // The first add fills the ledger. Hold the close of that ledger, so that the second add has to wait.
        CompletableFuture<Void> ledgerClose = bkc.promiseAfter(1);
        ledger.asyncAddEntry("entry-1".getBytes(UTF_8), callback, 1);
        Awaitility.await().untilAsserted(() -> {
            assertThat(ledger.getState()).isEqualTo(ManagedLedgerImpl.State.ClosingLedger);
            assertThat(ledger.pendingAddEntries).isEmpty();
        });
        // Create the second add on this thread. On the managed ledger executor it could reuse the first one.
        OpAddEntry waitingAdd = OpAddEntry.createNoRetainBuffer(ledger,
                Unpooled.wrappedBuffer("entry-2".getBytes(UTF_8)), callback, 2, ledger.currentLedgerTimeoutTriggered);
        ledger.internalAsyncAddEntry(waitingAdd);
        assertThat(ledger.pendingAddEntries).containsExactly(waitingAdd);

        ledger.scheduleAddTimeoutCheck();
        CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(10, TimeUnit.SECONDS);
        assertThat(ledger.currentLedgerTimeoutTriggered).as("timeout of an add that waits for a ledger").isFalse();

        ledgerClose.complete(null);
        Awaitility.await().untilAsserted(() -> assertThat(callback.addCompleteCtxList).containsExactly(1, 2));
    }

    private static class CollectCtxAddEntryCallback implements AddEntryCallback {

        public List<Object> addCompleteCtxList = new CopyOnWriteArrayList<>();
        public List<Object> addFailedCtxList = new CopyOnWriteArrayList<>();

        @Override
        public void addComplete(Position position, ByteBuf entryData, Object ctx) {
            addCompleteCtxList.add(ctx);
        }

        @Override
        public void addFailed(ManagedLedgerException exception, Object ctx) {
            addFailedCtxList.add(ctx);
        }
    }

    /**
     * It verifies that if bk-client doesn't complete the add-entry in given time out then broker is resilient enough
     * to create new ledger and add entry successfully.
     *
     *
     * @throws Exception
     */
    @Test(timeOut = 20000)
    @SuppressWarnings("try")
    public void testManagedLedgerWithAddEntryTimeOut() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setAddEntryTimeoutSeconds(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("timeout_ledger_test", config);

        BookKeeper bk = mock(BookKeeper.class);
        doNothing().when(bk).asyncCreateLedger(anyInt(), anyInt(), anyInt(), any(), any(), any(), any(), any());

        PulsarMockBookKeeper bkClient = mock(PulsarMockBookKeeper.class);
        ClientConfiguration conf = new ClientConfiguration();
        doReturn(conf).when(bkClient).getConf();
        class MockLedgerHandle extends PulsarMockLedgerHandle {
            public MockLedgerHandle(PulsarMockBookKeeper bk, long id, DigestType digest, byte[] passwd)
                    throws GeneralSecurityException {
                super(bk, id, digest, passwd);
            }

            @Override
            public void asyncAddEntry(final byte[] data, final AddCallback cb, final Object ctx) {
                // do nothing
            }

            @Override
            public void asyncClose(org.apache.bookkeeper.client.AsyncCallback.CloseCallback cb, Object ctx) {
                cb.closeComplete(BKException.Code.OK, this, ctx);
            }
        }
        MockLedgerHandle ledgerHandle = mock(MockLedgerHandle.class);
        final String data = "data";
        doNothing().when(ledgerHandle).asyncAddEntry(data.getBytes(), null, null);
        doAnswer(invocation -> {
            org.apache.bookkeeper.client.AsyncCallback.CloseCallback cb = invocation.getArgument(0);
            cb.closeComplete(BKException.Code.OK, ledgerHandle, invocation.getArgument(1));
            return null;
        }).when(ledgerHandle).asyncClose(any(), any());
        AtomicBoolean addSuccess = new AtomicBoolean();

        setFieldValue(ManagedLedgerImpl.class, ledger, "currentLedger", ledgerHandle);

        final int totalAddEntries = 1;
        CountDownLatch latch = new CountDownLatch(totalAddEntries);
        ledger.asyncAddEntry(data.getBytes(), new AddEntryCallback() {

            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                addSuccess.set(true);
                latch.countDown();
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                latch.countDown();
            }
        }, null);

        latch.await();

        assertTrue(addSuccess.get());

        setFieldValue(ManagedLedgerImpl.class, ledger, "currentLedger", null);
    }

    @Test
    public void testAddOpCountWithMessageAdd() throws Exception {
        ManagedLedgerFactoryConfig config = new ManagedLedgerFactoryConfig();
        config.setMaxCacheSize(0);

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(metadataStore, bkc, config);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", defaultConfig());

        for (int i = 0; i < 10; i++) {
            OpAddEntry op = OpAddEntry.createNoRetainBuffer(ledger,
                    ByteBufAllocator.DEFAULT.buffer(128), null, null, new AtomicBoolean());
            ledger.internalAsyncAddEntry(op);
            long addOpCount = ManagedLedgerImpl.ADD_OP_COUNT_UPDATER.get(ledger);
            Assert.assertEquals(i + 1, addOpCount);
        }
    }


    @Test
    public void avoidUseSameOpAddEntryBetweenDifferentLedger() throws Exception {
        ManagedLedgerFactoryConfig config = new ManagedLedgerFactoryConfig();
        config.setMaxCacheSize(0);

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(metadataStore, bkc, config);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", defaultConfig());

        List<OpAddEntry> oldOps = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            OpAddEntry op = OpAddEntry.createNoRetainBuffer(ledger,
                    ByteBufAllocator.DEFAULT.buffer(128), null, null, new AtomicBoolean());
            if (i > 4) {
                op.setLedger(mock(LedgerHandle.class));
            }
            oldOps.add(op);
            ledger.pendingAddEntries.add(op);
        }

        ledger.createNewOpAddEntryForNewLedger();
        for (int i = 0; i < 10; i++) {
            OpAddEntry oldOp = oldOps.get(i);
            OpAddEntry newOp = ledger.pendingAddEntries.poll();
            if (i > 4) {
                Assert.assertNotSame(oldOp, newOp);
            } else {
                Assert.assertSame(oldOp, newOp);
            }
            oldOp.getData().release();
        }
    }

    /**
     * It verifies that managed-cursor can recover metadata-version if it fails to update due to version conflict. This
     * test verifies that version recovery happens if checkOwnership supplier is passed while creating managed-ledger.
     *
     * @param checkOwnershipFlag
     * @throws Exception
     */
    @SuppressWarnings("deprecation")
    @Test(dataProvider = "checkOwnershipFlag")
    public void recoverMLWithBadVersion(boolean checkOwnershipFlag) throws Exception {

        ManagedLedgerFactoryConfig conf = new ManagedLedgerFactoryConfig();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory1 = new ManagedLedgerFactoryImpl(metadataStore, bkc, conf);

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc, conf);

        final MutableObject<ManagedLedger> ledger1 = new MutableObject<>(), ledger2 = new MutableObject<>();
        final MutableObject<ManagedCursorImpl> cursor1 = new MutableObject<>(), cursor2 = new MutableObject<>();

        createLedger(factory1, ledger1, cursor1, checkOwnershipFlag);
        ledger1.getValue().addEntry("test1".getBytes(Encoding));
        ledger1.getValue().addEntry("test2".getBytes(Encoding));
        Entry entry = cursor1.getValue().readEntries(1).get(0);
        cursor1.getValue().delete(entry.getPosition());

        createLedger(factory2, ledger2, cursor2, checkOwnershipFlag);
        entry = cursor2.getValue().readEntries(1).get(0);

        // 1. closing cursor will change the zk-version
        cursor1.getValue().close();

        // 2. try to creatCursorLedger which should fail first time because of BadVersionException
        // However, if checkOwnershipFlag is eanbled the managed-cursor will reover from that exception.
        boolean isFailed = updateCusorMetadataByCreatingMetadataLedger(cursor2);
        Assert.assertTrue(isFailed);

        isFailed = updateCusorMetadataByCreatingMetadataLedger(cursor2);
        if (checkOwnershipFlag) {
            Assert.assertFalse(isFailed);
        } else {
            Assert.assertTrue(isFailed);
        }

        log.info("Test completed");
    }

    @SuppressWarnings("deprecation")
    private boolean updateCusorMetadataByCreatingMetadataLedger(MutableObject<ManagedCursorImpl> cursor2)
            throws InterruptedException {
        MutableObject<Boolean> failed = new MutableObject<>();
        failed.setValue(false);
        CountDownLatch createLedgerDoneLatch = new CountDownLatch(1);
        cursor2.getValue().createNewMetadataLedger(new VoidCallback() {

            @Override
            public void operationComplete() {
                createLedgerDoneLatch.countDown();
            }

            @Override
            public void operationFailed(ManagedLedgerException exception) {
                failed.setValue(true);
                createLedgerDoneLatch.countDown();
            }

        });
        createLedgerDoneLatch.await();
        return failed.getValue();
    }


    @Test
    public void testPropertiesForMeta() throws Exception {
        final String mLName = "properties_test";
        factory.open(mLName, initManagedLedgerConfig(defaultConfig()));
        MetaStore store = new MetaStoreImpl(metadataStore, executor);

        ManagedLedgerInfo builder = new ManagedLedgerInfo();
        builder.addProperty().setKey("key1").setValue("value1");
        builder.addProperty().setKey("key2").setValue("value2");

        CountDownLatch l2 = new CountDownLatch(1);
        store.asyncUpdateLedgerIds(mLName, builder,
                new Stat(mLName, 1, 0, 0, false, true),
                new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void result, Stat version) {
                l2.countDown();
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                fail("on asyncUpdateLedgerIds");
            }
        });

        // get ManagedLedgerInfo from meta store
        org.apache.bookkeeper.mledger.ManagedLedgerInfo managedLedgerInfo = factory.getManagedLedgerInfo(mLName);
        Map<String, String> properties = managedLedgerInfo.properties;
        assertEquals(properties.get("key1"), "value1");
        assertEquals(properties.get("key2"), "value2");

        factory.shutdown();
        factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        // reopen managedLedger
        ManagedLedger ml = factory.open(mLName, defaultConfig());
        properties = ml.getProperties();
        assertEquals(properties.get("key1"), "value1");
        assertEquals(properties.get("key2"), "value2");
    }

    private void createLedger(ManagedLedgerFactoryImpl factory, MutableObject<ManagedLedger> ledger1,
            MutableObject<ManagedCursorImpl> cursor1, boolean checkOwnershipFlag) throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        factory.asyncOpen("my_test_ledger", initManagedLedgerConfig(defaultConfig()),
                new OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                ledger1.setValue(ledger);
                ledger.asyncOpenCursor("test-cursor", new OpenCursorCallback() {
                    @Override
                    public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                        cursor1.setValue((ManagedCursorImpl) cursor);
                        latch.countDown();
                    }

                    @Override
                    public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                    }
                }, null);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
            }
        }, checkOwnershipFlag ? () -> CompletableFuture.completedFuture(true) : null, null);
        latch.await();
    }

    @Test
    public void deleteWithoutOpen() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));

        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        assertEquals(ledger.getNumberOfEntries(), 1);
        ledger.close();

        factory.delete("my_test_ledger");

        try {
            factory.open("my_test_ledger",
                    initManagedLedgerConfig(defaultConfig()).setCreateIfMissing(false));
            fail("Should have failed");
        } catch (ManagedLedgerNotFoundException e) {
            // Expected
        }
    }

    private abstract class MockedPlacementPolicy implements EnsemblePlacementPolicy{}

    @Test(timeOut = 10000)
    public void testManagedLedgerWithPlacementPolicyInCustomMetadata() throws Exception {
        ManagedLedgerConfig managedLedgerConfig = defaultConfig();
        initManagedLedgerConfig(managedLedgerConfig);
        managedLedgerConfig.setBookKeeperEnsemblePlacementPolicyClassName(MockedPlacementPolicy.class);
        managedLedgerConfig.setBookKeeperEnsemblePlacementPolicyProperties(Collections.singletonMap("key", "value"));
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", managedLedgerConfig);
        assertFalse(ledger.createdLedgerCustomMetadata.isEmpty());
        byte[] configData =
                ledger.createdLedgerCustomMetadata.get(EnsemblePlacementPolicyConfig.ENSEMBLE_PLACEMENT_POLICY_CONFIG);
        EnsemblePlacementPolicyConfig config = EnsemblePlacementPolicyConfig.decode(configData);
        assertEquals(config.getPolicyClass().getName(), MockedPlacementPolicy.class.getName());
        assertEquals(config.getProperties().size(), 1);
        assertTrue(config.getProperties().containsKey("key"));
        assertEquals(config.getProperties().get("key"), "value");
    }

    private void setFieldValue(Class<?> clazz, Object classObj, String fieldName, Object fieldValue) throws Exception {
        Field field = clazz.getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(classObj, fieldValue);
    }

    public static void retryStrategically(Predicate<Void> predicate, int retryCount, long intSleepTimeInMillis)
            throws Exception {
        for (int i = 0; i < retryCount; i++) {
            if (predicate.test(null) || i == (retryCount - 1)) {
                break;
            }
            Thread.sleep(intSleepTimeInMillis + (intSleepTimeInMillis * i));
        }
    }

    @Test
    public void testManagedLedgerRollOverIfFull() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setRetentionTime(1, TimeUnit.SECONDS);
        config.setMaxEntriesPerLedger(2);
        config.setMaximumRolloverTime(500, TimeUnit.MILLISECONDS);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("test_managedLedger_rollOver", config);
        ManagedCursor cursor = ledger.openCursor("c1");

        int msgNum = 10;

        for (int i = 0; i < msgNum; i++) {
            ledger.addEntry(new byte[1024 * 1024]);
        }

        Awaitility.await().untilAsserted(() -> Assert.assertEquals(ledger.getLedgersInfoAsList().size(),
                msgNum / 2 + 1));
        List<Entry> entries = cursor.readEntries(msgNum);
        Assert.assertEquals(msgNum, entries.size());

        for (Entry entry : entries) {
            cursor.markDelete(entry.getPosition());
        }
        entries.forEach(Entry::release);

        // all the messages have benn acknowledged
        // and all the ledgers have been removed except the last ledger
        Field stateUpdater = ManagedLedgerImpl.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        stateUpdater.set(ledger, ManagedLedgerImpl.State.LedgerOpened);
        ledger.rollCurrentLedgerIfFull();
        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(completableFuture);
        completableFuture.get();
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(ledger.getLedgersInfoAsList().size(), 1));
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(ledger.getTotalSize(), 0));
    }

    @Test
    public void testLedgerReachMaximumRolloverTime() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMinimumRolloverTime(1, TimeUnit.MILLISECONDS);
        config.setMaximumRolloverTime(1, TimeUnit.SECONDS);

        ManagedLedger ml = factory.open("ledger-reach-maximum-rollover-time", config);
        long firstLedgerId = ml.addEntry("test".getBytes()).getLedgerId();

        // the ledger rollover scheduled time is between 1000 and 1050 ms,
        // wait 1100 ms, the ledger should be rolled over.
        Awaitility.await()
                .until(() -> firstLedgerId != ml.addEntry("test".getBytes()).getLedgerId());
    }

    @Test(groups = "flaky")
    public void testLedgerNotRolloverWithoutOpenState() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(2);

        ManagedLedgerImpl ml = spy((ManagedLedgerImpl) factory.open("ledger-not-rollover-without-open-state", config));
        ml.addEntry("test1".getBytes()).getLedgerId();
        long ledgerId2 = ml.addEntry("test2".getBytes()).getLedgerId();
        Field stateUpdater = ManagedLedgerImpl.class.getDeclaredField("state");
        stateUpdater.setAccessible(true);
        // Set state to CreatingLedger to avoid rollover
        stateUpdater.set(ml, ManagedLedgerImpl.State.CreatingLedger);
        ml.rollCurrentLedgerIfFull();
        Field currentLedger = ManagedLedgerImpl.class.getDeclaredField("currentLedger");
        currentLedger.setAccessible(true);
        LedgerHandle lh = (LedgerHandle) currentLedger.get(ml);
        Awaitility.await()
                .until(() -> ledgerId2 == lh.getId());
    }

    @Test
    public void testExpiredLedgerDeletionAfterManagedLedgerRestart() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setRetentionTime(1, TimeUnit.SECONDS);
        config.setMaxEntriesPerLedger(2);
        config.setMinimumRolloverTime(1, TimeUnit.MILLISECONDS);
        config.setMaximumRolloverTime(500, TimeUnit.MILLISECONDS);

        ManagedLedgerImpl managedLedger = (ManagedLedgerImpl) factory.open("ml_restart_ledger", config);
        ManagedCursor cursor = managedLedger.openCursor("c1");

        for (int i = 0; i < 3; i++) {
            managedLedger.addEntry(new byte[1024 * 1024]);
        }

        // we have 2 ledgers at the beginning [{entries=2}, {entries=1}]
        Assert.assertEquals(managedLedger.getLedgersInfoAsList().size(), 2);
        List<Entry> entries = cursor.readEntries(3);

        // managed-ledger restart
        managedLedger.close();
        managedLedger = (ManagedLedgerImpl) factory.open("ml_restart_ledger", config);

        // then we have one more empty ledger after managed-ledger initialization
        // and now ledgers are [{entries=2}, {entries=1}, {entries=0}]
        Assert.assertTrue(managedLedger.getLedgersInfoAsList().size() >= 2);

        cursor = managedLedger.openCursor("c1");
        for (Entry entry : entries) {
            cursor.markDelete(entry.getPosition());
        }
        entries.forEach(Entry::release);
        // Now we update the cursors that are still subscribing to ledgers that has been consumed completely
        managedLedger.maybeUpdateCursorBeforeTrimmingConsumedLedger();
        managedLedger.internalTrimConsumedLedgers(Futures.NULL_PROMISE);
        ManagedLedgerImpl finalManagedLedger = managedLedger;
        Awaitility.await().untilAsserted(() -> {
            // We only have one empty ledger at last [{entries=0}]
            Assert.assertEquals(finalManagedLedger.getLedgersInfoAsList().size(), 1);
            Assert.assertEquals(finalManagedLedger.getTotalSize(), 0);
        });
    }

    @Test(timeOut = 20000)
    public void testNeverThrowExceptionInMaybeUpdateCursorBeforeTrimmingConsumedLedger()
            throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(1);
        int entryNum = 100;

        ManagedLedgerImpl realManagedLedger =
                (ManagedLedgerImpl) factory.open("maybeUpdateCursorBeforeTrimmingConsumed_ledger", config);
        ManagedLedgerImpl managedLedger = spy(realManagedLedger);
        ManagedCursor cursor = managedLedger.openCursor("c1");

        Deque<CompletableFuture<Void>> futures = new ConcurrentLinkedDeque<>();
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<Void> result = (CompletableFuture<Void>) invocation.callRealMethod();
            futures.offer(result);
            return result;
        }).when(managedLedger).maybeUpdateCursorBeforeTrimmingConsumedLedger();

        final CountDownLatch latch = new CountDownLatch(entryNum);
        // Two asyncMarkDelete operations running concurrently:
        //   1. ledger rollover triggered maybeUpdateCursorBeforeTrimmingConsumedLedger.
        //   2. user triggered asyncMarkDelete.
        for (int i = 0; i < entryNum; i++) {
            managedLedger.asyncAddEntry("entry".getBytes(Encoding), new AddEntryCallback() {
                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                }

                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    cursor.asyncMarkDelete(position, new MarkDeleteCallback() {
                        @Override
                        public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                            fail("Should never fail",  exception);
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
        assertEquals(cursor.getNumberOfEntries(), 0);

        // Will not throw exception
        FutureUtil.waitForAll(futures).get();
    }

    @Test(timeOut = 20000)
    public void testAsyncTruncateLedgerRetention() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setRetentionSizeInMB(50);
        config.setRetentionTime(1, TimeUnit.DAYS);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("truncate_ledger", config);
        ManagedCursor cursor = ledger.openCursor("test-cursor");
        ledger.addEntry("test-entry-1".getBytes(Encoding));
        ledger.addEntry("test-entry-1".getBytes(Encoding));
        ledger.addEntry("test-entry-1".getBytes(Encoding));
        ledger.addEntry("test-entry-1".getBytes(Encoding));
        ledger.addEntry("test-entry-1".getBytes(Encoding));

        ledger.close();
        ManagedLedgerImpl ledger2 = (ManagedLedgerImpl) factory.open("truncate_ledger", config);
        ledger2.addEntry("test-entry-2".getBytes(Encoding));


        CompletableFuture<Void> future = ledger2.asyncTruncate();
        future.get();

        assertTrue(ledger2.getLedgersInfoAsList().size() <= 1);
    }

    @Test(timeOut = 20000)
    public void testAsyncTruncateLedgerSlowestCursor() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("truncate_ledger", config);
        ManagedCursor cursor = ledger.openCursor("test-cursor");
        ManagedCursor cursor2 = ledger.openCursor("test-cursor2");
        ledger.addEntry("test-entry-1".getBytes(Encoding));
        ledger.addEntry("test-entry-1".getBytes(Encoding));
        ledger.addEntry("test-entry-1".getBytes(Encoding));
        ledger.addEntry("test-entry-1".getBytes(Encoding));
        ledger.addEntry("test-entry-1".getBytes(Encoding));

        ledger.close();
        ManagedLedgerImpl ledger2 = (ManagedLedgerImpl) factory.open("truncate_ledger", config);
        ledger2.addEntry("test-entry-2".getBytes(Encoding));
        ManagedCursor cursor3 = ledger2.openCursor("test-cursor");
        cursor3.resetCursor(PositionFactory.create(ledger2.getLastPosition()));

        CompletableFuture<Void> future = ledger2.asyncTruncate();
        future.get();

        assertTrue(ledger2.getLedgersInfoAsList().size() == 1);
    }

    @Test
    public void testOpEntryAdd_toString_doesNotThrowNPE(){
        ManagedLedger ml = mock(ManagedLedger.class);
        LedgerHandle ledger = mock(LedgerHandle.class);
        when(ml.getName()).thenReturn(null);
        when(ledger.getId()).thenReturn(124L);
        long entryId = 12L;
        long startTime = 1245L;
        int dataLength = 566;
        String test = "OpAddEntry{"
                + "mlName=" + ml != null ? ml.getName() : "null"
                + ", ledgerId=" + ledger != null ? String.valueOf(ledger.getId()) : "null"
                + ", entryId=" + entryId
                + ", startTime=" + startTime
                + ", dataLength=" + dataLength
                + '}';
    }

    @Test
    public void testInvalidateReadHandleWhenDeleteLedger() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(1);

        // Verify the read handle should be invalidated after ledger been removed.
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testInvalidateReadHandleWhenDeleteLedger", config);
        ManagedCursor cursor = ledger.openCursor("test-cursor");
        ManagedCursor cursor2 = ledger.openCursor("test-cursor2");
        final int entries = 3;
        for (int i = 0; i < entries; i++) {
            ledger.addEntry(String.valueOf(i).getBytes(Encoding));
        }

        // Wait for all ledger rolls to complete before reading. With maxEntriesPerLedger=1 and 3 entries,
        // we expect 4 ledgers (3 closed + 1 current empty). If we read before the last roll completes,
        // the last entry is read from currentLedger directly (not via ledgerCache), causing ledgerCache
        // to have fewer entries than expected.
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.ledgers.size(), 4));

        // clear the cache to avoid flakiness
        factory.getEntryCacheManager().clear();

        List<Entry> entryList = cursor.readEntries(3);
        assertEquals(entryList.size(), 3);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.ledgerCache.size(), 3);
            assertEquals(ledger.ledgers.size(), 4);
        });

        cursor.clearBacklog();
        cursor2.clearBacklog();
        ledger.trimConsumedLedgersInBackground(Futures.NULL_PROMISE);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.ledgers.size(), 1);
            assertEquals(ledger.ledgerCache.size(), 0);
        });

        cursor.close();
        cursor2.close();
        ledger.close();
    }

    @Test
    public void testDeleteFailsAfterAnotherOwnerUpdatesMetadata() throws Exception {
        String name = "delete-stale-metadata";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name);
        ledger.addEntry("entry".getBytes(UTF_8));
        String path = "/managed-ledgers/" + name;
        Stat stat = metadataStore.get(path).join().orElseThrow().getStat();
        // Another broker changes the topic metadata, as when it takes the topic over.
        metadataStore.put(path, ledger.getManagedLedgerInfo().toByteArray(), Optional.of(stat.getVersion())).join();

        assertThatThrownBy(ledger::delete).isInstanceOf(ManagedLedgerException.BadVersionException.class);
        assertThat(metadataStore.exists(path).join()).isTrue();
    }

    @Test(timeOut = 30000)
    public void testFactoryDeleteFailsAfterAnotherOwnerUpdatesMetadata() throws Exception {
        String name = "factory-delete-stale-metadata";
        ManagedLedger ledger = factory.open(name);
        ledger.addEntry("entry".getBytes(UTF_8));
        ledger.close();
        String path = "/managed-ledgers/" + name;
        byte[] beforeUpdate = metadataStore.get(path).join().orElseThrow().getValue();
        Stat stat = metadataStore.get(path).join().orElseThrow().getStat();

        CompletableFuture<Void> deleteLedgerGate = bkc.promiseAfter(0);
        CompletableFuture<ManagedLedgerException> result = new CompletableFuture<>();
        factory.asyncDelete(name, new DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                result.complete(null);
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                result.complete(exception);
            }
        }, null);
        Awaitility.await().until(() -> deleteLedgerGate.getNumberOfDependents() > 0);

        // Another broker updates the metadata while the factory deletion is deleting ledger data.
        metadataStore.put(path, beforeUpdate, Optional.of(stat.getVersion())).join();
        deleteLedgerGate.complete(null);

        assertThat(result.get(10, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(MetadataStoreException.BadVersionException.class);
        assertThat(metadataStore.exists(path).join()).isTrue();
    }

    @DataProvider
    public Object[][] closeBeforeDelete() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 30000, dataProvider = "closeBeforeDelete")
    public void testDeleteCallbackFiresOnceWhenCompletionThrows(boolean closeFirst) throws Exception {
        String name = "delete-callback-throws-" + closeFirst;
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name);
        ledger.addEntry("entry".getBytes(UTF_8));
        AtomicInteger completeCalls = new AtomicInteger();
        AtomicInteger failedCalls = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(1);
        if (closeFirst) {
            ledger.close();
        }
        factory.asyncDelete(name, new DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                completeCalls.incrementAndGet();
                done.countDown();
                throw new IllegalStateException("caller callback failed");
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                failedCalls.incrementAndGet();
                done.countDown();
            }
        }, null);
        assertTrue(done.await(10, TimeUnit.SECONDS));
        Awaitility.await().during(500, TimeUnit.MILLISECONDS).atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(completeCalls.get()).isEqualTo(1);
            assertThat(failedCalls.get()).isZero();
        });
    }

    @Test
    public void testFencedCloseReleasesReopenedTerminatedLedger() throws Exception {
        String name = "fenced-reopened-terminated";
        ManagedLedger created = factory.open(name);
        created.addEntry("entry".getBytes(UTF_8));
        created.terminate();
        created.close();

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name);
        assertThat(ledger.isTerminated()).isTrue();
        ledger.currentLedger = spy(ledger.currentLedger);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl otherFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        otherFactory.open(name).setProperty("owner", "other");
        assertThatThrownBy(() -> ledger.setProperty("owner", "local"))
                .isInstanceOf(ManagedLedgerException.BadVersionException.class);

        assertThatThrownBy(ledger::close).isInstanceOf(ManagedLedgerFencedException.class);
        verify(ledger.currentLedger).closeAsync();
    }

    @Test
    public void testFencedCloseReleasesLedgerRecoveredDuringTermination() throws Exception {
        String name = "fenced-recovered-termination";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name);
        ledger.addEntry("entry".getBytes(UTF_8));
        bkc.failNow(BKException.Code.WriteException);
        assertThatThrownBy(ledger::terminate).isInstanceOf(ManagedLedgerException.class);

        // The retry recovers the ledger, but fails to persist the terminated position.
        metadataStore.failConditional(new MetadataStoreException.BadVersionException("stale version"),
                (op, path) -> op == FaultInjectionMetadataStore.OperationType.PUT
                        && path.equals("/managed-ledgers/" + name));
        assertThatThrownBy(ledger::terminate).hasCauseInstanceOf(ManagedLedgerException.BadVersionException.class);
        ledger.currentLedger = spy(ledger.currentLedger);
        assertThatThrownBy(ledger::close).isInstanceOf(ManagedLedgerFencedException.class);
        verify(ledger.currentLedger).closeAsync();
    }

    @Test
    public void testFencedClosePreservesWriteHandle() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("fenced-writer");
        ledger.addEntry("entry".getBytes(UTF_8));
        PulsarMockLedgerHandle writer = (PulsarMockLedgerHandle) ledger.currentLedger;
        metadataStore.failConditional(new MetadataStoreException.BadVersionException("stale version"),
                (op, path) -> op == FaultInjectionMetadataStore.OperationType.PUT
                        && path.equals("/managed-ledgers/fenced-writer"));
        assertThatThrownBy(() -> ledger.setProperty("owner", "local"))
                .isInstanceOf(ManagedLedgerException.BadVersionException.class);
        assertThatThrownBy(ledger::close).isInstanceOf(ManagedLedgerFencedException.class);
        assertThat(writer.getAsyncCloseCount()).hasValue(0);
    }

    @DataProvider
    public Object[][] closeFailures() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "closeFailures")
    public void testReadHandlesReleasedWhenCloseFails(boolean fenced) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testReadHandlesReleasedWhenCloseFails", config);
        ManagedCursor cursor = ledger.openCursor("test-cursor");
        for (int i = 0; i < 3; i++) {
            ledger.addEntry(String.valueOf(i).getBytes(Encoding));
        }
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.ledgers.size(), 4));
        factory.getEntryCacheManager().clear();
        cursor.readEntries(3).forEach(Entry::release);
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.ledgerCache.size(), 3));

        // Nothing else releases the cached read handles, so the close must release them even if the managed ledger
        // cannot be closed cleanly
        if (fenced) {
            ledger.setFenced();
        } else {
            bkc.failNow(BKException.Code.UnexpectedConditionException);
        }
        assertThatThrownBy(ledger::close).isInstanceOf(ManagedLedgerException.class);
        assertEquals(ledger.ledgerCache.size(), 0);
    }

    @Test
    public void testReadHandleOpenedAfterCloseIsNotCached() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testReadHandleOpenedAfterCloseIsNotCached",
                config);
        ledger.openCursor("test-cursor");
        ledger.addEntry("0".getBytes(Encoding));
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.ledgers.size(), 2));
        long ledgerId = ledger.ledgers.firstKey();
        ledger.close();

        // A read that started before the close can ask for a handle after the cached ones were released
        assertThatThrownBy(() -> ledger.getLedgerHandle(ledgerId).get())
                .hasCauseInstanceOf(ManagedLedgerAlreadyClosedException.class);
        assertEquals(ledger.ledgerCache.size(), 0);
    }

    @Test
    public void testFailedReadHandleDoesNotEvictItsReplacement() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testFailedReadHandleDoesNotEvictItsReplacement",
                config);
        ledger.openCursor("test-cursor");
        ledger.addEntry("0".getBytes(Encoding));
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.ledgers.size(), 2));
        long ledgerId = ledger.ledgers.firstKey();

        ReadHandle failedHandle = ledger.getLedgerHandle(ledgerId).get();
        ledger.invalidateLedgerHandle(failedHandle);
        assertNull(ledger.ledgerCache.get(ledgerId));
        ReadHandle replacement = ledger.getLedgerHandle(ledgerId).get();
        assertNotSame(replacement, failedHandle);

        // Another read that failed on the first handle must not evict the handle that replaced it, which nothing
        // would close then
        ledger.invalidateLedgerHandle(failedHandle);
        assertSame(ledger.ledgerCache.get(ledgerId).get(), replacement);
        ledger.close();
    }

    @DataProvider
    public Object[][] cursorAdvanceFailures() {
        return new Object[][] {
                {new LedgerNotExistException("First non deleted Ledger is not found")},
                {new IllegalStateException("Unexpected cursor state")}
        };
    }

    @Test(dataProvider = "cursorAdvanceFailures")
    public void testLockReleaseWhenTrimLedger(Exception failure) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(1);

        @Cleanup ManagedLedgerImpl ledger =
                spy((ManagedLedgerImpl) factory.open("testLockReleaseWhenTrimLedger", config));
        doThrow(failure).when(ledger).advanceCursorsIfNecessary(any());
        final int entries = 10;
        @Cleanup ManagedCursor cursor = ledger.openCursor("test-cursor" + UUID.randomUUID());
        for (int i = 0; i < entries; i++) {
            ledger.addEntry(String.valueOf(i).getBytes(Encoding));
        }
        List<Entry> entryList = cursor.readEntries(entries);
        entryList.forEach(Entry::release);
        assertEquals(entryList.size(), entries);
        assertEquals(ledger.ledgers.size() - 1, entries);
        assertEquals(ledger.ledgerCache.size() - 1, entries - 1);
        cursor.clearBacklog();
        CompletableFuture<Void> trimPromise = new CompletableFuture<>();
        CompletableFuture<Throwable> callbackFailure = trimPromise.handle((ignored, error) -> {
            assertThat(Thread.holdsLock(ledger)).as("failed trim callback holds the ledger lock").isFalse();
            return error;
        });
        ledger.trimConsumedLedgersInBackground(Futures.NULL_PROMISE);
        ledger.trimConsumedLedgersInBackground(trimPromise);
        // A failed cursor advance leaves the ledgers and their cached handles in place.
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.ledgers.size() - 1, entries);
            assertEquals(ledger.ledgerCache.size() - 1, entries - 1);
        });
        // A second trim can acquire the locks after the first one fails.
        Awaitility.await().untilAsserted(() ->
                verify(ledger, atLeast(2)).advanceCursorsIfNecessary(any()));
        assertThat(callbackFailure.get(5, TimeUnit.SECONDS))
                .as("cursor advance failure received by the trim callback")
                .isSameAs(failure);
    }

    private ManagedLedgerImpl newLedgerForTrim(MetaStore store) {
        ManagedLedgerImpl ledger = new ManagedLedgerImpl(factory, bkc, store,
                defaultConfig(), factory.scheduledExecutor, "trim");
        // Truncate the older ledger while keeping the current one.
        ledger.ledgers.put(1L, new LedgerInfo().setLedgerId(1));
        ledger.ledgers.put(2L, new LedgerInfo().setLedgerId(2));
        return ledger;
    }

    @Test(timeOut = 10000)
    public void testTrimCallbackThenThrow() throws Exception {
        MetaStore store = mock(MetaStore.class);
        Stat version = mock(Stat.class);
        doAnswer(inv -> {
            MetaStoreCallback<Void> cb = inv.getArgument(3);
            cb.operationComplete(null, version);
            cb.operationFailed(new MetaStoreException("late failure"));
            throw new IllegalStateException("after callback");
        }).when(store).asyncUpdateLedgerIds(any(), any(), any(), any());
        @Cleanup ManagedLedgerImpl ledger = newLedgerForTrim(store);
        CompletableFuture<Void> trim = new CompletableFuture<>();
        CompletableFuture<Boolean> callbackHeldLock = trim.thenApply(ignored -> Thread.holdsLock(ledger));
        ledger.internalTrimLedgers(true, trim);
        assertSame(ledger.ledgersStat, version);
        assertThat(ledger.ledgers.keySet()).containsExactly(2L);
        assertExclusiveUnlocked(ledger.metadataMutex);
        assertExclusiveUnlocked(ledger.trimmerMutex);
        assertFalse(callbackHeldLock.get(5, TimeUnit.SECONDS));
    }

    @DataProvider
    public Object[][] trimStoreFailures() {
        return new Object[][] {
                {new IllegalStateException("store threw")},
                {new MetaStoreException("failed write")},
                {new ManagedLedgerException.BadVersionException(
                        new MetadataStoreException.BadVersionException("bad version"))}
        };
    }

    @Test(dataProvider = "trimStoreFailures", timeOut = 10000)
    public void testTrimStoreFailure(Exception failure) throws Exception {
        MetaStore store = mock(MetaStore.class);
        AtomicReference<MetaStoreCallback<Void>> pending = new AtomicReference<>();
        AtomicReference<MetaStoreCallback<ManagedLedgerInfo>> readBack = new AtomicReference<>();
        doAnswer(inv -> {
            readBack.set(inv.getArgument(2));
            return null;
        }).when(store).getManagedLedgerInfo(eq("trim"), eq(false), any());
        AtomicReference<ManagedLedgerInfo> propertyUpdate = new AtomicReference<>();
        doAnswer(inv -> {
            if (failure instanceof RuntimeException) {
                throw failure;
            }
            pending.set(inv.getArgument(3));
            return null;
        }).doAnswer(inv -> {
            propertyUpdate.set(inv.getArgument(1));
            MetaStoreCallback<Void> cb = inv.getArgument(3);
            cb.operationComplete(null, mock(Stat.class));
            return null;
        }).when(store).asyncUpdateLedgerIds(any(), any(), any(), any());
        ManagedLedgerImpl ledger = newLedgerForTrim(store);
        try {
            ledger.ledgers.get(1L).setEntries(2).setSize(20);
            ManagedLedgerImpl.NUMBER_OF_ENTRIES_UPDATER.set(ledger, 2);
            ManagedLedgerImpl.TOTAL_SIZE_UPDATER.set(ledger, 20);
            CompletableFuture<Void> trim = new CompletableFuture<>();
            ledger.internalTrimLedgers(true, trim);
            if (failure instanceof MetaStoreException error) {
                assertThat(trim).isNotDone();
                pending.get().operationFailed(error);
                // A late success must not bypass the pending read-back or release either mutex.
                pending.get().operationComplete(null, mock(Stat.class));
                assertThat(trim).isNotDone();
                assertFalse(ledger.metadataMutex.tryLock());
                assertFalse(ledger.trimmerMutex.tryLock());
                readBack.get().operationComplete(new ManagedLedgerInfo(), mock(Stat.class));
            }
            assertThat(trim.handle((ignored, error) -> error).get(5, TimeUnit.SECONDS)).isSameAs(failure);
            assertExclusiveUnlocked(ledger.metadataMutex);
            assertExclusiveUnlocked(ledger.trimmerMutex);
            assertEquals(ledger.getNumberOfEntries(), 2L);
            assertEquals(ledger.getTotalSize(), 20L);
            if (failure instanceof ManagedLedgerException.BadVersionException) {
                assertEquals(ledger.getState(), ManagedLedgerImpl.State.Fenced);
                assertThat(ledger.ledgers.keySet()).containsExactly(1L, 2L);
                return;
            }

            // A later metadata write must not drop the ledger whose trim failed.
            ledger.setProperty("after-failure", "value");
            assertThat(propertyUpdate.get().getLedgerInfosList()).extracting(LedgerInfo::getLedgerId)
                    .containsExactly(1L, 2L);
        } finally {
            if (!ledger.getState().isFenced()) {
                ledger.close();
            }
        }
    }

    @DataProvider
    public Object[][] trimCandidateLedgerIds() {
        return new Object[][] {{1L}, {2L}};
    }

    @Test(dataProvider = "trimCandidateLedgerIds", timeOut = 10000)
    public void testTrimRollbackPreservesConcurrentLedgerProperty(long ledgerId) throws Exception {
        MetaStore store = mock(MetaStore.class);
        AtomicReference<MetaStoreCallback<Void>> pending = new AtomicReference<>();
        doAnswer(inv -> {
            pending.set(inv.getArgument(3));
            return null;
        }).when(store).asyncUpdateLedgerIds(any(), any(), any(), any());
        doAnswer(inv -> {
            MetaStoreCallback<ManagedLedgerInfo> cb = inv.getArgument(2);
            cb.operationComplete(new ManagedLedgerInfo(), mock(Stat.class));
            return null;
        }).when(store).getManagedLedgerInfo(eq("trim"), eq(false), any());
        @Cleanup ManagedLedgerImpl ledger = spy(newLedgerForTrim(store));
        // Ledger 1 expires, ledger 2 only loses its BookKeeper copy, and ledger 3 is current.
        OffloadPrefixTest.MockLedgerOffloader offloader = new OffloadPrefixTest.MockLedgerOffloader();
        offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(0L);
        ledger.getConfig().setLedgerOffloader(offloader).setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
        ledger.ledgers.get(2L).setTimestamp(ledger.getClock().millis()).setOffloadContext().setComplete(true);
        ledger.ledgers.put(3L, new LedgerInfo().setLedgerId(3));

        CompletableFuture<Void> property = ledger.asyncAddLedgerProperty(ledgerId, "key", "value");
        // Complete the property write after trim has read both candidates but before it takes metadataMutex.
        doAnswer(inv -> {
            pending.getAndSet(null).operationComplete(null, mock(Stat.class));
            return inv.callRealMethod();
        }).when(ledger).isOffloadedNeedsDelete(any(), any());
        CompletableFuture<Void> trim = new CompletableFuture<>();
        ledger.internalTrimLedgers(false, trim);
        property.get(5, TimeUnit.SECONDS);
        MetaStoreException failure = new MetaStoreException("failed trim");
        pending.get().operationFailed(failure);
        assertThat(trim.handle((ignored, error) -> error).get(5, TimeUnit.SECONDS)).isSameAs(failure);
        assertEquals(ledger.asyncGetLedgerProperty(ledgerId, "key").get(5, TimeUnit.SECONDS), "value");
        assertFalse(ledger.ledgers.get(2L).getOffloadContext().isBookkeeperDeleted());
    }

    private static void assertExclusiveUnlocked(CallbackMutex mutex) {
        assertTrue(mutex.tryLock(), "CallbackMutex was not released");
        try {
            assertFalse(mutex.tryLock(), "CallbackMutex permit count exceeded 1");
        } finally {
            mutex.unlock();
        }
    }

    @Test
    public void testRejectedTrimRetryReleasesTrimmerMutex() throws Exception {
        OrderedScheduler scheduler = mock(OrderedScheduler.class);
        RejectedExecutionException rejection = new RejectedExecutionException("Trim retry rejected");
        doThrow(rejection).when(scheduler).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
        @Cleanup ManagedLedgerImpl ledger = new ManagedLedgerImpl(factory, bkc, factory.getMetaStore(),
                defaultConfig(), scheduler, "rejected-trim-retry");
        // The older ledger is eligible for trimming, but the busy metadata mutex forces a retry.
        ledger.ledgers.put(1L, new LedgerInfo().setLedgerId(1));
        ledger.ledgers.put(2L, new LedgerInfo().setLedgerId(2));
        assertThat(ledger.metadataMutex.tryLock()).as("acquire metadata mutex to force a trim retry").isTrue();
        try {
            CompletableFuture<Void> trimPromise = new CompletableFuture<>();
            CompletableFuture<Throwable> callbackFailure = trimPromise.handle((ignored, error) -> {
                assertExclusiveUnlocked(ledger.trimmerMutex);
                return error;
            });
            ledger.trimConsumedLedgersInBackground(true, trimPromise);
            assertThat(callbackFailure.get(5, TimeUnit.SECONDS))
                    .as("retry scheduling rejection received by the trim callback")
                    .isSameAs(rejection);
        } finally {
            ledger.metadataMutex.unlock();
        }
    }

    @Test(timeOut = 20000)
    @SuppressWarnings("unchecked")
    public void testDurableCursorRecoveryConsistentAcrossFailedTrim() throws Exception {
        String name = "trim-cursor-straddling-rollback";
        AtomicBoolean pauseTrimPut = new AtomicBoolean();
        CompletableFuture<Stat> trimPut = new CompletableFuture<>();
        CompletableFuture<Void> cursorSaved = new CompletableFuture<>();
        CompletableFuture<Void> releaseCursor = new CompletableFuture<>();
        FaultInjectionMetadataStore store = spy(metadataStore);
        doAnswer(inv -> pauseTrimPut.compareAndSet(true, false) ? trimPut : inv.callRealMethod())
                .when(store).put(eq("/managed-ledgers/" + name), any(byte[].class), any());
        doAnswer(inv -> {
            CompletableFuture<Stat> actual = (CompletableFuture<Stat>) inv.callRealMethod();
            return actual.thenCompose(stat -> {
                cursorSaved.complete(null);
                return releaseCursor.thenApply(ignored -> stat);
            });
        }).when(store).put(eq("/managed-ledgers/" + name + "/reader"), any(byte[].class), any(), anySet());

        @Cleanup("shutdown") ManagedLedgerFactoryImpl localFactory = new ManagedLedgerFactoryImpl(store, bkc);
        try {
            ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(2)
                    .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
            ManagedLedgerImpl ml = (ManagedLedgerImpl) localFactory.open(name, config);
            Position first = ml.addEntry("zero".getBytes(UTF_8));
            ml.addEntry("one".getBytes(UTF_8));
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> ml.getState() == ManagedLedgerImpl.State.LedgerOpened
                            && ml.getLedgersInfo().size() == 2);
            Position third = ml.addEntry("two".getBytes(UTF_8));
            assertNotEquals(third.getLedgerId(), first.getLedgerId());
            drainExecutor(ml);

            CompletableFuture<Void> trim = new CompletableFuture<>();
            pauseTrimPut.set(true);
            ml.internalTrimLedgers(true, trim);
            assertFalse(pauseTrimPut.get());
            assertFalse(ml.getLedgersInfo().containsKey(first.getLedgerId()));

            CompletableFuture<ManagedCursor> cursorFuture = openCursorAsync(ml, "reader", InitialPosition.Earliest);
            cursorSaved.get(5, TimeUnit.SECONDS);
            assertFalse(cursorFuture.isDone());

            trimPut.completeExceptionally(new MetadataStoreException("trim write failed"));
            assertThatThrownBy(() -> trim.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
            assertTrue(ml.getLedgersInfo().containsKey(first.getLedgerId()));

            releaseCursor.complete(null);
            ManagedCursor cursor = cursorFuture.get(5, TimeUnit.SECONDS);
            assertEquals(cursor.getMarkDeletedPosition(), PositionFactory.create(third.getLedgerId(), -1));
            assertEquals(cursor.getReadPosition(), third);
            assertEquals(cursor.getNumberOfEntries(), 1L);
            assertEquals(cursor.getNumberOfEntriesInBacklog(true), 1L);
            assertEquals(cursor.getNumberOfEntriesInBacklog(false), 1L);

            Position expectedMarkDelete = cursor.getMarkDeletedPosition();
            long expectedEntries = cursor.getNumberOfEntries();
            ml.close();

            @Cleanup("shutdown") ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(store, bkc);
            ManagedLedgerImpl reloaded = (ManagedLedgerImpl) recovery.open(name, config);
            ManagedCursor recovered = reloaded.openCursor("reader");
            assertEquals(recovered.getMarkDeletedPosition(), expectedMarkDelete);
            assertEquals(recovered.getNumberOfEntries(), expectedEntries);
        } finally {
            releaseCursor.complete(null);
            trimPut.completeExceptionally(new MetadataStoreException("cleanup"));
        }
    }

    @DataProvider
    public Object[][] cursorDurabilityModes() {
        return new Object[][] {{true, false}, {false, false}, {true, true}};
    }

    @Test(dataProvider = "cursorDurabilityModes", timeOut = 20000)
    @SuppressWarnings("unchecked")
    public void testEarliestCursorConsistentAcrossFailedTrimWithEmptyCurrentLedger(
            boolean durable, boolean loseOwnership) throws Exception {
        String name = "trim-cursor-empty-current-" + durable + "-" + loseOwnership;
        AtomicBoolean failNextTrimPut = new AtomicBoolean();
        AtomicBoolean delayNextTrimPut = new AtomicBoolean();
        AtomicBoolean delayNextRolloverPut = new AtomicBoolean();
        CompletableFuture<Stat> trimPut = new CompletableFuture<>();
        CompletableFuture<Void> releaseRetryPut = new CompletableFuture<>();
        CompletableFuture<Void> releaseRolloverPut = new CompletableFuture<>();
        FaultInjectionMetadataStore store = spy(metadataStore);
        doAnswer(inv -> {
            if (failNextTrimPut.compareAndSet(true, false)) {
                return trimPut;
            }
            if (delayNextTrimPut.compareAndSet(true, false)) {
                CompletableFuture<Stat> actual = (CompletableFuture<Stat>) inv.callRealMethod();
                return releaseRetryPut.thenCompose(ignored -> actual);
            }
            if (delayNextRolloverPut.compareAndSet(true, false)) {
                CompletableFuture<Stat> actual = (CompletableFuture<Stat>) inv.callRealMethod();
                return releaseRolloverPut.thenCompose(ignored -> actual);
            }
            return inv.callRealMethod();
        }).when(store).put(eq("/managed-ledgers/" + name), any(byte[].class), any());

        @Cleanup("shutdown") ManagedLedgerFactoryImpl localFactory = new ManagedLedgerFactoryImpl(store, bkc);
        try {
            ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(2)
                    .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
            AtomicBoolean owned = new AtomicBoolean(true);
            ManagedLedgerImpl ml = loseOwnership
                    ? openWithOwnershipCheck(localFactory, name, config,
                            () -> CompletableFuture.completedFuture(owned.get()))
                    : (ManagedLedgerImpl) localFactory.open(name, config);
            Position first = ml.addEntry("zero".getBytes(UTF_8));
            Position second = ml.addEntry("one".getBytes(UTF_8));
            // Wait for rollover to create the empty second ledger while lastConfirmedEntry stays in the first ledger.
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> ml.getState() == ManagedLedgerImpl.State.LedgerOpened
                            && ml.getLedgersInfo().size() == 2);
            long secondLedgerId = ml.getLedgersInfo().lastKey();
            assertNotEquals(secondLedgerId, first.getLedgerId());
            drainExecutor(ml);

            CompletableFuture<Void> trim = new CompletableFuture<>();
            failNextTrimPut.set(true);
            ml.internalTrimLedgers(true, trim);
            assertFalse(failNextTrimPut.get());
            assertFalse(ml.getLedgersInfo().containsKey(first.getLedgerId()));

            if (durable) {
                CompletableFuture<ManagedCursor> cursorFuture = openCursorAsync(ml, "reader", InitialPosition.Earliest);
                // A concurrent same-name Latest open must join the reserved Earliest initialization, not overtake it.
                CompletableFuture<ManagedCursor> joiningLatest = openCursorAsync(ml, "reader", InitialPosition.Latest);
                assertFalse(cursorFuture.isDone());
                assertFalse(joiningLatest.isDone());

                owned.set(!loseOwnership);
                trimPut.completeExceptionally(new MetadataStoreException("trim write failed"));
                assertThatThrownBy(() -> trim.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
                assertTrue(ml.getLedgersInfo().containsKey(first.getLedgerId()));

                if (loseOwnership) {
                    for (var pending : List.of(cursorFuture, joiningLatest)) {
                        assertThatThrownBy(() -> pending.get(5, TimeUnit.SECONDS))
                                .hasCauseInstanceOf(ManagedLedgerFencedException.class);
                    }
                    assertFalse(store.exists("/managed-ledgers/" + name + "/reader").get(5, TimeUnit.SECONDS));
                    assertTrue(ml.uninitializedCursors.isEmpty());
                    return;
                }

                ManagedCursor cursor = cursorFuture.get(5, TimeUnit.SECONDS);
                assertSame(joiningLatest.get(5, TimeUnit.SECONDS), cursor);
                Position expectedMarkDelete = PositionFactory.create(first.getLedgerId(), -1);
                assertEquals(cursor.getMarkDeletedPosition(), expectedMarkDelete);
                assertEquals(cursor.getReadPosition(), first);
                assertTrue(cursor.hasMoreEntries());
                assertEquals(cursor.getNumberOfEntries(), 2L);
                assertEquals(cursor.getNumberOfEntriesInBacklog(true), 2L);
                assertEquals(cursor.getNumberOfEntriesInBacklog(false), 2L);
                List<Entry> entries = cursor.readEntries(10);
                try {
                    assertEquals(entries.size(), 2);
                } finally {
                    entries.forEach(Entry::release);
                }

                ml.close();
                @Cleanup("shutdown") ManagedLedgerFactoryImpl recovery = new ManagedLedgerFactoryImpl(store, bkc);
                ManagedLedgerImpl reloaded = (ManagedLedgerImpl) recovery.open(name, config);
                ManagedCursor recovered = reloaded.openCursor("reader");
                assertEquals(recovered.getMarkDeletedPosition(), expectedMarkDelete);
                assertEquals(recovered.getNumberOfEntries(), 2L);

                // Even if the empty current ledger is discarded by a write failure while an in-flight trim succeeds,
                // a deferred durable Earliest cursor still keeps entryId == -1 for compacted topic readers.
                reloaded.deleteCursor("reader");
                drainExecutor(reloaded);
                CompletableFuture<Void> retryTrim = new CompletableFuture<>();
                delayNextTrimPut.set(true);
                reloaded.internalTrimLedgers(true, retryTrim);
                assertFalse(delayNextTrimPut.get());
                CompletableFuture<ManagedCursor> afterTrimFuture =
                        openCursorAsync(reloaded, "after-trim", InitialPosition.Earliest);
                assertFalse(afterTrimFuture.isDone());

                // Gate the replacement ledger's metadata write so the 100ms rollover retry cannot publish it
                // or resend the failed entry before afterTrimFuture runs getFirstPosition() and assertions finish.
                delayNextRolloverPut.set(true);
                bkc.addEntryFailAfter(0, BKException.Code.WriteException);
                reloaded.asyncAddEntry("trigger-empty-rollover".getBytes(UTF_8), new AddEntryCallback() {
                    @Override
                    public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    }

                    @Override
                    public void addFailed(ManagedLedgerException exception, Object ctx) {
                    }
                }, null);
                Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> reloaded.getLedgersInfo().isEmpty());

                releaseRetryPut.complete(null);
                retryTrim.get(5, TimeUnit.SECONDS);
                ManagedCursor afterTrimCursor = afterTrimFuture.get(5, TimeUnit.SECONDS);
                assertTrue(reloaded.getLedgersInfo().isEmpty());
                assertEquals(afterTrimCursor.getMarkDeletedPosition(), expectedMarkDelete);
                assertEquals(afterTrimCursor.getNumberOfEntries(), 0L);
            } else {
                ManagedCursor cursor = ml.newNonDurableCursor(null, "reader", InitialPosition.Earliest, false);
                ManagedCursor explicitCompacted = ml.newNonDurableCursor(PositionFactory.EARLIEST,
                        "explicit-compacted", InitialPosition.Earliest, true);
                // The broker supplies LATEST when a non-durable consumer omits its start message ID.
                ManagedCursor implicitCompacted = ml.newNonDurableCursor(PositionFactory.LATEST,
                        "implicit-compacted", InitialPosition.Earliest, true);

                trimPut.completeExceptionally(new MetadataStoreException("trim write failed"));
                assertThatThrownBy(() -> trim.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
                assertTrue(ml.getLedgersInfo().containsKey(first.getLedgerId()));

                assertEquals(cursor.getMarkDeletedPosition(), second);
                assertEquals(cursor.getReadPosition(), PositionFactory.create(secondLedgerId, 0));
                assertFalse(cursor.hasMoreEntries());
                assertEquals(cursor.getNumberOfEntries(), 0L);
                assertEquals(cursor.getNumberOfEntriesInBacklog(true), 0L);
                assertEquals(cursor.getNumberOfEntriesInBacklog(false), 0L);

                Position expectedCompactedMarkDelete = PositionFactory.create(first.getLedgerId(), -1);
                assertTrue(implicitCompacted.putProperty("prop", 1L));
                assertEquals(implicitCompacted.getProperties().get("prop"), Long.valueOf(1L));
                assertTrue(implicitCompacted.removeProperty("prop"));
                assertFalse(implicitCompacted.getProperties().containsKey("prop"));
                for (ManagedCursor reader : List.of(explicitCompacted, implicitCompacted)) {
                    assertEquals(reader.getMarkDeletedPosition(), expectedCompactedMarkDelete);
                    assertEquals(reader.getReadPosition(), first);
                    Position seekPos = second.getNext();
                    reader.seek(seekPos, true);
                    assertEquals(reader.getReadPosition(), seekPos);
                    reader.rewind(true);
                    assertEquals(reader.getReadPosition(), first);
                    assertEquals(reader.getNumberOfEntriesInBacklog(true), 2L);
                }

                CompletableFuture<Void> retryTrim = new CompletableFuture<>();
                delayNextTrimPut.set(true);
                ml.internalTrimLedgers(true, retryTrim);
                assertFalse(delayNextTrimPut.get());
                ManagedCursor compactedDuringSuccessfulTrim = ml.newNonDurableCursor(PositionFactory.LATEST,
                        "compacted-during-success", InitialPosition.Earliest, true);
                assertEquals(compactedDuringSuccessfulTrim.getMarkDeletedPosition(), expectedCompactedMarkDelete);
                assertEquals(compactedDuringSuccessfulTrim.getReadPosition(), first);
                releaseRetryPut.complete(null);
                retryTrim.get(5, TimeUnit.SECONDS);
                assertFalse(ml.getLedgersInfo().containsKey(first.getLedgerId()));
                Awaitility.await().atMost(5, TimeUnit.SECONDS)
                        .untilAsserted(() -> assertFalse(bkc.getLedgers().contains(first.getLedgerId())));

                Position nextLedgerStart = PositionFactory.create(secondLedgerId, 0);
                for (ManagedCursor reader : List.of(explicitCompacted, implicitCompacted,
                        compactedDuringSuccessfulTrim)) {
                    reader.seek(nextLedgerStart, true);
                    assertEquals(reader.getReadPosition(), nextLedgerStart);
                    reader.rewind(true);
                    assertEquals(reader.getReadPosition(), first);
                }

                Position next = ml.addEntry("two".getBytes(UTF_8));
                assertEquals(next.getLedgerId(), secondLedgerId);
                List<Entry> entries = cursor.readEntries(10);
                try {
                    assertEquals(entries.size(), 1);
                    assertEquals(entries.get(0).getPosition(), next);
                } finally {
                    entries.forEach(Entry::release);
                }
            }
        } finally {
            trimPut.completeExceptionally(new MetadataStoreException("cleanup"));
            releaseRetryPut.complete(null);
            releaseRolloverPut.complete(null);
        }
    }

    @Test(timeOut = 20000)
    public void testCreateCursorFailureCleansUpUninitializedReservation() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(2)
                .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
        @Cleanup ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("create-cursor-failure", config));
        Position first = ledger.addEntry("zero".getBytes(UTF_8));
        ledger.addEntry("one".getBytes(UTF_8));
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .until(() -> ledger.getState() == ManagedLedgerImpl.State.LedgerOpened
                        && ledger.getLedgersInfo().size() == 2);
        drainExecutor(ledger);

        IllegalArgumentException boom = new IllegalArgumentException("rate must be positive");
        doThrow(boom).doCallRealMethod().when(ledger).createCursor(any(), eq("reader"));

        CompletableFuture<ManagedCursor> failedOpen = openCursorAsync(ledger, "reader", InitialPosition.Earliest);
        assertThatThrownBy(() -> failedOpen.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasRootCause(boom);
        assertTrue(ledger.uninitializedCursors.isEmpty());

        // Subsequent trim is not blocked by a leaked uninitializedCursors entry, and same-name open succeeds.
        CompletableFuture<Void> trim = new CompletableFuture<>();
        ledger.internalTrimLedgers(true, trim);
        trim.get(5, TimeUnit.SECONDS);
        assertFalse(ledger.getLedgersInfo().containsKey(first.getLedgerId()));

        ManagedCursor cursor = openCursorAsync(ledger, "reader", InitialPosition.Earliest).get(5, TimeUnit.SECONDS);
        assertNotNull(cursor);
    }

    @Test(timeOut = 20000)
    public void testBackgroundTrimFailureDuringDeleteRemovesAllLedgers() throws Exception {
        String name = "trim-fail-during-delete";
        AtomicBoolean pauseTrimPut = new AtomicBoolean();
        CompletableFuture<Stat> trimPut = new CompletableFuture<>();
        FaultInjectionMetadataStore store = spy(metadataStore);
        doAnswer(inv -> pauseTrimPut.compareAndSet(true, false) ? trimPut : inv.callRealMethod())
                .when(store).put(eq("/managed-ledgers/" + name), any(byte[].class), any());

        @Cleanup("shutdown") ManagedLedgerFactoryImpl localFactory = new ManagedLedgerFactoryImpl(store, bkc);
        try {
            ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(2)
                    .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
            ManagedLedgerImpl ml = (ManagedLedgerImpl) localFactory.open(name, config);
            Position first = ml.addEntry("zero".getBytes(UTF_8));
            ml.addEntry("one".getBytes(UTF_8));
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> ml.getState() == ManagedLedgerImpl.State.LedgerOpened
                            && ml.getLedgersInfo().size() == 2);
            Position third = ml.addEntry("two".getBytes(UTF_8));
            assertNotEquals(third.getLedgerId(), first.getLedgerId());
            drainExecutor(ml);

            CompletableFuture<Void> trim = new CompletableFuture<>();
            config.setRetentionSizeInMB(0);
            pauseTrimPut.set(true);
            ml.internalTrimConsumedLedgers(trim);
            assertFalse(pauseTrimPut.get());
            assertFalse(ml.getLedgersInfo().containsKey(first.getLedgerId()));

            // Start asyncDelete while the background trim's metadata PUT is still in flight, then fail the PUT.
            CompletableFuture<Void> deleteFuture = new CompletableFuture<>();
            ml.asyncDelete(new DeleteLedgerCallback() {
                @Override
                public void deleteLedgerComplete(Object ctx) {
                    deleteFuture.complete(null);
                }

                @Override
                public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                    deleteFuture.completeExceptionally(exception);
                }
            }, null);
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> ml.getState() == ManagedLedgerImpl.State.FencedForDeletion);

            trimPut.completeExceptionally(new MetadataStoreException("background trim write failed"));
            assertThatThrownBy(() -> trim.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);

            deleteFuture.get(5, TimeUnit.SECONDS);
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                    assertTrue(bkc.getLedgers().isEmpty(),
                            "Expected all BookKeeper ledgers deleted, got " + bkc.getLedgers()));
        } finally {
            trimPut.completeExceptionally(new MetadataStoreException("cleanup"));
        }
    }

    private static CompletableFuture<ManagedCursor> openCursorAsync(ManagedLedgerImpl ml, String cursorName,
                                                                    InitialPosition initialPosition) {
        CompletableFuture<ManagedCursor> future = new CompletableFuture<>();
        ml.asyncOpenCursor(cursorName, initialPosition, new OpenCursorCallback() {
            @Override
            public void openCursorComplete(ManagedCursor cursor, Object ctx) {
                future.complete(cursor);
            }

            @Override
            public void openCursorFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private static void drainExecutor(ManagedLedgerImpl ml) throws Exception {
        CompletableFuture<Void> drained = new CompletableFuture<>();
        ml.executor.execute(() -> drained.complete(null));
        drained.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void testCacheInvalidationRejectionDoesNotAbortTrim() throws Exception {
        // The BookKeeper worker rejects the cache invalidation task that doDeleteLedgers submits. The ledger is
        // already removed from memory, so the trim must still update the metadata and delete the ledger.
        OrderedExecutor workerPool = OrderedExecutor.newBuilder().numThreads(1).name("rejecting-bk").build();
        BookKeeper bookKeeper = spy(bkc);
        doReturn(workerPool).when(bookKeeper).getMainWorkerPool();
        ManagedLedgerFactoryImpl rejectingFactory = new ManagedLedgerFactoryImpl(metadataStore, bookKeeper);
        try {
            LedgerHandle trimmedLedger = bkc.createLedger(DigestType.MAC, new byte[0]);
            long trimmedLedgerId = trimmedLedger.getId();
            trimmedLedger.close();
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) rejectingFactory.open("cache-invalidation-rejection",
                    initManagedLedgerConfig(defaultConfig()));
            // The older ledger is eligible for trimming, the current ledger is kept.
            ledger.ledgers.put(trimmedLedgerId, new LedgerInfo().setLedgerId(trimmedLedgerId));
            ledger.entryCache.insert(EntryImpl.create(trimmedLedgerId, 0, "entry".getBytes(Encoding)));
            assertThat(ledger.entryCache.getSize()).isGreaterThan(0);
            workerPool.shutdown();

            // Run the trim inline so the rejection lands on the cache invalidation submission of doDeleteLedgers
            // instead of on the submission of the trim task itself.
            CompletableFuture<Void> trimPromise = new CompletableFuture<>();
            ledger.internalTrimLedgers(true, trimPromise);
            trimPromise.get(5, TimeUnit.SECONDS);

            // The cache is invalidated inline.
            assertThat(ledger.entryCache.getSize()).isEqualTo(0);
            // The ledger is deleted from BookKeeper after the metadata update and the mutexes are released.
            assertThat(ledger.ledgers).doesNotContainKey(trimmedLedgerId);
            Awaitility.await().untilAsserted(() -> assertThatThrownBy(
                    () -> bkc.openLedger(trimmedLedgerId, DigestType.MAC, new byte[0]))
                    .isInstanceOf(BKException.BKNoSuchLedgerExistsException.class));
            assertThat(ledger.trimmerMutex.tryLock()).isTrue();
            ledger.trimmerMutex.unlock();
            assertThat(ledger.metadataMutex.tryLock()).isTrue();
            ledger.metadataMutex.unlock();
        } finally {
            workerPool.shutdownNow();
            try {
                rejectingFactory.shutdownAsync().get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                // The ledger cannot close on its shut down executor.
            }
        }
    }

    @Test
    public void testEmptyTrimCompletesOutsideLedgerLock() throws Exception {
        @Cleanup ManagedLedger ledger = factory.open("empty-trim");
        CompletableFuture<Void> trimPromise = new CompletableFuture<>();
        CompletableFuture<Boolean> callbackHeldLedgerLock = trimPromise.thenApply(ignored -> Thread.holdsLock(ledger));

        ledger.trimConsumedLedgersInBackground(trimPromise);

        assertThat(callbackHeldLedgerLock.get(5, TimeUnit.SECONDS))
                .as("empty trim callback holds the ledger lock").isFalse();
    }

    @Test
    public void testInvalidateReadHandleWhenConsumed() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(1);
        // Verify the read handle should be invalidated when all cursors consumed
        // even if the ledger can not been removed due to the data retention
        config.setRetentionSizeInMB(50);
        config.setRetentionTime(1, TimeUnit.DAYS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testInvalidateReadHandleWhenConsumed", config);
        ManagedCursor cursor = ledger.openCursor("test-cursor");
        ManagedCursor cursor2 = ledger.openCursor("test-cursor2");
        final int entries = 3;
        for (int i = 0; i < entries; i++) {
            ledger.addEntry(String.valueOf(i).getBytes(Encoding));
        }

        // Wait for all ledger rolls to complete before reading. With maxEntriesPerLedger=1 and 3 entries,
        // we expect 4 ledgers (3 closed + 1 current empty). If we read before the last roll completes,
        // the last entry is read from currentLedger directly (not via ledgerCache), causing ledgerCache
        // to have fewer entries than expected.
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.ledgers.size(), 4));

        // clear the cache to avoid flakiness
        factory.getEntryCacheManager().clear();

        final List<Entry> entryList = cursor.readEntries(3);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(entryList.size(), 3);
            assertEquals(ledger.ledgers.size(), 4);
            assertEquals(ledger.ledgerCache.size(), 3);
        });
        cursor.clearBacklog();
        cursor2.clearBacklog();
        ledger.trimConsumedLedgersInBackground(Futures.NULL_PROMISE);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.ledgers.size(), 4);
            assertEquals(ledger.ledgerCache.size(), 0);
        });

        // clear the cache to avoid flakiness
        factory.getEntryCacheManager().clear();

        // Verify the ReadHandle can be reopened.
        ManagedCursor cursor3 = ledger.openCursor("test-cursor3", InitialPosition.Earliest);
        final List<Entry> entryList2 = cursor3.readEntries(3);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(entryList2.size(), 3);
            assertEquals(ledger.ledgerCache.size(), 3);
        });

        cursor3.clearBacklog();
        ledger.trimConsumedLedgersInBackground(Futures.NULL_PROMISE);
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ledger.ledgers.size(), 4);
            assertEquals(ledger.ledgerCache.size(), 0);
        });

        cursor.close();
        cursor2.close();
        cursor3.close();
        ledger.close();
    }

    @Test
    public void testDoNotGetOffloadPoliciesMultipleTimesWhenTrimLedgers() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(1);
        config.setMaxSizePerLedgerMb(1);
        LedgerOffloader ledgerOffloader = mock(NullLedgerOffloader.class);
        OffloadPoliciesImpl offloadPolicies = mock(OffloadPoliciesImpl.class);
        when(ledgerOffloader.getOffloadPolicies()).thenReturn(offloadPolicies);
        when(ledgerOffloader.getOffloadPolicies().getManagedLedgerOffloadThresholdInBytes()).thenReturn(-1L);
        when(ledgerOffloader.getOffloadPolicies().getManagedLedgerOffloadThresholdInSeconds()).thenReturn(-1L);
        when(ledgerOffloader.getOffloadDriverName()).thenReturn("s3");
        config.setLedgerOffloader(ledgerOffloader);
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open(
                "testDoNotGetOffloadPoliciesMultipleTimesWhenTrimLedgers", config));
        doNothing().when(ledger).trimConsumedLedgersInBackground(any(CompletableFuture.class));

        // Retain the data.
        ledger.openCursor("test-cursor");
        final int entries = 10;
        byte[] data = new byte[1024 * 1024];
        for (int i = 0; i < entries; i++) {
            ledger.addEntry(data);
        }
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.ledgers.size(), 11));

        // Set a new offloader to cleanup the execution times of getOffloadPolicies()
        ledgerOffloader = mock(NullLedgerOffloader.class);
        config.setLedgerOffloader(ledgerOffloader);

        ledger.internalTrimConsumedLedgers(Futures.NULL_PROMISE);
        verify(ledgerOffloader, times(1)).isAppendable();
    }

    @Test(timeOut = 30000)
    public void testReadOtherManagedLedgersEntry() throws Exception {
        ManagedLedgerImpl managedLedgerA = (ManagedLedgerImpl) factory.open("my_test_ledger_a",
                initManagedLedgerConfig(defaultConfig()));
        ManagedLedgerImpl managedLedgerB = (ManagedLedgerImpl) factory.open("my_test_ledger_b",
                initManagedLedgerConfig(defaultConfig()));

        Position pa = managedLedgerA.addEntry("dummy-entry-a".getBytes(Encoding));
        Position pb = managedLedgerB.addEntry("dummy-entry-b".getBytes(Encoding));

        // read managedLegerA's entry using managedLedgerA
        CompletableFuture<byte[]> completableFutureA = new CompletableFuture<>();
        managedLedgerA.asyncReadEntry(pa, new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                completableFutureA.complete(entry.getData());
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                completableFutureA.completeExceptionally(exception);
            }
        }, null);

        assertEquals("dummy-entry-a".getBytes(Encoding), completableFutureA.get());

        // read managedLedgerB's entry using managedLedgerA
        CompletableFuture<byte[]> completableFutureB = new CompletableFuture<>();
        managedLedgerA.asyncReadEntry(pb, new ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                completableFutureB.complete(entry.getData());
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                completableFutureB.completeExceptionally(exception);
            }
        }, null);

        try {
            completableFutureB.get();
            Assert.fail();
        } catch (Exception e) {
            assertEquals(e.getCause().getMessage(),
                "Message not found, the ledgerId does not belong to this topic or has been deleted");
        }

        managedLedgerA.close();
        managedLedgerB.close();

    }

    @Test
    public void testCancellationOfScheduledTasks() throws Exception {
        Field timeoutTaskField = ManagedLedgerImpl.class.getDeclaredField("timeoutTask");
        timeoutTaskField.setAccessible(true);
        Field checkLedgerRollTaskField = ManagedLedgerImpl.class.getDeclaredField("checkLedgerRollTask");
        checkLedgerRollTaskField.setAccessible(true);

        ManagedLedgerImpl ledger1 = (ManagedLedgerImpl) factory.open("my_test_ledger_1",
                initManagedLedgerConfig(defaultConfig()));
        ledger1.addEntry("dummy-entry-1".getBytes(Encoding));
        ScheduledFuture<?> timeoutTask1 = (ScheduledFuture<?>) timeoutTaskField.get(ledger1);
        assertNotNull(timeoutTask1);
        assertFalse(timeoutTask1.isDone());
        ScheduledFuture<?> checkLedgerRollTask1 = (ScheduledFuture<?>) checkLedgerRollTaskField.get(ledger1);
        assertNotNull(checkLedgerRollTask1);
        assertFalse(checkLedgerRollTask1.isDone());
        ledger1.close();
        assertTrue(timeoutTask1.isCancelled());
        assertTrue(checkLedgerRollTask1.isCancelled());

        ManagedLedgerImpl ledger2 = (ManagedLedgerImpl) factory.open("my_test_ledger_2",
                initManagedLedgerConfig(defaultConfig()));
        ledger2.addEntry("dummy-entry-2".getBytes(Encoding));
        ScheduledFuture<?> timeoutTask2 = (ScheduledFuture<?>) timeoutTaskField.get(ledger2);
        assertNotNull(timeoutTask2);
        assertFalse(timeoutTask2.isDone());
        ScheduledFuture<?> checkLedgerRollTask2 = (ScheduledFuture<?>) checkLedgerRollTaskField.get(ledger2);
        assertNotNull(checkLedgerRollTask2);
        assertFalse(checkLedgerRollTask2.isDone());
        ledger2.delete();
        assertTrue(timeoutTask2.isCancelled());
        assertTrue(checkLedgerRollTask2.isCancelled());
    }

    @Test
    public void testInactiveLedgerRollOver() throws Exception {
        int inactiveLedgerRollOverTimeMs = 5;
        ManagedLedgerFactoryConfig factoryConf = new ManagedLedgerFactoryConfig();
        @Cleanup("shutdown")
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setInactiveLedgerRollOverTime(inactiveLedgerRollOverTimeMs, TimeUnit.MILLISECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("rollover_inactive", config);
        ManagedCursor cursor = ledger.openCursor("c1");

        List<Long> ledgerIds = new ArrayList<>();

        int totalAddEntries = 5;
        for (int i = 0; i < totalAddEntries; i++) {
            String content = "entry"; // 5 bytes
            ledger.checkInactiveLedgerAndRollOver();
            ledger.addEntry(content.getBytes());
            Thread.sleep(inactiveLedgerRollOverTimeMs * 5);

            ledgerIds.add(ledger.currentLedger.getId());
        }

        Map<Long, PulsarMockLedgerHandle> ledgerMap = bkc.getLedgerMap();
        // skip check last ledger, it should be open
        for (int i = 0; i < ledgerIds.size() - 1; i++) {
            long ledgerId = ledgerIds.get(i);
            LedgerMetadata ledgerMetadata = ledgerMap.get(ledgerId).getLedgerMetadata();
            if (ledgerMetadata != null) {
                assertTrue(ledgerMetadata.isClosed());
            }
        }

        List<LedgerInfo> ledgers = ledger.getLedgersInfoAsList();
        assertEquals(ledgers.size(), totalAddEntries);
        ledger.close();
    }

    @Test
    public void testDontRollOverEmptyInactiveLedgers() throws Exception {
        int inactiveLedgerRollOverTimeMs = 5;
        ManagedLedgerFactoryConfig factoryConf = new ManagedLedgerFactoryConfig();
        @Cleanup("shutdown")
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setInactiveLedgerRollOverTime(inactiveLedgerRollOverTimeMs, TimeUnit.MILLISECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("rollover_inactive", config);
        ManagedCursor cursor = ledger.openCursor("c1");

        long ledgerId = ledger.currentLedger.getId();

        Thread.sleep(inactiveLedgerRollOverTimeMs * 5);
        ledger.checkInactiveLedgerAndRollOver();

        Thread.sleep(inactiveLedgerRollOverTimeMs * 5);
        ledger.checkInactiveLedgerAndRollOver();

        assertEquals(ledger.currentLedger.getId(), ledgerId);

        ledger.close();
    }

    @Test
    public void testDontRollOverInactiveLedgersWhenMetadataServiceInvalid() throws Exception {
        int inactiveLedgerRollOverTimeMs = 5;
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = spy(new ManagedLedgerFactoryImpl(metadataStore, bkc));
        // mock metadata service invalid
        when(factory.isMetadataServiceAvailable()).thenReturn(false);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setInactiveLedgerRollOverTime(inactiveLedgerRollOverTimeMs, TimeUnit.MILLISECONDS);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("rollover_inactive", config);

        long ledgerId = ledger.currentLedger.getId();

        Thread.sleep(inactiveLedgerRollOverTimeMs * 5);
        ledger.checkInactiveLedgerAndRollOver();

        Thread.sleep(inactiveLedgerRollOverTimeMs * 5);
        ledger.checkInactiveLedgerAndRollOver();

        assertEquals(ledger.currentLedger.getId(), ledgerId);

        ledger.close();
    }

    @Test
    public void testOffloadTaskCancelled() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactory factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(2);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);

        OffloadPoliciesImpl offloadPolicies = new OffloadPoliciesImpl();
        offloadPolicies.setManagedLedgerOffloadDriver("mock");
        offloadPolicies.setManagedLedgerOffloadThresholdInBytes(0L);
        LedgerOffloader ledgerOffloader = Mockito.mock(LedgerOffloader.class);
        Mockito.when(ledgerOffloader.getOffloadPolicies()).thenReturn(offloadPolicies);
        Mockito.when(ledgerOffloader.getOffloadDriverName())
                .thenReturn(offloadPolicies.getManagedLedgerOffloadDriver());
        config.setLedgerOffloader(ledgerOffloader);

        CompletableFuture<ReadHandle> readHandle = new CompletableFuture<>();
        readHandle.complete(mock(ReadHandle.class));

        CompletableFuture<Void> offloadFuture = new CompletableFuture<>();
        offloadFuture.complete(null);
        doReturn(offloadFuture).when(ledgerOffloader).offload(any(ReadHandle.class), any(UUID.class),
                any());

        final ManagedLedgerImpl ledgerInit = (ManagedLedgerImpl) factory.open("test-offload-task-close", config);
        final ManagedLedgerImpl ledger = spy(ledgerInit);
        long ledgerId = 3L;
        doReturn(readHandle).when(ledger).getLedgerHandle(ledgerId);
        doReturn(ManagedLedgerImpl.State.Closed).when(ledger).getState();
        ledger.addEntry("dummy-entry-1".getBytes(Encoding));
        ledger.addEntry("dummy-entry-2".getBytes(Encoding));
        ledger.addEntry("dummy-entry-3".getBytes(Encoding));
        ledger.close();

        Awaitility.await().untilAsserted(() -> {
            CompletableFuture<LedgerInfo> ledgerInfo = ledger.getLedgerInfo(ledgerId);
            Assert.assertFalse(ledgerInfo.get(100, TimeUnit.MILLISECONDS).getOffloadContext().isComplete());
        });
    }

    @Test
    public void testGetTheSlowestNonDurationReadPosition() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("test_",
                initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1)
                        .setRetentionTime(-1, TimeUnit.SECONDS)
                        .setRetentionSizeInMB(-1));
        ledger.openCursor("c1");

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes(UTF_8)));
        }

        Assert.assertEquals(ledger.getTheSlowestNonDurationReadPosition(), PositionFactory.LATEST);

        ManagedCursor nonDurableCursor = ledger.newNonDurableCursor(PositionFactory.EARLIEST);

        Assert.assertEquals(ledger.getTheSlowestNonDurationReadPosition(), positions.get(0));

        ledger.deleteCursor(nonDurableCursor.getName());

        Assert.assertEquals(ledger.getTheSlowestNonDurationReadPosition(), PositionFactory.LATEST);

        ledger.close();
    }

    @Test
    public void testGetLedgerMetadata() throws Exception {
        ManagedLedgerImpl managedLedger = (ManagedLedgerImpl) factory.open("testGetLedgerMetadata",
                initManagedLedgerConfig(defaultConfig()));
        long lastLedger = managedLedger.ledgers.lastEntry().getKey();
        managedLedger.getLedgerMetadata(lastLedger);
        Assert.assertFalse(managedLedger.ledgerCache.containsKey(lastLedger));
    }

    @Test
    public void testGetEnsemblesAsync() throws Exception {
        // test getEnsemblesAsync of latest ledger will not open it twice and put it in ledgerCache.
        ManagedLedgerImpl managedLedger = (ManagedLedgerImpl) factory.open("testGetLedgerMetadata",
                initManagedLedgerConfig(defaultConfig()));
        long lastLedger = managedLedger.ledgers.lastEntry().getKey();
        managedLedger.getEnsemblesAsync(lastLedger).join();
        Assert.assertFalse(managedLedger.ledgerCache.containsKey(lastLedger));
    }

    @Test
    public void testInternalStatsUnderReplicated() throws Exception {
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("testInternalStatsUnderReplicated",
                initManagedLedgerConfig(defaultConfig())));
        long ledgerId = ledger.ledgers.lastKey();
        List<BookieId> registered = new ArrayList<>(PulsarMockBookKeeper.getMockEnsemble());
        List<BookieId> withUnregistered = List.of(registered.get(0), registered.get(1),
                new BookieSocketAddress("192.0.2.4", 1234).toBookieId());

        mockEnsembles(ledger, ledgerId, registered, registered);
        assertFalse(ledger.getManagedLedgerInternalStats(true).get().ledgers.get(0).underReplicated);

        mockEnsembles(ledger, ledgerId, registered, withUnregistered);
        assertTrue(ledger.getManagedLedgerInternalStats(true).get().ledgers.get(0).underReplicated);

        mockEnsembles(ledger, ledgerId, withUnregistered, registered);
        assertTrue(ledger.getManagedLedgerInternalStats(true).get().ledgers.get(0).underReplicated);

        ledger.close();
    }

    private static void mockEnsembles(ManagedLedgerImpl ledger, long ledgerId, List<BookieId> olderEnsemble,
                                      List<BookieId> currentEnsemble) {
        LedgerMetadata metadata = LedgerMetadataBuilder.create()
                .withDigestType(DigestType.CRC32C.toApiDigestType())
                .withPassword(new byte[0])
                .withId(ledgerId)
                .newEnsembleEntry(0L, olderEnsemble)
                .newEnsembleEntry(10L, currentEnsemble)
                .build();
        doReturn(CompletableFuture.completedFuture(metadata)).when(ledger).getLedgerMetadata(ledgerId);
    }

    @Test
    public void testIsNoMessagesAfterPos() throws Exception {
        final byte[] data = new byte[]{1, 2, 3};
        final String cursorName = "c1";
        final String mlName = UUID.randomUUID().toString().replaceAll("-", "");
        final ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName,
                initManagedLedgerConfig(defaultConfig()));
        final ManagedCursor managedCursor = ml.openCursor(cursorName);

        // One ledger.
        Position p1 = ml.addEntry(data);
        Position p2 = ml.addEntry(data);
        Position p3 = ml.addEntry(data);
        assertFalse(ml.isNoMessagesAfterPos(p1));
        assertFalse(ml.isNoMessagesAfterPos(p2));
        assertTrue(ml.isNoMessagesAfterPos(p3));
        assertTrue(ml.isNoMessagesAfterPos(PositionFactory.create(p3.getLedgerId(), p3.getEntryId() + 1)));
        assertTrue(ml.isNoMessagesAfterPos(PositionFactory.create(p3.getLedgerId() + 1, -1)));

        // More than one ledger.
        ml.ledgerClosed(ml.currentLedger);
        Position p4 = ml.addEntry(data);
        Position p5 = ml.addEntry(data);
        Position p6 = ml.addEntry(data);
        assertFalse(ml.isNoMessagesAfterPos(p1));
        assertFalse(ml.isNoMessagesAfterPos(p2));
        assertFalse(ml.isNoMessagesAfterPos(p3));
        assertFalse(ml.isNoMessagesAfterPos(p4));
        assertFalse(ml.isNoMessagesAfterPos(p5));
        assertTrue(ml.isNoMessagesAfterPos(p6));
        assertTrue(ml.isNoMessagesAfterPos(PositionFactory.create(p6.getLedgerId(), p6.getEntryId() + 1)));
        assertTrue(ml.isNoMessagesAfterPos(PositionFactory.create(p6.getLedgerId() + 1, -1)));

        // Switch ledger and make the entry id of Last confirmed entry is -1;
        ml.ledgerClosed(ml.currentLedger);
        ml.createLedgerAfterClosed();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml.currentLedgerEntries, 0);
        });
        ml.lastConfirmedEntry = PositionFactory.create(ml.currentLedger.getId(), -1);
        assertFalse(ml.isNoMessagesAfterPos(p5));
        assertTrue(ml.isNoMessagesAfterPos(p6));
        assertTrue(ml.isNoMessagesAfterPos(PositionFactory.create(p6.getLedgerId(), p6.getEntryId() + 1)));
        assertTrue(ml.isNoMessagesAfterPos(PositionFactory.create(p6.getLedgerId() + 1, -1)));

        // Trim ledgers to make there is no entries in ML.
        ml.deleteCursor(cursorName);
        CompletableFuture<Void> future = new CompletableFuture<>();
        ml.trimConsumedLedgersInBackground(true, future);
        future.get();
        assertEquals(ml.ledgers.size(), 1);
        assertEquals(ml.lastConfirmedEntry.getEntryId(), -1);
        assertTrue(ml.isNoMessagesAfterPos(p1));
        assertTrue(ml.isNoMessagesAfterPos(p2));
        assertTrue(ml.isNoMessagesAfterPos(p3));
        assertTrue(ml.isNoMessagesAfterPos(p4));
        assertTrue(ml.isNoMessagesAfterPos(p5));
        assertTrue(ml.isNoMessagesAfterPos(p6));
        assertTrue(ml.isNoMessagesAfterPos(PositionFactory.create(p6.getLedgerId(), p6.getEntryId() + 1)));
        assertTrue(ml.isNoMessagesAfterPos(PositionFactory.create(p6.getLedgerId() + 1, -1)));

        // cleanup.
        ml.close();
    }

    @Test
    public void testGetEstimatedBacklogSize() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(2);
        config.setRetentionTime(-1, TimeUnit.SECONDS);
        config.setRetentionSizeInMB(-1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testGetEstimatedBacklogSize", config);
        List<Position> positions = new ArrayList<>(10);
        for (int i = 0; i < 10; i++) {
            positions.add(ledger.addEntry(new byte[1]));
        }

        Assert.assertEquals(ledger.getEstimatedBacklogSize(PositionFactory.create(-1, -1)), 10);
        Assert.assertEquals(ledger.getEstimatedBacklogSize((positions.get(1))), 8);
        Assert.assertEquals(ledger.getEstimatedBacklogSize((positions.get(9)).getNext()), 0);
        ledger.close();
    }

    @Test
    public void testEstimatedBacklogSizes() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(3);
        config.setRetentionTime(-1, TimeUnit.SECONDS);
        config.setRetentionSizeInMB(-1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("backlogBatch", config);
        List<Position> positions = new ArrayList<>();
        for (int i = 1; i <= 7; i++) {
            positions.add(ledger.addEntry(new byte[i]));
        }

        List<Position> queries = new ArrayList<>();
        queries.add(PositionFactory.create(-1, -1));
        for (Position position : positions) {
            for (long entryId : new long[]{-1, position.getEntryId(), 100}) {
                queries.add(PositionFactory.create(position.getLedgerId(), entryId));
            }
        }
        // Missing ledger IDs retain the insertion-point semantics of the original headMap calculation.
        queries.add(PositionFactory.create(positions.get(0).getLedgerId() - 1, 0));
        Map<Position, Long> estimates = ManagedLedgerBacklogSizeEstimator.estimate(ledger, queries);
        for (Position position : queries) {
            assertEquals(estimates.get(position).longValue(), ledger.getEstimatedBacklogSize(position));
        }
        assertEquals(ManagedLedgerBacklogSizeEstimator.estimate(ledger, List.of(positions.get(0)))
                .get(positions.get(0)).longValue(), ledger.getEstimatedBacklogSize(positions.get(0)));
        assertTrue(ManagedLedgerBacklogSizeEstimator.estimate(ledger, List.of()).isEmpty());
        Map<Position, Long> repeatedEstimates = ManagedLedgerBacklogSizeEstimator.estimate(ledger,
                Arrays.asList(positions.get(6), positions.get(0), positions.get(6)));
        assertEquals(repeatedEstimates.size(), 2);
        assertEquals(repeatedEstimates.get(positions.get(6)).longValue(),
                ledger.getEstimatedBacklogSize(positions.get(6)));
        assertEquals(repeatedEstimates.get(positions.get(0)).longValue(),
                ledger.getEstimatedBacklogSize(positions.get(0)));

        Position current = positions.get(6);
        long oldEstimate = estimates.get(current);
        ledger.addEntry(new byte[8]);
        assertEquals(estimates.get(current).longValue(), oldEstimate);
        assertEquals(ledger.getEstimatedBacklogSize(current), oldEstimate + 8);
        ledger.addEntry(new byte[9]);
        Position nextLedger = ledger.addEntry(new byte[10]);
        assertTrue(nextLedger.getLedgerId() > current.getLedgerId());

        ledger.getConfig().setRetentionTime(0, TimeUnit.SECONDS);
        ledger.getConfig().setRetentionSizeInMB(0);
        Awaitility.await().untilAsserted(() -> {
            CompletableFuture<Void> trimmed = new CompletableFuture<>();
            ledger.trimConsumedLedgersInBackground(trimmed);
            trimmed.join();
            assertFalse(ledger.getLedgersInfo().containsKey(positions.get(0).getLedgerId()));
        });
        // A batch sampled after trimming can still contain positions from ledgers that were removed.
        Map<Position, Long> afterTrim = ManagedLedgerBacklogSizeEstimator.estimate(ledger, queries);
        for (Position position : queries) {
            assertEquals(afterTrim.get(position).longValue(), ledger.getEstimatedBacklogSize(position));
        }
        assertEquals(estimates.get(current).longValue(), oldEstimate);
        ledger.close();
    }

    @DataProvider(name = "backlogBatchLayouts")
    public Object[][] backlogBatchLayouts() {
        List<Object[]> layouts = new ArrayList<>();
        for (int entriesPerLedger : new int[]{1, 2, 5}) {
            for (boolean uniformSize : new boolean[]{false, true}) {
                for (boolean reopen : new boolean[]{false, true}) {
                    layouts.add(new Object[]{entriesPerLedger, uniformSize, reopen});
                }
            }
        }
        return layouts.toArray(new Object[0][]);
    }

    @DataProvider(name = "backlogBatchLedgerSizes")
    public Object[][] backlogBatchLedgerSizes() {
        return new Object[][]{{1}, {2}, {5}};
    }

    @Test(dataProvider = "backlogBatchLayouts", timeOut = 20000)
    public void testEstimatedBacklogSizesAcrossLedgerLayouts(int entriesPerLedger, boolean uniformSize,
                                                            boolean reopen) throws Exception {
        ManagedLedgerConfig config = backlogBatchConfig(entriesPerLedger);
        String name = "backlogBatchLayout-" + entriesPerLedger + "-" + uniformSize + "-" + reopen;
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        try {
            List<ManagedCursor> cursors = new ArrayList<>();
            for (String cursorName : List.of("first", "middle", "last")) {
                cursors.add(ledger.openCursor(cursorName));
            }
            List<Position> positions = new ArrayList<>();
            long totalBytes = 0;
            long gapLedgerId = -1;
            int entryCount = entriesPerLedger * 3 + 1;
            for (int i = 0; i < entryCount; i++) {
                int entrySize = uniformSize ? 11 : (i + 1) * 7;
                positions.add(ledger.addEntry(new byte[entrySize]));
                totalBytes += entrySize;
                if (i == 0) {
                    // Reserve an unrelated BookKeeper ledger ID between data ledgers.
                    LedgerHandle unrelated = bkc.createLedger(DigestType.MAC, new byte[0]);
                    gapLedgerId = unrelated.getId();
                    unrelated.close();
                }
            }
            assertTrue(positions.get(0).getLedgerId() < gapLedgerId);
            assertTrue(gapLedgerId < positions.get(positions.size() - 1).getLedgerId());
            assertFalse(ledger.getLedgersInfo().containsKey(gapLedgerId));
            cursors.get(0).markDelete(positions.get(0));
            cursors.get(1).markDelete(positions.get(entryCount / 2));
            cursors.get(2).markDelete(positions.get(entryCount - 1));

            if (reopen) {
                ledger.close();
                ledger = (ManagedLedgerImpl) factory.open(name, config);
                cursors.clear();
                for (String cursorName : List.of("first", "middle", "last")) {
                    cursors.add(ledger.openCursor(cursorName));
                }
            }

            List<Position> queries = new ArrayList<>(positions);
            for (Position position : positions) {
                queries.add(PositionFactory.create(position.getLedgerId(), -1));
                queries.add(PositionFactory.create(position.getLedgerId(), 100));
            }
            for (ManagedCursor cursor : cursors) {
                queries.add(cursor.getMarkDeletedPosition());
            }
            Position beforeFirst = PositionFactory.create(positions.get(0).getLedgerId() - 1, -1);
            Position afterLast = PositionFactory.create(positions.get(entryCount - 1).getLedgerId() + 1, 0);
            queries.add(beforeFirst);
            queries.add(afterLast);
            queries.add(PositionFactory.create(gapLedgerId, 0));
            queries.add(positions.get(0));
            Collections.reverse(queries);
            List<Position> originalOrder = new ArrayList<>(queries);

            Map<Position, Long> estimates = ManagedLedgerBacklogSizeEstimator.estimate(ledger, queries);
            assertEquals(queries, originalOrder, "Batch estimation must not reorder the caller's positions");
            assertEquals(estimates.size(), new HashSet<>(queries).size());
            assertEquals(estimates.get(beforeFirst).longValue(), totalBytes);
            // Unknown future ledger IDs follow the legacy estimator, whose metadata prefix does not
            // include the current ledger's live size. Its result need not be zero for these positions.
            for (Position query : queries) {
                assertEquals(estimates.get(query).longValue(), ledger.getEstimatedBacklogSize(query),
                        "Estimate at " + query);
            }
            if (uniformSize) {
                assertEstimatedBacklogBytes(ledger, estimates, positions, 11);
            }
        } finally {
            ledger.close();
        }
    }

    @Test(dataProvider = "backlogBatchLedgerSizes", timeOut = 20000)
    public void testEstimatedBacklogSizesAfterCursorAdvanceAndTrim(int entriesPerLedger) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("backlogBatchTrim-" + entriesPerLedger,
                backlogBatchConfig(entriesPerLedger));
        try {
            ManagedCursor slow = ledger.openCursor("slow");
            ManagedCursor fast = ledger.openCursor("fast");
            List<Position> positions = new ArrayList<>();
            for (int i = 0; i < entriesPerLedger * 4 + 1; i++) {
                positions.add(ledger.addEntry(new byte[13]));
            }
            List<Position> queries = new ArrayList<>(positions);
            queries.add(slow.getMarkDeletedPosition());
            queries.add(PositionFactory.create(positions.get(0).getLedgerId(), -1));
            Map<Position, Long> beforeTrim = ManagedLedgerBacklogSizeEstimator.estimate(ledger, queries);
            assertEstimatedBacklogBytes(ledger, beforeTrim, positions, 13);

            slow.markDelete(positions.get(entriesPerLedger * 2 - 1));
            fast.markDelete(positions.get(entriesPerLedger * 3 - 1));
            queries.add(slow.getMarkDeletedPosition());
            queries.add(fast.getMarkDeletedPosition());
            ledger.getConfig().setRetentionTime(0, TimeUnit.SECONDS);
            ledger.getConfig().setRetentionSizeInMB(0);
            Awaitility.await().untilAsserted(() -> {
                CompletableFuture<Void> trimmed = new CompletableFuture<>();
                ledger.trimConsumedLedgersInBackground(trimmed);
                trimmed.get(5, TimeUnit.SECONDS);
                assertFalse(ledger.getLedgersInfo().containsKey(positions.get(0).getLedgerId()));
            });

            Map<Position, Long> afterTrim = ManagedLedgerBacklogSizeEstimator.estimate(ledger, queries);
            assertEstimatedBacklogBytes(ledger, afterTrim, positions, 13);
            for (Position query : queries) {
                assertEquals(afterTrim.get(query).longValue(), ledger.getEstimatedBacklogSize(query),
                        "Estimate after trim at " + query);
            }
            assertEquals(beforeTrim.get(positions.get(0)).longValue(), (positions.size() - 1) * 13L,
                    "A completed batch must not change when ledger metadata is trimmed");
        } finally {
            ledger.close();
        }
    }

    @Test(dataProvider = "backlogBatchLedgerSizes", timeOut = 20000)
    public void testEstimatedBacklogSizesWithPositionsCapturedBeforeRollover(int entriesPerLedger) throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("backlogBatchCaptured-" + entriesPerLedger,
                backlogBatchConfig(entriesPerLedger));
        try {
            ManagedCursor cursor = ledger.openCursor("cursor");
            List<Position> positions = new ArrayList<>();
            for (int i = 0; i < entriesPerLedger; i++) {
                positions.add(ledger.addEntry(new byte[17]));
            }
            List<Position> captured = List.of(cursor.getMarkDeletedPosition(), positions.get(0),
                    positions.get(positions.size() - 1));
            Map<Position, Long> initial = ManagedLedgerBacklogSizeEstimator.estimate(ledger, captured);
            assertEstimatedBacklogBytes(ledger, initial, positions, 17);

            for (int i = 0; i < entriesPerLedger + 1; i++) {
                positions.add(ledger.addEntry(new byte[17]));
            }
            assertTrue(positions.get(positions.size() - 1).getLedgerId() > positions.get(0).getLedgerId());
            cursor.markDelete(positions.get(positions.size() - 1));
            Map<Position, Long> afterRollover = ManagedLedgerBacklogSizeEstimator.estimate(ledger, captured);
            assertEstimatedBacklogBytes(ledger, afterRollover, positions, 17);
            for (Position query : captured) {
                assertEquals(afterRollover.get(query).longValue(), ledger.getEstimatedBacklogSize(query));
                assertEquals(afterRollover.get(query) - initial.get(query), (entriesPerLedger + 1) * 17L);
            }
        } finally {
            ledger.close();
        }
    }

    @Test
    public void testEstimatedBacklogSizesRejectsNullArguments() {
        ManagedLedger ledger = mock(ManagedLedger.class);
        Position position = PositionFactory.create(1, 0);
        assertThatThrownBy(() -> ManagedLedgerBacklogSizeEstimator.estimate(null, List.of(position)))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> ManagedLedgerBacklogSizeEstimator.estimate(ledger, null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> ManagedLedgerBacklogSizeEstimator.estimate(ledger, Arrays.asList((Position) null)))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> ManagedLedgerBacklogSizeEstimator.estimate(ledger, Arrays.asList(position, null)))
                .isInstanceOf(NullPointerException.class);
        assertTrue(ManagedLedgerBacklogSizeEstimator.estimate(ledger, List.of()).isEmpty());
    }

    private ManagedLedgerConfig backlogBatchConfig(int entriesPerLedger) {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(entriesPerLedger);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        config.setRetentionTime(-1, TimeUnit.SECONDS);
        config.setRetentionSizeInMB(-1);
        return config;
    }

    private void assertEstimatedBacklogBytes(ManagedLedgerImpl ledger, Map<Position, Long> estimates,
                                             List<Position> writtenPositions, int entrySize) {
        Set<Long> retainedLedgers = new HashSet<>(ledger.getLedgersInfo().keySet());
        long lastWrittenLedgerId = writtenPositions.get(writtenPositions.size() - 1).getLedgerId();
        for (Map.Entry<Position, Long> estimate : estimates.entrySet()) {
            // Future ledger queries are checked against the legacy estimator rather than actual bytes.
            if (estimate.getKey().getLedgerId() > lastWrittenLedgerId) {
                continue;
            }
            long expectedBytes = writtenPositions.stream()
                    .filter(position -> retainedLedgers.contains(position.getLedgerId()))
                    .filter(position -> position.compareTo(estimate.getKey()) > 0)
                    .count() * entrySize;
            assertEquals(estimate.getValue().longValue(), expectedBytes, "Remaining bytes at " + estimate.getKey());
        }
    }

    @Test
    public void testEstimatedBacklogSizesFallback() {
        ManagedLedger ledger = mock(ManagedLedger.class);
        Position first = PositionFactory.create(1, 0);
        Position second = PositionFactory.create(2, 0);
        when(ledger.getEstimatedBacklogSize(first)).thenReturn(10L);
        when(ledger.getEstimatedBacklogSize(second)).thenReturn(30L);

        Map<Position, Long> estimates = ManagedLedgerBacklogSizeEstimator.estimate(ledger,
                Arrays.asList(first, second, first));

        assertEquals(estimates.size(), 2);
        assertEquals(estimates.get(first).longValue(), 10);
        assertEquals(estimates.get(second).longValue(), 30);
    }

    @Test
    public void testEstimatedBacklogSizesCopiesOnlyQueriedPrefix() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(1);
        config.setRetentionTime(-1, TimeUnit.SECONDS);
        config.setRetentionSizeInMB(-1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("backlogBatchPrefix", config);
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            positions.add(ledger.addEntry(new byte[10]));
        }
        Position first = positions.get(0);
        List<Position> queries = List.of(first, PositionFactory.create(first.getLedgerId(), -1));
        long lastLedgerId = positions.get(19).getLedgerId();
        LedgerInfo original = ledger.getLedgersInfo().get(lastLedgerId);
        LedgerInfo tail = spy(original);
        ledger.getLedgersInfo().put(lastLedgerId, tail);
        try {
            Map<Position, Long> estimates = ManagedLedgerBacklogSizeEstimator.estimate(ledger, queries);
            for (Position position : queries) {
                assertEquals(estimates.get(position).longValue(), ledger.getEstimatedBacklogSize(position));
            }
            verify(tail, never()).getSize();
            verify(tail, never()).getEntries();
        } finally {
            ledger.getLedgersInfo().put(lastLedgerId, original);
            ledger.close();
        }
    }

    @Test
    public void testEstimatedBacklogSizesCalculatesOutsideMonitor() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("backlogBatchMonitor",
                initManagedLedgerConfig(defaultConfig()));
        Position first = ledger.addEntry(new byte[10]);
        ledger.addEntry(new byte[20]);
        long capturedEstimate = ledger.getEstimatedBacklogSize(first);
        Position query = mock(Position.class);
        when(query.getLedgerId()).thenReturn(first.getLedgerId());
        doAnswer(invocation -> {
            assertFalse(Thread.holdsLock(ledger));
            // A write after capture must not change the counters used to calculate this batch.
            ledger.addEntry(new byte[30]);
            return first.getEntryId();
        }).when(query).getEntryId();
        Map<Position, Long> estimates = ManagedLedgerBacklogSizeEstimator.estimate(ledger,
                List.of(query, PositionFactory.create(first.getLedgerId(), -1)));
        assertEquals(estimates.get(query).longValue(), capturedEstimate);
        assertTrue(ledger.getEstimatedBacklogSize(first) > capturedEstimate);
        verify(query).getEntryId();
        ledger.close();
    }

    @Test
    public void testEstimatedBacklogSizesAtEmptyLedgerAfterRollover() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(1);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        config.setRetentionTime(-1, TimeUnit.SECONDS);
        config.setRetentionSizeInMB(-1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("backlogBatchEmptyLedger", config);
        Position confirmed = ledger.addEntry(new byte[10]);
        Awaitility.await().untilAsserted(() -> {
            assertTrue(ledger.currentLedger.getId() > confirmed.getLedgerId());
            assertEquals(ledger.currentLedgerEntries, 0);
        });
        Position emptyLedger = PositionFactory.create(ledger.currentLedger.getId(), -1);
        assertTrue(emptyLedger.compareTo(ledger.lastConfirmedEntry) > 0);
        Map<Position, Long> estimates = ManagedLedgerBacklogSizeEstimator.estimate(ledger,
                List.of(confirmed, emptyLedger));
        assertEquals(estimates.get(emptyLedger).longValue(), 0);
        assertEquals(estimates.get(emptyLedger).longValue(), ledger.getEstimatedBacklogSize(emptyLedger));
        ledger.close();
    }

    @Test(timeOut = 20000)
    public void testEstimatedBacklogSizesWithUnconfirmedAdd() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("backlogBatchUnconfirmedAdd",
                initManagedLedgerConfig(defaultConfig()));
        Position initial = PositionFactory.create(ledger.currentLedger.getId(), -1);
        List<Position> queries = List.of(initial, PositionFactory.create(-1, -1));
        CompletableFuture<Void> responseGate = bkc.addEntryResponseGate();
        CompletableFuture<Position> add = new CompletableFuture<>();
        try {
            ledger.asyncAddEntry(new byte[100], new AddEntryCallback() {
                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    add.complete(position);
                }

                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                    add.completeExceptionally(exception);
                }
            }, null);
            // The positions are fixed before sampling metadata. A pending add can change the live
            // counters without creating a future position that could be paired with the old total.
            Awaitility.await().untilAsserted(() -> {
                assertEquals(ledger.getCurrentLedgerEntries(), 1);
                assertEquals(ledger.getTotalSize(), 0);
                assertFalse(add.isDone());
            });
            Map<Position, Long> estimates = ManagedLedgerBacklogSizeEstimator.estimate(ledger, queries);
            assertEquals(estimates.get(initial).longValue(), ledger.getEstimatedBacklogSize(initial));
            responseGate.complete(null);
            Position confirmed = add.get(5, TimeUnit.SECONDS);
            assertEquals(estimates.get(initial).longValue(), 0);
            Map<Position, Long> afterAdd = ManagedLedgerBacklogSizeEstimator.estimate(ledger,
                    List.of(initial, confirmed));
            assertEquals(afterAdd.get(initial).longValue(), 100);
            assertEquals(afterAdd.get(confirmed).longValue(), 0);
        } finally {
            responseGate.complete(null);
            ledger.close();
        }
    }

    @Test
    public void testDeleteCursorTwice() throws Exception {
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open("ml", initManagedLedgerConfig(defaultConfig()));
        String cursorName = "cursor_1";
        ml.openCursor(cursorName);
        syncRemoveCursor(ml, cursorName);
        syncRemoveCursor(ml, cursorName);
    }

    private void syncRemoveCursor(ManagedLedgerImpl ml, String cursorName){
        CompletableFuture<Void> future = new CompletableFuture<>();
        ml.getStore().asyncRemoveCursor(ml.name, cursorName, new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void result, Stat stat) {
                future.complete(null);
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                future.completeExceptionally(FutureUtil.unwrapCompletionException(e));
            }
        });
        future.join();
    }

    // Deletes of a cursor that overlap, such as the deletes of a subscription that two clients unsubscribe at the same
    // time: the one that finds the cursor being deleted completes with the delete in progress
    @Test
    public void testConcurrentDeleteCursor() throws Exception {
        String mlName = "testConcurrentDeleteCursor";
        String cursorName = "cursor_1";
        CompletableFuture<Void> cursorRemovalGate = new CompletableFuture<>();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(
                gateCursorRemoval(mlName, cursorName, cursorRemovalGate), bkc);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, initManagedLedgerConfig(defaultConfig()));
        ml.openCursor(cursorName);

        CompletableFuture<Void> firstDelete = deleteCursor(ml, cursorName);
        CompletableFuture<Void> secondDelete = deleteCursor(ml, cursorName);
        assertThat(firstDelete).as("the first delete waits for the removal of the cursor").isNotDone();
        assertThat(secondDelete).as("the second delete waits for the first").isNotDone();

        cursorRemovalGate.complete(null);
        assertThat(firstDelete).succeedsWithin(Duration.ofSeconds(10));
        assertThat(secondDelete).succeedsWithin(Duration.ofSeconds(10));
        assertNull(ml.getCursors().get(cursorName));
    }

    // A delete that fails fails the deletes that overlapped it too, and the cursor can be deleted again
    @Test
    public void testConcurrentDeleteCursorFailure() throws Exception {
        String mlName = "testConcurrentDeleteCursorFailure";
        String cursorName = "cursor_1";
        CompletableFuture<Void> cursorRemovalGate = new CompletableFuture<>();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(
                gateCursorRemoval(mlName, cursorName, cursorRemovalGate), bkc);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, initManagedLedgerConfig(defaultConfig()));
        ml.openCursor(cursorName);

        CompletableFuture<Void> firstDelete = deleteCursor(ml, cursorName);
        CompletableFuture<Void> secondDelete = deleteCursor(ml, cursorName);

        cursorRemovalGate.completeExceptionally(new MetadataStoreException("failed"));
        assertThat(firstDelete).failsWithin(Duration.ofSeconds(10)).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(MetaStoreException.class);
        assertThat(secondDelete).failsWithin(Duration.ofSeconds(10)).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(MetaStoreException.class);
        assertNotNull(ml.getCursors().get(cursorName));

        assertThat(deleteCursor(ml, cursorName)).succeedsWithin(Duration.ofSeconds(10));
        assertNull(ml.getCursors().get(cursorName));
    }

    @DataProvider
    public Object[][] cursorRemovalOutcomes() {
        return new Object[][] {{true, false}, {false, false}, {true, true}, {false, true}};
    }

    @Test(dataProvider = "cursorRemovalOutcomes", timeOut = 30000)
    public void testConcurrentDeleteCursorWhenFirstCallbackThrows(boolean success, boolean throwError)
            throws Exception {
        String mlName = "delete-callback-throws-" + success;
        String cursorName = "cursor";
        CompletableFuture<Void> gate = new CompletableFuture<>();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(
                gateCursorRemoval(mlName, cursorName, gate), bkc);
        ManagedLedger ledger = factory.open(mlName, initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor(cursorName);

        DeleteCursorCallback first = mock(DeleteCursorCallback.class);
        DeleteCursorCallback second = mock(DeleteCursorCallback.class);
        Throwable thrown = throwError ? new AssertionError("first callback") : new IllegalStateException("callback");
        doThrow(thrown).when(first).deleteCursorComplete(1);
        doThrow(thrown).when(first).deleteCursorFailed(any(), eq(1));
        ledger.asyncDeleteCursor(cursorName, first, 1);
        ledger.asyncDeleteCursor(cursorName, second, 2);
        verifyNoInteractions(first, second);

        if (success) {
            gate.complete(null);
            verify(first, timeout(5000)).deleteCursorComplete(1);
            verify(second, timeout(5000)).deleteCursorComplete(2);
        } else {
            gate.completeExceptionally(new MetadataStoreException("failed"));
            ArgumentCaptor<MetaStoreException> failure = ArgumentCaptor.forClass(MetaStoreException.class);
            verify(first, timeout(5000)).deleteCursorFailed(failure.capture(), eq(1));
            verify(second, timeout(5000)).deleteCursorFailed(failure.getValue(), 2);
        }
        verifyNoMoreInteractions(first, second);
    }

    @Test(timeOut = 30000)
    public void testConcurrentDeleteCursorWhenLedgerDeleteRetryRejected() throws Exception {
        String name = "delete-ledger-retry-rejected";
        String cursorName = "cursor";
        CompletableFuture<Void> response = new CompletableFuture<>();
        FaultInjectionMetadataStore store = spy(metadataStore);
        doReturn(response).when(store).delete(eq("/managed-ledgers/" + name + "/" + cursorName), any());
        BookKeeper client = spy(bkc);
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(store, client);
        factory.setShutdownLedgerCloseTimeoutMillis(100);
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, defaultConfig());
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
            cursor.markDelete(ledger.addEntry(new byte[] {1}));
            long ledgerId = cursor.cursorLedger.getId();
            CompletableFuture<Void> first = deleteCursor(ledger, cursorName);
            CompletableFuture<Void> second = deleteCursor(ledger, cursorName);
            factory.shutdown();

            // A closed BookKeeper client fails the ledger delete inline. The retry scheduler has stopped.
            doAnswer(inv -> {
                AsyncCallback.DeleteCallback callback = inv.getArgument(1);
                callback.deleteComplete(BKException.Code.ClientClosedException, inv.getArgument(2));
                return null;
            }).when(client).asyncDeleteLedger(eq(ledgerId), any(), any());
            response.complete(null);
            CompletableFuture.allOf(first, second).get(5, TimeUnit.SECONDS);
            verify(client).asyncDeleteLedger(eq(ledgerId), any(), any());
            assertThat(ledger.getCursors().get(cursorName)).isNull();
        } finally {
            response.complete(null);
            if (!factory.getScheduledExecutor().isShutdown()) {
                factory.shutdown();
            }
        }
    }

    @Test(timeOut = 30000)
    public void testConcurrentDeleteCursorWhenTrimRejected() throws Exception {
        String mlName = "delete-trim-rejected";
        String cursorName = "cursor";
        CompletableFuture<Void> gate = new CompletableFuture<>();
        @Cleanup("shutdownNow")
        OrderedExecutor worker = OrderedExecutor.newBuilder().numThreads(1).name("rejecting-bk").build();
        BookKeeper bookKeeper = spy(bkc);
        doReturn(worker).when(bookKeeper).getMainWorkerPool();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(
                gateCursorRemoval(mlName, cursorName, gate), bookKeeper);
        factory.setShutdownLedgerCloseTimeoutMillis(100);
        ManagedLedger ledger = factory.open(mlName, initManagedLedgerConfig(defaultConfig()));
        ledger.openCursor(cursorName);

        DeleteCursorCallback first = mock(DeleteCursorCallback.class);
        DeleteCursorCallback second = mock(DeleteCursorCallback.class);
        ledger.asyncDeleteCursor(cursorName, first, 1);
        ledger.asyncDeleteCursor(cursorName, second, 2);
        // Deliver the successful delete response after the BookKeeper worker stops accepting trim tasks.
        worker.shutdown();
        gate.complete(null);
        verify(first, timeout(5000)).deleteCursorComplete(1);
        verify(second, timeout(5000)).deleteCursorComplete(2);
        verifyNoMoreInteractions(first, second);
    }

    @Test(timeOut = 30000)
    public void testConcurrentDeleteCursorDoesNotRemoveReopenedCursor() throws Exception {
        String name = "overlapping-delete-recreate";
        String cursorName = "cursor";
        String path = "/managed-ledgers/" + name + "/" + cursorName;
        FaultInjectionMetadataStore store = spy(metadataStore);
        CompletableFuture<Void> lateResponse = new CompletableFuture<>();
        Mockito.doCallRealMethod().doReturn(lateResponse).when(store).delete(eq(path), any());
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(store, bkc);
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open(name, defaultConfig()));
        doAnswer(inv -> spy((ManagedCursorImpl) inv.callRealMethod())).when(ledger).createCursor(any(), eq(cursorName));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
        assertThat(cursor.cursorLedger).isNull();

        DeleteCursorCallback second = mock(DeleteCursorCallback.class);
        doAnswer(inv -> {
            Object result = inv.callRealMethod();
            // With no cursor ledger to delete, cleanup has already set DeletingFailed while the cursor is listed.
            ledger.asyncDeleteCursor(cursorName, second, null);
            return result;
        }).doCallRealMethod().when(cursor).asyncDeleteCursorLedger();
        deleteCursor(ledger, cursorName).get(5, TimeUnit.SECONDS);
        ManagedCursor reopened = ledger.openCursor(cursorName);
        assertThat(reopened).isNotSameAs(cursor);

        // A duplicate removal would see the missing node and return after the new cursor was registered.
        lateResponse.completeExceptionally(new MetadataStoreException.NotFoundException());
        verify(second, timeout(5000)).deleteCursorComplete(null);
        verifyNoMoreInteractions(second);
        assertThat(ledger.getCursors().get(cursorName)).isSameAs(reopened);
        verify(store).delete(eq(path), any());
    }

    // A metadata store whose first removal of the cursor completes once the gate does
    private FaultInjectionMetadataStore gateCursorRemoval(String mlName, String cursorName,
                                                          CompletableFuture<Void> gate) {
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        // The cursor is only removed once the gate opens: if the gate fails, the cursor still exists
        doAnswer(inv -> gate.thenCompose(__ -> metadataStore.delete(inv.getArgument(0), inv.getArgument(1))))
                .doCallRealMethod().when(spyStore).delete(eq("/managed-ledgers/" + mlName + "/" + cursorName), any());
        return spyStore;
    }

    private static CompletableFuture<Void> deleteCursor(ManagedLedgerImpl ml, String cursorName) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        ml.asyncDeleteCursor(cursorName, new DeleteCursorCallback() {
            @Override
            public void deleteCursorComplete(Object ctx) {
                future.complete(null);
            }

            @Override
            public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    @Test
    public void testNonDurableCursorCreateForInactiveLedger() throws Exception {
        String mlName = "testLedgerInfoMetaCorrectIfAddEntryTimeOut";
        BookKeeper spyBookKeeper = spy(bkc);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(metadataStore, spyBookKeeper);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setInactiveLedgerRollOverTime(10, TimeUnit.MILLISECONDS);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, config);
        ml.addEntry("entry".getBytes(UTF_8));

        MutableBoolean isRolledOver = new MutableBoolean(false);
        retryStrategically((test) -> {
            if (isRolledOver.booleanValue()) {
                return true;
            }
            isRolledOver.setValue(ml.checkInactiveLedgerAndRollOver());
            return isRolledOver.booleanValue();
        }, 5, 1000);
        assertTrue(isRolledOver.booleanValue());

        Position position = PositionFactory.create(-1L, -1L);
        assertNotNull(ml.newNonDurableCursor(position));
    }

    @Test(timeOut = 60 * 1000)
    public void testCreateDataLedgerTimeout() throws Exception {
        String mlName = UUID.randomUUID().toString();
        ManagedLedgerFactoryImpl factory = null;
        ManagedLedger ml = null;
        try {
            factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
            ManagedLedgerConfig config = defaultConfig();
            config.setMetadataOperationsTimeoutSeconds(1);
            bkc.delay(10 * 1000);
            ml = factory.open(mlName, config);
            fail("Should get a timeout ex");
        } catch (ManagedLedgerException ex) {
            assertTrue(ex.getMessage().contains("timeout"));
        } finally {
            // cleanup.
            if (ml != null) {
                ml.delete();
            }
            if (factory != null) {
                factory.shutdown();
            }
        }
    }

    /***
     * When a ML tries to create a ledger, it will create a delay task to check if the ledger create request is timeout.
     * But we should guarantee that the delay task should be canceled after the ledger create request responded.
     */
    @Test
    public void testNoOrphanScheduledTasksAfterCloseML() throws Exception {
        String mlName = UUID.randomUUID().toString();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMetadataOperationsTimeoutSeconds(3600);

        // Calculate pending task count.
        long pendingTaskCountBefore = calculatePendingTaskCount(factory.getScheduledExecutor());
        // Trigger create & close ML 1000 times.
        for (int i = 0; i < 1000; i++) {
            ManagedLedger ml = factory.open(mlName, config);
            ml.close();
        }
        // Verify there is no orphan scheduled task.
        long pendingTaskCountAfter = calculatePendingTaskCount(factory.getScheduledExecutor());
        // Maybe there are other components also appended scheduled tasks, so leave 100 tasks to avoid flaky.
        assertTrue(pendingTaskCountAfter - pendingTaskCountBefore < 100);
    }

    /**
     * Calculate how many pending tasks in {@link OrderedScheduler}.
     */
    private long calculatePendingTaskCount(OrderedScheduler orderedScheduler) {
        ExecutorService[] threads = WhiteboxImpl.getInternalState(orderedScheduler, "threads");
        long taskCounter = 0;
        for (ExecutorService thread : threads) {
            BoundedScheduledExecutorService boundedScheduledExecutorService =
                    WhiteboxImpl.getInternalState(thread, "delegate");
            BlockingQueue<Runnable> queue =  WhiteboxImpl.getInternalState(boundedScheduledExecutorService, "queue");
            for (Runnable r : queue) {
                if (r instanceof FutureTask) {
                    FutureTask<?> futureTask = (FutureTask<?>) r;
                    if (!futureTask.isCancelled() && !futureTask.isDone()) {
                        taskCounter++;
                    }
                } else {
                    taskCounter++;
                }
            }
        }
        return taskCounter;
    }

    @Test
    public void testNoCleanupOffloadLedgerWhenMetadataExceptionHappens() throws Exception {
        ManagedLedgerConfig config = spy(defaultConfig());
        ManagedLedgerImpl ml = spy((ManagedLedgerImpl) factory.open("testNoCleanupOffloadLedger", config));

        // mock the ledger offloader
        LedgerOffloader ledgerOffloader = mock(NullLedgerOffloader.class);
        when(config.getLedgerOffloader()).thenReturn(ledgerOffloader);
        when(ledgerOffloader.getOffloadDriverName()).thenReturn("mock");

        // There will have two put call to the metadata store, the first time is prepare the offload.
        // And the second is the complete the offload. This case is testing when completing the offload,
        // the metadata store meets an exception.
        AtomicInteger metadataPutCallCount = new AtomicInteger(0);
        metadataStore.failConditional(new MetadataStoreException.BadVersionException("mock completion error"),
            (key, value) -> key.equals(FaultInjectionMetadataStore.OperationType.PUT)
                && metadataPutCallCount.incrementAndGet() == 2);

        // prepare the arguments for the offloadLoop method
        CompletableFuture<Position> future = new CompletableFuture<>();
        Queue<LedgerInfo> ledgersToOffload = new LinkedList<>();
        LedgerInfo ledgerInfo = new LedgerInfo().setLedgerId(1).setEntries(10);
        ledgersToOffload.add(ledgerInfo);
        Position firstUnoffloaded = PositionFactory.create(1, 0);
        Optional<Throwable> firstError = Optional.empty();

        // mock the read handle to make the offload successful
        CompletableFuture<ReadHandle> readHandle = new CompletableFuture<>();
        readHandle.complete(mock(ReadHandle.class));
        when(ml.getLedgerHandle(eq(ledgerInfo.getLedgerId()))).thenReturn(readHandle);
        when(ledgerOffloader.offload(any(), any(), anyMap())).thenReturn(CompletableFuture.completedFuture(null));

        ml.ledgers.put(ledgerInfo.getLedgerId(), ledgerInfo);

        // do the offload
        ml.offloadLoop(future, ledgersToOffload, firstUnoffloaded, firstError);

        // A BadVersionException is not retried: the managed ledger is fenced and the offload fails
        try {
            future.join();
            fail("The offload should fail");
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof ManagedLedgerException);
        }
        assertTrue(ml.getState().isFenced());
        // the update that completes the offload was not applied
        assertFalse(ml.ledgers.get(ledgerInfo.getLedgerId()).getOffloadContext().isComplete());

        // the ledger deletion shouldn't happen
        verify(ledgerOffloader, times(0))
            .deleteOffloaded(eq(ledgerInfo.getLedgerId()), any(), anyMap());
    }


    @DataProvider(name = "closeLedgerByAddEntry")
    public Object[][] closeLedgerByAddEntry() {
        return new Object[][] {{Boolean.TRUE}, {Boolean.FALSE}};
    }

    @Test(dataProvider = "closeLedgerByAddEntry")
    public void testDeleteCurrentLedgerWhenItIsClosed(boolean closeLedgerByAddEntry) throws Exception {
        // Setup: Open a manageLedger with one initial entry.
        ManagedLedgerConfig config = defaultConfig();
        initManagedLedgerConfig(config);
        config.setMaxEntriesPerLedger(10);
        ManagedLedgerImpl ml = spy((ManagedLedgerImpl) factory.open("testDeleteCurrentLedgerWhenItIsClosed",
                config));
        assertEquals(ml.ledgers.size(), 1);
        ml.addEntry(new byte[4]);
        // Act: Trigger the rollover of the current ledger.
        long currentLedgerID = ml.currentLedger.getId();
        ml.config.setMaximumRolloverTime(10, TimeUnit.MILLISECONDS);
        Thread.sleep(10);
        if (closeLedgerByAddEntry) {
            // Detect the current ledger is full before written entry and close the ledger after writing completely.
            ml.addEntry(new byte[4]);
        } else {
            // Detect the current ledger is full by the timed task. (Imitate: the timed task `checkLedgerRollTask` call
            // `rollCurrentLedgerIfFull` periodically).
            ml.rollCurrentLedgerIfFull();
        }
        // wait the new ledger create
        Awaitility.await().untilAsserted(() -> assertEquals(ml.ledgers.size(), 2));

        // Act: Trigger trimming to delete the previous current ledger.
        ml.internalTrimLedgers(false, Futures.NULL_PROMISE);
        // Verify: A new ledger will be opened after the current ledger is closed and the previous current ledger can be
        // deleted.
        Awaitility.await().untilAsserted(() -> {
            assertEquals(ml.state, ManagedLedgerImpl.State.LedgerOpened);
            assertEquals(ml.ledgers.size(), 1);
            assertNotEquals(currentLedgerID, ml.currentLedger.getId());
            assertEquals(ml.currentLedgerEntries, 0);
        });
    }

    @Test
    public void testSetLedgerProperty() throws Exception {
        testSetLedgerProperty0("testSetLedgerProperty");
    }


    private ManagedLedger testSetLedgerProperty0(String name) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(2);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(name, config);
        ml.addEntry("entry-1".getBytes());
        long firstLedger = ml.ledgers.firstKey();
        ml.asyncAddLedgerProperty(firstLedger, "key1", "value1").join();
        ml.addEntry("entry-2".getBytes());
        ml.addEntry("entry-3".getBytes());
        long lastLedger = ml.ledgers.lastKey();
        ml.asyncAddLedgerProperty(lastLedger, "key2", "value2").join();

        Assert.assertNotEquals(firstLedger, lastLedger);
        LedgerInfo firstLedgerInfo = ml.ledgers.get(firstLedger);
        Assert.assertEquals(firstLedgerInfo.getEntries(), 2);

        ml.asyncAddLedgerProperty(firstLedger, "key3", "value3").join();
        ml.asyncAddLedgerProperty(lastLedger, "key4", "value4").join();

        Assert.assertEquals(ml.asyncGetLedgerProperty(firstLedger, "key1").join(), "value1");
        Assert.assertEquals(ml.asyncGetLedgerProperty(firstLedger, "key3").join(), "value3");
        Assert.assertEquals(ml.asyncGetLedgerProperty(lastLedger, "key2").join(), "value2");
        Assert.assertEquals(ml.asyncGetLedgerProperty(lastLedger, "key4").join(), "value4");
        return ml;
    }

    @Test
    public void testRemoveLedgerProperty() throws Exception {
        ManagedLedger ml = testSetLedgerProperty0("testRemoveLedgerProperty");

        long firstLedger = ml.getLedgersInfo().firstKey();
        long lastLedger = ml.getLedgersInfo().lastKey();

        ml.asyncRemoveLedgerProperty(firstLedger, "key1").get();
        ml.asyncRemoveLedgerProperty(lastLedger, "key2").get();

        Assert.assertEquals(ml.getLedgersInfo().get(firstLedger).getPropertiesCount(), 1);
        Assert.assertEquals(ml.getLedgersInfo().get(lastLedger).getPropertiesCount(), 1);

        ml.asyncRemoveLedgerProperty(firstLedger, "key3").get();
        ml.asyncRemoveLedgerProperty(lastLedger, "key4").get();
        Assert.assertEquals(ml.getLedgersInfo().get(firstLedger).getPropertiesCount(), 0);
        Assert.assertEquals(ml.getLedgersInfo().get(lastLedger).getPropertiesCount(), 0);
    }

    /**
     * Reopening a managed ledger rebuilds the last ledger's LedgerInfo from BookKeeper
     * (the znode stat is stale while the ledger is the current writing ledger). The rebuild
     * must only refresh entries/size/timestamp and preserve the fields already persisted in
     * the znode -- per-ledger properties and the offload context.
     *
     * <p>Before the fix, the rebuild created the LedgerInfo from scratch, dropping properties
     * and offloadContext; the loss was then persisted by the ledger-ids rewrite in
     * initializeBookKeeper.
     */
    @Test(timeOut = 20000)
    public void testLedgerPropertiesAndOffloadContextPreservedAfterReopen() throws Exception {
        String name = "testLedgerPropertiesAndOffloadContextPreservedAfterReopen";
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(name, initManagedLedgerConfig(defaultConfig()));

        // One entry before tagging the ledger, so BK is already ahead of the znode stat.
        ml.addEntry("entry-1".getBytes(Encoding));
        long lastLedger = ml.ledgers.lastKey();

        // Simulate a ledger that has been offloaded: inject the offload context into the
        // in-memory info, then persist it together with a ledger property.
        LedgerInfo infoWithOffload = new LedgerInfo().setLedgerId(lastLedger);
        infoWithOffload.setOffloadContext().setUidMsb(11L).setUidLsb(22L).setComplete(true);
        ml.ledgers.put(lastLedger, infoWithOffload);
        ml.asyncAddLedgerProperty(lastLedger, "key1", "value1").join();

        // Write more entries after the property write: BK entries/size now lead the znode stat.
        ml.addEntry("entry-2".getBytes(Encoding));
        ml.addEntry("entry-3".getBytes(Encoding));
        ml.close();

        // Reopen: initialize() refreshes the last ledger's stats from BookKeeper.
        ManagedLedgerImpl mlReopened = (ManagedLedgerImpl) factory.open(name,
                initManagedLedgerConfig(defaultConfig()));
        LedgerInfo info = mlReopened.ledgers.get(lastLedger);
        Assert.assertNotNull(info);

        // entries/size reflect all the writes recorded by BookKeeper
        Assert.assertEquals(info.getEntries(), 3L);
        Assert.assertEquals(info.getSize(),
                (long) "entry-1".getBytes(Encoding).length + "entry-2".getBytes(Encoding).length
                        + "entry-3".getBytes(Encoding).length);

        // properties are preserved
        Assert.assertEquals(info.getPropertiesCount(), 1);
        Assert.assertEquals(mlReopened.asyncGetLedgerProperty(lastLedger, "key1").join(), "value1");

        // offload context is preserved
        Assert.assertTrue(info.hasOffloadContext());
        Assert.assertEquals(info.getOffloadContext().getUidMsb(), 11L);
        Assert.assertEquals(info.getOffloadContext().getUidLsb(), 22L);
        Assert.assertTrue(info.getOffloadContext().isComplete());
        mlReopened.close();
    }

    /**
     * Regression: reopening a managed ledger whose last ledger has no properties behaves as
     * before -- stats are refreshed from BookKeeper and no properties/offload context appear.
     */
    @Test(timeOut = 20000)
    public void testLastLedgerStatsRefreshedAfterReopenWithoutProperties() throws Exception {
        String name = "testLastLedgerStatsRefreshedAfterReopenWithoutProperties";
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(name, initManagedLedgerConfig(defaultConfig()));
        ml.addEntry("entry-1".getBytes(Encoding));
        ml.addEntry("entry-2".getBytes(Encoding));
        long lastLedger = ml.ledgers.lastKey();
        ml.close();

        ManagedLedgerImpl mlReopened = (ManagedLedgerImpl) factory.open(name,
                initManagedLedgerConfig(defaultConfig()));
        LedgerInfo info = mlReopened.ledgers.get(lastLedger);
        Assert.assertNotNull(info);
        Assert.assertEquals(info.getEntries(), 2L);
        Assert.assertEquals(info.getSize(), (long) "entry-1".getBytes(Encoding).length * 2);
        Assert.assertEquals(info.getPropertiesCount(), 0);
        Assert.assertFalse(info.hasOffloadContext());
        mlReopened.close();
    }

    /**
     * Verifies that a ledger-property write whose metadata-store callback completes AFTER the ledger
     * has been closed does not regress the closed ledger's entries.
     *
     * <p>The transform callback in {@code tryTransformLedgerInfo} previously did a blind
     * {@code ledgers.put(ledgerId, newInfo)}, where {@code newInfo} carried the entry count captured at
     * transform time (before the close). If the ledger filled and {@code ledgerClosed} updated the
     * in-memory entry count in the meantime, the callback overwrote it with the stale pre-close value.
     * The fix merges instead, keeping the transform's properties but taking entries/size/timestamp
     * from the current in-memory value.
     */
    @Test
    public void testLedgerPropertyWriteDoesNotRegressEntriesAfterConcurrentClose() throws Exception {
        final String mlName = "testLedgerPropertyWriteDoesNotRegressEntriesAfterConcurrentClose";
        final String mlPath = "/managed-ledgers/" + mlName;
        final String key = "k";
        final String value = "v";

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(2);

        // Gate that delays completion of the property write's managed-ledger PUT (and therefore its
        // transform callback) until the ledger has been closed. We must NOT block inside the spy:
        // asyncUpdateLedgerIds runs while the managed-ledger monitor is held, so blocking would
        // deadlock addEntry. Instead we return a future that completes only after releaseGate.
        CompletableFuture<Void> releaseGate = new CompletableFuture<>();
        AtomicBoolean interceptNextPut = new AtomicBoolean(false);
        CountDownLatch putIntercepted = new CountDownLatch(1);

        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(inv -> {
            if (mlPath.equals(inv.getArgument(0)) && interceptNextPut.compareAndSet(true, false)) {
                putIntercepted.countDown();
                @SuppressWarnings("unchecked")
                CompletableFuture<Stat> real = (CompletableFuture<Stat>) inv.callRealMethod();
                CompletableFuture<Stat> gated = new CompletableFuture<>();
                // Forward the real result to `gated` only once `releaseGate` is completed.
                real.whenComplete((stat, ex) -> releaseGate.whenComplete((ignored, ignoredEx) -> {
                    if (ex != null) {
                        gated.completeExceptionally(ex);
                    } else {
                        gated.complete(stat);
                    }
                }));
                return gated;
            }
            return inv.callRealMethod();
        }).when(spyStore).put(eq(mlPath), any(byte[].class), any());

        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, config);
        try {
            ml.addEntry("e1".getBytes()); // ledger X: 1 entry, not yet full
            final long x = ml.currentLedger.getId();

            // Kick off the property write; its managed-ledger PUT is intercepted and held open.
            interceptNextPut.set(true);
            CompletableFuture<Void> prop = ml.asyncAddLedgerProperty(x, key, value);
            Assert.assertTrue(putIntercepted.await(5, TimeUnit.SECONDS));

            // Fill ledger X -> ledgerClosed(X) updates the in-memory entries/size/timestamp to the
            // closed values.
            ml.addEntry("e2".getBytes());
            Awaitility.await().atMost(Duration.ofSeconds(5))
                    .untilAsserted(() -> Assert.assertEquals(2L, ml.getLedgersInfo().get(x).getEntries()));
            long closedSize = ml.getLedgersInfo().get(x).getSize();
            long closedTimestamp = ml.getLedgersInfo().get(x).getTimestamp();

            // Now let the property write's callback run: it must merge, not overwrite, the closed values.
            releaseGate.complete(null);
            prop.get();

            LedgerInfo info = ml.getLedgersInfo().get(x);
            // Without the merge fix entries regressed to 0 (captured before the close); size/timestamp
            // were likewise clobbered by the stale snapshot.
            Assert.assertEquals(2L, info.getEntries());
            Assert.assertEquals(closedSize, info.getSize());
            Assert.assertEquals(closedTimestamp, info.getTimestamp());
            Assert.assertEquals(value, ml.asyncGetLedgerProperty(x, key).get());
        } finally {
            releaseGate.complete(null); // never leave the gated PUT dangling
            ml.close();
            factory.shutdown();
        }
    }

    /**
     * Verifies the no-concurrent-close path: when a property write completes on a still-open current
     * ledger, the transform's merge must preserve the unset (not present) lightproto optional fields
     * {@code entries}/{@code size}/{@code timestamp} rather than converting them into
     * explicitly-present zeros.
     */
    @Test
    public void testLedgerPropertyWritePreservesUnsetFieldPresenceOnOpenLedger() throws Exception {
        final String mlName = "testLedgerPropertyWritePreservesUnsetFieldPresenceOnOpenLedger";

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(2);

        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, config);
        try {
            ml.addEntry("e1".getBytes()); // current ledger X is still open: entries/size unset
            final long x = ml.currentLedger.getId();

            // No concurrent close: the property write completes while the ledger is still open.
            ml.asyncAddLedgerProperty(x, "k", "v").get();

            LedgerInfo info = ml.getLedgersInfo().get(x);
            // A newly created current ledger has no entries/size yet; the merge must not convert
            // those unset optional fields into explicitly-present zeros.
            Assert.assertFalse(info.hasEntries());
            Assert.assertFalse(info.hasSize());
            Assert.assertEquals("v", ml.asyncGetLedgerProperty(x, "k").get());
        } finally {
            ml.close();
            factory.shutdown();
        }
    }

    /**
     * Verifies that the corrected entries/size/timestamp survive a restart: after the
     * concurrent-close merge fixes the in-memory values, a subsequent ledger-list persist durably
     * records them, and reopening the managed ledger reads them back.
     */
    @Test
    public void testLedgerPropertyWriteCorrectedValuesSurviveReopen() throws Exception {
        final String mlName = "testLedgerPropertyWriteCorrectedValuesSurviveReopen";
        final String mlPath = "/managed-ledgers/" + mlName;

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(2);

        CompletableFuture<Void> releaseGate = new CompletableFuture<>();
        AtomicBoolean interceptNextPut = new AtomicBoolean(false);
        CountDownLatch putIntercepted = new CountDownLatch(1);

        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(inv -> {
            if (mlPath.equals(inv.getArgument(0)) && interceptNextPut.compareAndSet(true, false)) {
                putIntercepted.countDown();
                @SuppressWarnings("unchecked")
                CompletableFuture<Stat> real = (CompletableFuture<Stat>) inv.callRealMethod();
                CompletableFuture<Stat> gated = new CompletableFuture<>();
                real.whenComplete((stat, ex) -> releaseGate.whenComplete((ignored, ignoredEx) -> {
                    if (ex != null) {
                        gated.completeExceptionally(ex);
                    } else {
                        gated.complete(stat);
                    }
                }));
                return gated;
            }
            return inv.callRealMethod();
        }).when(spyStore).put(eq(mlPath), any(byte[].class), any());

        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, config);
        final long x;
        long closedSize;
        long closedTimestamp;
        try {
            ml.addEntry("e1".getBytes()); // ledger X: 1 entry, not yet full
            x = ml.currentLedger.getId();

            interceptNextPut.set(true);
            CompletableFuture<Void> prop = ml.asyncAddLedgerProperty(x, "k", "v");
            Assert.assertTrue(putIntercepted.await(5, TimeUnit.SECONDS));

            // Close X concurrently so the merge is the only thing keeping entries/size/timestamp correct.
            ml.addEntry("e2".getBytes());
            Awaitility.await().atMost(Duration.ofSeconds(5))
                    .untilAsserted(() -> Assert.assertEquals(2L, ml.getLedgersInfo().get(x).getEntries()));
            closedSize = ml.getLedgersInfo().get(x).getSize();
            closedTimestamp = ml.getLedgersInfo().get(x).getTimestamp();

            releaseGate.complete(null);
            prop.get();

            // Trigger another ledger-list persist so the corrected values reach the metadata store.
            ml.addEntry("e3".getBytes());
            Awaitility.await().atMost(Duration.ofSeconds(5))
                    .untilAsserted(() -> Assert.assertEquals(2L, ml.getLedgersInfo().get(x).getEntries()));
        } finally {
            releaseGate.complete(null);
            ml.close();
            factory.shutdown();
        }

        // Reopen from the metadata store and confirm the corrected values survived.
        ManagedLedgerFactoryImpl factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        try {
            ManagedLedgerImpl ml2 = (ManagedLedgerImpl) factory2.open(mlName, config);
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                LedgerInfo info = ml2.getLedgersInfo().get(x);
                Assert.assertNotNull(info);
                Assert.assertEquals(2L, info.getEntries());
                Assert.assertEquals(closedSize, info.getSize());
                Assert.assertEquals(closedTimestamp, info.getTimestamp());
            });
            ml2.close();
        } finally {
            factory2.shutdown();
        }
    }

    /**
     * Verifies that ledger trimming respects the persistent cursor position, not just the in-memory position.
     *
     * <p><b>Test Flow:</b>
     * <ol>
     *   <li><b>Setup:</b> Create 60 entries across multiple ledgers (10 entries per ledger)
     *   <li><b>Initial Acks:</b> Delete entries 0, 5-9 and wait for persistence
     *       <ul><li>Persistent position: entry 0</li><li>In-memory position: entry 0</li></ul>
     *   <li><b>Inject Delay:</b> Add 30-second delay to BookKeeper writes (simulates slow ZK/BK)
     *   <li><b>Delayed Acks:</b> Asynchronously delete entries 1-4
     *       <ul><li>Persistent position: entry 0 (delayed)</li><li>In-memory position: entry 9</li></ul>
     *   <li><b>Pre-Trim Sync:</b> Call {@code maybeUpdateCursorBeforeTrimmingConsumedLedger()}
     *   <li><b>Trigger Trim:</b> Start ledger trimming process
     *   <li><b>Verify:</b> First ledger is preserved because persistent position (entry 0) still points to it
     * </ol>
     *
     * <p><b>What This Tests:</b>
     * Ensures that {@code maybeUpdateCursorBeforeTrimmingConsumedLedger()} correctly advances
     * the cursor to the next ledger boundary when a ledger is fully consumed, allowing the
     * consumed ledger to be trimmed.
     */
    @Test
    public void testCursorPointsToDeletedLedgerAfterTrim() throws Exception {
        final String ledgerName = "testCursorPointsToDeletedLedgerAfterTrimAndReload";
        final String cursorName = "test-cursor";

        // Create managed ledger with small ledgers (10 entries each)
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);

        // Write entries to create multiple ledgers
        for (int i = 0; i < 60; i++) {
            ledger.addEntry(("message-" + i).getBytes());
        }

        List<LedgerInfo> ledgersAfterWrite = ledger.getLedgersInfoAsList();
        assertTrue(ledgersAfterWrite.size() >= 5, "Should have at least 5 ledgers");
        long firstLedgerId = ledgersAfterWrite.get(0).getLedgerId();

        // Read and acknowledge all entries in the first ledger
        List<Entry> entries = cursor.readEntries(10);
        for (int i = 0; i < 10; i++) {
            cursor.delete(entries.get(i).getPosition());
        }

        // Wait for persistence
        Awaitility.await().untilAsserted(() -> {
            Position persistent = cursor.getPersistentMarkDeletedPosition();
            assertEquals(persistent.getLedgerId(), firstLedgerId);
            assertEquals(persistent.getEntryId(), entries.get(9).getEntryId());
        });

        // maybeUpdateCursorBeforeTrimmingConsumedLedger should advance cursor past the
        // fully consumed first ledger
        ledger.maybeUpdateCursorBeforeTrimmingConsumedLedger();

        // Wait for the cursor advancement to be persisted
        Awaitility.await().untilAsserted(() -> {
            Position persistent = cursor.getPersistentMarkDeletedPosition();
            assertEquals(persistent.getLedgerId(), ledgersAfterWrite.get(1).getLedgerId(),
                    "Persistent position should have advanced to the second ledger");
            assertEquals(persistent.getEntryId(), -1,
                    "Persistent position should be at the beginning of the next ledger");
        });

        // Trigger trimming
        CompletableFuture<Void> trimFuture = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(trimFuture);
        trimFuture.get();

        // First ledger should have been trimmed
        long firstRemainingLedger = ledger.getFirstPosition().getLedgerId();
        assertTrue(firstRemainingLedger > firstLedgerId,
                "First ledger should be trimmed because cursor has advanced past it");

        // Cleanup
        entries.forEach(Entry::release);
        cursor.close();
        ledger.close();
    }

    @Test
    public void testGetNumberOfEntriesWithRangeParam() throws Exception {
        final String ledgerName = "ml_" + UUID.randomUUID().toString().replaceAll("-", "");
        final String cursorName = "test-cursor";
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(ledgerName, config);
        // Create a cursor to avoid entries being trimmed.
        ml.openCursor(cursorName);
        int totalEntries = 35;
        List<Position> positions = new ArrayList<>(totalEntries);
        for (int i = 0; i < totalEntries; i++) {
            Position pos = ml.addEntry(("entry-" + i).getBytes());
            positions.add(pos);
        }
        Iterator<LedgerInfo> iterator = ml.getLedgersInfo().values().iterator();
        LedgerInfo ledger1 = iterator.next();
        LedgerInfo ledger2 = iterator.next();
        LedgerInfo ledger3 = iterator.next();
        LedgerInfo ledger4 = iterator.next();
        assertEquals(ledger1.getEntries(), 10);
        assertEquals(ledger2.getEntries(), 10);
        assertEquals(ledger3.getEntries(), 10);
        assertEquals(ledger4.getLedgerId(), ml.getCurrentLedger().getId());

        // Normal case: same ledger.
        Range<Position> range11 = Range.closed(positions.get(0), positions.get(9));
        assertEquals(ml.getNumberOfEntries(range11), 10);
        Range<Position> range12 = Range.openClosed(positions.get(1), positions.get(9));
        assertEquals(ml.getNumberOfEntries(range12), 8);
        Range<Position> range13 = Range.closedOpen(positions.get(2), positions.get(9));
        assertEquals(ml.getNumberOfEntries(range13), 7);

        // Normal case: crosses ledgers.
        Range<Position> range21 = Range.closed(positions.get(0), positions.get(19));
        assertEquals(ml.getNumberOfEntries(range21), 20);
        Range<Position> range22 = Range.openClosed(positions.get(0), positions.get(19));
        assertEquals(ml.getNumberOfEntries(range22), 19);
        Range<Position> range23 = Range.closedOpen(positions.get(0), positions.get(19));
        assertEquals(ml.getNumberOfEntries(range23), 19);
        Range<Position> range24 = Range.closed(positions.get(0), positions.get(29));
        assertEquals(ml.getNumberOfEntries(range24), 30);
        Range<Position> range25 = Range.openClosed(positions.get(0), positions.get(29));
        assertEquals(ml.getNumberOfEntries(range25), 29);
        Range<Position> range26 = Range.closedOpen(positions.get(0), positions.get(29));
        assertEquals(ml.getNumberOfEntries(range26), 29);

        // Normal case: end with current ledger.
        Range<Position> range27 = Range.closed(positions.get(0), positions.get(31));
        assertEquals(ml.getNumberOfEntries(range27), 32);
        Range<Position> range28 = Range.closed(positions.get(0), positions.get(34));
        assertEquals(ml.getNumberOfEntries(range28), 35);
        // Cover the following case.
        // The use case "cursor.getNumberOfEntries()", which will use a "toPosition" that with an entry
        // id that is larger than the LAC.
        Range<Position> range29 = Range.closed(positions.get(0), PositionFactory.create(ledger4.getLedgerId(), 100));
        assertEquals(ml.getNumberOfEntries(range29), 131);

        // From position that entry id is "-1" & positions in the same ledger.
        Range<Position> range31 = Range.closed(PositionFactory.create(ledger1.getLedgerId(), -1),
                positions.get(9));
        assertEquals(ml.getNumberOfEntries(range31), 10);
        Range<Position> range32 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId(), -1),
                positions.get(9));
        assertEquals(ml.getNumberOfEntries(range32), 10);
        Range<Position> range33 = Range.closedOpen(PositionFactory.create(ledger1.getLedgerId(), -1),
                positions.get(9));
        assertEquals(ml.getNumberOfEntries(range33), 9);

        // From position that entry id is "-1" & crosses ledgers.
        Range<Position> range41 = Range.closed(PositionFactory.create(ledger1.getLedgerId(), -1),
                positions.get(15));
        assertEquals(ml.getNumberOfEntries(range41), 16);
        Range<Position> range42 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId(), -1),
                positions.get(15));
        assertEquals(ml.getNumberOfEntries(range42), 16);
        Range<Position> range43 = Range.closedOpen(PositionFactory.create(ledger1.getLedgerId(), -1),
                positions.get(15));
        assertEquals(ml.getNumberOfEntries(range43), 15);
        Range<Position> range44 = Range.closed(PositionFactory.create(ledger1.getLedgerId(), -1),
                positions.get(25));
        assertEquals(ml.getNumberOfEntries(range44), 26);
        Range<Position> range45 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId(), -1),
                positions.get(25));
        assertEquals(ml.getNumberOfEntries(range45), 26);
        Range<Position> range46 = Range.closedOpen(PositionFactory.create(ledger1.getLedgerId(), -1),
                positions.get(25));
        assertEquals(ml.getNumberOfEntries(range46), 25);

        // Invalid range.
        try {
            Range.closed(positions.get(1), PositionFactory.create(ledger1.getLedgerId(), -1));
            fail("Should have failed because the range is invalid.");
        } catch (IllegalArgumentException ex) {
            assertTrue(ex.getMessage().contains("Invalid range"));
        }
        try {
            Range.closed(positions.get(29), positions.get(0));
            fail("Should have failed because the range is invalid.");
        } catch (IllegalArgumentException ex) {
            assertTrue(ex.getMessage().contains("Invalid range"));
        }

        // "To position" that entry id is "-1" & crosses ledgers.
        Range<Position> range61 = Range.closed(positions.get(1), PositionFactory.create(ledger2.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range61), 9);
        Range<Position> range62 = Range.closedOpen(positions.get(1), PositionFactory.create(ledger2.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range62), 9);
        Range<Position> range63 = Range.openClosed(positions.get(1), PositionFactory.create(ledger2.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range63), 8);
        Range<Position> range64 = Range.closed(positions.get(1), PositionFactory.create(ledger3.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range64), 19);
        Range<Position> range65 = Range.closedOpen(positions.get(1), PositionFactory.create(ledger3.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range65), 19);
        Range<Position> range66 = Range.openClosed(positions.get(1), PositionFactory.create(ledger3.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range66), 18);

        // "From position" is the latest entry of a ledger.
        Range<Position> range71 = Range.closed(PositionFactory.create(ledger1.getLedgerId(), 9), positions.get(10));
        assertEquals(ml.getNumberOfEntries(range71), 2);
        Range<Position> range72 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId(), 9), positions.get(10));
        assertEquals(ml.getNumberOfEntries(range72), 1);
        Range<Position> range73 = Range.closedOpen(PositionFactory.create(ledger1.getLedgerId(), 9), positions.get(10));
        assertEquals(ml.getNumberOfEntries(range73), 1);

        // "From position" is the latest entry of a ledger, and "to position" has a negative entry id.
        Range<Position> range81 = Range.closed(PositionFactory.create(ledger1.getLedgerId(), 9),
                PositionFactory.create(ledger2.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range81), 1);
        Range<Position> range82 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId(), 9),
                PositionFactory.create(ledger2.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range82), 0);
        Range<Position> range83 = Range.closedOpen(PositionFactory.create(ledger1.getLedgerId(), 9),
                PositionFactory.create(ledger2.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range83), 1);

        // "From position" is the latest entry of a ledger, and "to position" has a negative entry id & crosses ledgers.
        Range<Position> range91 = Range.closed(PositionFactory.create(ledger1.getLedgerId(), 9),
                PositionFactory.create(ledger3.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range91), 11);
        Range<Position> range92 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId(), 9),
                PositionFactory.create(ledger3.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range92), 10);
        Range<Position> range93 = Range.closedOpen(PositionFactory.create(ledger1.getLedgerId(), 9),
                PositionFactory.create(ledger3.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range93), 11);

        // "To Position" is larger than LAC.
        Range<Position> range101 = Range.closed(PositionFactory.create(ledger1.getLedgerId(), 9),
                PositionFactory.create(ledger3.getLedgerId(), 100));
        assertEquals(ml.getNumberOfEntries(range101), 21);
        Range<Position> range102 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId(), 9),
                PositionFactory.create(ledger3.getLedgerId(), 100));
        assertEquals(ml.getNumberOfEntries(range102), 20);
        Range<Position> range103 = Range.closedOpen(PositionFactory.create(ledger1.getLedgerId(), 9),
                PositionFactory.create(ledger3.getLedgerId(), 100));
        assertEquals(ml.getNumberOfEntries(range103), 20);

        // "From position" is smaller than the first one.
        Range<Position> range111 = Range.closed(PositionFactory.create(ledger1.getLedgerId() - 1, 9),
                PositionFactory.create(ledger3.getLedgerId(), 100));
        assertEquals(ml.getNumberOfEntries(range111), 30);
        Range<Position> range112 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId() - 1, 9),
                PositionFactory.create(ledger3.getLedgerId(), 100));
        assertEquals(ml.getNumberOfEntries(range112), 30);
        Range<Position> range113 = Range.closedOpen(PositionFactory.create(ledger1.getLedgerId() - 1, 9),
                PositionFactory.create(ledger3.getLedgerId(), 100));
        assertEquals(ml.getNumberOfEntries(range113), 29);

        // Both "fromPosition" and "toPosition" have negative entry id & in the same ledger.
        Range<Position> range121 = Range.closed(PositionFactory.create(ledger1.getLedgerId(), -1),
                PositionFactory.create(ledger1.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range121), 0);
        Range<Position> range122 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId(), -10),
                PositionFactory.create(ledger1.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range122), 0);
        // Both "fromPosition" and "toPosition" have negative entry id & crosses ledgers.
        Range<Position> range123 = Range.closed(PositionFactory.create(ledger1.getLedgerId(), -1),
                PositionFactory.create(ledger2.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range123), 10);
        Range<Position> range124 = Range.closed(PositionFactory.create(ledger1.getLedgerId(), -10),
                PositionFactory.create(ledger3.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range124), 20);
        Range<Position> range125 = Range.closed(PositionFactory.create(ledger1.getLedgerId(), -10),
                PositionFactory.create(ledger3.getLedgerId(), -1000));
        assertEquals(ml.getNumberOfEntries(range125), 20);
        Range<Position> range126 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId(), -1),
                PositionFactory.create(ledger2.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range126), 10);
        Range<Position> range127 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId(), -10),
                PositionFactory.create(ledger3.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range127), 20);
        Range<Position> range128 = Range.openClosed(PositionFactory.create(ledger1.getLedgerId(), -10),
                PositionFactory.create(ledger3.getLedgerId(), -1000));
        assertEquals(ml.getNumberOfEntries(range128), 20);
        Range<Position> range129 = Range.closedOpen(PositionFactory.create(ledger1.getLedgerId(), -1),
                PositionFactory.create(ledger2.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range129), 10);
        Range<Position> range1210 = Range.closedOpen(PositionFactory.create(ledger1.getLedgerId(), -10),
                PositionFactory.create(ledger3.getLedgerId(), -1));
        assertEquals(ml.getNumberOfEntries(range1210), 20);
        Range<Position> range1211 = Range.closedOpen(PositionFactory.create(ledger1.getLedgerId(), -10),
                PositionFactory.create(ledger3.getLedgerId(), -1000));
        assertEquals(ml.getNumberOfEntries(range1211), 20);
        try {
            Range.openClosed(PositionFactory.create(ledger2.getLedgerId(), -10),
            PositionFactory.create(ledger1.getLedgerId(), -1));
            fail("Should have failed because the range is invalid.");
        } catch (IllegalArgumentException ex) {
            assertTrue(ex.getMessage().contains("Invalid range"));
        }

        // Cover the following case.
        // The use case "cursor.getNumberOfEntries()", which will use a "toPosition" that with an entry
        // id that is larger than the LAC.
        // The difference with above one: the LAC is not in the latest ledger.
        ml.close();
        ManagedLedgerImpl ml2 =  (ManagedLedgerImpl) factory.open(ledgerName, config);
        assertNotEquals(ledger4.getLedgerId(), ml2.currentLedger.getId());
        Range<Position> range131 = Range.closed(positions.get(0), PositionFactory.create(ledger4.getLedgerId(), 100));
        assertEquals(ml2.getNumberOfEntries(range131), 131);
        Range<Position> range132 = Range.openClosed(positions.get(0), PositionFactory.create(ledger4.getLedgerId(),
            100));
        assertEquals(ml2.getNumberOfEntries(range132), 130);
        Range<Position> range133 = Range.closedOpen(positions.get(0), PositionFactory.create(ledger4.getLedgerId(),
            100));
        assertEquals(ml2.getNumberOfEntries(range133), 130);

        // cleanup.
        ml2.delete();
    }

    @Test
    public void testComparePositions() throws Exception {
        final String ledgerName = "ml_" + UUID.randomUUID().toString().replaceAll("-", "");
        final String cursorName = "test-cursor";
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(ledgerName, config);
        // Create a cursor to avoid entries being trimmed.
        ManagedCursorImpl cursor = (ManagedCursorImpl) ml.openCursor(cursorName);
        int totalEntries = 30;
        List<Position> positions = new ArrayList<>(totalEntries);
        for (int i = 0; i < totalEntries; i++) {
            Position pos = ml.addEntry(("entry-" + i).getBytes());
            positions.add(pos);
        }
        Iterator<LedgerInfo> iterator = ml.getLedgersInfo().values().iterator();
        LedgerInfo ledger1 = iterator.next();
        LedgerInfo ledger2 = iterator.next();
        LedgerInfo ledger3 = iterator.next();
        assertEquals(ledger1.getEntries(), 10);
        assertEquals(ledger2.getEntries(), 10);

        // Normal case: pos1 == pos2.
        assertEquals(ml.comparePositions(positions.get(0), positions.get(0)), 0);
        assertEquals(ml.comparePositions(positions.get(9), positions.get(9)), 0);
        assertEquals(ml.comparePositions(positions.get(29), positions.get(29)), 0);
        assertEquals(ml.comparePositions(PositionFactory.create(ledger2.getLedgerId(), -1),
                PositionFactory.create(ledger2.getLedgerId(), -1)), 0);

        // Normal case: pos1 < pos2.
        assertEquals(ml.comparePositions(positions.get(0), positions.get(1)), -1);
        assertEquals(ml.comparePositions(positions.get(0), positions.get(9)), -1);
        assertEquals(ml.comparePositions(positions.get(0), positions.get(10)), -1);
        assertEquals(ml.comparePositions(positions.get(0), positions.get(19)), -1);
        assertEquals(ml.comparePositions(positions.get(0), positions.get(20)), -1);
        assertEquals(ml.comparePositions(positions.get(0), positions.get(29)), -1);

        // Normal case: pos1 > pos2.
        assertEquals(ml.comparePositions(positions.get(1), positions.get(0)), 1);
        assertEquals(ml.comparePositions(positions.get(9), positions.get(0)), 1);
        assertEquals(ml.comparePositions(positions.get(10), positions.get(0)), 1);
        assertEquals(ml.comparePositions(positions.get(19), positions.get(0)), 1);
        assertEquals(ml.comparePositions(positions.get(20), positions.get(0)), 1);
        assertEquals(ml.comparePositions(positions.get(29), positions.get(0)), 1);

        // Pos1 has negative entry id & both positions in the same ledger.
        assertEquals(ml.comparePositions(PositionFactory.create(ledger1.getLedgerId(), -1),
                positions.get(0)), -1);
        assertEquals(ml.comparePositions(PositionFactory.create(ledger2.getLedgerId(), -1),
                positions.get(10)), -1);
        assertEquals(ml.comparePositions(PositionFactory.create(ledger3.getLedgerId(), -1),
                positions.get(20)), -1);
        assertEquals(ml.comparePositions(PositionFactory.create(ledger1.getLedgerId(), -1),
                positions.get(0)), -1);
        // Pos1 has negative entry id & crosses ledgers.
        assertEquals(ml.comparePositions(PositionFactory.create(ledger2.getLedgerId(), -1),
                positions.get(0)), 1);
        assertEquals(ml.comparePositions(PositionFactory.create(ledger3.getLedgerId(), -1),
                positions.get(0)), 1);
        // Pos1 has negative entry id & the same value.
        assertEquals(ml.comparePositions(PositionFactory.create(ledger2.getLedgerId(), -1), positions.get(9)),
                0);
        assertEquals(ml.comparePositions(PositionFactory.create(ledger3.getLedgerId(), -1), positions.get(19)),
                0);

        // Pos2 has negative entry id & both positions in the same ledger.
        assertEquals(ml.comparePositions(positions.get(0), PositionFactory.create(ledger1.getLedgerId(), -1)),
                 1);
        assertEquals(ml.comparePositions(positions.get(10), PositionFactory.create(ledger2.getLedgerId(), -1)),
                 1);
        assertEquals(ml.comparePositions(positions.get(20), PositionFactory.create(ledger3.getLedgerId(), -1)),
                 1);
        assertEquals(ml.comparePositions(positions.get(0), PositionFactory.create(ledger1.getLedgerId(), -1)),
                 1);
        // Pos2 has negative entry id & crosses ledgers.
        assertEquals(ml.comparePositions(positions.get(0), PositionFactory.create(ledger2.getLedgerId(), -1)),
                -1);
        assertEquals(ml.comparePositions(positions.get(0), PositionFactory.create(ledger3.getLedgerId(), -1)),
                -1);
        // Pos2 has negative entry id & the same value.
        assertEquals(ml.comparePositions(positions.get(9), PositionFactory.create(ledger2.getLedgerId(), -1)),
                0);
        assertEquals(ml.comparePositions(positions.get(19), PositionFactory.create(ledger3.getLedgerId(), -1)),
                0);

        // Pos1 does not exist in ledgers.
        assertEquals(ml.comparePositions(PositionFactory.create(ledger1.getLedgerId() - 1, 100),
                        positions.get(0)), -1);
        assertEquals(ml.comparePositions(PositionFactory.create(ledger3.getLedgerId() + 1, 0),
                        positions.get(29)), 1);

        // Pos2 does not exist in ledgers.
        assertEquals(ml.comparePositions(positions.get(0),
                        PositionFactory.create(ledger1.getLedgerId() - 1, 100)), 1);
        assertEquals(ml.comparePositions(positions.get(29),
                PositionFactory.create(ledger3.getLedgerId() + 1, 0)), -1);

        // cleanup.
        ml.delete();
    }

    @Test
    public void testTrimmerRaceConditionInDurableCursor() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(1);
        config.setRetentionTime(0, TimeUnit.MILLISECONDS);
        config.setRetentionSizeInMB(0);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testTrimmerRaceConditionInDurableCursor", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        // 1. Add Entry 1 (Ledger 1)
        ledger.addEntry("entry-1".getBytes(Encoding));

        // 2. Ack Entry 1. Verify Persistence with properties.
        List<Entry> entries = cursor.readEntries(1);
        assertEquals(entries.size(), 1);
        Position lastPosition = entries.get(0).getPosition();
        entries.forEach(Entry::release);

        // Mark delete with properties
        Map<String, Long> properties = new HashMap<>();
        properties.put("test-property", 12345L);
        CountDownLatch latch = new CountDownLatch(1);
        cursor.asyncMarkDelete(lastPosition, properties, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                latch.countDown();
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                fail("Mark delete should succeed");
            }
        }, null);

        latch.await();
        assertThat(cursor.getPersistentMarkDeletedPosition()).isGreaterThanOrEqualTo(lastPosition);
        assertThat(ledger.getCursors().getSlowestCursorPosition()).isGreaterThanOrEqualTo(lastPosition);
        assertEquals(cursor.getProperties(), properties);

        // 3. Add Entry 2. Triggers second rollover process.
        // This implicitly calls maybeUpdateCursorBeforeTrimmingConsumedLedger due to rollover
        Position p = ledger.addEntry("entry-2".getBytes(Encoding));

        // Wait for background tasks (metadata callback) to complete.
        // We expect at least 2 ledgers (Rollover happened).
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> ledger.getLedgersInfo().size() >= 2);
        // First ledger is all consumed and trimmed, left current ledger and next empty ledger.
        assertEquals(cursor.getPersistentMarkDeletedPosition(), PositionFactory.create(p.getLedgerId(), -1));

        // Verify properties are preserved after cursor reset
        assertEquals(cursor.getProperties(), properties);
    }

    @Test
    public void testTrimmerRaceConditionInNonDurableCursor() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(1);
        config.setRetentionTime(0, TimeUnit.MILLISECONDS);
        config.setRetentionSizeInMB(0);

        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testTrimmerRaceConditionInNonDurableCursor", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.newNonDurableCursor(PositionFactory.EARLIEST);

        // 1. Add Entry 1 (Ledger 1)
        ledger.addEntry("entry-1".getBytes(Encoding));

        // 2. Ack Entry 1. Verify Persistence with properties.
        List<Entry> entries = cursor.readEntries(1);
        assertEquals(entries.size(), 1);
        Position lastPosition = entries.get(0).getPosition();
        entries.forEach(Entry::release);

        // Mark delete with properties
        Map<String, Long> properties = new HashMap<>();
        properties.put("test-property", 12345L);
        CountDownLatch latch = new CountDownLatch(1);
        cursor.asyncMarkDelete(lastPosition, properties, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                latch.countDown();
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                fail("Mark delete should succeed");
            }
        }, null);

        latch.await();
        assertThat(cursor.getMarkDeletedPosition()).isGreaterThanOrEqualTo(lastPosition);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isGreaterThanOrEqualTo(lastPosition);
        assertEquals(cursor.getProperties(), properties);

        // 3. Add Entry 2. Triggers second rollover process.
        // This implicitly calls maybeUpdateCursorBeforeTrimmingConsumedLedger due to rollover
        ledger.addEntry("entry-2".getBytes(Encoding));

        // Wait for background tasks (metadata callback and trim) to complete.
        // We expect only one ledger (Rollover and trim happened).
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> ledger.getLedgersInfo().size() == 1);
        long emptyLedgerId = ledger.getLedgersInfo().lastEntry().getValue().getLedgerId();
        // All ledgers are trimmed, left one empty ledger, trim process moves markDeletedPosition to emptyLedgerId:-1.
        assertEquals(cursor.getMarkDeletedPosition(), PositionFactory.create(emptyLedgerId, -1));
        assertEquals(cursor.getPersistentMarkDeletedPosition(), PositionFactory.create(emptyLedgerId, -1));

        // Verify properties are preserved after cursor reset
        assertEquals(cursor.getProperties(), properties);
    }

    @Test
    public void testTrimmerRaceConditionWithThrottleMarkDeleteInDurableCursor() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        int maxEntriesPerLedger = 1;
        config.setMaxEntriesPerLedger(maxEntriesPerLedger);
        config.setThrottleMarkDelete(1);
        config.setRetentionTime(0, TimeUnit.MILLISECONDS);
        config.setRetentionSizeInMB(0);

        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testTrimmerRaceConditionWithThrottleMarkDeleteInDurableCursor",
                        config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Position> lastPosition = new AtomicReference<>();
        ledger.asyncAddEntry("entry-1".getBytes(Encoding), new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                lastPosition.set(position);
                // Mark delete with properties
                Map<String, Long> properties = new HashMap<>();
                properties.put("test-property", 12345L);
                cursor.asyncMarkDelete(position, properties, new MarkDeleteCallback() {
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

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                fail("Add entry should succeed");
            }
        }, null);

        latch.await();

        Map<String, Long> expectedProperties = new HashMap<>();
        expectedProperties.put("test-property", 12345L);
        assertThat(cursor.getMarkDeletedPosition()).isGreaterThanOrEqualTo(lastPosition.get());
        assertEquals(cursor.getProperties(), expectedProperties);

        // 3. Add Entry 2. Triggers second rollover process.
        // This implicitly calls maybeUpdateCursorBeforeTrimmingConsumedLedger due to rollover
        Position p2 = ledger.addEntry(("entry-2").getBytes(Encoding));

        // Wait for background tasks (metadata callback) to complete.
        // We expect at least 2 ledgers (Rollover happened).
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> ledger.getLedgersInfo().size() >= 2);
        assertEquals(cursor.getMarkDeletedPosition(), PositionFactory.create(p2.getLedgerId(), -1));

        // Verify properties are preserved after cursor reset
        assertEquals(cursor.getProperties(), expectedProperties);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAdvanceCursorsIfNecessaryNeverLoseMarkDeleteProperties() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(1);
        config.setRetentionTime(0, TimeUnit.SECONDS);
        config.setRetentionSizeInMB(0);

        @Cleanup
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testAdvanceCursorsIfNecessaryNeverLoseMarkDeleteProperties", config);
        @Cleanup
        ManagedCursorImpl durableCursor = (ManagedCursorImpl) ledger.openCursor("durableCursor1");
        @Cleanup
        NonDurableCursorImpl realNonDurableCursor =
                (NonDurableCursorImpl) ledger.newNonDurableCursor(PositionFactory.EARLIEST);
        NonDurableCursorImpl nonDurableCursor = spy(realNonDurableCursor);

        ledger.getCursors().removeCursor(realNonDurableCursor.getName());
        ledger.getCursors().add(nonDurableCursor, null);

        CountDownLatch advanceCursorsMarkDeleteEnteredLatch = new CountDownLatch(1);
        CountDownLatch nonDurableCursorsMarkDeleteCompletedLatch = new CountDownLatch(1);
        CountDownLatch advanceCursorsMarkDeleteCompletedLatch = new CountDownLatch(1);

        doAnswer(invocation -> {
            Map<String, Long> invocationProperties = invocation.getArgument(1);
            // Pause the advanceCursorsIfNecessary mark-delete so the nonDurableCursor markDelete() can complete first.
            if (invocationProperties == null || invocationProperties.isEmpty()) {
                advanceCursorsMarkDeleteEnteredLatch.countDown();
                assertTrue(nonDurableCursorsMarkDeleteCompletedLatch.await(5, TimeUnit.SECONDS));
                try {
                    return invocation.callRealMethod();
                } finally {
                    advanceCursorsMarkDeleteCompletedLatch.countDown();
                }
            }

            return invocation.callRealMethod();
        }).when(nonDurableCursor)
                .internalAsyncMarkDelete(any(Position.class), nullable(Map.class), any(MarkDeleteCallback.class),
                        nullable(Object.class), nullable(Runnable.class));

        ledger.addEntry("entry-1".getBytes(Encoding));
        Position pos2 = ledger.addEntry("entry-2".getBytes(Encoding));

        // Mark-delete the durable cursor to trigger trimming, which advances non-durable cursors.
        durableCursor.markDelete(pos2);
        assertTrue(advanceCursorsMarkDeleteEnteredLatch.await(5, TimeUnit.SECONDS));

        String propertyKey = "test-property";
        Map<String, Long> properties = new HashMap<>();
        properties.put(propertyKey, 1L);
        nonDurableCursor.markDelete(pos2, properties);
        nonDurableCursorsMarkDeleteCompletedLatch.countDown();

        assertTrue(advanceCursorsMarkDeleteCompletedLatch.await(5, TimeUnit.SECONDS));
        // The ledger of pos2 is fully consumed, so the mark-delete moves to nextLedgerId:-1 if the rollover
        // already added the next ledger.
        Position markDeletedPosition = nonDurableCursor.getMarkDeletedPosition();
        Long nextLedgerId = ledger.getNextValidLedger(pos2.getLedgerId());
        if (nextLedgerId == null || !markDeletedPosition.equals(PositionFactory.create(nextLedgerId, -1))) {
            assertEquals(markDeletedPosition, pos2);
        }
        assertEquals(nonDurableCursor.getProperties(), properties);
    }

    @Test
    public void testBatchReadRequiresClientSupport() throws Exception {
        // The mock BookKeeper client uses the v2 wire protocol with batch reads enabled
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("batch_read_supported",
                initManagedLedgerConfig(defaultConfig()));
        assertTrue(ledger.isBatchReadEnabled());

        ManagedLedgerConfig disabled = defaultConfig();
        disabled.setBatchReadEnabled(false);
        ManagedLedgerImpl disabledLedger = (ManagedLedgerImpl) factory.open("batch_read_disabled", disabled);
        assertFalse(disabledLedger.isBatchReadEnabled());

        bkc.getConf().setBatchReadEnabled(false);
        ManagedLedgerImpl disabledClientLedger = (ManagedLedgerImpl) factory.open("batch_read_client_disabled");
        assertFalse(disabledClientLedger.isBatchReadEnabled());
        bkc.getConf().setBatchReadEnabled(true);

        bkc.getConf().setUseV2WireProtocol(false);
        ManagedLedgerImpl v3ClientLedger = (ManagedLedgerImpl) factory.open("batch_read_v3_client",
                initManagedLedgerConfig(defaultConfig()));
        assertFalse(v3ClientLedger.isBatchReadEnabled());
    }

    /** Records the outcome of a read callback: the delivered entries, the failure and the context. */
    private static final class RecordingReadEntriesCallback implements ReadEntriesCallback {
        final CountDownLatch latch = new CountDownLatch(1);
        final List<Entry> entries = new ArrayList<>();
        final AtomicReference<ManagedLedgerException> failure = new AtomicReference<>();
        final AtomicReference<Object> receivedCtx = new AtomicReference<>();

        @Override
        public void readEntriesComplete(List<Entry> entries, Object ctx) {
            this.entries.addAll(entries);
            receivedCtx.set(ctx);
            latch.countDown();
        }

        @Override
        public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
            failure.set(exception);
            receivedCtx.set(ctx);
            latch.countDown();
        }

        boolean await() throws InterruptedException {
            return latch.await(5, TimeUnit.SECONDS);
        }
    }

    @Test
    public void testBatchReadEntriesCallback() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testBatchReadEntriesCallback");
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 10, -1, recording,
                null, ledger.lastConfirmedEntry, position -> position.getEntryId() % 2 == 0, true);

        List<LongLongPair> ranges = List.of(
                LongLongPair.of(1L, 1L), LongLongPair.of(3L, 3L), LongLongPair.of(5L, 5L),
                LongLongPair.of(7L, 7L), LongLongPair.of(9L, 9L));
        ManagedLedgerImpl.BatchReadEntriesCallback callback = new ManagedLedgerImpl
                .BatchReadEntriesCallback(ranges, 5, opReadEntry, null, null);
        long ledgerId = ledger.currentLedger.getId();
        EntryImpl entry7 = EntryImpl.create(ledgerId, 7, new byte[7]);
        EntryImpl lateEntry5 = EntryImpl.create(ledgerId, 5, new byte[5]);

        // The first four ranges are submitted; the [9] range is not, so that the halted submission
        // leaves it to the continuation read.
        for (int i = 0; i < 4; i++) {
            callback.onRangeSubmitted();
        }
        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 1,  new byte[1])), ranges.get(0));
        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 3,  new byte[3])), ranges.get(1));
        // The [7] range read completes before the [5] range read reports.
        callback.readEntriesComplete(List.of(entry7), ranges.get(3));
        // The [5] range fails: as a range other than the first, its failure halts the submission and
        // waits for the ranges in flight instead of finalizing the batched read with an empty prefix.
        callback.readEntriesFailed(
                new ManagedLedgerException.InvalidCursorPositionException("Invalid cursor position"), ranges.get(2));
        assertTrue(callback.shouldStopSubmission());
        callback.submissionFinished();
        // After the batched read finalized, a late success of the failed range must be ignored.
        callback.readEntriesComplete(List.of(lateEntry5), ranges.get(2));

        assertTrue(recording.await());
        // should not fail
        assertEquals(recording.failure.get(), null);
        assertEquals(recording.entries.size(), 2);

        // `recording.entries` should be only the entries with entryId 1 and 3.
        assertEquals(recording.entries.get(0).getEntryId(), 1);
        assertEquals(recording.entries.get(1).getEntryId(), 3);

        // Entries dropped by the failure prefix filter and the late-completion guard must be released;
        // unreleased entries would pin inflight-reads-limiter permits forever.
        assertEquals(entry7.refCnt(), 0, "non-prefix entry must be released by filterEntries");
        assertEquals(lateEntry5.refCnt(), 0, "late completion after finalize must be released");

        // ReadPosition should be updated to [4]
        assertEquals(cursor.getReadPosition().getEntryId(), 4);
    }

    @Test
    public void testBatchReadEntriesCallbackEmptyRangeReadDoesNotSkipEntries() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testBatchReadEntriesCallbackEmptyRangeReadDoesNotSkipEntries");
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 2, -1, recording,
                null, ledger.lastConfirmedEntry, position -> false, true);

        long ledgerId = ledger.currentLedger.getId();
        // Three ranges to read: [1, 2], [4], [6]
        List<LongLongPair> ranges = List.of(
                LongLongPair.of(1L, 2L), LongLongPair.of(4L, 4L), LongLongPair.of(6L, 6L));
        ManagedLedgerImpl.BatchReadEntriesCallback callback = new ManagedLedgerImpl
                .BatchReadEntriesCallback(ranges, 4, opReadEntry, PositionFactory.create(ledgerId, 9), null);

        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 1, new byte[1]),
                EntryImpl.create(ledgerId, 2, new byte[2])), null);
        // The [6] range read completes before the [4] range read.
        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 6, new byte[6])), null);
        // The [4] range read returns an empty batch, which completes the batched read.
        callback.readEntriesComplete(Collections.emptyList(), null);

        assertTrue(recording.await());
        assertEquals(recording.failure.get(), null);
        // Only the contiguous prefix [1, 2] may be delivered; entry 6 must not be delivered
        // before entry 4, otherwise entry 4 would be skipped silently.
        assertEquals(recording.entries.size(), 2);
        assertEquals(recording.entries.get(0).getEntryId(), 1);
        assertEquals(recording.entries.get(1).getEntryId(), 2);
        // The read position must point to entry 3 so that the unread entries will be read again.
        assertEquals(cursor.getReadPosition().getEntryId(), 3);
    }

    @Test
    public void testSyncFailureOnFirstRangeStopsSubmittingLaterRanges() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testSyncFailureOnFirstRangeStopsSubmittingLaterRanges");
        ledger = Mockito.spy(ledger);
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 6; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger submitCount = new AtomicInteger();
        AtomicReference<ManagedLedgerException> callbackFailure = new AtomicReference<>();
        Mockito.doAnswer(inv -> {
            int invocationCount = submitCount.incrementAndGet();
            if (invocationCount == 1) {
                ReadEntriesCallback callback = inv.getArgument(5);
                Object ctx = inv.getArgument(6);
                callback.readEntriesFailed(
                        new ManagedLedgerException.TooManyRequestsException("inflight limiter rejected read"), ctx);
                return null;
            }
            fail("should not submit later ranges after the first range fails synchronously");
            return null;
        }).when(ledger).asyncReadEntry(Mockito.any(ReadHandle.class), Mockito.anyLong(),
                Mockito.anyLong(), Mockito.anyLong(), Mockito.any(), Mockito.any(ReadEntriesCallback.class),
                Mockito.any(), Mockito.anyBoolean());

        cursor.asyncReadEntriesWithSkip(10, -1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                fail("expected readEntriesFailed");
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                callbackFailure.set(exception);
                latch.countDown();
            }
        }, null, PositionFactory.LATEST, position -> position.getEntryId() % 2 == 0);

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(submitCount.get(), 1);
        assertTrue(callbackFailure.get() instanceof ManagedLedgerException.TooManyRequestsException);
    }

    @Test
    public void testBatchReadEntriesCallbackThrottledLaterRangeDeliversInFlightPrefix() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testBatchReadEntriesCallbackThrottledLaterRangeDeliversInFlightPrefix");
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        Object readCtx = new Object();
        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 3, -1, recording,
                readCtx, ledger.lastConfirmedEntry, position -> false, true);

        long ledgerId = ledger.currentLedger.getId();
        // Read entries [1], [3], [5] in three ranges.
        List<LongLongPair> ranges = List.of(
                LongLongPair.of(1L, 1L), LongLongPair.of(3L, 3L), LongLongPair.of(5L, 5L));
        ManagedLedgerImpl.BatchReadEntriesCallback callback = new ManagedLedgerImpl
                .BatchReadEntriesCallback(ranges, 3, opReadEntry, PositionFactory.create(ledgerId, 5), readCtx);

        // Range [1] is submitted and still in flight when range [3] gets rejected by the inflight
        // read limiter. The rejection must stop submitting further ranges, but must not fail the
        // batched read while the first range is still pending.
        callback.onRangeSubmitted();
        callback.onRangeSubmitted();
        callback.readEntriesFailed(
                new ManagedLedgerException.TooManyRequestsException("inflight limiter rejected read"), readCtx);
        assertTrue(callback.shouldStopSubmission());
        callback.submissionFinished();
        assertEquals(recording.failure.get(), null);
        assertTrue(recording.entries.isEmpty());

        // When the in-flight range completes, its entries form the contiguous prefix to deliver.
        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 1, new byte[1])), readCtx);

        assertTrue(recording.await());
        assertEquals(recording.receivedCtx.get(), readCtx,
                "the throttled batched read must deliver the caller's read context");
        assertEquals(recording.failure.get(), null);
        assertEquals(recording.entries.size(), 1);
        assertEquals(recording.entries.get(0).getEntryId(), 1);
        // The read position must advance past the delivered prefix so that the remaining entries
        // are read again by the next read instead of being skipped.
        assertEquals(cursor.getReadPosition().getEntryId(), 2);
    }

    @Test
    public void testBatchedReadDeliversEntriesSortedWhenRangesCompleteOutOfOrder() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testBatchedReadDeliversEntriesSortedWhenRangesCompleteOutOfOrder");
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 6; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        CountDownLatch latch = new CountDownLatch(1);
        List<Entry> delivered = new ArrayList<>();
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 3, -1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                delivered.addAll(entries);
                latch.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                fail("expected readEntriesComplete");
            }
        }, null, ledger.lastConfirmedEntry, position -> false, true);

        long ledgerId = ledger.currentLedger.getId();
        List<LongLongPair> ranges = List.of(
                LongLongPair.of(1L, 1L), LongLongPair.of(3L, 3L), LongLongPair.of(5L, 5L));
        ManagedLedgerImpl.BatchReadEntriesCallback callback = new ManagedLedgerImpl.BatchReadEntriesCallback(
                ranges, 3, opReadEntry, PositionFactory.create(ledgerId, 5), null);

        // Complete the ranges in descending order: the delivered entries must still be ascending.
        for (long entryId : new long[]{5, 3, 1}) {
            callback.onRangeSubmitted();
        }
        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 5, new byte[1])), null);
        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 3, new byte[1])), null);
        callback.submissionFinished();
        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 1, new byte[1])), null);

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(delivered.size(), 3);
        assertEquals(delivered.get(0).getEntryId(), 1);
        assertEquals(delivered.get(1).getEntryId(), 3);
        assertEquals(delivered.get(2).getEntryId(), 5);
        delivered.forEach(Entry::release);
    }

    @Test
    public void testSubmissionFinishedFailurePreservesReadContext() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testSubmissionFinishedFailurePreservesReadContext");
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 6; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        Object readCtx = new Object();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Object> receivedCtx = new AtomicReference<>();
        AtomicReference<ManagedLedgerException> failure = new AtomicReference<>();
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 3, -1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                fail("expected readEntriesFailed");
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                failure.set(exception);
                receivedCtx.set(ctx);
                latch.countDown();
            }
        }, readCtx, ledger.lastConfirmedEntry, position -> false, true);

        long ledgerId = ledger.currentLedger.getId();
        List<LongLongPair> ranges = List.of(LongLongPair.of(1L, 1L), LongLongPair.of(3L, 3L));
        ManagedLedgerImpl.BatchReadEntriesCallback callback = new ManagedLedgerImpl.BatchReadEntriesCallback(
                ranges, 2, opReadEntry, PositionFactory.create(ledgerId, 3), readCtx);

        // The first range is rejected synchronously by the inflight limiter with nothing else in flight;
        // the failure is deferred to submissionFinished(), which must preserve the read context.
        callback.onRangeSubmitted();
        callback.readEntriesFailed(
                new ManagedLedgerException.TooManyRequestsException("inflight limiter rejected read"), readCtx);
        assertTrue(callback.shouldStopSubmission());
        callback.submissionFinished();

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertTrue(failure.get() instanceof ManagedLedgerException.TooManyRequestsException);
        assertEquals(receivedCtx.get(), readCtx, "submissionFinished() must deliver the original read context");
    }

    @Test
    public void testSubmissionFinishedPrefixDeliveryPreservesReadContext() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testSubmissionFinishedPrefixDeliveryPreservesReadContext");
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 6; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        Object readCtx = new Object();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Object> receivedCtx = new AtomicReference<>();
        List<Entry> delivered = new ArrayList<>();
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 3, -1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                delivered.addAll(entries);
                receivedCtx.set(ctx);
                latch.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                fail("expected the in-flight prefix to be delivered via readEntriesComplete");
            }
        }, readCtx, ledger.lastConfirmedEntry, position -> false, true);

        long ledgerId = ledger.currentLedger.getId();
        List<LongLongPair> ranges = List.of(LongLongPair.of(1L, 1L), LongLongPair.of(3L, 3L));
        ManagedLedgerImpl.BatchReadEntriesCallback callback = new ManagedLedgerImpl.BatchReadEntriesCallback(
                ranges, 2, opReadEntry, PositionFactory.create(ledgerId, 3), readCtx);

        // Range [1] completes, then range [3] is throttled synchronously while the submission loop is
        // still running: the successful prefix must be delivered with the original read context.
        callback.onRangeSubmitted();
        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 1, new byte[1])), readCtx);
        callback.onRangeSubmitted();
        callback.readEntriesFailed(
                new ManagedLedgerException.TooManyRequestsException("inflight limiter rejected read"), readCtx);
        assertTrue(callback.shouldStopSubmission());
        callback.submissionFinished();

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertEquals(delivered.size(), 1);
        assertEquals(delivered.get(0).getEntryId(), 1);
        assertEquals(receivedCtx.get(), readCtx, "prefix delivery must carry the original read context");
        // The read position advances past the delivered prefix so the remaining entries are re-read.
        assertEquals(cursor.getReadPosition().getEntryId(), 2);
        delivered.forEach(Entry::release);
    }

    @Test
    public void testBatchReadEntriesCallbackThrottledWithNothingInFlightFails() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testBatchReadEntriesCallbackThrottledWithNothingInFlightFails");
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        Object readCtx = new Object();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<ManagedLedgerException> callbackFailure = new AtomicReference<>();
        AtomicReference<Object> receivedCtx = new AtomicReference<>();
        ManagedLedgerImpl.BatchReadEntriesCallback[] callbackRef = new ManagedLedgerImpl.BatchReadEntriesCallback[1];
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 2, -1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries0, Object ctx) {
                fail("expected readEntriesFailed");
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                // The OpReadEntry callback must not be invoked while the batch callback's monitor is
                // held, otherwise a caller holding the dispatcher monitor could deadlock with a range
                // read failing on another thread.
                assertFalse(Thread.holdsLock(callbackRef[0]));
                callbackFailure.set(exception);
                receivedCtx.set(ctx);
                latch.countDown();
            }
        }, readCtx, ledger.lastConfirmedEntry, position -> false, true);

        long ledgerId = ledger.currentLedger.getId();
        List<LongLongPair> ranges = List.of(LongLongPair.of(1L, 1L), LongLongPair.of(3L, 3L));
        callbackRef[0] = new ManagedLedgerImpl
                .BatchReadEntriesCallback(ranges, 2, opReadEntry, PositionFactory.create(ledgerId, 3), readCtx);

        // The very first range read gets rejected by the inflight read limiter with nothing else in
        // flight, so the batched read must fail once the submission loop has finished.
        callbackRef[0].onRangeSubmitted();
        callbackRef[0].readEntriesFailed(
                new ManagedLedgerException.TooManyRequestsException("inflight limiter rejected read"), readCtx);
        assertTrue(callbackRef[0].shouldStopSubmission());
        callbackRef[0].submissionFinished();

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertTrue(callbackFailure.get() instanceof ManagedLedgerException.TooManyRequestsException);
        assertEquals(receivedCtx.get(), readCtx,
                "the throttled batched read must deliver the caller's read context");
    }

    @Test
    public void testBatchReadEntriesCallbackInvokesOpCallbackWithoutHoldingMonitor() throws Exception {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setReadEntriesCallbackInline(true);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testBatchReadEntriesCallbackInvokesOpCallbackWithoutHoldingMonitor", config);
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        CountDownLatch latch = new CountDownLatch(1);
        AtomicBoolean failed = new AtomicBoolean(false);
        List<Entry> entries = new ArrayList<>();
        ManagedLedgerImpl.BatchReadEntriesCallback[] callbackRef = new ManagedLedgerImpl.BatchReadEntriesCallback[1];
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 2, -1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries0, Object ctx) {
                // With inline read completion this runs on the calling thread, so holding the batch
                // callback's monitor here would be observable.
                assertFalse(Thread.holdsLock(callbackRef[0]));
                entries.addAll(entries0);
                latch.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                assertFalse(Thread.holdsLock(callbackRef[0]));
                failed.set(true);
                latch.countDown();
            }
        }, null, ledger.lastConfirmedEntry, position -> false, true);

        long ledgerId = ledger.currentLedger.getId();
        List<LongLongPair> ranges = List.of(LongLongPair.of(1L, 1L), LongLongPair.of(3L, 3L));
        callbackRef[0] = new ManagedLedgerImpl
                .BatchReadEntriesCallback(ranges, 2, opReadEntry, PositionFactory.create(ledgerId, 3), null);

        callbackRef[0].onRangeSubmitted();
        callbackRef[0].onRangeSubmitted();
        callbackRef[0].readEntriesComplete(List.of(EntryImpl.create(ledgerId, 1, new byte[1])), null);
        callbackRef[0].readEntriesComplete(List.of(EntryImpl.create(ledgerId, 3, new byte[3])), null);
        callbackRef[0].submissionFinished();

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertFalse(failed.get());
        assertEquals(entries.size(), 2);
        assertEquals(entries.get(0).getEntryId(), 1);
        assertEquals(entries.get(1).getEntryId(), 3);
    }

    @Test
    public void testGuardedBatchedCompletionFallsBackOnThrowable() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testGuardedBatchedCompletionFallsBackOnThrowable");
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 4; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        Object readCtx = new Object();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Object> receivedCtx = new AtomicReference<>();
        AtomicReference<ManagedLedgerException> failure = new AtomicReference<>();

        // updateReadStats is the first cursor call inside internalReadEntriesComplete; make it throw.
        ManagedCursorImpl cursorSpy = Mockito.spy(cursor);
        Mockito.doThrow(new RuntimeException("simulated cursor failure"))
                .when(cursorSpy).updateReadStats(Mockito.anyInt(), Mockito.anyLong());

        OpReadEntry opReadEntry = OpReadEntry.create(cursorSpy, cursor.readPosition, 2, -1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                fail("expected the throwable to be converted into readEntriesFailed");
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                failure.set(exception);
                receivedCtx.set(ctx);
                latch.countDown();
            }
        }, readCtx, ledger.lastConfirmedEntry, position -> false, true);

        long ledgerId = ledger.currentLedger.getId();
        EntryImpl entry = EntryImpl.create(ledgerId, 1, new byte[1]);
        // Must not throw even though the finalize hits the stubbed cursor failure.
        opReadEntry.readEntriesCompleteGuarded(List.of(entry), null, readCtx);

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(failure.get());
        assertEquals(receivedCtx.get(), readCtx, "the fallback must deliver the original read context");
        entry.release();
    }

    @Test
    public void testGuardedBatchedFailureFallsBackOnThrowable() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testGuardedBatchedFailureFallsBackOnThrowable");
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 4; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        Object readCtx = new Object();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Object> receivedCtx = new AtomicReference<>();
        AtomicReference<ManagedLedgerException> failure = new AtomicReference<>();

        // readOperationCompleted is the first cursor call inside internalReadEntriesFailed.
        ManagedCursorImpl cursorSpy = Mockito.spy(cursor);
        Mockito.doThrow(new RuntimeException("simulated cursor failure"))
                .when(cursorSpy).readOperationCompleted();

        OpReadEntry opReadEntry = OpReadEntry.create(cursorSpy, cursor.readPosition, 2, -1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                fail("expected the throwable to be converted into readEntriesFailed");
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                failure.set(exception);
                receivedCtx.set(ctx);
                latch.countDown();
            }
        }, readCtx, ledger.lastConfirmedEntry, position -> false, true);

        // Empty prefix: the failure path itself throws through the spied cursor; the guard must
        // still complete the callback instead of propagating the RuntimeException.
        opReadEntry.readEntriesFailedGuarded(Collections.emptyList(),
                new ManagedLedgerException.TooManyRequestsException("throttled"), readCtx);

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(failure.get());
        assertEquals(receivedCtx.get(), readCtx);
    }

    @Test
    public void testFailurePrefixFiltersIndividuallyDeletedEntries() throws Exception {
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testFailurePrefixFiltersIndividuallyDeletedEntries");
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 6; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        Object readCtx = new Object();
        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 3, -1, recording,
                readCtx, ledger.lastConfirmedEntry, position -> false, true);

        long ledgerId = ledger.currentLedger.getId();
        List<LongLongPair> ranges = List.of(LongLongPair.of(1L, 1L), LongLongPair.of(3L, 3L));
        ManagedLedgerImpl.BatchReadEntriesCallback callback = new ManagedLedgerImpl.BatchReadEntriesCallback(
                ranges, 2, opReadEntry, PositionFactory.create(ledgerId, 3), readCtx);

        EntryImpl bufferedEntry = EntryImpl.create(ledgerId, 1, new byte[1]);
        callback.onRangeSubmitted();
        callback.onRangeSubmitted();
        // Range [1] completed; entry 1 is individually deleted while range [3] is still in flight...
        callback.readEntriesComplete(List.of(bufferedEntry), readCtx);
        cursor.delete(PositionFactory.create(ledgerId, 1));
        // ...then range [3] fails: the prefix [1] must be filtered out, released, and not delivered.
        callback.readEntriesFailed(new ManagedLedgerException("read failed"), readCtx);
        callback.submissionFinished();

        assertTrue(recording.await());
        assertTrue(recording.entries.isEmpty(), "individually deleted prefix entries must not be delivered");
        assertNotNull(recording.failure.get());
        assertEquals(bufferedEntry.refCnt(), 0, "the filtered-out prefix entry must be released");
    }

    @Test
    public void testSuccessDeliveryJumpsIndividuallyDeletedEntries() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("testSuccessDeliveryJumpsIndividuallyDeletedEntries");
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        Object readCtx = new Object();
        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 10, -1, recording,
                readCtx, ledger.lastConfirmedEntry, position -> false, true);

        long ledgerId = ledger.currentLedger.getId();
        // The scan skips entry 4, whose single-entry hole is merged into one range read [0..9]
        List<LongLongPair> ranges = List.of(LongLongPair.of(0L, 9L));
        List<LongLongPair> mergedHoles = List.of(LongLongPair.of(4L, 4L));
        LongPredicate shouldSkipEntry = entryId -> cursor.isMessageDeleted(ledgerId, entryId);
        ManagedLedgerImpl.BatchReadEntriesCallback callback = new ManagedLedgerImpl.BatchReadEntriesCallback(
                ranges, 9, opReadEntry, PositionFactory.create(ledgerId, 9), readCtx, shouldSkipEntry,
                mergedHoles);

        // Entry 7 was not skipped by the scan but is individually deleted while the range read is in
        // flight: it is dropped and released on arrival, the prefix walk jumps over it together with
        // the merged hole, and the tail of the window is still delivered.
        cursor.delete(PositionFactory.create(ledgerId, 7));

        List<Entry> readEntries = new ArrayList<>();
        EntryImpl holeEntry = null;
        EntryImpl deletedInFlightEntry = null;
        for (int i = 0; i <= 9; i++) {
            EntryImpl entry = EntryImpl.create(ledgerId, i, ("dummy-entry-" + i).getBytes(Encoding));
            if (i == 4) {
                holeEntry = entry;
            } else if (i == 7) {
                deletedInFlightEntry = entry;
            }
            readEntries.add(entry);
        }
        callback.onRangeSubmitted();
        callback.readEntriesComplete(readEntries, ranges.get(0));
        callback.submissionFinished();

        assertTrue(recording.await());
        assertEquals(recording.failure.get(), null);
        List<Long> deliveredEntryIds = new ArrayList<>();
        for (Entry entry : recording.entries) {
            deliveredEntryIds.add(entry.getEntryId());
        }
        assertEquals(deliveredEntryIds, List.of(0L, 1L, 2L, 3L, 5L, 6L, 8L, 9L));
        assertEquals(holeEntry.refCnt(), 0, "the merged hole entry must be released");
        assertEquals(deletedInFlightEntry.refCnt(), 0, "the entry deleted in flight must be released");
        assertEquals(cursor.getReadPosition().getEntryId(), 10);
    }

    /**
     * A hole entry that stops being skipped while its range read is in flight must still be released
     * without delivery: the expected count was reduced by the holes that the scan found, so
     * delivering the entry would reach the count while another range is still in flight, and
     * completing the batch then would advance the read position past that range's entries and drop
     * them.
     */
    @Test
    public void testBatchedSkipReadHoleEntryUnskippedOnArrivalDeliversInFlightRange() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testBatchedSkipReadHoleEntryUnskipped",
                initManagedLedgerConfig(defaultConfig()));
        for (int i = 0; i < 20; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor", InitialPosition.Earliest);

        // The scan skips entry 2 (a one-entry hole, merged into the range read [0..3]) and entries
        // 4..18 (too long a run to merge), so the window [0..19] builds the ranges [0..3] and [19..19].
        AtomicBoolean entryTwoInTracker = new AtomicBoolean(true);
        Predicate<Position> skipCondition = position -> {
            long entryId = position.getEntryId();
            if (entryId == 2) {
                return entryTwoInTracker.get();
            }
            return entryId >= 4 && entryId <= 18;
        };

        // While the range [0..3] is read, entry 2's delivery time passes and the tracker drops it, so
        // the skip condition no longer matches it. The range [19..19] is held to be still in flight.
        factory.getEntryCacheManager().clear();
        CompletableFuture<Void> releaseSecondRange = new CompletableFuture<>();
        bkc.setReadHandleInterceptor(new PulsarMockReadHandleInterceptor() {
            @Override
            public CompletableFuture<LedgerEntries> interceptReadAsync(long bkLedgerId, long firstEntry,
                                                                       long lastEntry, LedgerEntries entries) {
                if (firstEntry == 19) {
                    return releaseSecondRange.thenApply(ignored -> entries);
                }
                entryTwoInTracker.set(false);
                return CompletableFuture.completedFuture(entries);
            }
        });

        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        cursor.asyncReadEntriesWithSkip(20, -1, recording, null, PositionFactory.LATEST, skipCondition);

        try {
            // Entry 2 is a hole of the scan: it must be released even though the condition no longer
            // skips it, so that the batch waits for the held range instead of completing early.
            assertFalse(recording.latch.await(500, TimeUnit.MILLISECONDS),
                    "the batched read must wait for the in-flight range instead of completing early");
            releaseSecondRange.complete(null);
            assertTrue(recording.await());

            assertEquals(recording.failure.get(), null);
            List<Long> deliveredEntryIds = new ArrayList<>();
            for (Entry entry : recording.entries) {
                deliveredEntryIds.add(entry.getEntryId());
            }
            assertEquals(deliveredEntryIds, List.of(0L, 1L, 3L, 19L),
                    "the scan's hole entry must be released and the in-flight range delivered");
            assertEquals(cursor.getReadPosition().getEntryId(), 20);
            recording.entries.forEach(Entry::release);
        } finally {
            bkc.setReadHandleInterceptor(null);
        }
    }

    /**
     * An arriving range whose entries are all filtered on arrival must not finalize the batched read
     * while another range is in flight: the in-flight range can still deliver its entries, while
     * finalizing now would release them and read them again.
     */
    @Test
    public void testBatchReadEntriesCallbackWaitsWhenArrivingRangeFiltersToNothing() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testBatchedSkipReadFiltersToNothing",
                initManagedLedgerConfig(defaultConfig()));
        for (int i = 0; i < 16; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor", InitialPosition.Earliest);
        long ledgerId = ledger.currentLedger.getId();

        // The scan skips entry 1 (a one-entry hole, merged into the range read [0..4]) and entries
        // 5..13 (too long a run to merge), building the ranges [0..4] and [14..15].
        LongPredicate scanSkip = entryId -> entryId == 1 || (entryId >= 5 && entryId <= 13);
        List<LongLongPair> ranges = new ArrayList<>();
        List<LongLongPair> mergedHoles = new ArrayList<>();
        ManagedLedgerImpl.buildRanges(0, 15, scanSkip, 4, ranges, 8, 256, mergedHoles);
        assertEquals(ranges, List.of(LongLongPair.of(0L, 4L), LongLongPair.of(14L, 15L)));
        assertEquals(mergedHoles, List.of(LongLongPair.of(1L, 1L)));

        Object readCtx = new Object();
        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 16, -1, recording,
                readCtx, ledger.lastConfirmedEntry, position -> false, true);
        ManagedLedgerImpl.BatchReadEntriesCallback callback = new ManagedLedgerImpl.BatchReadEntriesCallback(
                ranges, 6, opReadEntry, PositionFactory.create(ledgerId, 15), readCtx,
                entryId -> scanSkip.test(entryId) || cursor.isMessageDeleted(ledgerId, entryId),
                mergedHoles);

        // The readable entries of the range [0..4] are individually deleted while the range read is
        // in flight: together with the merged hole entry 1, everything of the range is filtered on
        // arrival.
        List<Position> deletedInFlight = new ArrayList<>();
        for (long entryId : new long[]{0, 2, 3, 4}) {
            deletedInFlight.add(PositionFactory.create(ledgerId, entryId));
        }
        cursor.delete(deletedInFlight);
        callback.onRangeSubmitted();
        callback.onRangeSubmitted();
        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 0, new byte[1]),
                EntryImpl.create(ledgerId, 1, new byte[1]),
                EntryImpl.create(ledgerId, 2, new byte[1]),
                EntryImpl.create(ledgerId, 3, new byte[1]),
                EntryImpl.create(ledgerId, 4, new byte[1])), ranges.get(0));
        assertFalse(callback.shouldStopSubmission(),
                "an arrival that filters down to nothing must not finalize the batched read");

        // The other range's entries are delivered, and the prefix walk accepts the deleted, hole and
        // skipped entry ids in between, so that they form one contiguous prefix.
        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 14, new byte[1]),
                EntryImpl.create(ledgerId, 15, new byte[1])), ranges.get(1));
        callback.submissionFinished();

        assertTrue(recording.await());
        assertEquals(recording.failure.get(), null);
        List<Long> deliveredEntryIds = new ArrayList<>();
        for (Entry entry : recording.entries) {
            deliveredEntryIds.add(entry.getEntryId());
        }
        assertEquals(deliveredEntryIds, List.of(14L, 15L));
        assertEquals(cursor.getReadPosition().getEntryId(), 16);
    }

    /**
     * The condition can change while the scan runs, e.g. an entry acknowledged during it. The scan
     * must test every entry once, or an entry seen as readable by a hole's look-ahead and as skipped
     * afterwards would be counted out of the expected count twice, and the batch could complete with
     * a range still in flight and drop that range's entries.
     */
    @Test
    public void testBatchReadEntriesCallbackHoleCountHoldsWhenConditionChangesDuringScan() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testBatchedSkipReadScanConditionChanges",
                initManagedLedgerConfig(defaultConfig()));
        for (int i = 0; i < 14; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor", InitialPosition.Earliest);
        long ledgerId = ledger.currentLedger.getId();

        // Entry 1 is deleted; entry 2 is acknowledged between the look-ahead of entry 1's hole and the
        // point where the scan would reach it, so the look-ahead sees it as readable and every later
        // evaluation as skipped. Entries 4..12 are deleted, too long a run to merge.
        AtomicBoolean entryTwoAcknowledged = new AtomicBoolean();
        LongPredicate scanSkip = entryId -> {
            if (entryId == 1) {
                return true;
            }
            if (entryId == 2) {
                return entryTwoAcknowledged.getAndSet(true);
            }
            return entryId >= 4 && entryId <= 12;
        };
        List<LongLongPair> ranges = new ArrayList<>();
        List<LongLongPair> mergedHoles = new ArrayList<>();
        ManagedLedgerImpl.buildRanges(0, 13, scanSkip, 4, ranges, 8, 256, mergedHoles);
        // One hole of one entry: entry 2 is a readable entry of the range, and the expected count is
        // 4 + 1 - 1 = 4, so that the range [13..13] still in flight is never skipped.
        assertEquals(ranges, List.of(LongLongPair.of(0L, 3L), LongLongPair.of(13L, 13L)));
        assertEquals(mergedHoles, List.of(LongLongPair.of(1L, 1L)));

        Object readCtx = new Object();
        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        OpReadEntry opReadEntry = OpReadEntry.create(cursor, cursor.readPosition, 14, -1, recording,
                readCtx, ledger.lastConfirmedEntry, position -> false, true);
        ManagedLedgerImpl.BatchReadEntriesCallback callback = new ManagedLedgerImpl.BatchReadEntriesCallback(
                ranges, 4, opReadEntry, PositionFactory.create(ledgerId, 13), readCtx,
                entryId -> scanSkip.test(entryId) || cursor.isMessageDeleted(ledgerId, entryId),
                mergedHoles);

        callback.onRangeSubmitted();
        callback.onRangeSubmitted();
        // Entry 1 is the scan's hole, entry 2 is skipped now: only 0 and 3 are delivered, which is
        // short of the expected count, so the batch must wait for the range [13..13].
        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 0, new byte[1]),
                EntryImpl.create(ledgerId, 1, new byte[1]),
                EntryImpl.create(ledgerId, 2, new byte[1]),
                EntryImpl.create(ledgerId, 3, new byte[1])), ranges.get(0));
        assertFalse(callback.shouldStopSubmission(),
                "a matching hole count must not complete the batch before the other range reported");

        callback.readEntriesComplete(List.of(EntryImpl.create(ledgerId, 13, new byte[1])), ranges.get(1));
        callback.submissionFinished();

        assertTrue(recording.await());
        assertEquals(recording.failure.get(), null);
        List<Long> deliveredEntryIds = new ArrayList<>();
        for (Entry entry : recording.entries) {
            deliveredEntryIds.add(entry.getEntryId());
        }
        assertEquals(deliveredEntryIds, List.of(0L, 3L, 13L));
        assertEquals(cursor.getReadPosition().getEntryId(), 14);
    }

    @Test
    public void testReadEntriesFromDifferentLedgersWithSkipCondition() throws Exception {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(5);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testReadEntriesWithSkipCondition", config);
        ledger = Mockito.spy(ledger);

        AtomicInteger counter = new AtomicInteger();
        Mockito.doAnswer(inv -> {
            counter.incrementAndGet();
            return inv.callRealMethod();
        }).when(ledger).asyncReadEntries(Mockito.any());
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");

        Position lastPosition = null;
        for (int i = 0; i < 12; i++) {
            lastPosition = ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        cursor.asyncReadEntriesWithSkip(100, -1, recording, null, PositionFactory.LATEST,
                position -> position.getEntryId() % 2 == 0);

        assertTrue(recording.await());
        assertEquals(recording.failure.get(), null);
        assertEquals(recording.entries.size(), 5);
        // Read entries from 3 ledgers, the counter is 3.
        assertEquals(counter.get(), 3);
        Position readPosition = cursor.getReadPosition();
        assertTrue(readPosition.getLedgerId() == lastPosition.getLedgerId()
                && readPosition.getEntryId() == lastPosition.getEntryId() + 1);
    }

    @Test
    public void testReadEntriesFromDifferentLedgersWithDeletedLedgerEnds() throws Exception {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(5);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testReadEntriesWithDeletedLedgerEnds", config);
        ledger = Mockito.spy(ledger);

        AtomicInteger counter = new AtomicInteger();
        Mockito.doAnswer(inv -> {
            counter.incrementAndGet();
            return inv.callRealMethod();
        }).when(ledger).asyncReadEntries(Mockito.any());
        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");

        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            positions.add(ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding)));
        }
        // Individually delete the last entry of each closed ledger, so that every scan window ends on a
        // deleted position and the read position is advanced through the deleted-range branch of
        // getNextAvailablePosition.
        Set<Position> ledgerEnds = new HashSet<>();
        for (int i = 0; i < positions.size() - 1; i++) {
            if (positions.get(i).getLedgerId() != positions.get(i + 1).getLedgerId()) {
                ledgerEnds.add(positions.get(i));
            }
        }
        assertEquals(ledgerEnds.size(), 2);
        cursor.delete(ledgerEnds);

        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        cursor.asyncReadEntries(100, -1, recording, null, PositionFactory.LATEST);

        assertTrue(recording.await());
        assertEquals(recording.failure.get(), null);
        assertEquals(recording.entries.size(), 10);
        // One read per ledger: the deleted ledger ends are hopped over without an extra read round-trip.
        assertEquals(counter.get(), 3);
        assertEquals(cursor.getReadPosition(), positions.get(positions.size() - 1).getNext());
    }

    @Test
    public void testReadEntriesFromOneSameLedgerWithSkipCondition() throws Exception {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testReadEntriesWithSkipCondition", config);
        ledger = Mockito.spy(ledger);

        AtomicInteger counter = new AtomicInteger();
        Mockito.doAnswer(inv -> {
            counter.incrementAndGet();
            return inv.callRealMethod();
        }).when(ledger).asyncReadEntries(Mockito.any());

        @Cleanup
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("test-cursor");

        Position lastPosition = null;
        for (int i = 0; i < 81; i++) {
            lastPosition = ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }

        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        // Every 9th entry is read: the 8-entry holes between them are too wide to merge, so each read
        // entry is a range of its own.
        cursor.asyncReadEntriesWithSkip(100, -1, recording, null, PositionFactory.LATEST,
                position -> position.getEntryId() % 9 != 0);

        assertTrue(recording.await());
        // The 9-range window exceeds MAX_BATCHED_READ_RANGES(4) and is served by 3 scan windows within
        // the same read operation.
        assertEquals(counter.get(), 3);

        assertEquals(recording.failure.get(), null);
        assertEquals(recording.entries.size(), 9);

        Position readPosition = cursor.getReadPosition();
        assertTrue(readPosition.getLedgerId() == lastPosition.getLedgerId()
                && readPosition.getEntryId() == lastPosition.getEntryId() + 1);
    }

    @Test
    public void testBatchedSkipReadCapsConcurrentRangeSubmissions() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testBatchedSkipReadCapsConcurrentRangeSubmissions", config);
        for (int i = 0; i < 46; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }
        // Spy the ledger only after every entry is added: the entry cache keeps the pre-spy instance and
        // validates its reads against that instance's lastConfirmedEntry, so the spy must copy the state
        // of a ledger that already contains all the entries. The cursor is opened on the spy (so the stub
        // below intercepts its range reads) at the earliest position, so the first read scans them all.
        ledger = Mockito.spy(ledger);
        @Cleanup
        ManagedCursorImpl cursor =
                (ManagedCursorImpl) ledger.openCursor("test-cursor", InitialPosition.Earliest);

        // Delay every BK read so no range completion can interleave with the submission loop, and clear
        // the cache so nothing completes synchronously.
        factory.getEntryCacheManager().clear();
        bkc.setReadHandleInterceptor(new PulsarMockReadHandleInterceptor() {
            @Override
            public CompletableFuture<LedgerEntries> interceptReadAsync(long ledgerId, long firstEntry,
                                                                       long lastEntry, LedgerEntries entries) {
                return CompletableFuture.supplyAsync(() -> entries,
                        CompletableFuture.delayedExecutor(500, TimeUnit.MILLISECONDS));
            }
        });

        AtomicInteger submitCount = new AtomicInteger();
        Mockito.doAnswer(inv -> {
            submitCount.incrementAndGet();
            return inv.callRealMethod();
        }).when(ledger).asyncReadEntry(Mockito.any(ReadHandle.class), Mockito.anyLong(),
                Mockito.anyLong(), Mockito.anyLong(), Mockito.any(), Mockito.any(ReadEntriesCallback.class),
                Mockito.any(), Mockito.anyBoolean());

        // First read: 6 ranges exist in the window, separated by 8-entry holes - wider than a merged
        // hole, so the scan splits them - but only the first 4 may be submitted. The truncated window no
        // longer reaches the last confirmed entry, so the read does not complete early:
        // checkReadCompletion issues the continuation read of the SAME operation for the remaining 2
        // ranges, and the single callback delivers all 6 entries.
        CountDownLatch latch = new CountDownLatch(1);
        List<Entry> delivered = new ArrayList<>();
        cursor.asyncReadEntriesWithSkip(46, -1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                delivered.addAll(entries);
                latch.countDown();
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                fail("expected readEntriesComplete");
            }
        }, null, PositionFactory.LATEST, position -> position.getEntryId() % 9 != 0);

        // The submission loop runs synchronously on the calling thread while every BK read is stalled,
        // so exactly MAX_BATCHED_READ_RANGES(4) ranges must have been submitted when the call returns.
        assertEquals(submitCount.get(), 4,
                "a scan window must not submit more than MAX_BATCHED_READ_RANGES range reads");

        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertEquals(submitCount.get(), 6, "the continuation window must submit the remaining 2 ranges");
        assertEquals(delivered.size(), 6);
        for (int i = 0; i < 6; i++) {
            assertEquals(delivered.get(i).getEntryId(), 9L * i);
        }
        assertEquals(cursor.getReadPosition().getEntryId(), 46);
        delivered.forEach(Entry::release);

        bkc.setReadHandleInterceptor(null);
    }

    /**
     * A failure of a later range of a batched skip-read must not finalize the read on its own: with
     * autoSkipNonRecoverableData enabled, an empty prefix would reach the auto-skip branch of the
     * failure path, which skips the whole window from the read position - including the entries of the
     * first range that is still being read and would have been delivered. The later range's failure
     * must wait for the in-flight first range instead, deliver its entries, and leave the cursor at
     * the failed range, where a retry fails at the read position and skips only that range's entries.
     */
    @Test
    public void testBatchedSkipReadLaterRangeFailureWaitsForFirstRange() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setAutoSkipNonRecoverableData(true);
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testBatchedSkipReadLaterRangeFailureWaits", config);
        long ledgerId = -1;
        for (int i = 0; i < 20; i++) {
            Position position = ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
            ledgerId = position.getLedgerId();
        }
        @Cleanup
        ManagedCursorImpl cursor =
                (ManagedCursorImpl) ledger.openCursor("test-cursor", InitialPosition.Earliest);
        // Delete entries 4 to 12, a 9-entry hole: the scan window [0..19] splits into the ranges
        // [0..3] and [13..19], too far apart to merge into one read.
        List<Position> hole = new ArrayList<>();
        for (long entryId = 4; entryId <= 12; entryId++) {
            hole.add(PositionFactory.create(ledgerId, entryId));
        }
        cursor.delete(hole);

        // Hold the first range's bookie read; fail the second range's read with a non-recoverable
        // error while the first one is still in flight. Clear the cache so both ranges read storage.
        factory.getEntryCacheManager().clear();
        CompletableFuture<Void> releaseFirstRange = new CompletableFuture<>();
        bkc.setReadHandleInterceptor(new PulsarMockReadHandleInterceptor() {
            @Override
            public CompletableFuture<LedgerEntries> interceptReadAsync(long bkLedgerId, long firstEntry,
                                                                       long lastEntry, LedgerEntries entries) {
                if (firstEntry == 0) {
                    return releaseFirstRange.thenApply(ignored -> entries);
                }
                CompletableFuture<LedgerEntries> failedRead = new CompletableFuture<>();
                failedRead.completeExceptionally(BKException.create(BKException.Code.NoSuchEntryException));
                return failedRead;
            }
        });

        Predicate<Position> skipHole = position -> position.getEntryId() >= 4 && position.getEntryId() <= 12;
        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        cursor.asyncReadEntriesWithSkip(20, -1, recording, null, PositionFactory.LATEST, skipHole);

        try {
            // The failed second range must not finalize the read with an empty prefix while the first
            // range is held: that would auto-skip the whole window and complete without entries.
            assertFalse(recording.latch.await(500, TimeUnit.MILLISECONDS),
                    "the batched read must wait for the in-flight first range");
            releaseFirstRange.complete(null);
            assertTrue(recording.await());

            // The first range's entries are delivered and nothing was skipped for them.
            assertEquals(recording.failure.get(), null);
            assertEquals(recording.entries.size(), 4);
            for (int i = 0; i < 4; i++) {
                assertEquals(recording.entries.get(i).getEntryId(), i);
                assertFalse(cursor.isMessageDeleted(ledgerId, i),
                        "a delivered entry of the first range must not be marked as skipped");
            }
            // The cursor waits at the failed range: the read position sits on the individually
            // deleted hole before it, which the next read's scan skips.
            assertEquals(cursor.getReadPosition().getEntryId(), 4);
            recording.entries.forEach(Entry::release);
            recording.entries.clear();

            // The retry scans [13..19] as one contiguous range and fails at the read position: the
            // auto-skip branch skips only that range's entries, as it did before batching.
            RecordingReadEntriesCallback retryRecording = new RecordingReadEntriesCallback();
            cursor.asyncReadEntriesWithSkip(20, -1, retryRecording, null, PositionFactory.LATEST, skipHole);
            assertTrue(retryRecording.await());
            for (long entryId = 13; entryId <= 19; entryId++) {
                assertTrue(cursor.isMessageDeleted(ledgerId, entryId),
                        "the retry must skip the entries of the failed range");
            }
            assertFalse(cursor.hasMoreEntries());
            retryRecording.entries.forEach(Entry::release);
        } finally {
            bkc.setReadHandleInterceptor(null);
        }
    }

    /**
     * A small hole inside a batched skip-read window is read through when batch reads are enabled: the
     * window becomes one range read, one request to the bookie, and the entries of the hole that the
     * read returns are released without being delivered, so the skip condition still holds.
     */
    @Test
    public void testBatchedSkipReadMergesSmallHoleIntoOneRangeRead() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("testBatchedSkipReadMergesSmallHole", config);
        for (int i = 0; i < 10; i++) {
            ledger.addEntry(("dummy-entry-" + i).getBytes(Encoding));
        }
        ledger = Mockito.spy(ledger);
        @Cleanup
        ManagedCursorImpl cursor =
                (ManagedCursorImpl) ledger.openCursor("test-cursor", InitialPosition.Earliest);
        // Entry 4 is skipped: a hole of one entry, well within the merged-hole distance
        Predicate<Position> skipHole = position -> position.getEntryId() == 4;

        factory.getEntryCacheManager().clear();
        AtomicInteger submitCount = new AtomicInteger();
        Mockito.doAnswer(inv -> {
            submitCount.incrementAndGet();
            return inv.callRealMethod();
        }).when(ledger).asyncReadEntry(Mockito.any(ReadHandle.class), Mockito.anyLong(),
                Mockito.anyLong(), Mockito.anyLong(), Mockito.any(), Mockito.any(ReadEntriesCallback.class),
                Mockito.any(), Mockito.anyBoolean());

        RecordingReadEntriesCallback recording = new RecordingReadEntriesCallback();
        cursor.asyncReadEntriesWithSkip(10, -1, recording, null, PositionFactory.LATEST, skipHole);

        assertTrue(recording.await());
        assertEquals(recording.failure.get(), null);
        // One range read covers the whole window, hole included
        assertEquals(submitCount.get(), 1, "a small hole must be read through by a single range read");
        assertEquals(recording.entries.size(), 9);
        for (int i = 0; i < 9; i++) {
            assertEquals(recording.entries.get(i).getEntryId(), i < 4 ? i : i + 1);
        }
        assertEquals(cursor.getReadPosition().getEntryId(), 10);
        recording.entries.forEach(Entry::release);
    }

    // ===== Unit tests for buildRanges =====

    private static List<LongLongPair> callBuildRanges(long firstEntry, long lastEntry, long ledgerId,
                                                      Predicate<Position> skipCondition) {
        return ManagedLedgerImpl.buildRanges(firstEntry, lastEntry, ledgerId, skipCondition);
    }

    @Test
    public void testBuildRangesNoSkip() {
        List<LongLongPair> ranges = callBuildRanges(0, 4, 1, pos -> false);

        assertEquals(ranges.size(), 1);
        assertEquals(ranges.get(0), LongLongPair.of(0L, 4L));
    }

    @Test
    public void testBuildRangesAllSkipped() {
        List<LongLongPair> ranges = callBuildRanges(0, 4, 1, pos -> true);

        assertTrue(ranges.isEmpty());
    }

    @Test
    public void testBuildRangesSingleEntryNotSkipped() {
        List<LongLongPair> ranges = callBuildRanges(5, 5, 1, pos -> false);

        assertEquals(ranges.size(), 1);
        assertEquals(ranges.get(0), LongLongPair.of(5L, 5L));
    }

    @Test
    public void testBuildRangesSingleEntrySkipped() {
        List<LongLongPair> ranges = callBuildRanges(5, 5, 1, pos -> true);

        assertTrue(ranges.isEmpty());
    }

    @Test
    public void testBuildRangesSkipFirst() {
        List<LongLongPair> ranges = callBuildRanges(0, 4, 1, pos -> pos.getEntryId() == 0);

        assertEquals(ranges.size(), 1);
        assertEquals(ranges.get(0), LongLongPair.of(1L, 4L));
    }

    @Test
    public void testBuildRangesSkipLast() {
        List<LongLongPair> ranges = callBuildRanges(0, 4, 1, pos -> pos.getEntryId() == 4);

        assertEquals(ranges.size(), 1);
        assertEquals(ranges.get(0), LongLongPair.of(0L, 3L));
    }

    @Test
    public void testBuildRangesMultipleDisjointRanges() {
        // Skip entry 2 and 5: ranges should be [0,1], [3,4], [6,6]
        List<LongLongPair> ranges = callBuildRanges(0, 6, 1,
                pos -> pos.getEntryId() == 2 || pos.getEntryId() == 5);

        assertEquals(ranges.size(), 3);
        assertEquals(ranges.get(0), LongLongPair.of(0L, 1L));
        assertEquals(ranges.get(1), LongLongPair.of(3L, 4L));
        assertEquals(ranges.get(2), LongLongPair.of(6L, 6L));
    }

    @Test
    public void testBuildRangesConsecutiveSkipsInMiddle() {
        // Skip entries 2,3,4: ranges should be [0,1], [5,6]
        List<LongLongPair> ranges = callBuildRanges(0, 6, 1,
                pos -> pos.getEntryId() >= 2 && pos.getEntryId() <= 4);

        assertEquals(ranges.size(), 2);
        assertEquals(ranges.get(0), LongLongPair.of(0L, 1L));
        assertEquals(ranges.get(1), LongLongPair.of(5L, 6L));
    }

    @Test
    public void testBuildRangesSkipEvenEntries() {
        // Skip even entries: each range is a single entry [1,1], [3,3], [5,5]
        List<LongLongPair> ranges = callBuildRanges(0, 5, 1, pos -> pos.getEntryId() % 2 == 0);

        assertEquals(ranges.size(), 3);
        assertEquals(ranges.get(0), LongLongPair.of(1L, 1L));
        assertEquals(ranges.get(1), LongLongPair.of(3L, 3L));
        assertEquals(ranges.get(2), LongLongPair.of(5L, 5L));
    }

    @Test
    public void testBuildRangesPredicateUsesLedgerId() {
        // Skip entries in ledger 1, but predicate checks ledgerId
        List<LongLongPair> ranges = callBuildRanges(0, 2, 1, pos -> pos.getLedgerId() == 1);

        assertTrue(ranges.isEmpty());

        // Now with a different ledgerId, nothing should be skipped
        ranges = callBuildRanges(0, 2, 2, pos -> pos.getLedgerId() == 1);

        assertEquals(ranges.size(), 1);
        assertEquals(ranges.get(0), LongLongPair.of(0L, 2L));
    }

    @Test
    public void testBuildRangesLargeEntryIds() {
        // Use values large enough to test long range but not so large as to overflow
        long first = 999_999_999_999L;
        long last = 999_999_999_999L + 2;
        List<LongLongPair> ranges = callBuildRanges(first, last, 1, pos -> false);

        assertEquals(ranges.size(), 1);
        assertEquals(ranges.get(0), LongLongPair.of(first, last));
    }

    @Test
    public void testBuildRangesOnlyMiddleKept() {
        // Only keep entry 3, skip everything else
        List<LongLongPair> ranges = callBuildRanges(0, 6, 1, pos -> pos.getEntryId() != 3);

        assertEquals(ranges.size(), 1);
        assertEquals(ranges.get(0), LongLongPair.of(3L, 3L));
    }

    @Test
    public void testBuildRangesSkipMiddleEntry() {
        List<LongLongPair> ranges = callBuildRanges(10, 12, 5, pos -> pos.getEntryId() == 11);

        assertEquals(ranges.size(), 2);
        assertEquals(ranges.get(0), LongLongPair.of(10L, 10L));
        assertEquals(ranges.get(1), LongLongPair.of(12L, 12L));
    }

    @Test
    public void testBuildRangesPositionFieldsCorrect() {
        // Verify that the predicate receives correct ledgerId and entryId
        List<Long> seenLedgerIds = new ArrayList<>();
        List<Long> seenEntryIds = new ArrayList<>();

        callBuildRanges(3, 5, 99, pos -> {
            seenLedgerIds.add(pos.getLedgerId());
            seenEntryIds.add(pos.getEntryId());
            return false;
        });

        assertEquals(seenLedgerIds, Arrays.asList(99L, 99L, 99L));
        assertEquals(seenEntryIds, Arrays.asList(3L, 4L, 5L));
    }

    private static List<LongLongPair> callBuildRangesWithHoleMerging(long firstEntry, long lastEntry,
                                                                     LongPredicate shouldSkipEntry,
                                                                     long maxMergedHoleDistance,
                                                                     long maxMergedRangeEntries,
                                                                     List<LongLongPair> mergedHoles) {
        List<LongLongPair> ranges = new ArrayList<>();
        ManagedLedgerImpl.buildRanges(firstEntry, lastEntry, shouldSkipEntry, Integer.MAX_VALUE, ranges,
                maxMergedHoleDistance, maxMergedRangeEntries, mergedHoles);
        return ranges;
    }

    @Test
    public void testBuildRangesMergesSmallHoleIntoOneRange() {
        // Skip entry 5, a hole of one entry: read through it instead of splitting [1..4] and [6..10]
        List<LongLongPair> mergedHoles = new ArrayList<>();
        List<LongLongPair> ranges = callBuildRangesWithHoleMerging(1, 10,
                entryId -> entryId == 5, 8, 256, mergedHoles);

        assertEquals(ranges.size(), 1);
        assertEquals(ranges.get(0), LongLongPair.of(1L, 10L));
        assertEquals(mergedHoles, List.of(LongLongPair.of(5L, 5L)));
    }

    @Test
    public void testBuildRangesMergesOnlyHolesWithinMaxDistance() {
        // A hole one entry away merges with a maximum distance of 3, a hole four entries away splits
        List<LongLongPair> mergedHoles = new ArrayList<>();
        List<LongLongPair> ranges = callBuildRangesWithHoleMerging(0, 10,
                entryId -> entryId == 2 || (entryId >= 6 && entryId <= 8), 3, 256, mergedHoles);

        assertEquals(ranges.size(), 2);
        assertEquals(ranges.get(0), LongLongPair.of(0L, 5L));
        assertEquals(ranges.get(1), LongLongPair.of(9L, 10L));
        assertEquals(mergedHoles, List.of(LongLongPair.of(2L, 2L)));
    }

    @Test
    public void testBuildRangesHoleMergingDisabledSplitsEveryHole() {
        List<LongLongPair> mergedHoles = new ArrayList<>();
        List<LongLongPair> ranges = callBuildRangesWithHoleMerging(1, 10,
                entryId -> entryId == 5, 0, 256, mergedHoles);

        assertEquals(ranges.size(), 2);
        assertEquals(ranges.get(0), LongLongPair.of(1L, 4L));
        assertEquals(ranges.get(1), LongLongPair.of(6L, 10L));
        assertTrue(mergedHoles.isEmpty());
    }

    @Test
    public void testBuildRangesHoleMergingBoundedByMaxRangeEntries() {
        // The hole is small, but merging it would span 11 entries of a maximum of 10
        List<LongLongPair> mergedHoles = new ArrayList<>();
        List<LongLongPair> ranges = callBuildRangesWithHoleMerging(0, 12,
                entryId -> entryId == 10, 8, 10, mergedHoles);

        assertEquals(ranges.size(), 2);
        assertEquals(ranges.get(0), LongLongPair.of(0L, 9L));
        assertEquals(ranges.get(1), LongLongPair.of(11L, 12L));
        assertTrue(mergedHoles.isEmpty());
    }

    @Test
    public void testBuildRangesTrailingSkippedRunIsNotMerged() {
        List<LongLongPair> mergedHoles = new ArrayList<>();
        List<LongLongPair> ranges = callBuildRangesWithHoleMerging(0, 6,
                entryId -> entryId >= 3, 8, 256, mergedHoles);

        assertEquals(ranges.size(), 1);
        assertEquals(ranges.get(0), LongLongPair.of(0L, 2L));
        assertTrue(mergedHoles.isEmpty());
    }

    @Test
    public void testBuildRangesKeepsHolesDisjointWhenConditionChangesDuringScan() {
        // The condition reads live cursor state: entry 2 is acknowledged between the look-ahead of the
        // hole at entry 1 and the point where the scan would reach it, so the look-ahead sees it as
        // readable and every later evaluation as skipped. The scan must consume the look-ahead's
        // result; testing entry 2 again would start another hole from the same rangeEnd + 1 and count
        // entry 1 out of the expected count twice.
        AtomicBoolean entryTwoAcknowledged = new AtomicBoolean();
        LongPredicate scanSkip = entryId -> {
            if (entryId == 1) {
                return true;
            }
            if (entryId == 2) {
                return entryTwoAcknowledged.getAndSet(true);
            }
            return entryId >= 4 && entryId <= 12;
        };
        List<LongLongPair> mergedHoles = new ArrayList<>();
        List<LongLongPair> ranges = callBuildRangesWithHoleMerging(0, 13, scanSkip, 8, 256, mergedHoles);

        assertEquals(ranges, List.of(LongLongPair.of(0L, 3L), LongLongPair.of(13L, 13L)));
        assertEquals(mergedHoles, List.of(LongLongPair.of(1L, 1L)));
    }

    @DataProvider(name = "maxEntriesForPayloadProcessorFailure")
    public static Object[][] maxEntriesForPayloadProcessorFailure() {
        return new Object[][]{
                // The add that the processor fails fills the ledger
                {2},
                // The add after it fills the ledger. It fails because the ledger is not un-fenced yet
                {3}
        };
    }

    @Test(timeOut = 30_000, dataProvider = "maxEntriesForPayloadProcessorFailure")
    public void testAddsContinueAfterPayloadProcessorFailsOnAddThatFillsLedger(int maxEntriesPerLedger)
            throws Exception {
        AtomicBoolean processorFails = new AtomicBoolean();
        ManagedLedger ledger = openLedgerWithPayloadProcessor(maxEntriesPerLedger, processorFails::get);

        Position first = addEntry(ledger, "first").get(10, TimeUnit.SECONDS);
        processorFails.set(true);
        for (int i = 1; i < maxEntriesPerLedger; i++) {
            assertThatThrownBy(() -> addEntry(ledger, "failed").get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ManagedLedgerException.ManagedLedgerInterceptException.class);
        }
        processorFails.set(false);
        unfenceLikeTopic(ledger);

        assertThat(addEntry(ledger, "second").get(10, TimeUnit.SECONDS))
                .as("the next add goes to the ledger that is still open")
                .isEqualTo(PositionFactory.create(first.getLedgerId(), 1));
        assertThat(addEntry(ledger, "third").get(10, TimeUnit.SECONDS).getLedgerId())
                .as("the ledger was rolled over after that add")
                .isGreaterThan(first.getLedgerId());
        assertThat(ledger.getNumberOfEntries()).isEqualTo(3);
    }

    @Test(timeOut = 30_000)
    public void testAddsContinueAfterPayloadProcessorFailsOnQueuedAddThatFillsNewLedger() throws Exception {
        // The first two adds fill the first ledger. The fourth one fills the second ledger
        AtomicInteger processed = new AtomicInteger();
        ManagedLedger ledger = openLedgerWithPayloadProcessor(2, () -> processed.incrementAndGet() == 4);

        List<CompletableFuture<Position>> adds = new ArrayList<>();
        // The adds need this lock, so none of them runs before all of them are submitted. The adds after the second
        // one are then queued until the second ledger is created
        synchronized (ledger) {
            for (int i = 0; i < 6; i++) {
                adds.add(addEntry(ledger, "entry-" + i));
            }
        }
        for (int i = 0; i < 3; i++) {
            adds.get(i).get(10, TimeUnit.SECONDS);
        }
        for (int i = 3; i < 6; i++) {
            CompletableFuture<Position> failed = adds.get(i);
            assertThatThrownBy(() -> failed.get(10, TimeUnit.SECONDS)).as("add %s", i)
                    .hasCauseInstanceOf(ManagedLedgerException.ManagedLedgerInterceptException.class);
        }
        unfenceLikeTopic(ledger);

        long secondLedgerId = adds.get(2).join().getLedgerId();
        assertThat(secondLedgerId).isGreaterThan(adds.get(1).join().getLedgerId());
        assertThat(addEntry(ledger, "next").get(10, TimeUnit.SECONDS))
                .isEqualTo(PositionFactory.create(secondLedgerId, 1));
        assertThat(addEntry(ledger, "last").get(10, TimeUnit.SECONDS).getLedgerId()).isGreaterThan(secondLedgerId);
        assertThat(ledger.getNumberOfEntries()).isEqualTo(5);
    }

    private ManagedLedger openLedgerWithPayloadProcessor(int maxEntriesPerLedger, Supplier<Boolean> processorFails)
            throws Exception {
        ManagedLedgerInterceptor interceptor = mock(ManagedLedgerInterceptor.class);
        doAnswer(invocation -> {
            if (processorFails.get()) {
                throw new RuntimeException("payload processor failure");
            }
            return null;
        }).when(interceptor).processPayloadBeforeLedgerWrite(any(), any());
        ManagedLedgerConfig config = initManagedLedgerConfig(new ManagedLedgerConfig());
        config.setMaxEntriesPerLedger(maxEntriesPerLedger);
        config.setManagedLedgerInterceptor(interceptor);
        return factory.open("payload_processor_failure_test_ledger", config);
    }

    /** What the broker does when it un-fences a topic, after all its pending adds completed. */
    private static void unfenceLikeTopic(ManagedLedger ledger) {
        ledger.readyToCreateNewLedger();
        ledger.unfenceForInterceptorException();
    }

    private static CompletableFuture<Position> addEntry(ManagedLedger ledger, String data) {
        CompletableFuture<Position> result = new CompletableFuture<>();
        ledger.asyncAddEntry(data.getBytes(Encoding), new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                result.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                result.completeExceptionally(exception);
            }
        }, null);
        return result;
    }
}
