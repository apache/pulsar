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
import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;
import io.netty.buffer.ByteBuf;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.bookkeeper.client.AsyncCallback.CreateCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.PulsarMockLedgerHandle;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.BadVersionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;
import org.apache.bookkeeper.mledger.proto.MLDataFormats.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testng.annotations.Test;

public class ManagedLedgerErrorsTest extends MockedBookKeeperTestCase {

    @Test
    public void removingCursor() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ManagedCursor c1 = ledger.openCursor("c1");

        assertTrue(metadataStore.exists("/managed-ledgers/my_test_ledger/c1").join());

        metadataStore.failConditional(new MetadataStoreException.BadVersionException("err"), (op, path) ->
                op == FaultInjectionMetadataStore.OperationType.PUT
                        && path.equals("/managed-ledgers/my_test_ledger/c1")
        );

        try {
            c1.close();
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        bkc.failNow(BKException.Code.NoSuchLedgerExistsException);

        // Cursor ledger deletion will fail, but that should not prevent the deleteCursor to fail
        ledger.deleteCursor("c1");

        assertFalse(metadataStore.exists("/managed-ledgers/my_test_ledger/c1").join());
        assertEquals(bkc.getLedgers().size(), 1);
    }

    @Test
    public void removingCursor2() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ledger.openCursor("c1");

        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                op == FaultInjectionMetadataStore.OperationType.DELETE
                        && path.equals("/managed-ledgers/my_test_ledger/c1")
        );

        try {
            ledger.deleteCursor("c1");
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }
    }

    @Test
    public void closingManagedLedger() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ledger.openCursor("c1");
        ledger.addEntry("entry".getBytes());

        bkc.failNow(BKException.Code.NoSuchLedgerExistsException);

        try {
            ledger.close();
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // ML should be closed even if it failed before
        try {
            ledger.addEntry("entry".getBytes());
            fail("managed ledger was closed");
        } catch (ManagedLedgerException e) {
            // ok
        }
    }

    @Test
    public void asyncClosingManagedLedger() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ledger.openCursor("c1");

        bkc.failNow(BKException.Code.NoSuchLedgerExistsException);

        final CountDownLatch latch = new CountDownLatch(1);
        ledger.asyncClose(new CloseCallback() {
            public void closeFailed(ManagedLedgerException exception, Object ctx) {
                latch.countDown();
            }

            public void closeComplete(Object ctx) {
                fail("should have failed");
            }
        }, null);

        latch.await();
    }

    @Test
    public void errorInRecovering() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ledger.addEntry("entry".getBytes());

        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        bkc.failNow(BKException.Code.LedgerFencedException);

        try {
            ledger = factory2.open("my_test_ledger");
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger");
    }

    @Test
    public void errorInRecovering2() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ledger.addEntry("entry".getBytes());

        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        bkc.failAfter(1, BKException.Code.LedgerFencedException);

        try {
            ledger = factory2.open("my_test_ledger");
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger");
    }

    @Test
    public void errorInRecovering3() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ledger.addEntry("entry".getBytes());

        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        bkc.failAfter(1, BKException.Code.LedgerFencedException);

        try {
            ledger = factory2.open("my_test_ledger");
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger");
    }

    @Test
    public void errorInRecovering4() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ledger.addEntry("entry".getBytes());

        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);


        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger")
                        && op == FaultInjectionMetadataStore.OperationType.PUT
        );

        try {
            ledger = factory2.open("my_test_ledger");
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger");
    }

    @Test
    public void errorInRecovering5() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ledger.addEntry("entry".getBytes());

        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger")
                        && op == FaultInjectionMetadataStore.OperationType.GET_CHILDREN
        );

        try {
            ledger = factory2.open("my_test_ledger");
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger");
    }

    @Test
    public void errorInRecovering6() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ledger.openCursor("c1");
        ledger.addEntry("entry".getBytes());

        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger/c1")
                        && op == FaultInjectionMetadataStore.OperationType.GET
        );

        try {
            ledger = factory2.open("my_test_ledger");
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger");
    }

    @Test
    public void passwordError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", new ManagedLedgerConfig().setPassword("password"));
        ledger.openCursor("c1");
        ledger.addEntry("entry".getBytes());

        ledger.close();

        try {
            ledger = factory.open("my_test_ledger", new ManagedLedgerConfig().setPassword("wrong-password"));
            fail("should fail for password error");
        } catch (ManagedLedgerException e) {
            // ok
        }
    }

    @Test
    public void digestError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger",
                new ManagedLedgerConfig().setDigestType(DigestType.CRC32));
        ledger.openCursor("c1");
        ledger.addEntry("entry".getBytes());

        ledger.close();

        try {
            ledger = factory.open("my_test_ledger", new ManagedLedgerConfig().setDigestType(DigestType.MAC));
            fail("should fail for digest error");
        } catch (ManagedLedgerException e) {
            // ok
        }
    }

    @Test(timeOut = 20000, invocationCount = 1, skipFailedInvocations = true, enabled = false)
    public void errorInUpdatingLedgersList() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", new ManagedLedgerConfig().setMaxEntriesPerLedger(1));

        CompletableFuture<Void> promise = new CompletableFuture<>();

        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger")
                        && op == FaultInjectionMetadataStore.OperationType.PUT
        );

        ledger.asyncAddEntry("entry".getBytes(), new AddEntryCallback() {
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                // not-ok
            }

            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                // ok
            }
        }, null);

        ledger.asyncAddEntry("entry".getBytes(), new AddEntryCallback() {
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                promise.complete(null);
            }

            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                promise.completeExceptionally(new Exception("should have failed"));
            }
        }, null);

        promise.get();
    }

    @Test
    public void recoverAfterZnodeVersionError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", new ManagedLedgerConfig().setMaxEntriesPerLedger(1));

        metadataStore.failConditional(new MetadataStoreException.BadVersionException("err"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger")
                        && op == FaultInjectionMetadataStore.OperationType.PUT
        );

        // First write will succeed
        ledger.addEntry("test".getBytes());

        try {
            // This write will try to create a ledger and it will fail at it
            ledger.addEntry("entry".getBytes());
            fail("should fail");
        } catch (ManagedLedgerFencedException e) {
            // ok
        }

        try {
            // At this point the ledger should be fenced for good
            ledger.addEntry("entry".getBytes());
            fail("should fail");
        } catch (ManagedLedgerFencedException e) {
            // ok
        }
    }

    @Test
    public void recoverAfterZnodeVersionErrorWhileTrimming() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger_trim",
                new ManagedLedgerConfig()
                        .setMaxEntriesPerLedger(2));
        ledger.addEntry("test".getBytes());
        ledger.addEntry("test".getBytes());
        ledger.addEntry("test".getBytes());

        metadataStore.failConditional(new MetadataStoreException.BadVersionException("err"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger_trim")
                        && op == FaultInjectionMetadataStore.OperationType.PUT
        );

        CompletableFuture<?> handle = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(handle);
        assertThat(expectThrows(ExecutionException.class, () -> handle.get()).getCause(),
                instanceOf(ManagedLedgerException.BadVersionException.class));

        assertEquals(ManagedLedgerImpl.State.Fenced, ((ManagedLedgerImpl) ledger).getState());

        // if the task started after the ML moved to Fenced state, it must fail
        CompletableFuture<?> handleAlreadyFenced = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(handleAlreadyFenced);
        assertThat(expectThrows(ExecutionException.class, () -> handleAlreadyFenced.get()).getCause(),
                instanceOf(ManagedLedgerException.ManagedLedgerFencedException.class));

        try {
            ledger.addEntry("entry".getBytes());
            fail("should fail");
        } catch (ManagedLedgerFencedException e) {
            assertEquals("Attempted to use a fenced managed ledger", e.getCause().getMessage());
        }

        assertFalse(factory.ledgers.isEmpty());
        try {
            ledger.close();
        } catch (ManagedLedgerFencedException e) {
            assertEquals("Attempted to use a fenced managed ledger", e.getCause().getMessage());
        }

        // verify that the ManagedLedger has been unregistered even if it was fenced
        assertTrue(factory.ledgers.isEmpty());
    }

    @Test
    public void badVersionErrorDuringTruncateLedger() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger_trim",
                new ManagedLedgerConfig()
                        .setMaxEntriesPerLedger(2));
        ledger.addEntry("test".getBytes());
        ledger.addEntry("test".getBytes());
        ledger.addEntry("test".getBytes());

        metadataStore.failConditional(new MetadataStoreException.BadVersionException("err"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger_trim")
                        && op == FaultInjectionMetadataStore.OperationType.PUT
        );

        CompletableFuture<?> handle = ledger.asyncTruncate();
        assertThat(expectThrows(ExecutionException.class, () -> handle.get()).getCause(),
                instanceOf(ManagedLedgerException.BadVersionException.class));

        assertEquals(ManagedLedgerImpl.State.Fenced, ((ManagedLedgerImpl) ledger).getState());
    }

    @Test
    public void recoverAfterWriteError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ManagedCursor cursor = ledger.openCursor("c1");

        bkc.failNow(BKException.Code.BookieHandleNotAvailableException);

        // With one single error, the write should succeed
        ledger.addEntry("entry-1".getBytes());

        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 1);

        bkc.failNow(BKException.Code.BookieHandleNotAvailableException);
        metadataStore.failConditional(new MetadataStoreException("err"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger")
                        && op == FaultInjectionMetadataStore.OperationType.PUT
        );

        try {
            ledger.addEntry("entry-2".getBytes());
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        bkc.failNow(BKException.Code.NotEnoughBookiesException);
        try {
            ledger.addEntry("entry-3".getBytes());
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 1);

        // Signal that ManagedLedger has recovered from write error and will be availbe for writes again
        ledger.readyToCreateNewLedger();

        // Next add should succeed, and the previous write should not appear
        ledger.addEntry("entry-4".getBytes());

        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 2);

        List<Entry> entries = cursor.readEntries(10);
        assertEquals(entries.size(), 2);
        assertEquals(new String(entries.get(0).getData()), "entry-1");
        assertEquals(new String(entries.get(1).getData()), "entry-4");
        entries.forEach(Entry::release);
    }

    @Test
    public void recoverAfterOpenManagedLedgerFail() throws Exception {
        ManagedLedger ledger = factory.open("recoverAfterOpenManagedLedgerFail");
        Position position = ledger.addEntry("entry".getBytes());
        ledger.close();
        bkc.failAfter(0, BKException.Code.BookieHandleNotAvailableException);
        try {
            factory.open("recoverAfterOpenManagedLedgerFail");
        } catch (Exception e) {
            // ok
        }

        ledger = factory.open("recoverAfterOpenManagedLedgerFail");
        CompletableFuture<byte[]> future = new CompletableFuture<>();
        ledger.asyncReadEntry(position, new AsyncCallbacks.ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                future.complete(entry.getData());
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        byte[] bytes = future.get(30, TimeUnit.SECONDS);
        assertEquals(new String(bytes), "entry");
    }

    @Test
    public void recoverLongTimeAfterMultipleWriteErrors() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("recoverLongTimeAfterMultipleWriteErrors");
        ManagedCursor cursor = ledger.openCursor("c1");
        LedgerHandle firstLedger = ledger.currentLedger;

        bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);
        bkc.addEntryFailAfter(1, BKException.Code.BookieHandleNotAvailableException);

        CountDownLatch counter = new CountDownLatch(2);
        AtomicReference<ManagedLedgerException> ex = new AtomicReference<>();

        // Write 2 entries, both should fail the first time and get re-tried internally in a new ledger
        AddEntryCallback cb = new AddEntryCallback() {

            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                counter.countDown();
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                log.warn("Error in write", exception);
                ex.set(exception);
                counter.countDown();
            }

        };
        ledger.asyncAddEntry("entry-1".getBytes(), cb, null);
        ledger.asyncAddEntry("entry-2".getBytes(), cb, null);

        counter.await();
        assertNull(ex.get());

        Awaitility.await().untilAsserted(() -> {
            try {
                bkc.openLedger(firstLedger.getId(),
                        BookKeeper.DigestType.fromApiDigestType(ledger.getConfig().getDigestType()),
                        ledger.getConfig().getPassword());
                fail("The expected behavior is that the first ledger will be deleted, but it still exists.");
            } catch (Exception ledgerDeletedEx){
                // Expected LedgerNotExistsEx: the first ledger will be deleted after add entry fail.
                assertTrue(ledgerDeletedEx instanceof BKException.BKNoSuchLedgerExistsException);
            }
        });

        assertEquals(cursor.getNumberOfEntriesInBacklog(false), 2);

        // Ensure that we are only creating one new ledger
        // even when there are multiple (here, 2) add entry failed ops
        assertEquals(ledger.getLedgersInfoAsList().size(), 1);

        // The failed ledger's handle must be closed, not just abandoned (or it leaks).
        PulsarMockLedgerHandle mockFirstLedger = (PulsarMockLedgerHandle) firstLedger;
        Awaitility.await().untilAsserted(() -> assertTrue(mockFirstLedger.getAsyncCloseCount().get() > 0,
                "the handle of the ledger that failed the write must be closed"));

        ledger.addEntry("entry-3".getBytes());

        List<Entry> entries = cursor.readEntries(10);
        assertEquals(entries.size(), 3);
        assertEquals(new String(entries.get(0).getData()), "entry-1");
        assertEquals(new String(entries.get(1).getData()), "entry-2");
        assertEquals(new String(entries.get(2).getData()), "entry-3");
        entries.forEach(Entry::release);
    }

    @Test
    public void writeErrorClosesFailedLedgerHandle() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("writeErrorClosesFailedLedgerHandle");
        ManagedCursor cursor = ledger.openCursor("c1");
        ledger.addEntry("entry-1".getBytes());
        LedgerHandle failedLedger = ledger.currentLedger;

        // Fail the next add-entry; the write is retried on a new ledger and the failed handle must be closed.
        bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);

        ledger.addEntry("entry-2".getBytes());

        PulsarMockLedgerHandle mockFailedLedger = (PulsarMockLedgerHandle) failedLedger;
        Awaitility.await().untilAsserted(() -> assertEquals(1, mockFailedLedger.getAsyncCloseCount().get(),
                "the handle of the ledger that failed the write must be closed exactly once"));

        // The managed ledger recovered on a new ledger and writes continue to work.
        assertTrue(ledger.currentLedger.getId() != failedLedger.getId());
        ledger.addEntry("entry-3".getBytes());
        List<Entry> entries = cursor.readEntries(10);
        assertEquals(entries.size(), 3);
        entries.forEach(Entry::release);
    }

    @Test
    public void concurrentlyModifiedLedgerHandleIsClosedAndWritesRecover() throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory
                .open("concurrentlyModifiedLedgerHandleIsClosedAndWritesRecover");
        ManagedCursor cursor = ledger.openCursor("c1");
        ledger.addEntry("entry-1".getBytes());
        LedgerHandle fencedLedger = ledger.currentLedger;

        // Simulate the ledger being concurrently modified by another client: the write fails with
        // LedgerFencedException, the ML switches to a new ledger and the abandoned handle must be closed.
        bkc.addEntryFailAfter(0, BKException.Code.LedgerFencedException);

        ledger.addEntry("entry-2".getBytes());

        PulsarMockLedgerHandle mockFencedLedger = (PulsarMockLedgerHandle) fencedLedger;
        Awaitility.await().untilAsserted(() -> assertTrue(mockFencedLedger.getAsyncCloseCount().get() > 0,
                "the handle of the concurrently modified ledger must be closed"));

        // The managed ledger recovered on a new ledger and writes continue to work.
        assertTrue(ledger.currentLedger.getId() != fencedLedger.getId());
        ledger.addEntry("entry-3".getBytes());
        List<Entry> entries = cursor.readEntries(10);
        assertEquals(entries.size(), 3);
        entries.forEach(Entry::release);
    }

    @Test
    public void recoverAfterMarkDeleteError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ManagedCursor cursor = ledger.openCursor("my-cursor");
        Position position = ledger.addEntry("entry".getBytes());
        Position position1 = ledger.addEntry("entry".getBytes());
        cursor.markDelete(position);
        bkc.failNow(BKException.Code.BookieHandleNotAvailableException);
        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger/my-cursor")
                        && op == FaultInjectionMetadataStore.OperationType.PUT
        );

        try {
            cursor.markDelete(position1);
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // The metadata ledger is reopened in background, until it's not reopened the mark-delete will fail
        Thread.sleep(100);

        // Next markDelete should succeed
        cursor.markDelete(position1);
    }

    @Test
    public void handleCursorRecoveryFailure() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger");
        ManagedCursor cursor = ledger.openCursor("my-cursor");

        Position p0 = cursor.getMarkDeletedPosition();

        Position p1 = ledger.addEntry("entry-1".getBytes());
        cursor.markDelete(p1);

        // Re-open from a different factory
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        bkc.failAfter(3, BKException.Code.LedgerRecoveryException);
        ledger = factory2.open("my_test_ledger");
        cursor = ledger.openCursor("my-cursor");

        // Since the cursor was rewind, it will be back to p0
        assertEquals(cursor.getMarkDeletedPosition(), p0);
        factory2.shutdown();
    }

    @Test(timeOut = 30000)
    public void ledgerCreatedAfterItsCreationWasGivenUpOnIsDiscarded() throws Exception {
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(2);
        config.setMetadataOperationsTimeoutSeconds(1);
        ManagedLedgerImpl ledger = spy((ManagedLedgerImpl) factory.open("my_test_ledger", config));

        // Hold the first ledger creation before it reaches BookKeeper, as when the executor that runs it is stalled:
        // its creation timeout is not armed yet
        CompletableFuture<Void> stalledCreationGate = new CompletableFuture<>();
        CompletableFuture<LedgerHandle> stalledLedger = new CompletableFuture<>();
        AtomicBoolean firstCreation = new AtomicBoolean(true);
        doAnswer(invocation -> {
            if (!firstCreation.compareAndSet(true, false)) {
                return invocation.callRealMethod();
            }
            CreateCallback callback = invocation.getArgument(3);
            stalledCreationGate.thenRun(() -> ledger.asyncCreateLedger(invocation.getArgument(0),
                    invocation.getArgument(1), invocation.getArgument(2), (rc, lh, ctx) -> {
                        callback.createComplete(rc, lh, ctx);
                        stalledLedger.complete(lh);
                    }, invocation.getArgument(4)));
            return null;
        }).when(ledger).asyncCreateLedger(any(), any(), any(), any(), any());

        Position p0 = ledger.addEntry("entry-0".getBytes());
        // The second entry fills the ledger, and the creation of the next one stalls
        ledger.addEntry("entry-1".getBytes());
        Awaitility.await().untilAsserted(() ->
                assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger));

        // After twice the metadata operations timeout, an add gives up on the stalled creation
        Thread.sleep(TimeUnit.SECONDS.toMillis(2L * config.getMetadataOperationsTimeoutSeconds()) + 100);
        expectThrows(ManagedLedgerException.class, () -> ledger.addEntry("entry-2".getBytes()));
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.WriteFailed);

        // Once recovered from the write failure, a new ledger is created and written to
        ledger.readyToCreateNewLedger();
        Position p3 = ledger.addEntry("entry-3".getBytes());
        LedgerHandle currentLedger = ledger.getCurrentLedger();
        assertEquals(p3.getLedgerId(), currentLedger.getId());

        // The stalled creation goes through now: its ledger is deleted, and does not replace the current one
        stalledCreationGate.complete(null);
        long staleLedgerId = stalledLedger.get(10, TimeUnit.SECONDS).getId();
        Awaitility.await().untilAsserted(() -> assertFalse(bkc.getLedgers().contains(staleLedgerId)));
        assertEquals(ledger.getCurrentLedger(), currentLedger);
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.LedgerOpened);
        assertEquals(ledger.getLedgersInfo().keySet(), Set.of(p0.getLedgerId(), currentLedger.getId()));

        Position p4 = ledger.addEntry("entry-4".getBytes());
        assertEquals(p4.getLedgerId(), currentLedger.getId());
    }

    private static final Logger log = LoggerFactory.getLogger(ManagedLedgerErrorsTest.class);

    @Test(timeOut = 20000)
    public void testRolloverFailsCleanlyWhenInterceptorThrowsOnUpdateManagedLedgerInfo() throws Exception {
        String ledgerName = "rollover-interceptor-sync-throw";
        AtomicBoolean throwInInterceptor = new AtomicBoolean(false);
        CountDownLatch interceptorThrown = new CountDownLatch(1);
        ManagedLedgerInterceptor interceptor = mock(ManagedLedgerInterceptor.class);
        doAnswer(invocation -> {
            if (throwInInterceptor.compareAndSet(true, false)) {
                interceptorThrown.countDown();
                throw new RuntimeException("injected interceptor failure");
            }
            return null;
        }).when(interceptor).onUpdateManagedLedgerInfo(anyMap());

        ManagedLedgerConfig config = new ManagedLedgerConfig().setMaxEntriesPerLedger(1);
        config.setManagedLedgerInterceptor(interceptor);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        boolean holdingMutex = false;
        try {
            // Hold metadataMutex so the rollover pauses before updating metadata and entry-2 deterministically queues.
            ledger.metadataMutex.lock();
            holdingMutex = true;

            Position firstPos = ledger.addEntry("entry-1".getBytes(UTF_8));
            assertNotNull(firstPos);
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger));

            CompletableFuture<Position> pendingWrite = asyncAddEntry(ledger, "entry-2".getBytes(UTF_8));
            assertFalse(pendingWrite.isDone());

            throwInInterceptor.set(true);
            holdingMutex = false;
            ledger.metadataMutex.unlock();

            assertTrue(interceptorThrown.await(5, TimeUnit.SECONDS));

            ExecutionException ex = expectThrows(ExecutionException.class,
                    () -> pendingWrite.get(3, TimeUnit.SECONDS));
            assertThat(ex.getCause(), instanceOf(MetaStoreException.class));
            assertEquals(ex.getCause().getCause().getMessage(), "injected interceptor failure");

            assertEquals(ledger.getState(), ManagedLedgerImpl.State.ClosedLedger);
            assertTrue(ledger.metadataMutex.tryLock());
            ledger.metadataMutex.unlock();
            Awaitility.await().untilAsserted(() ->
                    assertEquals(bkc.getLedgers(), Set.of(firstPos.getLedgerId())));

            Position thirdPos = ledger.addEntry("entry-3".getBytes(UTF_8));
            assertTrue(thirdPos.getLedgerId() > firstPos.getLedgerId());
        } finally {
            if (holdingMutex) {
                ledger.metadataMutex.unlock();
            }
            ledger.close();
        }
    }

    @Test(timeOut = 20000)
    public void testRolloverFailsCleanlyWhenAsyncUpdateLedgerIdsThrowsSynchronously() throws Exception {
        String ledgerName = "rollover-store-sync-throw";
        String ledgerPath = "/managed-ledgers/" + ledgerName;
        AtomicBoolean throwOnNextPut = new AtomicBoolean(false);
        CountDownLatch putThrown = new CountDownLatch(1);
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (throwOnNextPut.compareAndSet(true, false)) {
                putThrown.countDown();
                throw new RuntimeException("injected synchronous store failure");
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(ledgerPath), any(byte[].class), any());

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedLedgerImpl ledger = null;
        boolean holdingMutex = false;
        try {
            ManagedLedgerConfig config = new ManagedLedgerConfig().setMaxEntriesPerLedger(1);
            ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName, config);

            // Hold metadataMutex so the rollover pauses before updating metadata and entry-2 deterministically queues.
            ledger.metadataMutex.lock();
            holdingMutex = true;

            Position firstPos = ledger.addEntry("entry-1".getBytes(UTF_8));
            assertNotNull(firstPos);
            ManagedLedgerImpl targetLedger = ledger;
            Awaitility.await().untilAsserted(() ->
                    assertEquals(targetLedger.getState(), ManagedLedgerImpl.State.CreatingLedger));

            CompletableFuture<Position> pendingWrite = asyncAddEntry(ledger, "entry-2".getBytes(UTF_8));
            assertFalse(pendingWrite.isDone());

            throwOnNextPut.set(true);
            holdingMutex = false;
            ledger.metadataMutex.unlock();

            assertTrue(putThrown.await(5, TimeUnit.SECONDS));

            ExecutionException ex = expectThrows(ExecutionException.class,
                    () -> pendingWrite.get(3, TimeUnit.SECONDS));
            assertThat(ex.getCause(), instanceOf(MetaStoreException.class));
            assertEquals(ex.getCause().getCause().getMessage(), "injected synchronous store failure");

            assertEquals(ledger.getState(), ManagedLedgerImpl.State.ClosedLedger);
            assertTrue(ledger.metadataMutex.tryLock());
            ledger.metadataMutex.unlock();
            Awaitility.await().untilAsserted(() ->
                    assertEquals(bkc.getLedgers(), Set.of(firstPos.getLedgerId())));

            Position thirdPos = ledger.addEntry("entry-3".getBytes(UTF_8));
            assertTrue(thirdPos.getLedgerId() > firstPos.getLedgerId());
        } finally {
            if (holdingMutex && ledger != null) {
                ledger.metadataMutex.unlock();
            }
            gatedFactory.shutdown();
        }
    }

    @Test(timeOut = 20000)
    public void testTransformLedgerInfoReleasesMetadataMutexWhenTransformationThrows() throws Exception {
        String ledgerName = "transform-ledger-info-transformation-throws";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                ledgerName, new ManagedLedgerConfig());
        try {
            Position pos = ledger.addEntry("entry-1".getBytes(UTF_8));
            long ledgerId = pos.getLedgerId();

            // Passing a null value triggers a NullPointerException inside transformation.transform(oldInfo).
            CompletableFuture<Void> failedUpdate = asyncSetOffloadUidMsb(ledger, ledgerId, null);
            ExecutionException ex = expectThrows(ExecutionException.class,
                    () -> failedUpdate.get(5, TimeUnit.SECONDS));
            assertThat(ex.getCause(), instanceOf(NullPointerException.class));

            assertTrue(ledger.metadataMutex.tryLock(), "metadataMutex should be released after transformation failure");
            ledger.metadataMutex.unlock();

            asyncSetOffloadUidMsb(ledger, ledgerId, 1L).get(5, TimeUnit.SECONDS);
            assertEquals(ledger.getLedgerInfo(ledgerId).get(5, TimeUnit.SECONDS).getOffloadContext().getUidMsb(), 1L);
        } finally {
            ledger.close();
        }
    }

    @Test(timeOut = 20000)
    public void testTransformLedgerInfoReleasesMetadataMutexWhenInterceptorThrowsOnRetry() throws Exception {
        String ledgerName = "transform-ledger-info-interceptor-throws-on-retry";
        AtomicBoolean throwInInterceptor = new AtomicBoolean(false);
        CountDownLatch interceptorThrown = new CountDownLatch(1);
        ManagedLedgerInterceptor interceptor = mock(ManagedLedgerInterceptor.class);
        doAnswer(invocation -> {
            if (throwInInterceptor.compareAndSet(true, false)) {
                interceptorThrown.countDown();
                throw new IllegalStateException("injected interceptor failure");
            }
            return null;
        }).when(interceptor).onUpdateManagedLedgerInfo(anyMap());

        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setManagedLedgerInterceptor(interceptor);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        boolean holdingMutex = false;
        try {
            Position pos = ledger.addEntry("entry-1".getBytes(UTF_8));
            long ledgerId = pos.getLedgerId();

            // Hold metadataMutex so tryTransformLedgerInfo takes the delayed 100ms retry path.
            ledger.metadataMutex.lock();
            holdingMutex = true;

            CompletableFuture<Void> failedUpdate = asyncSetOffloadUidMsb(ledger, ledgerId, 1L);
            assertFalse(failedUpdate.isDone());
            CompletableFuture<Boolean> heldLedgerMonitor =
                    failedUpdate.handle((res, err) -> Thread.holdsLock(ledger));

            throwInInterceptor.set(true);
            holdingMutex = false;
            ledger.metadataMutex.unlock();

            assertTrue(interceptorThrown.await(5, TimeUnit.SECONDS));

            ExecutionException ex = expectThrows(ExecutionException.class,
                    () -> failedUpdate.get(5, TimeUnit.SECONDS));
            assertThat(ex.getCause(), instanceOf(IllegalStateException.class));
            assertEquals(ex.getCause().getMessage(), "injected interceptor failure");
            assertFalse(heldLedgerMonitor.get(5, TimeUnit.SECONDS),
                    "Caller callback should not hold the managed ledger monitor");

            assertTrue(ledger.metadataMutex.tryLock(), "metadataMutex should be released after retry failure");
            ledger.metadataMutex.unlock();

            asyncSetOffloadUidMsb(ledger, ledgerId, 2L).get(5, TimeUnit.SECONDS);
            assertEquals(ledger.getLedgerInfo(ledgerId).get(5, TimeUnit.SECONDS).getOffloadContext().getUidMsb(), 2L);
        } finally {
            if (holdingMutex) {
                ledger.metadataMutex.unlock();
            }
            ledger.close();
        }
    }

    @Test(timeOut = 20000)
    public void testTransformLedgerInfoReleasesMetadataMutexWhenStoreThrowsSynchronously() throws Exception {
        String ledgerName = "transform-ledger-info-store-sync-throw";
        String ledgerPath = "/managed-ledgers/" + ledgerName;
        RuntimeException failure = new RuntimeException("injected synchronous store failure");
        AtomicBoolean throwOnNextPut = new AtomicBoolean(false);
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (throwOnNextPut.compareAndSet(true, false)) {
                throw failure;
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(ledgerPath), any(byte[].class), any());

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(
                    ledgerName, new ManagedLedgerConfig());
            Position pos = ledger.addEntry("entry-1".getBytes(UTF_8));
            long ledgerId = pos.getLedgerId();

            throwOnNextPut.set(true);
            CompletableFuture<Void> failedUpdate = asyncSetOffloadUidMsb(ledger, ledgerId, 1L);
            ExecutionException ex = expectThrows(ExecutionException.class,
                    () -> failedUpdate.get(5, TimeUnit.SECONDS));
            assertThat(ex.getCause(), instanceOf(MetaStoreException.class));
            assertSame(ex.getCause().getCause(), failure);

            assertTrue(ledger.metadataMutex.tryLock(), "metadataMutex should be released after sync store throw");
            ledger.metadataMutex.unlock();

            asyncSetOffloadUidMsb(ledger, ledgerId, 2L).get(5, TimeUnit.SECONDS);
            assertEquals(ledger.getLedgerInfo(ledgerId).get(5, TimeUnit.SECONDS).getOffloadContext().getUidMsb(), 2L);
        } finally {
            gatedFactory.shutdown();
        }
    }

    @Test(timeOut = 20000)
    public void testTransformLedgerInfoKeepsOffloadWhenStoreThrowsAfterSubmittingPut() throws Exception {
        String name = "transform-ledger-info-offload-put";
        OffloadPrefixTest.MockLedgerOffloader offloader = new OffloadPrefixTest.MockLedgerOffloader();
        AtomicBoolean failCompletion = new AtomicBoolean();
        AtomicBoolean completionStarted = new AtomicBoolean();
        AtomicInteger completionPuts = new AtomicInteger();
        offloader.inject = () -> failCompletion.set(true);
        FaultInjectionMetadataStore store = spy(metadataStore);
        AtomicReference<CompletableFuture<?>> completionPut = new AtomicReference<>();
        IllegalStateException failure = new IllegalStateException("failure after submitting offload completion");
        doAnswer(invocation -> {
            CompletableFuture<?> put = (CompletableFuture<?>) invocation.callRealMethod();
            if (failCompletion.compareAndSet(true, false)) {
                // The offload completion PUT reached the store, but the caller never got its future.
                completionStarted.set(true);
                completionPuts.incrementAndGet();
                completionPut.set(put);
                throw failure;
            }
            if (completionStarted.get()) {
                completionPuts.incrementAndGet();
            }
            return put;
        }).when(store).put(eq("/managed-ledgers/" + name), any(byte[].class), any());

        @Cleanup("shutdown") ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(store, bkc);
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setLedgerOffloader(offloader);
        config.setMaxEntriesPerLedger(2);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        ManagedLedger ledger = gatedFactory.open(name, config);
        long id = ledger.addEntry("first".getBytes(UTF_8)).getLedgerId();
        ledger.addEntry("second".getBytes(UTF_8));
        Position next = ledger.addEntry("third".getBytes(UTF_8));
        OffloadPrefixTest.OffloadCallbackPromise result = new OffloadPrefixTest.OffloadCallbackPromise();
        ledger.asyncOffloadPrefix(next, result, null);
        // The failure of the offload completion is retried. The first PUT was applied, so the retry carries a stale
        // version: the managed ledger is fenced and the offload fails, and the offload data must be kept.
        assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class).hasRootCauseInstanceOf(ManagedLedgerFencedException.class);
        assertEquals(completionPuts.get(), 2, "the failed offload completion must be retried exactly once");
        assertTrue(((ManagedLedgerImpl) ledger).getState().isFenced());
        assertNotNull(completionPut.get());
        completionPut.get().get(5, TimeUnit.SECONDS);
        var persisted = gatedFactory.getManagedLedgerInfo(name).ledgers.stream()
                .filter(info -> info.ledgerId == id).findFirst().orElseThrow();
        assertTrue(persisted.isOffloaded);
        assertFalse(offloader.deletedOffloads().contains(id));
        assertEquals(offloader.offloads.get(id).toString(), persisted.offloadedContextUuid);
    }

    @Test(timeOut = 20000)
    public void testTransformLedgerInfoReleasesMetadataMutexWhenHandleBadVersionThrows() throws Exception {
        String ledgerName = "transform-ledger-info-handle-bad-version-throws";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                ledgerName, new ManagedLedgerConfig());
        long ledgerId = ledger.addEntry("entry-1".getBytes(UTF_8)).getLedgerId();
        // Keep a real add in flight so fencing fails it while handling the metadata version conflict.
        CompletableFuture<Void> responseGate = bkc.addEntryResponseGate();
        try {
            AtomicReference<ManagedLedgerException> addFailure = new AtomicReference<>();
            ledger.asyncAddEntry("entry-2".getBytes(UTF_8), new AddEntryCallback() {
                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    fail("The pending add should fail when the ledger is fenced");
                }

                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                    addFailure.set(exception);
                    throw new IllegalStateException("injected addFailed failure");
                }
            }, null);
            Awaitility.await().untilAsserted(() -> assertEquals(ledger.getPendingAddEntriesCount(), 1));

            metadataStore.failConditional(new MetadataStoreException.BadVersionException("injected bad version"),
                    (op, path) -> op == FaultInjectionMetadataStore.OperationType.PUT
                            && path.equals("/managed-ledgers/" + ledgerName));
            CompletableFuture<Void> failedUpdate = asyncSetOffloadUidMsb(ledger, ledgerId, 1L);
            assertThatThrownBy(() -> failedUpdate.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(BadVersionException.class);
            assertThat(addFailure.get(), instanceOf(ManagedLedgerFencedException.class));
            assertEquals(ledger.getState(), ManagedLedgerImpl.State.Fenced);
            assertTrue(ledger.metadataMutex.tryLock(),
                    "metadataMutex should be released even if handleBadVersion throws");
            ledger.metadataMutex.unlock();
        } finally {
            responseGate.complete(null);
        }
    }

    @Test(timeOut = 20000)
    public void testTransformLedgerInfoCompletesInlineCallbackOutsideLedgerLock() throws Exception {
        OrderedScheduler scheduler = mock(OrderedScheduler.class);
        AtomicReference<Runnable> retry = new AtomicReference<>();
        doAnswer(invocation -> {
            retry.set(invocation.getArgument(0));
            return null;
        }).when(scheduler).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
        MetaStore store = mock(MetaStore.class);
        doAnswer(invocation -> {
            MetaStoreCallback<Void> callback = invocation.getArgument(3);
            callback.operationComplete(null, mock(Stat.class));
            throw new IllegalStateException("throw after inline completion");
        }).when(store).asyncUpdateLedgerIds(any(), any(), any(), any());
        @Cleanup ManagedLedgerImpl ledger = new ManagedLedgerImpl(factory, bkc, store, new ManagedLedgerConfig(),
                scheduler, "transform-ledger-info-inline-callback");
        ledger.ledgers.put(1L, LedgerInfo.newBuilder().setLedgerId(1).build());
        assertTrue(ledger.metadataMutex.tryLock());
        CompletableFuture<Boolean> heldLedgerMonitor;
        try {
            heldLedgerMonitor = asyncSetOffloadUidMsb(ledger, 1L, 1L)
                    .thenApply(ignored -> Thread.holdsLock(ledger));
        } finally {
            ledger.metadataMutex.unlock();
        }
        retry.get().run();
        assertFalse(heldLedgerMonitor.get(5, TimeUnit.SECONDS));
        assertTrue(ledger.metadataMutex.tryLock());
        try {
            assertFalse(ledger.metadataMutex.tryLock(), "The callback and the throw must release only one permit");
        } finally {
            ledger.metadataMutex.unlock();
        }
    }

    @Test(timeOut = 20000)
    public void testTransformLedgerInfoPropagatesRejectedRetryOutsideLedgerLock() throws Exception {
        OrderedScheduler scheduler = mock(OrderedScheduler.class);
        AtomicReference<Runnable> scheduledRetry = new AtomicReference<>();
        RejectedExecutionException rejection = new RejectedExecutionException("transform retry rejected");
        doAnswer(invocation -> {
            if (scheduledRetry.compareAndSet(null, invocation.getArgument(0))) {
                return null;
            }
            throw rejection;
        }).when(scheduler).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));

        @Cleanup
        ManagedLedgerImpl ledger = new ManagedLedgerImpl(factory, bkc, factory.getMetaStore(),
                new ManagedLedgerConfig(), scheduler, "transform-ledger-info-rejected-retry");
        ledger.ledgers.put(1L, LedgerInfo.newBuilder().setLedgerId(1).build());

        assertTrue(ledger.metadataMutex.tryLock());
        try {
            CompletableFuture<Void> failedUpdate = asyncSetOffloadUidMsb(ledger, 1L, 1L);
            assertFalse(failedUpdate.isDone());
            Runnable retryTask = scheduledRetry.get();
            assertNotNull(retryTask);

            CompletableFuture<Boolean> heldLedgerMonitor =
                    failedUpdate.handle((res, err) -> Thread.holdsLock(ledger));
            retryTask.run();

            ExecutionException ex = expectThrows(ExecutionException.class,
                    () -> failedUpdate.get(5, TimeUnit.SECONDS));
            assertSame(ex.getCause(), rejection);
            assertFalse(heldLedgerMonitor.get(5, TimeUnit.SECONDS),
                    "Caller callback should not hold the managed ledger monitor");
            assertFalse(ledger.metadataMutex.tryLock(),
                    "Rejected retry must not release another operation's metadataMutex");
        } finally {
            ledger.metadataMutex.unlock();
        }
    }

    @Test(timeOut = 20000)
    public void testLedgerCreatedAfterCloseIsDeleted() throws Exception {
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(1)
                .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("ledger-created-after-close", config);

        // The entry fills the ledger. BookKeeper gets the add, the close of the full ledger and the creation of the
        // next ledger, in this order: hold the creation
        CompletableFuture<Void> creationGate = bkc.promiseAfter(2);
        Position firstPos = ledger.addEntry("entry-1".getBytes(UTF_8));
        Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> creationGate.getNumberOfDependents() > 0);
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger);

        ledger.close();
        assertEquals(bkc.getLedgers(), Set.of(firstPos.getLedgerId()));

        creationGate.complete(null);
        // The mock BookKeeper answers the requests in order: when it has created this ledger, it has also created the
        // ledger of the managed ledger
        CompletableFuture<LedgerHandle> laterLedgerCreation = new CompletableFuture<>();
        bkc.asyncCreateLedger(1, 1, BookKeeper.DigestType.CRC32C, new byte[0],
                (rc, handle, ctx) -> laterLedgerCreation.complete(handle), null);
        LedgerHandle laterLedger = laterLedgerCreation.get(5, TimeUnit.SECONDS);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                assertEquals(bkc.getLedgers(), Set.of(firstPos.getLedgerId(), laterLedger.getId())));
    }

    /**
     * branch-4.0 has no PIP-404 per-ledger properties (asyncAddLedgerProperty, #24076). This drives the same
     * transformLedgerInfo path with a transformation that sets the uidMsb of the ledger's (incomplete, so inert)
     * offload context; a null value throws a NullPointerException inside transformation.transform(oldInfo), as a null
     * property value does on master.
     */
    @SuppressWarnings("unchecked")
    private static CompletableFuture<Void> asyncSetOffloadUidMsb(ManagedLedgerImpl ledger, long ledgerId,
                                                                 Long uidMsb) throws Exception {
        Method transformLedgerInfo = ManagedLedgerImpl.class.getDeclaredMethod("transformLedgerInfo", long.class,
                ManagedLedgerImpl.LedgerInfoTransformation.class);
        transformLedgerInfo.setAccessible(true);
        ManagedLedgerImpl.LedgerInfoTransformation transformation =
                oldInfo -> oldInfo.toBuilder()
                        .setOffloadContext(oldInfo.getOffloadContext().toBuilder().setUidMsb(uidMsb)).build();
        return (CompletableFuture<Void>) transformLedgerInfo.invoke(ledger, ledgerId, transformation);
    }

    private static CompletableFuture<Position> asyncAddEntry(ManagedLedgerImpl ledger, byte[] data) {
        CompletableFuture<Position> future = new CompletableFuture<>();
        ledger.asyncAddEntry(data, new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                future.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }
}
