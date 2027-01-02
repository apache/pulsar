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
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;
import io.netty.buffer.ByteBuf;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.AsyncCallback.CreateCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.client.PulsarMockLedgerHandle;
import org.apache.bookkeeper.client.api.CreateBuilder;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.client.api.WriteHandle;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.BadVersionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedByAnotherWriterException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.NonRecoverableDataMetricsCallback;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.intercept.ManagedLedgerInterceptor;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.util.CallbackMutex;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore.OperationType;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class ManagedLedgerErrorsTest extends MockedBookKeeperTestCase {

    @Test
    public void removingCursor() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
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
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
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
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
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
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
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
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.addEntry("entry".getBytes());

        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        bkc.failNow(BKException.Code.LedgerFencedException);

        try {
            ledger = factory2.open("my_test_ledger", defaultConfig());
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger", defaultConfig());
    }

    @Test
    public void errorInRecovering2() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.addEntry("entry".getBytes());

        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        bkc.failAfter(1, BKException.Code.LedgerFencedException);

        try {
            ledger = factory2.open("my_test_ledger", defaultConfig());
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger", defaultConfig());
    }

    @Test
    public void errorInRecovering3() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.addEntry("entry".getBytes());

        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        bkc.failAfter(1, BKException.Code.LedgerFencedException);

        try {
            ledger = factory2.open("my_test_ledger", defaultConfig());
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger", defaultConfig());
    }

    @Test
    public void errorInRecovering4() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.addEntry("entry".getBytes());

        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);


        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger")
                        && op == FaultInjectionMetadataStore.OperationType.PUT
        );

        try {
            ledger = factory2.open("my_test_ledger", defaultConfig());
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger", defaultConfig());
    }

    @Test
    public void errorInRecovering5() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ledger.addEntry("entry".getBytes());

        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger")
                        && op == FaultInjectionMetadataStore.OperationType.GET_CHILDREN
        );

        try {
            ledger = factory2.open("my_test_ledger", defaultConfig());
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger", defaultConfig());
    }

    @Test
    public void errorInRecovering6() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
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
            ledger = factory2.open("my_test_ledger", defaultConfig());
            fail("should fail");
        } catch (ManagedLedgerException e) {
            // ok
        }

        // It should be fine now
        ledger = factory2.open("my_test_ledger", defaultConfig());
    }

    @Test
    public void forceRecoverySkipsLastLedgerThatCannotBeRecovered() throws Exception {
        List<Long> skippedLedgers = new CopyOnWriteArrayList<>();
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setNonRecoverableDataMetricsCallback(new NonRecoverableDataMetricsCallback() {
            @Override
            public void onSkipNonRecoverableLedger(long ledgerId) {
                skippedLedgers.add(ledgerId);
            }

            @Override
            public void onSkipNonRecoverableEntries(long entryCount) {
            }
        });
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("c1");
        Position first = ledger.addEntry("entry-1".getBytes(UTF_8));
        ledger.addEntry("entry-2".getBytes(UTF_8));
        cursor.markDelete(first);
        long lostLedgerId = ledger.getLedgersInfo().lastKey();
        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        // Recovering the last ledger fails, e.g. after a bookie of its ensemble was lost
        bkc.failNow(BKException.Code.LedgerRecoveryException);
        assertThatThrownBy(() -> factory2.open("my_test_ledger", config))
                .isInstanceOf(ManagedLedgerException.class);

        config.setLedgerForceRecovery(true);
        bkc.failNow(BKException.Code.LedgerRecoveryException);
        ManagedLedgerImpl recovered = (ManagedLedgerImpl) factory2.open("my_test_ledger", config);
        assertThat(recovered.getLedgersInfo()).doesNotContainKey(lostLedgerId);
        assertThat(skippedLedgers).containsExactly(lostLedgerId);
        assertThat(bkc.getLedgers()).as("the skipped ledger isn't deleted").contains(lostLedgerId);

        ManagedCursor recoveredCursor = recovered.openCursor("c1");
        Position added = recovered.addEntry("entry-3".getBytes(UTF_8));
        assertThat(readAll(recoveredCursor)).containsExactly(added);
    }

    @Test
    public void forceRecoveryReportsTheSkippedLedgerOnceTheLedgerListIsStored() throws Exception {
        List<Long> skippedLedgers = new CopyOnWriteArrayList<>();
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setLedgerForceRecovery(true);
        config.setNonRecoverableDataMetricsCallback(new NonRecoverableDataMetricsCallback() {
            @Override
            public void onSkipNonRecoverableLedger(long ledgerId) {
                skippedLedgers.add(ledgerId);
            }

            @Override
            public void onSkipNonRecoverableEntries(long entryCount) {
            }
        });
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        ledger.openCursor("c1");
        Position first = ledger.addEntry("entry-1".getBytes(UTF_8));
        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        // Creating the ledger that replaces it fails too, so the ledger list isn't changed
        bkc.failNow(BKException.Code.LedgerRecoveryException);
        bkc.failAfter(1, BKException.Code.NotEnoughBookiesException);
        assertThatThrownBy(() -> factory2.open("my_test_ledger", config))
                .isInstanceOf(ManagedLedgerException.class);
        assertThat(skippedLedgers).isEmpty();

        bkc.failNow(BKException.Code.LedgerRecoveryException);
        ManagedLedgerImpl recovered = (ManagedLedgerImpl) factory2.open("my_test_ledger", config);
        assertThat(recovered.getLedgersInfo()).doesNotContainKey(first.getLedgerId());
        assertThat(skippedLedgers).containsExactly(first.getLedgerId());
    }

    @Test
    public void forceRecoveryKeepsTheLedgersBeforeTheLastOne() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2);
        config.setLedgerForceRecovery(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("c1");
        Position first = ledger.addEntry("entry-1".getBytes(UTF_8));
        Position second = ledger.addEntry("entry-2".getBytes(UTF_8));
        Position third = ledger.addEntry("entry-3".getBytes(UTF_8));
        assertThat(third.getLedgerId()).isNotEqualTo(second.getLedgerId());
        cursor.markDelete(first);
        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        bkc.failNow(BKException.Code.LedgerRecoveryException);
        ManagedLedgerImpl recovered = (ManagedLedgerImpl) factory2.open("my_test_ledger", config);
        assertThat(recovered.getLedgersInfo()).containsKey(second.getLedgerId())
                .doesNotContainKey(third.getLedgerId());

        ManagedCursor recoveredCursor = recovered.openCursor("c1");
        Position added = recovered.addEntry("entry-4".getBytes(UTF_8));
        assertThat(readAll(recoveredCursor)).containsExactly(second, added);
    }

    @DataProvider
    public static Object[][] lastLedgerOpenErrorsNotSkipped() {
        return new Object[][] {
                {BKException.Code.TimeoutException},
                {BKException.Code.UnauthorizedAccessException},
                {BKException.Code.MetaStoreException},
        };
    }

    @Test(dataProvider = "lastLedgerOpenErrorsNotSkipped")
    public void forceRecoveryDoesNotSkipLastLedgerOnOtherErrors(int rc) throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setLedgerForceRecovery(true);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        ledger.openCursor("c1");
        Position first = ledger.addEntry("entry-1".getBytes(UTF_8));
        ledger.close();

        @Cleanup("shutdown")
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        bkc.failNow(rc);
        assertThatThrownBy(() -> factory2.open("my_test_ledger", config))
                .isInstanceOf(ManagedLedgerException.class);

        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory2.open("my_test_ledger", config);
        assertThat(reopened.getLedgersInfo()).containsKey(first.getLedgerId());
        assertThat(readAll(reopened.openCursor("c1"))).containsExactly(first);
    }

    @DataProvider
    public static Object[][] lostLastLedger() {
        List<Object[]> cases = new ArrayList<>();
        for (int rc : List.of(BKException.Code.NoSuchLedgerExistsException,
                BKException.Code.LedgerRecoveryException)) {
            for (boolean longArrays : new boolean[] {false, true}) {
                cases.add(new Object[] {rc, longArrays, false});
                cases.add(new Object[] {rc, longArrays, true});
            }
        }
        return cases.toArray(new Object[0][]);
    }

    @Test(dataProvider = "lostLastLedger")
    public void backlogDoesNotCountAcksInALostLastLedger(int rc, boolean longArrays, boolean unreadBefore)
            throws Exception {
        ManagedLedgerConfig config = lostLedgerConfig(longArrays);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("c1");
        List<Position> unread = new ArrayList<>();
        Position markDeleted = null;
        if (unreadBefore) {
            // The mark-delete position stays in the ledger before the lost one
            List<Position> kept = addEntries(ledger, 2);
            markDeleted = kept.get(0);
            cursor.markDelete(markDeleted);
            unread.add(kept.get(1));
            // Reopening the managed ledger starts a new ledger
            ledger.close();
            ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
            cursor = ledger.openCursor("c1");
        }
        List<Position> lost = addEntries(ledger, 5);
        if (!unreadBefore) {
            markDeleted = lost.get(0);
            cursor.markDelete(markDeleted);
        }
        cursor.delete(lost.subList(2, 5));
        ledger.close();

        // The long arrays are only stored in a cursor ledger
        awaitLedgersInBookKeeper(1 + (unreadBefore ? 1 : 0) + (longArrays ? 1 : 0));
        bkc.failNow(rc);
        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        assertThat(ledger.getLedgersInfo()).doesNotContainKey(lost.get(0).getLedgerId());
        cursor = ledger.openCursor("c1");
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(markDeleted);
        assertBacklog(cursor, unread.size());

        // As many entries as there are acknowledgments in the lost ledger
        unread.addAll(addEntries(ledger, 3));
        assertBacklog(cursor, unread.size());
        assertThat(cursor.getEstimatedSizeSinceMarkDeletePosition()).isEqualTo(unread.size() * "entry".length());

        ledger.close();
        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        cursor = ledger.openCursor("c1");
        assertBacklog(cursor, unread.size());
        assertThat(readAll(cursor)).containsExactlyElementsOf(unread);

        cursor.delete(unread.get(1));
        assertBacklog(cursor, unread.size() - 1);
        cursor.delete(unread);
        assertBacklog(cursor, 0);
    }

    @Test
    public void backlogDoesNotCountLateAcksInALostLastLedger() throws Exception {
        ManagedLedgerConfig config = lostLedgerConfig(false);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        List<String> names = List.of("individual", "batch", "cumulative", "reset");
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        for (String name : names) {
            ledger.openCursor(name);
        }
        List<Position> kept = addEntries(ledger, 2);
        for (String name : names) {
            ledger.openCursor(name).markDelete(kept.get(0));
        }
        ledger.close();
        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        List<Position> lost = addEntries(ledger, 5);
        ledger.close();

        awaitLedgersInBookKeeper(2);
        bkc.failNow(BKException.Code.NoSuchLedgerExistsException);
        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        assertThat(ledger.getLedgersInfo()).doesNotContainKey(lost.get(0).getLedgerId());
        Position added = addEntries(ledger, 1).get(0);

        // Consumers can still acknowledge the messages that they received before the ledger was lost
        ManagedCursor individual = ledger.openCursor("individual");
        individual.delete(lost.get(1));
        assertBacklog(individual, 2);

        ManagedCursorImpl batch = (ManagedCursorImpl) ledger.openCursor("batch");
        batch.delete(AckSetStateUtil.createPositionWithAckSet(lost.get(1).getLedgerId(), lost.get(1).getEntryId(),
                new long[] {0}));
        assertThat(batch.isMessageDeleted(lost.get(1))).isTrue();
        assertBacklog(batch, 2);

        ManagedCursor cumulative = ledger.openCursor("cumulative");
        cumulative.markDelete(lost.get(1));
        cumulative.markDelete(lost.get(2));
        assertBacklog(cumulative, 1);
        assertThat(readAll(cumulative)).containsExactly(added);

        ManagedCursor reset = ledger.openCursor("reset");
        reset.delete(lost.get(1));
        reset.resetCursor(kept.get(0));
        assertBacklog(reset, 3);
    }

    private ManagedLedgerConfig lostLedgerConfig(boolean longArrays) {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setLedgerForceRecovery(true);
        config.setPersistentUnackedRangesWithMultipleEntriesEnabled(longArrays);
        config.setPersistIndividualAckAsLongArray(longArrays);
        // Store the acknowledgments in the cursor ledger, the only place for long arrays
        config.setMaxUnackedRangesToPersistInMetadataStore(longArrays ? 0 : 1000);
        return config;
    }

    private static List<Position> addEntries(ManagedLedger ledger, int count) throws Exception {
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            positions.add(ledger.addEntry("entry".getBytes(UTF_8)));
        }
        return positions;
    }

    // Closing a cursor deletes its old ledger in the background, which would take the failure meant for the next open
    private void awaitLedgersInBookKeeper(int ledgers) {
        Awaitility.await().untilAsserted(() -> assertThat(bkc.getLedgers()).hasSize(ledgers));
    }

    // The raw estimate too: getNumberOfEntriesInBacklog(false) hides an estimate below 0
    private static void assertBacklog(ManagedCursor cursor, long expected) {
        ManagedCursorImpl impl = (ManagedCursorImpl) cursor;
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).as("precise backlog").isEqualTo(expected);
        assertThat(impl.ledger.getEntriesAddedCounter() - impl.getMessagesConsumedCounter())
                .as("estimated backlog").isEqualTo(expected);
        assertThat(cursor.hasBacklog(false)).isEqualTo(expected > 0);
    }

    private static List<Position> readAll(ManagedCursor cursor) throws Exception {
        List<Position> positions = new ArrayList<>();
        while (cursor.hasMoreEntries()) {
            List<Entry> entries = cursor.readEntries(10);
            entries.forEach(entry -> {
                positions.add(entry.getPosition());
                entry.release();
            });
        }
        return positions;
    }

    @Test
    public void passwordError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setPassword("password"));
        ledger.openCursor("c1");
        ledger.addEntry("entry".getBytes());

        ledger.close();

        try {
            ledger = factory.open("my_test_ledger", defaultConfig().setPassword("wrong-password"));
            fail("should fail for password error");
        } catch (ManagedLedgerException e) {
            // ok
        }
    }

    @Test
    public void digestError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger",
                defaultConfig().setDigestType(DigestType.CRC32));
        ledger.openCursor("c1");
        ledger.addEntry("entry".getBytes());

        ledger.close();

        try {
            ledger = factory.open("my_test_ledger", defaultConfig().setDigestType(DigestType.MAC));
            fail("should fail for digest error");
        } catch (ManagedLedgerException e) {
            // ok
        }
    }

    @Test(timeOut = 20000, invocationCount = 1, skipFailedInvocations = true, enabled = false)
    public void errorInUpdatingLedgersList() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(1));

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
        ManagedLedger ledger = factory.open("my_test_ledger", defaultConfig().setMaxEntriesPerLedger(1));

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
                defaultConfig()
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
                defaultConfig()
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
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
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
        ManagedLedger ledger = factory.open("recoverAfterOpenManagedLedgerFail",
                initManagedLedgerConfig(defaultConfig()));
        Position position = ledger.addEntry("entry".getBytes());
        ledger.close();
        bkc.failAfter(0, BKException.Code.BookieHandleNotAvailableException);
        try {
            factory.open("recoverAfterOpenManagedLedgerFail", initManagedLedgerConfig(defaultConfig()));
        } catch (Exception e) {
            // ok
        }

        ledger = factory.open("recoverAfterOpenManagedLedgerFail", initManagedLedgerConfig(defaultConfig()));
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
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("recoverLongTimeAfterMultipleWriteErrors",
                initManagedLedgerConfig(defaultConfig()));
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
                log.warn().exception(exception).log("Error in write");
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
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "writeErrorClosesFailedLedgerHandle", defaultConfig());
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
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "concurrentlyModifiedLedgerHandleIsClosedAndWritesRecover", defaultConfig());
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
    public void fencedLedgerFencesTheManagedLedgerAfterTheMetadataSessionIsLost() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = spy(new ManagedLedgerFactoryImpl(metadataStore, bkc));
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "fencedLedgerFencesTheManagedLedgerAfterTheMetadataSessionIsLost", defaultConfig());
        ledger.addEntry("entry-1".getBytes());
        LedgerHandle fencedLedger = ledger.currentLedger;

        // Another broker took the topic over and fenced the ledger after this broker lost its metadata session: the
        // add must fail at once instead of waiting for the metadata service to check the ledger.
        when(factory.isMetadataServiceAvailable()).thenReturn(false);
        when(factory.isMetadataSessionLost()).thenReturn(true);
        bkc.addEntryFailAfter(0, BKException.Code.LedgerFencedException);

        ManagedLedgerException e = expectThrows(ManagedLedgerException.class,
                () -> ledger.addEntry("entry-2".getBytes()));
        assertThat(e, instanceOf(ManagedLedgerFencedByAnotherWriterException.class));
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.Fenced);
        assertThat(expectThrows(ManagedLedgerException.class, () -> ledger.addEntry("entry-3".getBytes())),
                instanceOf(ManagedLedgerFencedException.class));

        PulsarMockLedgerHandle mockFencedLedger = (PulsarMockLedgerHandle) fencedLedger;
        Awaitility.await().untilAsserted(() -> assertTrue(mockFencedLedger.getAsyncCloseCount().get() > 0,
                "the handle of the concurrently modified ledger must be closed"));
    }

    @Test
    public void fencedLedgerAfterTheMetadataSessionIsLostKeepsAClosedManagedLedgerClosed() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = spy(new ManagedLedgerFactoryImpl(metadataStore, bkc));
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "fencedLedgerAfterTheMetadataSessionIsLostKeepsAClosedManagedLedgerClosed", defaultConfig());
        ledger.addEntry("entry-1".getBytes());
        LedgerHandle fencedLedger = ledger.currentLedger;
        ledger.close();

        // the failure of an add that was in flight while the managed ledger closed arrives after the session loss
        when(factory.isMetadataSessionLost()).thenReturn(true);
        ledger.addEntryFailedDueToConcurrentlyModified(fencedLedger, BKException.Code.LedgerFencedException);

        assertEquals(ledger.getState(), ManagedLedgerImpl.State.Closed);
    }

    @Test
    public void rolloverCreationFailureKeepsFencedManagedLedgerFenced() throws Exception {
        PulsarMockBookKeeper bookKeeper = spy(bkc);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl rolloverFactory = new ManagedLedgerFactoryImpl(metadataStore, bookKeeper);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) rolloverFactory.open("rollover-create-failure",
                defaultConfig().setMaxEntriesPerLedger(2));

        CompletableFuture<WriteHandle> creation = new CompletableFuture<>();
        CompletableFuture<Void> creationDispatched = new CompletableFuture<>();
        CreateBuilder builder = mock(CreateBuilder.class, RETURNS_SELF);
        doAnswer(invocation -> {
            // Signal after the ledger thread finishes attaching the create callback to the future.
            ledger.getExecutor().execute(() -> creationDispatched.complete(null));
            return creation;
        }).when(builder).execute();
        doReturn(builder).when(bookKeeper).newCreateLedgerOp();

        BKException createFailure = BKException.create(BKException.Code.UnexpectedConditionException);
        try {
            ledger.addEntry(new byte[] {1});
            ledger.addEntry(new byte[] {2});
            creationDispatched.get(5, TimeUnit.SECONDS);
            assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger);

            ledger.setFenced();
            creation.completeExceptionally(createFailure);
            assertEquals(ledger.getState(), ManagedLedgerImpl.State.Fenced);
            expectThrows(ManagedLedgerFencedException.class, ledger::close);
        } finally {
            creation.completeExceptionally(createFailure);
        }
    }

    @DataProvider
    public Object[][] rolloverMetadataFailureStates() {
        return new Object[][] {{ManagedLedgerImpl.State.Fenced}, {ManagedLedgerImpl.State.Closed}};
    }

    @Test(dataProvider = "rolloverMetadataFailureStates")
    public void rolloverMetadataFailureKeepsManagedLedgerUnavailable(ManagedLedgerImpl.State terminalState)
            throws Exception {
        FaultInjectionMetadataStore rolloverStore = spy(metadataStore);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl rolloverFactory = new ManagedLedgerFactoryImpl(rolloverStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) rolloverFactory.open("rollover-metadata-failure",
                defaultConfig().setMaxEntriesPerLedger(2).setRetentionTime(1, TimeUnit.DAYS)
                        .setRetentionSizeInMB(-1));
        long initialLedgerId = ledger.getCurrentLedger().getId();

        CompletableFuture<Void> writeStarted = new CompletableFuture<>();
        CompletableFuture<Stat> write = new CompletableFuture<>();
        doAnswer(invocation -> {
            writeStarted.complete(null);
            return write;
        }).doCallRealMethod().when(rolloverStore).put(eq("/managed-ledgers/" + ledger.getName()),
                any(byte[].class), any());

        MetadataStoreException writeFailure = new MetadataStoreException("rollover update failed");
        try {
            ledger.addEntry(new byte[] {1});
            ledger.addEntry(new byte[] {2});
            writeStarted.get(5, TimeUnit.SECONDS);
            assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger);
            assertEquals(bkc.getLedgers().size(), 2);

            if (terminalState == ManagedLedgerImpl.State.Fenced) {
                ledger.setFenced();
            } else {
                ledger.close();
            }
            assertEquals(ledger.getState(), terminalState);

            write.completeExceptionally(writeFailure);
            // MetaStore queues operationFailed on this ordered executor. Wait for that callback to finish.
            CompletableFuture<Void> failureHandled = new CompletableFuture<>();
            rolloverFactory.scheduledExecutor.executeOrdered(ledger.getName(), () -> failureHandled.complete(null));
            failureHandled.get(5, TimeUnit.SECONDS);
            assertEquals(ledger.getState(), terminalState);
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertEquals(bkc.getLedgers(), Set.of(initialLedgerId)));
        } finally {
            write.completeExceptionally(writeFailure);
        }
    }

    @Test
    public void pendingRecheckOfAFencedLedgerFencesTheManagedLedgerWhenTheMetadataSessionIsLost() throws Exception {
        // A real factory, not a spy: it learns of the session from the metadata store's events
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "pendingRecheckOfAFencedLedgerFencesTheManagedLedgerWhenTheMetadataSessionIsLost", defaultConfig());
        ledger.addEntry("entry-1".getBytes());
        long fencedLedgerId = ledger.currentLedger.getId();

        // The ledger is fenced while only the connection is lost: the recheck opens it with recovery, which waits
        // for the metadata service
        metadataStore.triggerSessionEvent(SessionEvent.ConnectionLost);
        CompletableFuture<Void> recovery = bkc.promiseAfter(0);
        bkc.addEntryFailAfter(0, BKException.Code.LedgerFencedException);
        CompletableFuture<Position> add = new CompletableFuture<>();
        ledger.asyncAddEntry("entry-2".getBytes(), new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                add.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                add.completeExceptionally(exception);
            }
        }, null);
        Awaitility.await().until(ledger::isLedgerRecheckPending);

        // The session is lost while the recheck waits: no other add may fail to tell the managed ledger, so the
        // factory tells it
        metadataStore.triggerSessionEvent(SessionEvent.SessionLost);

        ExecutionException e = expectThrows(ExecutionException.class, () -> add.get(10, TimeUnit.SECONDS));
        assertThat(e.getCause(), instanceOf(ManagedLedgerFencedByAnotherWriterException.class));
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.Fenced);

        // The recheck completing later doesn't switch the fenced managed ledger to a new ledger
        recovery.complete(null);
        Awaitility.await().pollDelay(Duration.ofMillis(500)).untilAsserted(() -> {
            assertEquals(ledger.getState(), ManagedLedgerImpl.State.Fenced);
            assertEquals(ledger.currentLedger.getId(), fencedLedgerId);
        });
    }

    @Test
    public void fencedLedgerIsReplacedWhileTheMetadataSessionIsAlive() throws Exception {
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl factory = spy(new ManagedLedgerFactoryImpl(metadataStore, bkc));
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(
                "fencedLedgerIsReplacedWhileTheMetadataSessionIsAlive", defaultConfig());
        ledger.addEntry("entry-1".getBytes());
        long fencedLedgerId = ledger.currentLedger.getId();

        // Only the connection is lost, so the session and its locks are still this broker's, and no other broker
        // can own the topic: the ledger, fenced by someone else such as auto-recovery, is replaced as before.
        when(factory.isMetadataServiceAvailable()).thenReturn(false);
        when(factory.isMetadataSessionLost()).thenReturn(false);
        bkc.addEntryFailAfter(0, BKException.Code.LedgerFencedException);

        ledger.addEntry("entry-2".getBytes());
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.LedgerOpened);
        assertNotEquals(ledger.currentLedger.getId(), fencedLedgerId);
    }

    @Test
    public void recoverAfterMarkDeleteError() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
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
        ManagedLedger ledger = factory.open("my_test_ledger", initManagedLedgerConfig(defaultConfig()));
        ManagedCursor cursor = ledger.openCursor("my-cursor");

        Position p0 = cursor.getMarkDeletedPosition();

        Position p1 = ledger.addEntry("entry-1".getBytes());
        cursor.markDelete(p1);

        // Re-open from a different factory
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        bkc.failAfter(3, BKException.Code.LedgerRecoveryException);
        ledger = factory2.open("my_test_ledger", defaultConfig());
        cursor = ledger.openCursor("my-cursor");

        // Since the cursor was rewind, it will be back to p0
        assertEquals(cursor.getMarkDeletedPosition(), p0);
        factory2.shutdown();
    }

    @Test(timeOut = 30000)
    public void ledgerCreatedAfterItsCreationWasGivenUpOnIsDiscarded() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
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
                    }, invocation.getArgument(4), invocation.getArgument(5)));
            return null;
        }).when(ledger).asyncCreateLedger(any(), any(), any(), any(), any(), any());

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

        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1);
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
            ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1);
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
                ledgerName, initManagedLedgerConfig(defaultConfig()));
        try {
            Position pos = ledger.addEntry("entry-1".getBytes(UTF_8));
            long ledgerId = pos.getLedgerId();

            // Passing a null value triggers a NullPointerException inside transformation.transform(oldInfo).
            CompletableFuture<Void> failedUpdate = ledger.asyncAddLedgerProperty(ledgerId, "key", null);
            ExecutionException ex = expectThrows(ExecutionException.class,
                    () -> failedUpdate.get(5, TimeUnit.SECONDS));
            assertThat(ex.getCause(), instanceOf(NullPointerException.class));

            assertTrue(ledger.metadataMutex.tryLock(), "metadataMutex should be released after transformation failure");
            ledger.metadataMutex.unlock();

            ledger.asyncAddLedgerProperty(ledgerId, "key", "value").get(5, TimeUnit.SECONDS);
            assertEquals(ledger.getLedgerInfo(ledgerId).get(5, TimeUnit.SECONDS).getPropertiesCount(), 1);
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

        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setManagedLedgerInterceptor(interceptor);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        boolean holdingMutex = false;
        try {
            Position pos = ledger.addEntry("entry-1".getBytes(UTF_8));
            long ledgerId = pos.getLedgerId();

            // Hold metadataMutex so tryTransformLedgerInfo takes the delayed 100ms retry path.
            ledger.metadataMutex.lock();
            holdingMutex = true;

            CompletableFuture<Void> failedUpdate = ledger.asyncAddLedgerProperty(ledgerId, "k1", "v1");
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

            ledger.asyncAddLedgerProperty(ledgerId, "k2", "v2").get(5, TimeUnit.SECONDS);
            assertEquals(ledger.getLedgerInfo(ledgerId).get(5, TimeUnit.SECONDS).getPropertiesCount(), 1);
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
                    ledgerName, initManagedLedgerConfig(defaultConfig()));
            Position pos = ledger.addEntry("entry-1".getBytes(UTF_8));
            long ledgerId = pos.getLedgerId();

            throwOnNextPut.set(true);
            CompletableFuture<Void> failedUpdate = ledger.asyncAddLedgerProperty(ledgerId, "k1", "v1");
            ExecutionException ex = expectThrows(ExecutionException.class,
                    () -> failedUpdate.get(5, TimeUnit.SECONDS));
            assertThat(ex.getCause(), instanceOf(MetaStoreException.class));
            assertSame(ex.getCause().getCause(), failure);

            assertTrue(ledger.metadataMutex.tryLock(), "metadataMutex should be released after sync store throw");
            ledger.metadataMutex.unlock();

            ledger.asyncAddLedgerProperty(ledgerId, "k2", "v2").get(5, TimeUnit.SECONDS);
            assertEquals(ledger.getLedgerInfo(ledgerId).get(5, TimeUnit.SECONDS).getPropertiesCount(), 1);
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
        ManagedLedgerConfig config = defaultConfig();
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
                ledgerName, initManagedLedgerConfig(defaultConfig()));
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
            CompletableFuture<Void> failedUpdate = ledger.asyncAddLedgerProperty(ledgerId, "k1", "v1");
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
        @Cleanup ManagedLedgerImpl ledger = new ManagedLedgerImpl(factory, bkc, store, defaultConfig(),
                scheduler, "transform-ledger-info-inline-callback");
        ledger.ledgers.put(1L, new LedgerInfo().setLedgerId(1));
        assertTrue(ledger.metadataMutex.tryLock());
        CompletableFuture<Boolean> heldLedgerMonitor;
        try {
            heldLedgerMonitor = ledger.asyncAddLedgerProperty(1L, "key", "value")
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
                initManagedLedgerConfig(defaultConfig()), scheduler, "transform-ledger-info-rejected-retry");
        ledger.ledgers.put(1L, new LedgerInfo().setLedgerId(1));

        assertTrue(ledger.metadataMutex.tryLock());
        try {
            CompletableFuture<Void> failedUpdate = ledger.asyncAddLedgerProperty(1L, "k1", "v1");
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
    public void testRealVersionConflictDeleteRetryDoesNotOrphanLedgers() throws Exception {
        String ledgerName = "rollover-real-version-conflict-delete";
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1)
                .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);

        Position firstPos = ledger.addEntry("entry-1".getBytes(UTF_8));
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> assertEquals(ledger.getState(), ManagedLedgerImpl.State.LedgerOpened));

        // Advance the real version in MetadataStore so this instance's ledgersStat is genuinely stale
        String path = "/managed-ledgers/" + ledgerName;
        GetResult stored = metadataStore.get(path).get().orElseThrow();
        metadataStore.put(path, stored.getValue(), Optional.of(stored.getStat().getVersion())).get();

        Position secondPos = ledger.addEntry("entry-2".getBytes(UTF_8));
        assertNotEquals(secondPos.getLedgerId(), firstPos.getLedgerId());

        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(ledger.getState(), ManagedLedgerImpl.State.Fenced);
            assertEquals(bkc.getLedgers(), Set.of(firstPos.getLedgerId(), secondPos.getLedgerId()));
            assertEquals(ledger.getStats().getPendingBookieOpsStats().dataLedgerDeleteOp, 0);
        });
        assertMutexReleasedExactlyOnce(ledger.metadataMutex, "metadataMutex");

        // Deleting must not hang on metadataMutex; it fails fast with BadVersionException and keeps in-memory ledgers
        assertFailedWith(asyncDelete(ledger), BadVersionException.class);
        assertEquals(ledger.getLedgersInfo().keySet(), Set.of(firstPos.getLedgerId(), secondPos.getLedgerId()));
        assertEquals(bkc.getLedgers(), Set.of(firstPos.getLedgerId(), secondPos.getLedgerId()));
        assertTrue(metadataStore.exists(path).join());
        assertMutexReleasedExactlyOnce(ledger.metadataMutex, "metadataMutex");

        // Retrying factory.delete while the stale instance is still registered must not orphan the first ledger
        expectThrows(BadVersionException.class, () -> factory.delete(ledgerName));
        assertEquals(bkc.getLedgers(), Set.of(firstPos.getLedgerId(), secondPos.getLedgerId()));
        assertTrue(metadataStore.exists(path).join());

        // Closing the fenced instance unregisters it; deleting through the factory then deletes all ledgers cleanly
        expectThrows(ManagedLedgerFencedException.class, ledger::close);
        assertFalse(factory.ledgers.containsKey(ledgerName));
        factory.delete(ledgerName);
        assertTrue(bkc.getLedgers().isEmpty());
        assertFalse(metadataStore.exists(path).join());
    }

    @DataProvider
    public Object[][] rolloverFailureTypes() {
        return new Object[][] {{true}, {false}};
    }

    @Test(timeOut = 20000, dataProvider = "rolloverFailureTypes")
    public void testRolloverFailureCallbackIsolationAndMutexOrder(boolean versionConflict) throws Exception {
        String ledgerName = "rollover-callback-isolation-" + versionConflict;
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        long ledgerId = ledger.getCurrentLedger().getId();
        try (MutexGuard mutex = new MutexGuard(ledger.metadataMutex)) {
            failNextLedgersListUpdate(ledgerName, versionConflict
                    ? new MetadataStoreException.BadVersionException("injected failure")
                    : new MetadataStoreException("injected failure"));
            pauseRolloverOnFirstEntry(ledger);

            AtomicBoolean mutexExpectedInCallback = new AtomicBoolean(false);
            CompletableFuture<Position> first = asyncAddEntry(ledger, "entry-2".getBytes(UTF_8), ex -> {
                if (versionConflict) {
                    boolean acquired = ledger.metadataMutex.tryLock();
                    if (acquired) {
                        ledger.metadataMutex.unlock();
                    }
                    mutexExpectedInCallback.set(!acquired);
                } else {
                    mutexExpectedInCallback.set(isReleasedExactlyOnce(ledger.metadataMutex));
                }
                throw new IllegalStateException("injected first add-failed callback failure");
            });
            CompletableFuture<Position> second = asyncAddEntry(ledger, "entry-3".getBytes(UTF_8), ex -> {
                throw new IllegalStateException("injected second add-failed callback failure");
            });
            CompletableFuture<Position> third = asyncAddEntry(ledger, "entry-4".getBytes(UTF_8));
            Awaitility.await().untilAsserted(() -> assertEquals(ledger.getPendingAddEntriesCount(), 3));

            mutex.unlock();

            Class<? extends Throwable> expectedError = versionConflict
                    ? ManagedLedgerFencedException.class : MetaStoreException.class;
            assertFailedWith(first, expectedError);
            assertFailedWith(second, expectedError);
            assertFailedWith(third, expectedError);
            assertTrue(mutexExpectedInCallback.get(), versionConflict
                    ? "metadataMutex must stay held while fencing on BadVersion"
                    : "metadataMutex must be released exactly once before invoking addFailed callbacks");
            assertEquals(ledger.getPendingAddEntriesCount(), 0);
            assertEquals(ledger.getState(),
                    versionConflict ? ManagedLedgerImpl.State.Fenced : ManagedLedgerImpl.State.ClosedLedger);
            assertMutexReleasedExactlyOnce(ledger.metadataMutex, "metadataMutex");
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertEquals(bkc.getLedgers(), Set.of(ledgerId));
                assertEquals(ledger.getStats().getPendingBookieOpsStats().dataLedgerDeleteOp, 0);
            });
        } finally {
            if (!versionConflict) {
                ledger.close();
            }
        }
    }

    @Test(timeOut = 20000)
    public void testRolloverFailsCleanlyWhenLedgerDeletionIsRejected() throws Exception {
        String ledgerName = "rollover-deletion-rejected";
        ExecutorService deletionExecutor = Executors.newSingleThreadExecutor();
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1)
                .setLedgerDeletionSemaphore(new Semaphore(1)).setLedgerDeleteExecutor(deletionExecutor);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        try (MutexGuard mutex = new MutexGuard(ledger.metadataMutex)) {
            failNextLedgersListUpdate(ledgerName, new MetadataStoreException("injected failure"));
            pauseRolloverOnFirstEntry(ledger);

            CompletableFuture<Position> pendingWrite = asyncAddEntry(ledger, "entry-2".getBytes(UTF_8));
            Awaitility.await().untilAsserted(() -> assertEquals(ledger.getPendingAddEntriesCount(), 1));

            // BrokerService.closeAsync() shuts the executor for ledger deletion down before it closes the topics
            deletionExecutor.shutdown();
            mutex.unlock();

            assertFailedWith(pendingWrite, MetaStoreException.class);
            assertEquals(ledger.getState(), ManagedLedgerImpl.State.ClosedLedger);
            assertMutexReleasedExactlyOnce(ledger.metadataMutex, "metadataMutex");
            assertEquals(ledger.getStats().getPendingBookieOpsStats().dataLedgerDeleteOp, 0);
        } finally {
            deletionExecutor.shutdownNow();
            ledger.close();
        }
    }

    @Test(timeOut = 20000)
    public void testRolloverRecoversCleanlyWhenDeferredUpdateScheduleIsRejected() throws Exception {
        String ledgerName = "rollover-deferred-schedule-rejected";
        AtomicBoolean rejectSchedule = new AtomicBoolean(false);
        CountDownLatch rejected = new CountDownLatch(1);
        OrderedScheduler spyScheduler = spy(executor);
        doAnswer(invocation -> {
            if (rejectSchedule.compareAndSet(true, false)) {
                rejected.countDown();
                throw new RejectedExecutionException("injected deferred rollover schedule rejection");
            }
            return invocation.callRealMethod();
        }).when(spyScheduler).schedule(any(Runnable.class), eq(100L), eq(TimeUnit.MILLISECONDS));

        ManagedLedgerFactoryImpl gatedFactory = factoryWithScheduler(metadataStore, spyScheduler);
        try {
            ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1)
                    .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName, config);

            try (MutexGuard mutex = new MutexGuard(ledger.metadataMutex)) {
                Position firstPos = pauseRolloverOnFirstEntry(ledger);
                Awaitility.await().atMost(5, TimeUnit.SECONDS)
                        .untilAsserted(() -> assertEquals(bkc.getLedgers().size(), 2));

                CompletableFuture<Position> pendingWrite = asyncAddEntry(ledger, "entry-2".getBytes(UTF_8));
                Awaitility.await().atMost(5, TimeUnit.SECONDS)
                        .untilAsserted(() -> assertEquals(ledger.getPendingAddEntriesCount(), 1));

                rejectSchedule.set(true);
                assertTrue(rejected.await(5, TimeUnit.SECONDS));

                ExecutionException ex = expectThrows(ExecutionException.class,
                        () -> pendingWrite.get(5, TimeUnit.SECONDS));
                assertThat(ex.getCause(), instanceOf(ManagedLedgerException.class));
                assertThat(ex.getCause().getCause(), instanceOf(RejectedExecutionException.class));

                assertEquals(ledger.getState(), ManagedLedgerImpl.State.ClosedLedger);
                assertEquals(ledger.getPendingAddEntriesCount(), 0);
                // The rejected rollover never acquired metadataMutex, so it must not unlock the mutex held by the test
                assertFalse(ledger.metadataMutex.tryLock(), "Deferred schedule failure must not unlock metadataMutex");

                mutex.unlock();
                assertMutexReleasedExactlyOnce(ledger.metadataMutex, "metadataMutex");

                Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                    assertEquals(bkc.getLedgers(), Set.of(firstPos.getLedgerId()));
                    assertEquals(ledger.getStats().getPendingBookieOpsStats().dataLedgerDeleteOp, 0);
                });
                assertTrue(ledger.addEntry("entry-3".getBytes(UTF_8)).getLedgerId() > firstPos.getLedgerId());
            }
        } finally {
            gatedFactory.shutdown();
        }
    }

    @Test(timeOut = 20000, dataProvider = "rolloverMetadataFailureStates")
    public void testDeferredRolloverDiscardsLedgerWhenFencedOrClosed(ManagedLedgerImpl.State terminalState)
            throws Exception {
        String ledgerName = "deferred-rollover-" + terminalState.name().toLowerCase();
        String ledgerPath = "/managed-ledgers/" + ledgerName;
        AtomicBoolean countPuts = new AtomicBoolean(false);
        AtomicInteger putCountAfterTerminalState = new AtomicInteger(0);
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (countPuts.get()) {
                putCountAfterTerminalState.incrementAndGet();
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(ledgerPath), any(byte[].class), any());

        CountDownLatch deferredScheduled = new CountDownLatch(1);
        OrderedScheduler spyScheduler = spy(executor);
        doAnswer(invocation -> {
            deferredScheduled.countDown();
            return invocation.callRealMethod();
        }).when(spyScheduler).schedule(any(Runnable.class), eq(100L), eq(TimeUnit.MILLISECONDS));

        ManagedLedgerFactoryImpl gatedFactory = factoryWithScheduler(spyStore, spyScheduler);
        try {
            ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1)
                    .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName, config);

            try (MutexGuard mutex = new MutexGuard(ledger.metadataMutex)) {
                Position firstPos = ledger.addEntry("entry-1".getBytes(UTF_8));
                assertTrue(deferredScheduled.await(5, TimeUnit.SECONDS));
                assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger);
                assertEquals(bkc.getLedgers().size(), 2);

                countPuts.set(true);
                if (terminalState == ManagedLedgerImpl.State.Fenced) {
                    ledger.setFenced();
                } else {
                    ledger.close();
                }

                mutex.unlock();

                Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                    assertEquals(bkc.getLedgers(), Set.of(firstPos.getLedgerId()));
                    assertEquals(ledger.getStats().getPendingBookieOpsStats().dataLedgerDeleteOp, 0);
                });
                assertEquals(ledger.getState(), terminalState);
                assertEquals(putCountAfterTerminalState.get(), 0);
                assertMutexReleasedExactlyOnce(ledger.metadataMutex, "metadataMutex");
            }
        } finally {
            gatedFactory.shutdown();
        }
    }

    @Test(timeOut = 20000)
    public void testLedgerCreatedAfterCloseIsDeleted() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(1)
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
        WriteHandle laterLedger = bkc.newCreateLedgerOp().withPassword(new byte[0]).execute()
                .get(5, TimeUnit.SECONDS);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                assertEquals(bkc.getLedgers(), Set.of(firstPos.getLedgerId(), laterLedger.getId())));
    }

    @DataProvider
    public Object[][] trimFailureCases() {
        return new Object[][] {
                {"delete", false},
                {"delete", true},
                {"trim", true},
                {"truncate", true}
        };
    }

    @Test(timeOut = 20000, dataProvider = "trimFailureCases")
    public void testTrimMetadataFailureRestoresLedgersForDelete(String operation, boolean synchronousFailure)
            throws Exception {
        String ledgerName = "trim-failure-restore-" + operation + "-" + synchronousFailure;
        String ledgerPath = "/managed-ledgers/" + ledgerName;
        AtomicBoolean failNextPut = new AtomicBoolean(false);
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (failNextPut.compareAndSet(true, false)) {
                if (synchronousFailure) {
                    throw new RuntimeException("injected synchronous trim failure");
                }
                return CompletableFuture.failedFuture(new MetadataStoreException("injected async trim failure"));
            }
            return invocation.callRealMethod();
        }).when(spyStore).put(eq(ledgerPath), any(byte[].class), any());

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        try {
            ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig()).setMaxEntriesPerLedger(2)
                    .setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName, config);

            Position first = ledger.addEntry("entry-1".getBytes(UTF_8));
            ledger.addEntry("entry-2".getBytes(UTF_8));
            Position second = ledger.addEntry("entry-3".getBytes(UTF_8));
            assertNotEquals(first.getLedgerId(), second.getLedgerId());
            long entriesBefore = ledger.getNumberOfEntries();
            long sizeBefore = ledger.getTotalSize();

            failNextPut.set(true);
            CompletableFuture<Void> failedOp;
            switch (operation) {
                case "delete" -> failedOp = asyncDelete(ledger);
                case "truncate" -> failedOp = ledger.asyncTruncate();
                default -> {
                    config.setRetentionSizeInMB(0);
                    failedOp = new CompletableFuture<>();
                    ledger.internalTrimConsumedLedgers(failedOp);
                }
            }
            expectThrows(ExecutionException.class, () -> failedOp.get(5, TimeUnit.SECONDS));
            assertFalse(failNextPut.get(), "The injected metadata failure must be triggered");

            assertEquals(ledger.getLedgersInfo().keySet(), Set.of(first.getLedgerId(), second.getLedgerId()));
            assertNull(ledger.getLastTrimmedPosition());
            assertEquals(ledger.getNumberOfEntries(), entriesBefore);
            assertEquals(ledger.getTotalSize(), sizeBefore);
            assertEquals(bkc.getLedgers(), Set.of(first.getLedgerId(), second.getLedgerId()));
            assertMutexReleasedExactlyOnce(ledger.metadataMutex, "metadataMutex");
            assertMutexReleasedExactlyOnce(ledger.trimmerMutex, "trimmerMutex");

            // A subsequent delete must remove all BookKeeper ledgers and metadata cleanly without orphaning ledgers
            gatedFactory.delete(ledgerName);
            assertTrue(bkc.getLedgers().isEmpty());
            assertFalse(metadataStore.exists(ledgerPath).join());
            assertFalse(gatedFactory.ledgers.containsKey(ledgerName));
        } finally {
            gatedFactory.shutdown();
        }
    }

    @DataProvider
    public Object[][] trimCandidateLedgerIds() {
        return new Object[][] {{1L}, {2L}};
    }

    @Test(timeOut = 20000, dataProvider = "trimCandidateLedgerIds")
    public void testTrimSyncRollbackPreservesConcurrentLedgerProperty(long ledgerId) throws Exception {
        MetaStore store = mock(MetaStore.class);
        AtomicReference<MetaStoreCallback<Void>> pendingPropertyCb = new AtomicReference<>();
        doAnswer(inv -> {
            pendingPropertyCb.set(inv.getArgument(3));
            return null;
        }).doAnswer(inv -> {
            throw new IllegalStateException("injected synchronous trim store failure");
        }).when(store).asyncUpdateLedgerIds(any(), any(), any(), any());

        @Cleanup ManagedLedgerImpl ledger = spy(new ManagedLedgerImpl(
                factory, bkc, store, defaultConfig(), factory.scheduledExecutor, "trim-preserve-prop"));
        OffloadPrefixTest.MockLedgerOffloader offloader = new OffloadPrefixTest.MockLedgerOffloader();
        offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(0L);
        ledger.getConfig().setLedgerOffloader(offloader).setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
        ledger.ledgers.put(1L, new LedgerInfo().setLedgerId(1));
        LedgerInfo offloaded = new LedgerInfo().setLedgerId(2).setTimestamp(ledger.getClock().millis());
        offloaded.setOffloadContext().setComplete(true);
        ledger.ledgers.put(2L, offloaded);
        ledger.ledgers.put(3L, new LedgerInfo().setLedgerId(3));

        CompletableFuture<Void> propertyUpdate = ledger.asyncAddLedgerProperty(ledgerId, "key", "value");
        // Complete the in-flight property update after candidate selection and right before metadataMutex.tryLock().
        doAnswer(inv -> {
            MetaStoreCallback<Void> cb = pendingPropertyCb.getAndSet(null);
            if (cb != null) {
                cb.operationComplete(null, mock(Stat.class));
            }
            return inv.callRealMethod();
        }).when(ledger).isOffloadedNeedsDelete(any(), any());

        CompletableFuture<Void> trim = new CompletableFuture<>();
        ledger.internalTrimLedgers(false, trim);
        propertyUpdate.get(5, TimeUnit.SECONDS);
        expectThrows(ExecutionException.class, () -> trim.get(5, TimeUnit.SECONDS));

        assertEquals(ledger.asyncGetLedgerProperty(ledgerId, "key").get(5, TimeUnit.SECONDS), "value");
        assertFalse(ledger.ledgers.get(2L).getOffloadContext().isBookkeeperDeleted());
        assertMutexReleasedExactlyOnce(ledger.metadataMutex, "metadataMutex");
        assertMutexReleasedExactlyOnce(ledger.trimmerMutex, "trimmerMutex");
    }

    private ManagedLedgerFactoryImpl factoryWithScheduler(FaultInjectionMetadataStore store,
                                                          OrderedScheduler scheduler) throws Exception {
        return new ManagedLedgerFactoryImpl(store, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore metaStore, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> check) {
                return new ManagedLedgerImpl(this, bk, metaStore, config, scheduler, name, check);
            }
        };
    }

    /**
     * Writes an entry that fills the current ledger while {@code metadataMutex} is held, waiting until rollover enters
     * {@link ManagedLedgerImpl.State#CreatingLedger} so subsequent writes deterministically queue.
     */
    private static Position pauseRolloverOnFirstEntry(ManagedLedgerImpl ledger) throws Exception {
        Position pos = ledger.addEntry("entry-1".getBytes(UTF_8));
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                assertEquals(ledger.getState(), ManagedLedgerImpl.State.CreatingLedger));
        return pos;
    }

    private void failNextLedgersListUpdate(String ledgerName, MetadataStoreException exception) {
        metadataStore.failConditional(exception, (op, path) ->
                op == OperationType.PUT && path.equals("/managed-ledgers/" + ledgerName));
    }

    private static void assertFailedWith(CompletableFuture<?> future, Class<? extends Throwable> cause)
            throws Exception {
        ExecutionException ex = expectThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
        assertThat(ex.getCause(), instanceOf(cause));
    }

    private static boolean isReleasedExactlyOnce(CallbackMutex mutex) {
        if (!mutex.tryLock()) {
            return false;
        }
        try {
            boolean extraPermit = mutex.tryLock();
            if (extraPermit) {
                mutex.unlock();
            }
            return !extraPermit;
        } finally {
            mutex.unlock();
        }
    }

    private static void assertMutexReleasedExactlyOnce(CallbackMutex mutex, String name) {
        Awaitility.await().atMost(5, TimeUnit.SECONDS).alias(name + " is released").until(mutex::tryLock);
        try {
            assertFalse(mutex.tryLock(), name + " must be released exactly once");
        } finally {
            mutex.unlock();
        }
    }

    private static final class MutexGuard implements AutoCloseable {
        private final CallbackMutex mutex;
        private final AtomicBoolean held = new AtomicBoolean(true);

        MutexGuard(CallbackMutex mutex) {
            this.mutex = mutex;
            mutex.lock();
        }

        void unlock() {
            if (held.compareAndSet(true, false)) {
                mutex.unlock();
            }
        }

        @Override
        public void close() {
            unlock();
        }
    }

    private static CompletableFuture<Void> asyncDelete(ManagedLedger ledger) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        ledger.asyncDelete(new DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                future.complete(null);
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private static CompletableFuture<Position> asyncAddEntry(ManagedLedgerImpl ledger, byte[] data) {
        return asyncAddEntry(ledger, data, ex -> {});
    }

    private static CompletableFuture<Position> asyncAddEntry(ManagedLedgerImpl ledger, byte[] data,
                                                             Consumer<ManagedLedgerException> onFailed) {
        CompletableFuture<Position> future = new CompletableFuture<>();
        ledger.asyncAddEntry(data, new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                future.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                try {
                    onFailed.accept(exception);
                } finally {
                    future.completeExceptionally(exception);
                }
            }
        }, null);
        return future;
    }

}
