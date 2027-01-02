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

import static org.apache.bookkeeper.mledger.impl.ManagedCursorCloseDuringLedgerSwitchTest.openWithOwnershipCheck;
import static org.apache.bookkeeper.mledger.impl.ManagedCursorCloseDuringLedgerSwitchTest.readCursorInfo;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ResetCursorCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A close that overlaps a cursor property update must still save the acknowledgments that were reported as successful.
 */
public class ManagedCursorCloseDuringPropertyUpdateTest extends MockedBookKeeperTestCase {
    private static final String LEDGER_NAME = "close-during-property-update";
    private static final String CURSOR_NAME = "c";

    /** Intercepts the next write of the cursor z-node. */
    private final AtomicReference<Function<Supplier<CompletableFuture<Stat>>, CompletableFuture<Stat>>> nextWrite =
            new AtomicReference<>();
    /** Like the checker of a topic, it returns false once the unload of the topic has started. */
    private final AtomicBoolean owned = new AtomicBoolean();
    private ManagedLedgerFactoryImpl ownerFactory;
    private ManagedLedger ledger;
    private ManagedCursorImpl cursor;
    private FaultInjectionMetadataStore store;

    @DataProvider
    public Object[][] booleans() {
        return new Object[][]{{true}, {false}};
    }

    @AfterMethod(alwaysRun = true)
    public void shutdownOwner() throws Exception {
        nextWrite.set(null);
        if (ownerFactory != null) {
            ownerFactory.shutdown();
            ownerFactory = null;
        }
    }

    @Test(timeOut = 30000)
    public void testCloseWaitsForPropertyUpdateInProgress() throws Exception {
        openCursorWithThrottledAck(true);
        // The update commits, but its reply has not arrived when the cursor closes.
        CompletableFuture<Void> releaseReply = new CompletableFuture<>();
        nextWrite.set(write -> write.get().thenCompose(stat -> releaseReply.thenApply(__ -> stat)));
        CompletableFuture<Void> update = cursor.putCursorProperty("k", "v");

        owned.set(false);
        CompletableFuture<Void> closed = closeCursor();
        releaseReply.complete(null);

        assertThat(closed).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(update).succeedsWithin(10, TimeUnit.SECONDS);
        assertAcksAndPropertyRecovered();
    }

    @Test(timeOut = 30000)
    public void testCloseDuringPropertyRefreshKeepsCompetingCheckpoint() throws Exception {
        ownerFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore metaStore, String ledgerName,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return super.createManagedLedger(bk, spy(metaStore), ledgerName, config, ownershipChecker);
            }
        };
        ManagedLedgerImpl local = openWithOwnershipCheck(ownerFactory, LEDGER_NAME, defaultConfig(),
                () -> CompletableFuture.completedFuture(true));
        cursor = (ManagedCursorImpl) local.openCursor(CURSOR_NAME);
        cursor.markDelete(local.addEntry(new byte[1]));
        local.addEntry(new byte[1]);
        local.addEntry(new byte[1]);
        Position fourth = local.addEntry(new byte[1]);
        local.addEntry(new byte[1]); // Keep the next owner from trimming this ledger after acknowledging entry 3.
        Awaitility.await().until(() -> cursor.getState().equals("Open"));

        // The next owner has saved entry 3, but the old owner's checker still returns true.
        ManagedLedger other = factory.open(LEDGER_NAME);
        ManagedCursor otherCursor = other.openCursor(CURSOR_NAME);
        otherCursor.putCursorProperty("owner", "other").get(10, TimeUnit.SECONDS);
        otherCursor.markDelete(fourth);
        other.close();
        assertThat(readCursorInfo(local, cursor).getMarkDeleteEntryId()).isEqualTo(fourth.getEntryId());

        // Pause the refresh after the ownership check, while it rebuilds the properties before publishing the stat.
        CountDownLatch refreshing = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        doAnswer(parse -> {
            ManagedCursorInfo info = spy((ManagedCursorInfo) parse.callRealMethod());
            doAnswer(read -> {
                refreshing.countDown();
                assertThat(resume.await(10, TimeUnit.SECONDS)).isTrue();
                return read.callRealMethod();
            }).when(info).getCursorPropertyAt(0);
            return info;
        }).doCallRealMethod().when((MetaStoreImpl) local.getStore()).parseManagedCursorInfo(any(byte[].class));
        CompletableFuture<Void> update = cursor.putCursorProperty("k", "v");
        CompletableFuture<Void> closed;
        try {
            assertThat(refreshing.await(10, TimeUnit.SECONDS)).isTrue();
            closed = closeCursor();
        } finally {
            resume.countDown();
        }

        assertThat(update).failsWithin(10, TimeUnit.SECONDS).withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(ManagedLedgerException.BadVersionException.class);
        Throwable closeError = closed.handle((__, error) -> error).get(10, TimeUnit.SECONDS);
        assertThat(readCursorInfo(local, cursor).getMarkDeleteEntryId())
                .as("the competing checkpoint must survive the close").isEqualTo(fourth.getEntryId());
        assertThat(cursor.getCursorProperties()).doesNotContainKey("owner");
        assertThat(closeError).isInstanceOf(ManagedLedgerException.BadVersionException.class);
    }

    @Test(timeOut = 30000)
    public void testPropertyUpdateWaitsForClosingWrite() throws Exception {
        openCursorWithThrottledAck(true);
        // The closing write is on its way to the metadata store when the update starts.
        CompletableFuture<Void> releaseWrite = new CompletableFuture<>();
        nextWrite.set(write -> releaseWrite.thenCompose(__ -> write.get()));

        owned.set(false);
        CompletableFuture<Void> closed = closeCursor();
        CompletableFuture<Void> update = cursor.putCursorProperty("k", "v");
        releaseWrite.complete(null);

        assertThat(closed).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(update).succeedsWithin(10, TimeUnit.SECONDS);
        assertAcksAndPropertyRecovered();
    }

    @Test(timeOut = 30000, dataProvider = "booleans")
    public void testCloseAfterPropertyUpdateWithLostReply(boolean withOwnershipChecker) throws Exception {
        openCursorWithThrottledAck(withOwnershipChecker);
        // The update commits, but its reply is lost after the cursor has started to close.
        CompletableFuture<Void> loseReply = new CompletableFuture<>();
        nextWrite.set(write -> write.get().thenCompose(stat -> loseReply.thenCompose(__ ->
                CompletableFuture.failedFuture(new MetadataStoreException("injected lost reply")))));
        CompletableFuture<Void> update = cursor.putCursorProperty("k", "v");

        owned.set(false);
        CompletableFuture<Void> closed = closeCursor();
        loseReply.complete(null);

        assertThat(closed).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(update).succeedsWithin(10, TimeUnit.SECONDS);
        assertAcksAndPropertyRecovered();
    }

    @Test(timeOut = 30000)
    public void testCloseAfterPropertyUpdateLostReplyWithoutOwnership() throws Exception {
        openCursorWithThrottledAck(true);
        // An unload gives up the ownership before it closes the cursor. The reply is lost in between.
        owned.set(false);
        nextWrite.set(write -> write.get().thenCompose(__ ->
                CompletableFuture.failedFuture(new MetadataStoreException("injected lost reply"))));
        CompletableFuture<Void> update = cursor.putCursorProperty("k", "v");
        Awaitility.await().until(update::isDone);

        assertThat(closeCursor()).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(update).succeedsWithin(10, TimeUnit.SECONDS);
        assertAcksAndPropertyRecovered();
    }

    @Test(timeOut = 30000, dataProvider = "booleans")
    public void testCloseSavesAcksWhenDeletionFails(boolean loseReply) throws Exception {
        openCursorWithThrottledAck(true);
        CompletableFuture<Void> releaseReply = new CompletableFuture<>();
        nextWrite.set(write -> write.get().thenCompose(stat -> releaseReply.thenCompose(__ -> loseReply
                ? CompletableFuture.failedFuture(new MetadataStoreException("injected lost reply"))
                : CompletableFuture.completedFuture(stat))));
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("injected delete failure")))
                .when(store).delete(eq("/managed-ledgers/" + LEDGER_NAME + "/" + CURSOR_NAME), any());
        CompletableFuture<Void> update = cursor.putCursorProperty("k", "v");

        // The cursor is deleted while its close waits for the update, and the deletion fails.
        CompletableFuture<Void> closed = closeCursor();
        CompletableFuture<Void> deleted = deleteCursor();
        releaseReply.complete(null);

        assertThat(update).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(closed).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(deleted).failsWithin(10, TimeUnit.SECONDS).withThrowableOfType(ExecutionException.class);
        assertAcksAndPropertyRecovered();
    }

    @Test(timeOut = 30000)
    public void testDeletionDuringCloseReleasesPropertyUpdate() throws Exception {
        openCursorWithThrottledAck(true);
        CompletableFuture<Void> releaseReply = new CompletableFuture<>();
        nextWrite.set(write -> write.get().thenCompose(stat -> releaseReply.thenApply(__ -> stat)));
        CompletableFuture<Void> update = cursor.putCursorProperty("k", "v");
        // The close waits for a reset, and the deletion takes over before it gets to the update.
        CompletableFuture<Void> releaseReset = bkc.promiseAfter(0);
        CompletableFuture<Void> reset = resetCursor(PositionFactory.LATEST);
        Awaitility.await().until(() -> cursor.inProgressMarkDeletePersistPosition != null);
        CompletableFuture<Void> closed = closeCursor();
        CompletableFuture<Void> deleted = deleteCursor();
        releaseReset.complete(null);
        // The reset is reported once the close has moved on to wait for the property update.
        assertThat(reset).succeedsWithin(10, TimeUnit.SECONDS);
        // This update waits for the closing write, which the deletion makes unnecessary.
        CompletableFuture<Void> laterUpdate = cursor.putCursorProperty("k2", "v2");
        assertThat(laterUpdate).isNotDone();
        releaseReply.complete(null);

        assertThat(update).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(closed).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(deleted).succeedsWithin(10, TimeUnit.SECONDS);
        // It fails because the cursor is gone. A timeout would mean that it still waits.
        assertThat(laterUpdate).failsWithin(10, TimeUnit.SECONDS).withThrowableOfType(ExecutionException.class);
    }

    /** Opens a cursor whose successful acknowledgment of entry 4 is only kept in memory until the cursor closes. */
    private void openCursorWithThrottledAck(boolean withOwnershipChecker) throws Exception {
        store = spy(metadataStore);
        doAnswer(invocation -> {
            Supplier<CompletableFuture<Stat>> write = () -> metadataStore.put(invocation.getArgument(0),
                    invocation.getArgument(1), invocation.<Optional<Long>>getArgument(2),
                    invocation.<Set<Option>>getArgument(3));
            Function<Supplier<CompletableFuture<Stat>>, CompletableFuture<Stat>> intercept = nextWrite.getAndSet(null);
            return intercept == null ? write.get() : intercept.apply(write);
        }).when(store).put(eq("/managed-ledgers/" + LEDGER_NAME + "/" + CURSOR_NAME), any(byte[].class), any(),
                anySet());
        ownerFactory = new ManagedLedgerFactoryImpl(store, bkc);
        owned.set(true);
        CompletableFuture<ManagedLedger> opened = new CompletableFuture<>();
        ownerFactory.asyncOpen(LEDGER_NAME, defaultConfig(), new OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger result, Object ctx) {
                opened.complete(result);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                opened.completeExceptionally(exception);
            }
        }, withOwnershipChecker ? () -> CompletableFuture.completedFuture(owned.get()) : null, null);
        ledger = opened.get(10, TimeUnit.SECONDS);
        cursor = (ManagedCursorImpl) ledger.openCursor(CURSOR_NAME);
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            positions.add(ledger.addEntry(new byte[1]));
        }
        cursor.markDelete(positions.get(0));
        Awaitility.await().until(() -> cursor.getState().equals("Open"));

        cursor.setThrottleMarkDelete(0.001);
        cursor.delete(positions.get(2));
        cursor.delete(positions.get(4));
    }

    private CompletableFuture<Void> closeCursor() {
        CompletableFuture<Void> closed = new CompletableFuture<>();
        cursor.asyncClose(new CloseCallback() {
            @Override
            public void closeComplete(Object ctx) {
                closed.complete(null);
            }

            @Override
            public void closeFailed(ManagedLedgerException exception, Object ctx) {
                closed.completeExceptionally(exception);
            }
        }, null);
        return closed;
    }

    private CompletableFuture<Void> resetCursor(Position position) {
        CompletableFuture<Void> reset = new CompletableFuture<>();
        cursor.asyncResetCursor(position, false, new ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                reset.complete(null);
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                reset.completeExceptionally(exception);
            }
        });
        return reset;
    }

    private CompletableFuture<Void> deleteCursor() {
        CompletableFuture<Void> deleted = new CompletableFuture<>();
        ledger.asyncDeleteCursor(CURSOR_NAME, new DeleteCursorCallback() {
            @Override
            public void deleteCursorComplete(Object ctx) {
                deleted.complete(null);
            }

            @Override
            public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                deleted.completeExceptionally(exception);
            }
        }, null);
        return deleted;
    }

    /** Recovers the cursor like the next owner of the topic does. */
    private void assertAcksAndPropertyRecovered() throws Exception {
        ledger.close();
        ManagedCursorImpl recovered = (ManagedCursorImpl) factory.open(LEDGER_NAME).openCursor(CURSOR_NAME);
        List<Long> delivered = new ArrayList<>();
        while (recovered.hasMoreEntries()) {
            for (Entry entry : recovered.readEntries(10)) {
                delivered.add(entry.getEntryId());
                entry.release();
            }
        }
        assertThat(delivered).as("entries delivered after the recovery").containsExactly(1L, 3L, 5L);
        assertThat(recovered.getCursorProperties()).isEqualTo(Map.of("k", "v"));
    }
}
