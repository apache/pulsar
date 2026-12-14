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

import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ResetCursorCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MarkDeleteInvalidatedException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore.OperationType;
import org.testng.annotations.Test;

/**
 * Regression tests for Issue #27668: individual ACKs racing with a durable cursor reset could append a
 * cursor record that undoes the reset on recovery, or lose their callback entirely. Both interleavings
 * are reproduced deterministically by gating the reset's mark-delete.
 */
@Test(timeOut = 60000)
public class ManagedCursorResetAckRaceTest extends MockedBookKeeperTestCase {

    /**
     * Reproduces Case 2 deterministically. The reset's mark-delete is submitted first, with no read
     * pending, and is held in flight. Then a read is started so {@code PENDING_READ_OPS > 0}, and then an
     * individual ACK is submitted: because a read is pending it queues in {@code pendingMarkDeleteOps}
     * instead of persisting immediately. When the reset write completes it settles the queue. Before the
     * fix that path called {@code pendingMarkDeleteOps.clear()} and dropped the queued ACK callback,
     * which then never fired.
     */
    @Test
    public void testIndividualAckQueuedWhileResetInFlightAndReadPendingStillCompletesCallback() throws Exception {
        checkPendingReadDuringReset(false);
    }

    @Test
    public void testReadCompletesBeforeResetPersistence() throws Exception {
        checkPendingReadDuringReset(true);
    }

    private void checkPendingReadDuringReset(boolean readFirst) throws Exception {
        CountDownLatch resetMarkDeleteStarted = new CountDownLatch(1);
        CompletableFuture<Void> releaseResetMarkDelete = new CompletableFuture<>();
        AtomicBoolean pauseResetMarkDelete = new AtomicBoolean(false);

        CountDownLatch dataLedgerReadStarted = new CountDownLatch(1);
        CompletableFuture<LedgerEntries> releaseDataLedgerRead = new CompletableFuture<>();

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl pausingFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name, ownershipChecker) {
                    @Override
                    protected ManagedCursorImpl createCursor(BookKeeper bookKeeper, String cursorName) {
                        return new ManagedCursorImpl(bookKeeper, this, cursorName) {
                            @Override
                            void internalMarkDelete(MarkDeleteEntry mdEntry) {
                                if (mdEntry.resetsCursor
                                        && pauseResetMarkDelete.compareAndSet(false, true)) {
                                    resetMarkDeleteStarted.countDown();
                                    releaseResetMarkDelete.whenComplete((ignored, error) ->
                                            super.internalMarkDelete(mdEntry));
                                    return;
                                }
                                super.internalMarkDelete(mdEntry);
                            }
                        };
                    }
                };
            }
        };

        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) pausingFactory.open("ack-queued-reset-in-flight-read-pending", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");

        // The cursor is not caching entries, so the read below reaches the mocked bookie and can be paused.
        cursor.setInactive();
        List<Position> positions = addEntries(ledger, 10);

        // Pause the data-ledger read so PENDING_READ_OPS stays above zero.
        long dataLedgerId = positions.get(0).getLedgerId();
        AtomicReference<LedgerEntries> capturedEntries = new AtomicReference<>();
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            if (ledgerId == dataLedgerId) {
                dataLedgerReadStarted.countDown();
                capturedEntries.set(entries);
                return releaseDataLedgerRead.thenApply(ignored -> capturedEntries.get());
            }
            return CompletableFuture.completedFuture(entries);
        });

        // Submit the reset first. No read is pending yet, so its mark-delete goes straight to
        // internalMarkDelete and the gate below holds that call, keeping the reset write in flight.
        Position resetPosition = positions.get(5);
        CompletableFuture<Void> resetFuture = new CompletableFuture<>();
        pauseResetMarkDelete.set(false);
        cursor.asyncResetCursor(resetPosition, false, new ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                resetFuture.complete(null);
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                resetFuture.completeExceptionally(exception);
            }
        });
        assertThat(resetMarkDeleteStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // Now start a read: readPosition is still 0 and there are entries, so PENDING_READ_OPS becomes 1 and
        // the read is held by the interceptor above.
        CompletableFuture<Void> readFuture = new CompletableFuture<>();
        cursor.asyncReadEntriesOrWait(1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                readFuture.complete(null);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                readFuture.completeExceptionally(exception);
            }
        }, null, positions.get(positions.size() - 1));
        assertThat(dataLedgerReadStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // Issue an individual ACK beyond the reset mark-delete: with PENDING_READ_OPS > 0 it queues in
        // pendingMarkDeleteOps while the reset write is already in flight.
        Position ackPosition = positions.get(7);
        CompletableFuture<Void> ackFuture = new CompletableFuture<>();
        cursor.asyncDelete(ackPosition, new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                ackFuture.complete(null);
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                ackFuture.completeExceptionally(exception);
            }
        }, ackPosition);

        try {
            if (readFirst) {
                // Wait for the flush callback before permitting the reset write.
                releaseDataLedgerRead.complete(null);
                assertThat(readFuture).succeedsWithin(10, TimeUnit.SECONDS);
                assertThat(ackFuture).failsWithin(10, TimeUnit.SECONDS)
                        .withThrowableThat().withCauseInstanceOf(MarkDeleteInvalidatedException.class);
            }
            releaseResetMarkDelete.complete(null);
            assertThat(resetFuture).succeedsWithin(10, TimeUnit.SECONDS);
            if (!readFirst) {
                releaseDataLedgerRead.complete(null);
                assertThat(readFuture).succeedsWithin(10, TimeUnit.SECONDS);
                assertThat(ackFuture).failsWithin(10, TimeUnit.SECONDS)
                        .withThrowableThat().withCauseInstanceOf(MarkDeleteInvalidatedException.class);
            }
            assertThat(cursor.getCursorLedgerLastEntry()).isEqualTo(1);
        } finally {
            bkc.setReadHandleInterceptor(null);
            releaseDataLedgerRead.complete(null);
            releaseResetMarkDelete.complete(null);
        }

        assertThat(resetFuture).isCompleted();
        assertThat(cursor.getReadPosition()).isEqualTo(resetPosition);
    }

    private static List<Position> addEntries(ManagedLedgerImpl ledger, int count) throws Exception {
        List<Position> positions = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            positions.add(ledger.addEntry(new byte[] {(byte) i}));
        }
        return positions;
    }

    /**
     * Verifies no individual ACK callback is lost when several are issued while the reset write is in
     * flight and a read stays pending: every callback must fire exactly once, with success or
     * failure, and never hang or fire twice.
     */
    @Test
    public void testEveryConcurrentAckCallbackSettlesExactlyOnce() throws Exception {
        CountDownLatch resetMarkDeleteStarted = new CountDownLatch(1);
        CompletableFuture<Void> releaseResetMarkDelete = new CompletableFuture<>();
        AtomicBoolean pauseResetMarkDelete = new AtomicBoolean(false);

        CountDownLatch dataLedgerReadStarted = new CountDownLatch(1);
        CompletableFuture<LedgerEntries> releaseDataLedgerRead = new CompletableFuture<>();

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl pausingFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name, ownershipChecker) {
                    @Override
                    protected ManagedCursorImpl createCursor(BookKeeper bookKeeper, String cursorName) {
                        return new ManagedCursorImpl(bookKeeper, this, cursorName) {
                            @Override
                            void internalMarkDelete(MarkDeleteEntry mdEntry) {
                                if (mdEntry.resetsCursor
                                        && pauseResetMarkDelete.compareAndSet(false, true)) {
                                    resetMarkDeleteStarted.countDown();
                                    releaseResetMarkDelete.whenComplete((ignored, error) ->
                                            super.internalMarkDelete(mdEntry));
                                    return;
                                }
                                super.internalMarkDelete(mdEntry);
                            }
                        };
                    }
                };
            }
        };

        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) pausingFactory.open("concurrent-acks-settle-exactly-once", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");

        cursor.setInactive();
        List<Position> positions = addEntries(ledger, 20);

        long dataLedgerId = positions.get(0).getLedgerId();
        AtomicReference<LedgerEntries> capturedEntries = new AtomicReference<>();
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            if (ledgerId == dataLedgerId) {
                dataLedgerReadStarted.countDown();
                capturedEntries.set(entries);
                return releaseDataLedgerRead.thenApply(ignored -> capturedEntries.get());
            }
            return CompletableFuture.completedFuture(entries);
        });

        // Hold the reset's mark-delete write in flight first.
        Position resetPosition = positions.get(5);
        CompletableFuture<Void> resetFuture = new CompletableFuture<>();
        pauseResetMarkDelete.set(false);
        cursor.asyncResetCursor(resetPosition, false, new ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                resetFuture.complete(null);
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                resetFuture.completeExceptionally(exception);
            }
        });
        assertThat(resetMarkDeleteStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // Make a read pending.
        CompletableFuture<Void> readFuture = new CompletableFuture<>();
        cursor.asyncReadEntriesOrWait(1, new ReadEntriesCallback() {
            @Override
            public void readEntriesComplete(List<Entry> entries, Object ctx) {
                readFuture.complete(null);
            }

            @Override
            public void readEntriesFailed(ManagedLedgerException exception, Object ctx) {
                readFuture.completeExceptionally(exception);
            }
        }, null, positions.get(positions.size() - 1));
        assertThat(dataLedgerReadStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // Fire several individual ACKs while the read stays pending: each queues its mark-delete.
        final int ackCount = 8;
        List<CompletableFuture<Void>> ackFutures = new ArrayList<>(ackCount);
        List<AtomicInteger> invocationCounts = new ArrayList<>(ackCount);
        for (int i = 0; i < ackCount; i++) {
            Position ackPosition = positions.get(7 + i);
            AtomicInteger invocationCount = new AtomicInteger();
            invocationCounts.add(invocationCount);
            CompletableFuture<Void> ackFuture = new CompletableFuture<>();
            ackFutures.add(ackFuture);
            cursor.asyncDelete(ackPosition, new DeleteCallback() {
                @Override
                public void deleteComplete(Object ctx) {
                    invocationCount.incrementAndGet();
                    ackFuture.complete(null);
                }

                @Override
                public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                    invocationCount.incrementAndGet();
                    ackFuture.completeExceptionally(exception);
                }
            }, ackPosition);
        }

        try {
            releaseResetMarkDelete.complete(null);
            assertThat(resetFuture).succeedsWithin(10, TimeUnit.SECONDS);

            releaseDataLedgerRead.complete(null);
            assertThat(readFuture).succeedsWithin(10, TimeUnit.SECONDS);

            for (int i = 0; i < ackCount; i++) {
                try {
                    ackFutures.get(i).get(10, TimeUnit.SECONDS);
                } catch (java.util.concurrent.ExecutionException executionException) {
                    assertThat(executionException.getCause()).isInstanceOf(
                            MarkDeleteInvalidatedException.class);
                } catch (java.util.concurrent.TimeoutException timeoutException) {
                    fail("individual ACK callback " + i + " was never invoked", timeoutException);
                }
                // Each callback must fire exactly once, never twice.
                assertThat(invocationCounts.get(i).get()).isEqualTo(1);
            }
        } finally {
            bkc.setReadHandleInterceptor(null);
            releaseDataLedgerRead.complete(null);
            releaseResetMarkDelete.complete(null);
        }

        assertThat(cursor.getReadPosition()).isEqualTo(resetPosition);
    }

    /**
     * Reproduces the issue's first interleaving: an individual ACK submitted while the reset's
     * mark-delete write is in flight must not append its own cursor record after the reset record,
     * because recovery loads the last record and would apply that stale pre-reset position on top of
     * the reset, undoing it.
     */
    @Test
    public void testIndividualAckSubmittedWhileResetInFlightDoesNotAppendRecord() throws Exception {
        CountDownLatch resetMarkDeleteStarted = new CountDownLatch(1);
        CompletableFuture<Void> releaseResetMarkDelete = new CompletableFuture<>();
        AtomicBoolean pauseResetMarkDelete = new AtomicBoolean(false);

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl pausingFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name, ownershipChecker) {
                    @Override
                    protected ManagedCursorImpl createCursor(BookKeeper bookKeeper, String cursorName) {
                        return new ManagedCursorImpl(bookKeeper, this, cursorName) {
                            @Override
                            void internalMarkDelete(MarkDeleteEntry mdEntry) {
                                if (mdEntry.resetsCursor
                                        && pauseResetMarkDelete.compareAndSet(false, true)) {
                                    resetMarkDeleteStarted.countDown();
                                    releaseResetMarkDelete.whenComplete((ignored, error) ->
                                            super.internalMarkDelete(mdEntry));
                                    return;
                                }
                                super.internalMarkDelete(mdEntry);
                            }
                        };
                    }
                };
            }
        };

        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) pausingFactory.open("ack-after-reset-record", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");

        List<Position> positions = addEntries(ledger, 10);

        // Hold the reset's mark-delete write in flight.
        Position resetPosition = positions.get(5);
        CompletableFuture<Void> resetFuture = new CompletableFuture<>();
        pauseResetMarkDelete.set(false);
        cursor.asyncResetCursor(resetPosition, false, new ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                resetFuture.complete(null);
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                resetFuture.completeExceptionally(exception);
            }
        });
        assertThat(resetMarkDeleteStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // Individual ACK beyond the reset mark-delete, submitted while the reset write is in flight.
        Position ackPosition = positions.get(7);
        CompletableFuture<Void> ackFuture = new CompletableFuture<>();
        cursor.asyncDelete(ackPosition, new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                ackFuture.complete(null);
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                ackFuture.completeExceptionally(exception);
            }
        }, ackPosition);

        releaseResetMarkDelete.complete(null);
        resetFuture.join();
        // The ACK callback must settle even though its record is never written.
        try {
            ackFuture.join();
        } catch (java.util.concurrent.CompletionException completionException) {
            assertThat(completionException.getCause()).isInstanceOf(MarkDeleteInvalidatedException.class);
        }

        // The cursor ledger holds the seed at entry 0 and the reset record at entry 1. A third record
        // would be the stale pre-reset position, which recovery would apply on top of the reset.
        assertThat(cursor.getCursorLedgerLastEntry()).isEqualTo(1);
        assertThat(cursor.getReadPosition()).isEqualTo(resetPosition);
    }

    /**
     * A reset that fails must still settle the mark-deletes queued while it was in flight. Without that
     * the callbacks strand: the reset no longer holds them, and nothing reflushes a queue whose entries
     * were admitted only because of the reset.
     */
    @Test
    public void testQueuedAckSettlesWhenResetFails() throws Exception {
        checkQueuedAckAfterResetFailure(false);
    }

    @Test
    public void testQueuedAckStartsNewLedgerAfterResetFailure() throws Exception {
        checkQueuedAckAfterResetFailure(true);
    }

    private void checkQueuedAckAfterResetFailure(boolean failBothStores) throws Exception {
        CountDownLatch resetMarkDeleteStarted = new CountDownLatch(1);
        CompletableFuture<Void> releaseResetMarkDelete = new CompletableFuture<>();
        AtomicBoolean pauseResetMarkDelete = new AtomicBoolean(false);
        AtomicBoolean failResetMarkDelete = new AtomicBoolean(false);

        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl pausingFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name, ownershipChecker) {
                    @Override
                    protected ManagedCursorImpl createCursor(BookKeeper bookKeeper, String cursorName) {
                        return new ManagedCursorImpl(bookKeeper, this, cursorName) {
                            @Override
                            void internalMarkDelete(MarkDeleteEntry mdEntry) {
                                if (mdEntry.resetsCursor
                                        && pauseResetMarkDelete.compareAndSet(false, true)) {
                                    resetMarkDeleteStarted.countDown();
                                    releaseResetMarkDelete.whenComplete((ignored, error) -> {
                                        if (failResetMarkDelete.get()) {
                                            mdEntry.callback.markDeleteFailed(
                                                    new ManagedLedgerException.MetaStoreException(
                                                            "injected reset failure"), mdEntry.ctx);
                                        } else {
                                            super.internalMarkDelete(mdEntry);
                                        }
                                    });
                                    return;
                                }
                                super.internalMarkDelete(mdEntry);
                            }
                        };
                    }
                };
            }
        };

        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) pausingFactory.open("ack-settles-when-reset-fails", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");

        List<Position> positions = addEntries(ledger, 10);

        // Hold the reset's mark-delete in flight.
        Position resetPosition = positions.get(5);
        CompletableFuture<Void> resetFuture = new CompletableFuture<>();
        pauseResetMarkDelete.set(false);
        cursor.asyncResetCursor(resetPosition, false, new ResetCursorCallback() {
            @Override
            public void resetComplete(Object ctx) {
                resetFuture.complete(null);
            }

            @Override
            public void resetFailed(ManagedLedgerException exception, Object ctx) {
                resetFuture.completeExceptionally(exception);
            }
        });
        assertThat(resetMarkDeleteStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // Individual ACK queued while the reset is in flight.
        Position ackPosition = positions.get(7);
        CompletableFuture<Void> ackFuture = new CompletableFuture<>();
        cursor.asyncDelete(ackPosition, new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                ackFuture.complete(null);
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                ackFuture.completeExceptionally(exception);
            }
        }, ackPosition);

        if (failBothStores) {
            bkc.addEntryFailAfter(0, BKException.Code.NoBookieAvailableException);
            metadataStore.failConditional(new MetadataStoreException("reset metadata-store write failed"),
                    (operation, path) -> operation == OperationType.PUT
                            && path.equals("/managed-ledgers/" + ledger.getName() + "/sub"));
        } else {
            failResetMarkDelete.set(true);
        }
        releaseResetMarkDelete.complete(null);

        // The reset must fail.
        assertThat(resetFuture).failsWithin(10, TimeUnit.SECONDS)
                .withThrowableThat().withCauseInstanceOf(ManagedLedgerException.InvalidCursorPositionException.class);
        // The original acknowledgment state is still valid, so the ACK should persist normally.
        ackFuture.get(10, TimeUnit.SECONDS);

        // The reset did not take effect, so the read position was not moved.
        assertThat(cursor.getReadPosition()).isNotEqualTo(resetPosition);
    }

    @Test
    public void testAckComputedBeforeResetAndAdmittedAfterCompletion() throws Exception {
        AtomicReference<Runnable> admitAck = new AtomicReference<>();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl pausingFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name, ownershipChecker) {
                    @Override
                    protected ManagedCursorImpl createCursor(BookKeeper bookKeeper, String cursorName) {
                        return new ManagedCursorImpl(bookKeeper, this, cursorName) {
                            @Override
                            protected void internalAsyncMarkDelete(Position position, Map<String, Long> properties,
                                    MarkDeleteCallback callback, Object ctx, Runnable align) {
                                if (align == null) {
                                    admitAck.set(() -> super.internalAsyncMarkDelete(
                                            position, properties, callback, ctx, null));
                                } else {
                                    super.internalAsyncMarkDelete(position, properties, callback, ctx, align);
                                }
                            }
                        };
                    }
                };
            }
        };

        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0);
        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) pausingFactory.open("delayed-ack-after-reset", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");

        List<Position> positions = addEntries(ledger, 10);

        Position ackPosition = positions.get(7);
        CompletableFuture<Void> ackFuture = new CompletableFuture<>();
        cursor.asyncDelete(positions.subList(0, 8), new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                ackFuture.complete(null);
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                ackFuture.completeExceptionally(exception);
            }
        }, ackPosition);

        assertThat(admitAck.get()).isNotNull();
        cursor.resetCursor(positions.get(5));
        long resetEntry = cursor.getCursorLedgerLastEntry();
        admitAck.get().run();

        assertThat(ackFuture).failsWithin(10, TimeUnit.SECONDS)
                .withThrowableThat().withCauseInstanceOf(MarkDeleteInvalidatedException.class);
        assertThat(cursor.getCursorLedgerLastEntry()).isEqualTo(resetEntry);
        assertThat(cursor.getReadPosition()).isEqualTo(positions.get(5));
    }

    @Test
    public void testAckAfterResetAlignmentIsPersisted() throws Exception {
        AtomicReference<Runnable> onAlignment = new AtomicReference<>();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl pausingFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> ownershipChecker) {
                return new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name, ownershipChecker) {
                    @Override
                    public void onCursorReadPositionUpdated(ManagedCursorImpl cursor, Position position) {
                        super.onCursorReadPositionUpdated(cursor, position);
                        Runnable ack = onAlignment.getAndSet(null);
                        if (ack != null) {
                            ack.run();
                            // A read completion can request a flush before the reset callback runs.
                            synchronized (cursor.pendingMarkDeleteOps) {
                                cursor.internalFlushPendingMarkDeletes();
                            }
                        }
                    }
                };
            }
        };
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) pausingFactory.open("ack-after-alignment",
                defaultConfig().setThrottleMarkDelete(0));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        List<Position> positions = addEntries(ledger, 10);
        Position ackPosition = positions.get(8);
        CompletableFuture<Void> ackFuture = new CompletableFuture<>();
        onAlignment.set(() -> cursor.asyncDelete(ackPosition, new DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                ackFuture.complete(null);
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                ackFuture.completeExceptionally(exception);
            }
        }, ackPosition));

        cursor.resetCursor(positions.get(5));
        assertThat(ackFuture).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(cursor.getCursorLedgerLastEntry()).isEqualTo(2);
        assertThat(cursor.isMessageDeleted(ackPosition)).isTrue();
    }
}
