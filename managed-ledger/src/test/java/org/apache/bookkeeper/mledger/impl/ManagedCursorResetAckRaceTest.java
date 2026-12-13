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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ResetCursorCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.Test;

/**
 * Regression tests for Issue #27668: Individual ACKs racing with a durable cursor reset can overwrite
 * its checkpoint or lose their callback. Case 2 covers an ACK that queues while a read stays pending
 * and a reset write is in flight.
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
            // Let the reset write run to completion. Before the fix its completion cleared
            // pendingMarkDeleteOps and dropped the queued ACK callback, which never fired.
            releaseResetMarkDelete.complete(null);
            assertThat(resetFuture).succeedsWithin(10, TimeUnit.SECONDS);

            // Release the read so the cursor can settle the queue.
            releaseDataLedgerRead.complete(null);
            assertThat(readFuture).succeedsWithin(10, TimeUnit.SECONDS);

            // The ACK callback must complete exactly once.
            try {
                ackFuture.get(10, TimeUnit.SECONDS);
            } catch (java.util.concurrent.ExecutionException executionException) {
                // A failed callback is acceptable: it must be invoked at all, not silently dropped.
                assertThat(executionException.getCause()).isInstanceOf(ManagedLedgerException.class);
            } catch (java.util.concurrent.TimeoutException timeoutException) {
                fail("individual ACK callback was never invoked after the concurrent reset completed",
                        timeoutException);
            }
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
}