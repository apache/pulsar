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

import static org.assertj.core.api.Assertions.assertThat;
import io.netty.buffer.ByteBuf;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.LongStream;
import org.apache.bookkeeper.client.BookKeeper.DigestType;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * A topic unload or a broker shutdown closes the managed ledger from another thread than the one that completes its
 * adds, while adds are pending.
 */
public class ManagedLedgerCloseWithPendingAddsTest extends MockedBookKeeperTestCase {

    private static final int ADDS = 10;

    private final List<Position> completed = new CopyOnWriteArrayList<>();
    private final List<String> failed = new CopyOnWriteArrayList<>();
    private Thread bookKeeperThread;

    @Override
    protected void setUpTestCase() throws Exception {
        completed.clear();
        failed.clear();
        CompletableFuture<Thread> callbackThread = new CompletableFuture<>();
        bkc.asyncCreateLedger(1, 1, 1, DigestType.CRC32C, new byte[0],
                (rc, lh, ctx) -> callbackThread.complete(Thread.currentThread()), null, Collections.emptyMap());
        bookKeeperThread = callbackThread.get(10, TimeUnit.SECONDS);
    }

    @Test(timeOut = 30000)
    public void closeCompletesTheAddsWhoseCompletionWaitsOnTheExecutor() throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread();
        CountDownLatch releaseExecutor = new CountDownLatch(1);
        AtomicBoolean firstFailure = new AtomicBoolean(true);
        addEntries(ledger, () -> {
            if (firstFailure.compareAndSet(true, false)) {
                // A thread that fails the pending adds itself is still doing so here: let the managed ledger
                // executor complete the acknowledged adds meanwhile, as it does in a broker under load
                releaseExecutor.countDown();
                Awaitility.await().until(() -> completed.size() + failed.size() == ADDS);
            }
        });
        // Runs after the adds were handed over to BookKeeper, and holds their completions back
        CountDownLatch executorBlocked = new CountDownLatch(1);
        ledger.getExecutor().execute(() -> blockUntil(executorBlocked, releaseExecutor));
        assertThat(executorBlocked.await(10, TimeUnit.SECONDS)).as("managed ledger executor is blocked").isTrue();
        Awaitility.await().untilAsserted(() -> assertThat(ledger.currentLedger.getLastAddConfirmed())
                .as("last entry that BookKeeper acknowledged").isEqualTo(ADDS - 1));
        assertThat(ledger.getPendingAddEntriesCount()).as("adds whose completion waits").isEqualTo(ADDS);

        CompletableFuture<Void> closed = closeAsync(ledger);
        releaseExecutor.countDown();
        closed.get(10, TimeUnit.SECONDS);

        assertAllAddsCompleted(ledger);
    }

    @Test(timeOut = 30000)
    public void closeCompletesTheAddsThatBookKeeperAcknowledgesBeforeItClosesTheLedger() throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread();
        // The adds stay in flight, and BookKeeper acknowledges them ahead of the close of the ledger
        CountDownLatch bookKeeperBlocked = new CountDownLatch(1);
        CountDownLatch releaseBookKeeper = new CountDownLatch(1);
        bkc.asyncCreateLedger(1, 1, 1, DigestType.CRC32C, new byte[0],
                (rc, lh, ctx) -> blockUntil(bookKeeperBlocked, releaseBookKeeper), null, Collections.emptyMap());
        assertThat(bookKeeperBlocked.await(10, TimeUnit.SECONDS)).as("BookKeeper thread is blocked").isTrue();
        addEntries(ledger, () -> { });
        Awaitility.await().untilAsserted(() -> assertThat(ledger.getPendingAddEntriesCount())
                .as("adds in flight").isEqualTo(ADDS));

        CompletableFuture<Void> closed = closeAsync(ledger);
        releaseBookKeeper.countDown();
        closed.get(10, TimeUnit.SECONDS);

        assertAllAddsCompleted(ledger);
    }

    /**
     * Opens a managed ledger whose executor is not the thread that the mock BookKeeper runs on, so that blocking one
     * of the two leaves the other running.
     */
    private ManagedLedgerImpl openLedgerOffTheBookKeeperThread() throws Exception {
        for (int i = 0;; i++) {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("close-with-pending-adds-" + i);
            Thread ledgerThread = CompletableFuture.supplyAsync(Thread::currentThread, ledger.getExecutor())
                    .get(10, TimeUnit.SECONDS);
            if (ledgerThread != bookKeeperThread) {
                return ledger;
            }
        }
    }

    private void addEntries(ManagedLedgerImpl ledger, Runnable onFailure) {
        AddEntryCallback callback = new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                completed.add(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                failed.add(Thread.currentThread().getName() + ": " + exception.getMessage());
                onFailure.run();
            }
        };
        for (int i = 0; i < ADDS; i++) {
            ledger.asyncAddEntry(("entry-" + i).getBytes(), callback, null);
        }
    }

    private static void blockUntil(CountDownLatch blocked, CountDownLatch release) {
        blocked.countDown();
        try {
            release.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static CompletableFuture<Void> closeAsync(ManagedLedgerImpl ledger) {
        CompletableFuture<Void> closed = new CompletableFuture<>();
        ledger.asyncClose(new CloseCallback() {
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

    private void assertAllAddsCompleted(ManagedLedgerImpl ledger) {
        assertThat(failed).as("adds that failed although BookKeeper acknowledged them").isEmpty();
        long ledgerId = ledger.currentLedger.getId();
        assertThat(completed).as("positions of the completed adds").containsExactlyElementsOf(
                LongStream.range(0, ADDS).mapToObj(entryId -> PositionFactory.create(ledgerId, entryId)).toList());
    }
}
