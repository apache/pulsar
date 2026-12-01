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

public class ManagedLedgerCloseWithPendingAddsTest extends MockedBookKeeperTestCase {

    private static final int ADDS = 10;

    /**
     * A topic unload or a broker shutdown closes the managed ledger from another thread while the completions of the
     * adds that BookKeeper acknowledged wait on the managed ledger executor.
     */
    @Test(timeOut = 30000)
    public void closeCompletesTheAddsThatBookKeeperAcknowledged() throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread();
        List<Position> completed = new CopyOnWriteArrayList<>();
        List<String> failed = new CopyOnWriteArrayList<>();
        CountDownLatch executorBlocked = new CountDownLatch(1);
        CountDownLatch releaseExecutor = new CountDownLatch(1);
        AtomicBoolean firstFailure = new AtomicBoolean(true);
        AddEntryCallback callback = new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                completed.add(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                failed.add(Thread.currentThread().getName() + ": " + exception.getMessage());
                if (firstFailure.compareAndSet(true, false)) {
                    // A thread that fails the pending adds itself is still doing so here: let the managed ledger
                    // executor complete the acknowledged adds meanwhile, as it does in a broker under load
                    releaseExecutor.countDown();
                    Awaitility.await().until(() -> completed.size() + failed.size() == ADDS);
                }
            }
        };

        for (int i = 0; i < ADDS; i++) {
            ledger.asyncAddEntry(("entry-" + i).getBytes(), callback, null);
        }
        // Runs after the adds were handed over to BookKeeper, and holds their completions back
        ledger.getExecutor().execute(() -> {
            executorBlocked.countDown();
            try {
                releaseExecutor.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(executorBlocked.await(10, TimeUnit.SECONDS)).as("managed ledger executor is blocked").isTrue();
        Awaitility.await().untilAsserted(() -> assertThat(ledger.currentLedger.getLastAddConfirmed())
                .as("last entry that BookKeeper acknowledged").isEqualTo(ADDS - 1));
        assertThat(ledger.getPendingAddEntriesCount()).as("adds waiting for their completion").isEqualTo(ADDS);
        long ledgerId = ledger.currentLedger.getId();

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
        releaseExecutor.countDown();
        closed.get(10, TimeUnit.SECONDS);

        assertThat(failed).as("adds that failed although BookKeeper acknowledged them").isEmpty();
        assertThat(completed).as("positions of the completed adds")
                .containsExactlyElementsOf(LongStream.range(0, ADDS)
                        .mapToObj(entryId -> PositionFactory.create(ledgerId, entryId)).toList());
    }

    /**
     * Opens a managed ledger whose executor is not the thread that the mock BookKeeper completes its operations on,
     * so that blocking the executor does not block BookKeeper.
     */
    private ManagedLedgerImpl openLedgerOffTheBookKeeperThread() throws Exception {
        CompletableFuture<Thread> bookKeeperThread = new CompletableFuture<>();
        bkc.asyncCreateLedger(1, 1, 1, DigestType.CRC32C, new byte[0],
                (rc, lh, ctx) -> bookKeeperThread.complete(Thread.currentThread()), null, Collections.emptyMap());
        for (int i = 0;; i++) {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("close-with-pending-adds-" + i);
            Thread ledgerThread = CompletableFuture.supplyAsync(Thread::currentThread, ledger.getExecutor()).get();
            if (ledgerThread != bookKeeperThread.get()) {
                return ledger;
            }
        }
    }
}
