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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

public class ManagedCursorDeleteWhileReadsInFlightTest extends MockedBookKeeperTestCase {

    @AfterMethod(alwaysRun = true)
    public void afterMethod() {
        if (bkc != null) {
            bkc.setReadHandleInterceptor(null);
        }
    }

    @Test(timeOut = 60000)
    public void testDeleteCursorCompletesClearBacklogQueuedBehindInFlightRead() throws Exception {
        CompletableFuture<Void> releaseReads = new CompletableFuture<>();
        AtomicBoolean holdReads = new AtomicBoolean(false);
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) ->
                holdReads.get() ? releaseReads.thenApply(__ -> entries) : CompletableFuture.completedFuture(entries));

        String ledgerName = "delete-cursor-with-queued-clear-backlog";
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        cursor.setInactive(); // disable caching when adding entries, so reads go to the bookie
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes()));
        }
        // Move the mark-delete position behind the last entry, so the clear-backlog is a real advance
        cursor.markDelete(positions.get(0));

        // Keep a read in flight, so the clear-backlog mark-delete is queued behind it
        holdReads.set(true);
        CompletableFuture<List<Entry>> readFuture = new CompletableFuture<>();
        cursor.asyncReadEntries(1, new AsyncCallbacks.ReadEntriesCallback() {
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

        // Queue a clear-backlog behind the in-flight read
        CountDownLatch clearBacklogFired = new CountDownLatch(1);
        AtomicReference<Throwable> clearBacklogFailure = new AtomicReference<>();
        cursor.asyncClearBacklog(new AsyncCallbacks.ClearBacklogCallback() {
            @Override
            public void clearBacklogComplete(Object ctx) {
                clearBacklogFired.countDown();
            }

            @Override
            public void clearBacklogFailed(ManagedLedgerException exception, Object ctx) {
                clearBacklogFailure.set(exception);
                clearBacklogFired.countDown();
            }
        }, null);
        Awaitility.await().until(() -> cursor.pendingMarkDeleteOps.size() == 1);

        // Delete the cursor while the read is still in flight
        CountDownLatch deleteCursorFired = new CountDownLatch(1);
        ledger.asyncDeleteCursor(cursor.getName(), new AsyncCallbacks.DeleteCursorCallback() {
            @Override
            public void deleteCursorComplete(Object ctx) {
                deleteCursorFired.countDown();
            }

            @Override
            public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                deleteCursorFired.countDown();
            }
        }, null);
        assertThat(deleteCursorFired.await(10, TimeUnit.SECONDS))
                .as("the cursor deletion should complete")
                .isTrue();

        // Release the in-flight read; the queued clear-backlog must be completed by the deletion
        releaseReads.complete(null);
        readFuture.get(10, TimeUnit.SECONDS).forEach(Entry::release);

        assertThat(clearBacklogFired.await(10, TimeUnit.SECONDS))
                .as("the clear-backlog callback must be completed after the cursor is deleted, but it never fires:"
                        + " pendingMarkDeleteOps=%d, cursorState=%s",
                        cursor.pendingMarkDeleteOps.size(), cursor.getState())
                .isTrue();
        assertThat(clearBacklogFailure.get())
                .as("the clear-backlog callback must fail because the cursor was deleted")
                .isNotNull();

        ledger.close();
    }
}