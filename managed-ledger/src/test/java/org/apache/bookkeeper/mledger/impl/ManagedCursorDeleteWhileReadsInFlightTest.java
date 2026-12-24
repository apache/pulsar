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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

public class ManagedCursorDeleteWhileReadsInFlightTest extends MockedBookKeeperTestCase {

    private static class ClearBacklogResult implements AsyncCallbacks.ClearBacklogCallback {
        final CountDownLatch fired = new CountDownLatch(1);
        final AtomicReference<Throwable> failure = new AtomicReference<>();

        @Override
        public void clearBacklogComplete(Object ctx) {
            fired.countDown();
        }

        @Override
        public void clearBacklogFailed(ManagedLedgerException exception, Object ctx) {
            failure.set(exception);
            fired.countDown();
        }
    }

    private CompletableFuture<Void> releaseReads;
    private ManagedLedgerImpl ledger;
    private ManagedCursorImpl cursor;
    private CompletableFuture<List<Entry>> readFuture;

    @AfterMethod(alwaysRun = true)
    public void afterMethod() {
        if (bkc != null) {
            bkc.setReadHandleInterceptor(null);
        }
    }

    /**
     * Opens a cursor, keeps a read in flight and queues the given clear-backlog callbacks behind it.
     */
    private void queueClearBacklogsBehindInFlightRead(String ledgerName,
                                                      AsyncCallbacks.ClearBacklogCallback... callbacks)
            throws Exception {
        // The test instance is shared by all test methods, so the state of the held reads is created per test
        CompletableFuture<Void> releaseReads = new CompletableFuture<>();
        this.releaseReads = releaseReads;
        AtomicBoolean holdReads = new AtomicBoolean(false);
        bkc.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) ->
                holdReads.get() ? releaseReads.thenApply(__ -> entries) : CompletableFuture.completedFuture(entries));

        ledger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
        cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        cursor.setInactive(); // disable caching when adding entries, so reads go to the bookie
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            positions.add(ledger.addEntry(("entry-" + i).getBytes()));
        }
        // Move the mark-delete position behind the last entry, so the clear-backlog is a real advance
        cursor.markDelete(positions.get(0));

        // Keep a read in flight, so the clear-backlog mark-deletes are queued behind it
        holdReads.set(true);
        readFuture = new CompletableFuture<>();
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

        for (int i = 0; i < callbacks.length; i++) {
            cursor.asyncClearBacklog(callbacks[i], null);
            int expectedQueued = i + 1;
            Awaitility.await().until(() -> cursor.pendingMarkDeleteOps.size() == expectedQueued);
        }
    }

    private void releaseInFlightRead() throws Exception {
        releaseReads.complete(null);
        readFuture.get(10, TimeUnit.SECONDS).forEach(Entry::release);
    }

    private void assertFailedBecauseCursorWasDeleted(ClearBacklogResult result) throws Exception {
        assertThat(result.fired.await(10, TimeUnit.SECONDS))
                .as("the clear-backlog callback must be completed after the cursor is deleted, but it never fires:"
                        + " pendingMarkDeleteOps=%d, cursorState=%s",
                        cursor.pendingMarkDeleteOps.size(), cursor.getState())
                .isTrue();
        assertThat(result.failure.get())
                .as("the clear-backlog callback must fail because the cursor was deleted")
                .isInstanceOf(ManagedLedgerException.CursorAlreadyClosedException.class);
    }

    @Test(timeOut = 60000)
    public void testDeleteCursorCompletesClearBacklogQueuedBehindInFlightRead() throws Exception {
        ClearBacklogResult clearBacklog = new ClearBacklogResult();
        queueClearBacklogsBehindInFlightRead("delete-cursor-with-queued-clear-backlog", clearBacklog);

        // Delete the cursor while the read is still in flight; the deletion itself must succeed
        ledger.deleteCursor(cursor.getName());

        // Release the in-flight read; the queued clear-backlog must be completed by the deletion
        releaseInFlightRead();

        assertFailedBecauseCursorWasDeleted(clearBacklog);
        assertThat(cursor.pendingMarkDeleteOps).isEmpty();

        ledger.close();
    }

    @Test(timeOut = 60000)
    public void testFailedCursorDeletionCompletesClearBacklogQueuedBehindInFlightRead() throws Exception {
        ClearBacklogResult clearBacklog = new ClearBacklogResult();
        queueClearBacklogsBehindInFlightRead("failed-delete-cursor-with-queued-clear-backlog", clearBacklog);

        // Fail the removal of the cursor metadata, which leaves the cursor in DeletingFailed
        metadataStore.failConditional(new MetadataStoreException("injected cursor removal failure"),
                (operation, path) -> operation == FaultInjectionMetadataStore.OperationType.DELETE
                        && path.endsWith("/c1"));
        assertThatThrownBy(() -> ledger.deleteCursor(cursor.getName()))
                .isInstanceOf(ManagedLedgerException.MetaStoreException.class);
        assertThat(cursor.getState()).isEqualTo("DeletingFailed");

        releaseInFlightRead();

        assertFailedBecauseCursorWasDeleted(clearBacklog);
        assertThat(cursor.pendingMarkDeleteOps).isEmpty();

        ledger.close();
    }

    @Test(timeOut = 60000)
    public void testThrowingCallbackDoesNotSkipOtherQueuedMarkDeletesOnCursorDeletion() throws Exception {
        CountDownLatch throwingCallbackFired = new CountDownLatch(1);
        AsyncCallbacks.ClearBacklogCallback throwingCallback = new AsyncCallbacks.ClearBacklogCallback() {
            @Override
            public void clearBacklogComplete(Object ctx) {
                throwingCallbackFired.countDown();
            }

            @Override
            public void clearBacklogFailed(ManagedLedgerException exception, Object ctx) {
                throwingCallbackFired.countDown();
                throw new IllegalStateException("injected callback failure");
            }
        };
        ClearBacklogResult clearBacklog = new ClearBacklogResult();
        queueClearBacklogsBehindInFlightRead("delete-cursor-with-throwing-callback", throwingCallback, clearBacklog);

        // The failing callback must not interrupt the deletion nor skip the callback queued behind it
        ledger.deleteCursor(cursor.getName());
        releaseInFlightRead();

        assertThat(throwingCallbackFired.await(10, TimeUnit.SECONDS)).isTrue();
        assertFailedBecauseCursorWasDeleted(clearBacklog);
        assertThat(ledger.getCursors().get("c1")).isNull();

        ledger.close();
    }
}
