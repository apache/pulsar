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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorCloseDuringLedgerSwitchTest extends MockedBookKeeperTestCase {

    @DataProvider
    public Object[][] metadataFallbackSucceeds() {
        return new Object[][]{{true}, {false}};
    }

    @Test(timeOut = 30000, dataProvider = "metadataFallbackSucceeds")
    public void testCloseWaitsForMetadataFallbackAfterLedgerWriteFailure(boolean fallbackSucceeds) throws Exception {
        String ledgerName = "close-during-cursor-metadata-fallback-after-write-failure-" + fallbackSucceeds;
        String cursorName = "cursor";
        String cursorPath = "/managed-ledgers/" + ledgerName + "/" + cursorName;
        // The fallback write commits or fails right away, but its response is held.
        CompletableFuture<Void> responseGate = new CompletableFuture<>();
        CountDownLatch metadataWriteFinished = new CountDownLatch(1);
        AtomicBoolean interceptNextCursorPut = new AtomicBoolean();
        FaultInjectionMetadataStore gatedStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (!interceptNextCursorPut.compareAndSet(true, false)) {
                return invocation.callRealMethod();
            }
            byte[] value = invocation.getArgument(1);
            Optional<Long> expectedVersion = invocation.getArgument(2);
            CompletableFuture<Stat> write = fallbackSucceeds
                    ? metadataStore.put(cursorPath, value, expectedVersion)
                    : CompletableFuture.failedFuture(new MetadataStoreException("injected cursor metadata failure"));
            return write.handle((stat, error) -> {
                metadataWriteFinished.countDown();
                return responseGate.thenCompose(__ -> write);
            }).thenCompose(response -> response);
        }).when(gatedStore).put(eq(cursorPath), any(byte[].class), any());

        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(gatedStore, bkc);
        try {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) gatedFactory.open(ledgerName, defaultConfig());
            ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor(cursorName);
            Position first = ledger.addEntry("first".getBytes());
            Position second = ledger.addEntry("second".getBytes());
            Position third = ledger.addEntry("third".getBytes());
            Position fourth = ledger.addEntry("fourth".getBytes());
            markDelete(cursor, first).get(10, TimeUnit.SECONDS);
            Awaitility.await().until(() -> cursor.state == ManagedCursorImpl.State.Open);

            // Takes the only limiter permit, fails in the cursor ledger and falls back to the metadata store.
            cursor.setThrottleMarkDelete(0.001);
            interceptNextCursorPut.set(true);
            bkc.addEntryFailAfter(0, BKException.Code.NoBookieAvailableException);
            CompletableFuture<Void> fallbackMarkDelete = markDelete(cursor, second);
            assertThat(metadataWriteFinished.await(10, TimeUnit.SECONDS)).isTrue();
            // This acknowledgement is throttled: it is reported as successful, but only the close persists it.
            delete(cursor, fourth).get(10, TimeUnit.SECONDS);

            CompletableFuture<Void> closeFuture = close(cursor);
            assertThat(completesWithinOneSecond(closeFuture))
                    .as("close must wait for the metadata store write")
                    .isFalse();
            responseGate.complete(null);

            closeFuture.get(10, TimeUnit.SECONDS);
            assertThat(fallbackMarkDelete.handle((ignored, error) -> error == null).get(10, TimeUnit.SECONDS))
                    .isEqualTo(fallbackSucceeds);
            ledger.close();

            ManagedLedgerImpl reopenedLedger = (ManagedLedgerImpl) factory.open(ledgerName, defaultConfig());
            ManagedCursorImpl reopenedCursor = (ManagedCursorImpl) reopenedLedger.openCursor(cursorName);
            List<Entry> entries = reopenedCursor.readEntries(10);
            try {
                assertThat(entries.stream().map(Entry::getPosition).toList())
                        .as("the acknowledged entries must not be replayed after recovery")
                        .containsExactly(third);
            } finally {
                entries.forEach(Entry::release);
                reopenedLedger.close();
            }
        } finally {
            responseGate.complete(null);
            gatedFactory.shutdown();
        }
    }

    private CompletableFuture<Void> delete(ManagedCursorImpl cursor, Position position) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        cursor.asyncDelete(position, new AsyncCallbacks.DeleteCallback() {
            @Override
            public void deleteComplete(Object ctx) {
                future.complete(null);
            }

            @Override
            public void deleteFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private CompletableFuture<Void> markDelete(ManagedCursorImpl cursor, Position position) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        cursor.asyncMarkDelete(position, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                future.complete(null);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private CompletableFuture<Void> close(ManagedCursorImpl cursor) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        cursor.asyncClose(new AsyncCallbacks.CloseCallback() {
            @Override
            public void closeComplete(Object ctx) {
                future.complete(null);
            }

            @Override
            public void closeFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, null);
        return future;
    }

    private boolean completesWithinOneSecond(CompletableFuture<Void> future) throws Exception {
        try {
            future.get(1, TimeUnit.SECONDS);
            return true;
        } catch (TimeoutException expected) {
            return false;
        }
    }
}
