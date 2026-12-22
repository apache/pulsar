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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.AsyncCallbacks.MarkDeleteCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A throttled ack moves the mark-delete position before it updates {@code lastMarkDeleteEntry}, so a flush that
 * interleaves with it can clear the dirty flag, read the older entry and have its mark-delete rejected with
 * {@code MarkDeletingMarkedPosition}. The deferred position must stay pending flush, not be silently dropped while
 * the cursor is clean.
 */
public class ManagedCursorFlushRaceTest extends MockedBookKeeperTestCase {

    @Override
    protected void initManagedLedgerFactoryConfig(ManagedLedgerFactoryConfig config) {
        super.initManagedLedgerFactoryConfig(config);
        // flush() is driven manually by this test; keep the periodic flushCursors task out of the way
        config.setCursorPositionFlushSeconds(3600);
    }

    @Test(timeOut = 60000)
    void testFlushRacingThrottledAckKeepsDeferredPositionPending() throws Exception {
        // Throttle mark-deletes so acks are deferred: the cursor gets dirty and the position is not persisted
        // until a later flush succeeds. Open the cursor while the ledger is still empty, so it starts at the
        // earliest position (a new cursor otherwise starts at the latest position).
        ManagedLedger ledger = factory.open("flush-race-ledger",
                new ManagedLedgerConfig().setThrottleMarkDelete(0.001));
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        Position firstEntry = ledger.addEntry("entry-0".getBytes(StandardCharsets.UTF_8));
        for (int i = 1; i < 10; i++) {
            ledger.addEntry(("entry-" + i).getBytes(StandardCharsets.UTF_8));
        }

        // Prove that acks are deferred. Guava's RateLimiter always grants the first tryAcquire(), whatever the
        // rate, so the first ack consumes that permit and is persisted with the cursor clean. Keep mark-deleting
        // the next position until an ack completes with the cursor dirty, which only happens when the limiter
        // refuses it: that deferred ack is what lets the racing flush() below perform its mark-delete.
        Position deferredPosition = firstEntry;
        boolean deferred = false;
        for (int i = 0; i < 10 && !deferred; i++) {
            CountDownLatch acked = new CountDownLatch(1);
            AtomicReference<ManagedLedgerException> failure = new AtomicReference<>();
            cursor.asyncMarkDelete(deferredPosition, new MarkDeleteCallback() {
                @Override
                public void markDeleteComplete(Object ctx) {
                    acked.countDown();
                }

                @Override
                public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                    failure.set(exception);
                    acked.countDown();
                }
            }, null);
            assertThat(acked.await(10, TimeUnit.SECONDS)).as("ack of %s did not complete", deferredPosition).isTrue();
            assertThat(failure.get()).as("ack of %s failed", deferredPosition).isNull();
            deferred = cursor.isDirty();
            if (!deferred) {
                deferredPosition = PositionFactory.create(deferredPosition.getLedgerId(),
                        deferredPosition.getEntryId() + 1);
            }
        }
        assertThat(deferred).as("mark-delete throttling never deferred an ack").isTrue();

        // The next ack races with a flush: the ack thread moves the mark-delete position, then updates
        // lastMarkDeleteEntry. Holding the queue monitor freezes the ack thread inside
        // updateLastMarkDeleteEntryToLatest, after the mark-delete position moved but before the entry is updated:
        // the window in which a concurrent flush() reads the older lastMarkDeleteEntry.
        Position racePosition = PositionFactory.create(deferredPosition.getLedgerId(),
                deferredPosition.getEntryId() + 1);
        AtomicBoolean ackCompleted = new AtomicBoolean(false);
        AtomicReference<ManagedLedgerException> ackFailure = new AtomicReference<>();
        Thread ackThread = new Thread(() -> cursor.asyncMarkDelete(racePosition, new MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                ackCompleted.set(true);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                ackFailure.set(exception);
            }
        }, null), "throttled-ack");

        synchronized (cursor.pendingMarkDeleteOps) {
            ackThread.start();
            awaitAckThreadInUpdateLastMarkDeleteEntry(ackThread, ackFailure);
            // The cursor is still dirty from the earlier deferred ack, so flush() clears the flag, reads the older
            // lastMarkDeleteEntry and queues a mark-delete that is rejected with MarkDeletingMarkedPosition,
            // because the mark-delete position already moved ahead.
            cursor.flush();
        }
        ackThread.join(TimeUnit.SECONDS.toMillis(10));
        assertThat(ackThread.isAlive()).as("ack thread did not finish after the queue monitor was released").isFalse();
        assertThat(ackFailure.get()).as("the throttled ack should not fail").isNull();
        // The throttled ack was already reported as successful to the consumer, but its position was never
        // persisted: the cursor must stay dirty so that the next flush retries it.
        assertThat(ackCompleted).as("the throttled ack should complete").isTrue();
        assertThat(cursor.isDirty())
                .as("the deferred position %s should still be pending flush after flush() was rejected", racePosition)
                .isTrue();
    }

    // Returns once the ack thread is inside updateLastMarkDeleteEntryToLatest, where it blocks on the queue
    // monitor held by the caller, so lastMarkDeleteEntry is still the older one.
    private static void awaitAckThreadInUpdateLastMarkDeleteEntry(Thread ackThread,
            AtomicReference<ManagedLedgerException> ackFailure) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (System.nanoTime() < deadline) {
            for (StackTraceElement frame : ackThread.getStackTrace()) {
                if (ManagedCursorImpl.class.getName().equals(frame.getClassName())
                        && "updateLastMarkDeleteEntryToLatest".equals(frame.getMethodName())) {
                    return;
                }
            }
            Thread.sleep(1);
        }
        throw new AssertionError("The ack thread never reached updateLastMarkDeleteEntryToLatest. Ack stack: "
                + Arrays.toString(ackThread.getStackTrace()) + ", ack failure: " + ackFailure.get());
    }

    @DataProvider
    public static Object[][] throttledAckScenarios() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "throttledAckScenarios", timeOut = 30000)
    public void testRecoveryAfterFlushDuringThrottledAck(boolean individualAck, boolean initiallyDirty)
            throws Exception {
        ManagedLedgerConfig config = defaultConfig().setThrottleMarkDelete(0.001);
        config.setDeletionAtBatchIndexLevelEnabled(true);
        ManagedLedger ledger = factory.open("flush-during-throttled-ack", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("sub");
        Position first = spy(ledger.addEntry(new byte[] {1}));
        Position second = ledger.addEntry(new byte[] {2});
        Position batch = ledger.addEntry(new byte[] {3});
        Map<String, Long> firstProperties = Map.of("version", 1L);
        Map<String, Long> expectedProperties = individualAck ? firstProperties : Map.of("version", 2L);

        // Consume the only permit. A partial batch ACK dirties the cursor without moving its position.
        cursor.markDelete(first, firstProperties);
        if (initiallyDirty) {
            cursor.delete(AckSetStateUtil.createPositionWithAckSet(
                    batch.getLedgerId(), batch.getEntryId(), new long[] {2L}));
        }
        assertThat(cursor.isDirty()).isEqualTo(initiallyDirty);

        // Stop inside the queue lock after the cursor advances but before it publishes the deferred entry.
        CompletableFuture<Void> publishing = new CompletableFuture<>();
        CompletableFuture<Void> resume = new CompletableFuture<>();
        doAnswer(invocation -> {
            if (Thread.holdsLock(cursor.pendingMarkDeleteOps)) {
                publishing.complete(null);
                resume.get(5, TimeUnit.SECONDS);
            }
            return invocation.callRealMethod();
        }).when(first).compareTo(second);

        FutureTask<Void> ack = new FutureTask<>(() -> {
            if (individualAck) {
                cursor.delete(second);
            } else {
                cursor.markDelete(second, expectedProperties);
            }
            return null;
        });
        new DefaultThreadFactory("throttled-ack").newThread(ack).start();
        try {
            publishing.get(5, TimeUnit.SECONDS);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(second);
            cursor.flush();
        } finally {
            resume.complete(null);
        }
        ack.get(5, TimeUnit.SECONDS);
        assertThat(cursor.getPersistentMarkDeletedPosition()).isEqualTo(first);
        assertThat(cursor.isDirty()).as("The throttled ACK still needs a flush").isTrue();

        cursor.setThrottleMarkDelete(0);
        cursor.flush();
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .until(() -> second.equals(cursor.getPersistentMarkDeletedPosition()));

        // Recover before close can persist the in-memory state and mask a lost flush.
        @Cleanup("shutdown")
        ManagedLedgerFactory recoveryFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedCursor recovered = recoveryFactory.open(ledger.getName(), config).openCursor("sub");
        assertThat(recovered.getMarkDeletedPosition()).isEqualTo(second);
        assertThat(recovered.getProperties()).isEqualTo(expectedProperties);
        if (initiallyDirty) {
            assertThat(recovered.getBatchPositionAckSet(batch)).containsExactly(2L);
        }
    }
}
