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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.bookkeeper.client.AsyncCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.common.util.OrderedExecutor;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.proto.MLDataFormats.ManagedLedgerInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.Test;

/**
 * Reproduces apache/pulsar#28106: {@code ManagedLedgerImpl.deleteAllLedgers} can drop a ledger-delete failure when
 * the failure callback races with the completion callback of a sibling ledger.
 *
 * <p>{@code deleteAllLedgers} counts completions in an {@code AtomicInteger} and, on a delete failure, reports it
 * with a single {@code get()} followed by {@code compareAndSet(toDelete, -1)} and no retry. The delete callbacks of
 * different ledgers can run concurrently (BookKeeper delivers them on its sharded worker pool), so when an OK
 * callback of another ledger decrements the counter between the failure's {@code get()} and its
 * {@code compareAndSet()}, the CAS fails and the failure is dropped: {@code deleteLedgerFailed} is never called.
 * The failed ledger never decrements the counter, so it can never reach 0, {@code deleteMetadata} does not run and
 * the delete stays incomplete forever.
 *
 * <p>The race window is a few instructions wide, so it cannot be hit deterministically from a test: there is no hook
 * between the {@code get()} and the {@code compareAndSet()}. This test therefore delivers the callbacks of a single
 * {@code deleteAllLedgers} run concurrently - the one failing ledger's callback fires in the middle of a storm of
 * 2000 successful completions delivered back-to-back from 8 threads - and repeats the scenario many times. Each
 * iteration asserts the expected behaviour: the failure must reach {@code deleteLedgerFailed} exactly once and the
 * delete must not complete. On the unfixed code an iteration where the CAS loses the race fails the test with the
 * symptom from the issue: the delete callback is never called.
 *
 * <p>The public {@code asyncDelete} path first truncates (and so deletes the same ledgers through the trimming
 * path), which makes the ledgers of this synthetic scenario unreachable through it. The test therefore invokes the
 * package-private {@code deleteAllLedgers} directly and controls the BookKeeper delete callbacks through a recording
 * mock client.
 */
public class ManagedLedgerDeleteAllLedgersRaceTest extends MockedBookKeeperTestCase {

    /**
     * 2000 ledgers whose deletion succeeds and one whose deletion fails. The failed ledger never decrements the
     * completion counter, so with 2000 successes out of 2001 ledgers the counter can never reach 0:
     * {@code deleteMetadata} stays unreachable and the only observable signal is whether {@code deleteLedgerFailed}
     * is called.
     */
    private static final int OK_LEDGER_COUNT = 2000;
    private static final long FAILED_LEDGER_ID = OK_LEDGER_COUNT + 1;
    private static final int TOTAL_LEDGER_COUNT = OK_LEDGER_COUNT + 1;

    /**
     * Each iteration delivers the callbacks of one {@code deleteAllLedgers} run. A failure is dropped when an OK
     * callback decrements the counter between the failure's {@code get()} and its {@code compareAndSet()}. Only one
     * ledger fails per iteration: once a failure has been reported the counter is -1 and every later failure is
     * skipped, so a single failing ledger gives the failure callback exactly one chance to be dropped per iteration.
     */
    private static final int RACE_ITERATIONS = 400;

    /**
     * The failing ledger's callback fires once this fraction of the OK callbacks have been delivered, so the
     * failure's get()/compareAndSet() lands in the middle of the storm of decrements on the completion counter.
     */
    private static final double FAILURE_AT_OK_FRACTION = 0.5;

    /** Safety bound for waiting for the OK callbacks to reach the failure point. */
    private static final long FAILURE_WAIT_MAX_NANOS = TimeUnit.SECONDS.toNanos(10);

    /** The OK callbacks are fired back-to-back by this many threads, to maximize contention on the counter. */
    private static final int OK_WORKER_THREADS = 8;

    @Override
    protected void startBookKeeper() throws Exception {
        // Register bookies and layout as the base class does, but use a BookKeeper that records ledger-deletion
        // callbacks instead of delivering them, so this test decides when and from which thread each callback runs.
        for (int i = 0; i < numBookies; i++) {
            metadataStore.put("/ledgers/available/192.168.1.1:" + (5000 + i), new byte[0], Optional.empty()).join();
        }
        metadataStore.put("/ledgers/LAYOUT", "1\nflat:1".getBytes(), Optional.empty()).join();
        bkc = new RecordingDeleteBookKeeper(executor);
    }

    /**
     * Control for the race test: when the callbacks do not race, a delete failure must be reported exactly once.
     * This passes on both the unfixed and the fixed code; it validates the test harness (recorded callbacks,
     * controlled delivery).
     */
    @Test(timeOut = 60_000)
    public void testDeleteFailureIsReportedWhenCallbacksDoNotRace() throws Exception {
        ManagedLedgerImpl ml = newManagedLedgerWithFakeLedgers("delete-all-ledgers-no-race");
        RecordingDeleteBookKeeper recordingBk = (RecordingDeleteBookKeeper) bkc;
        AtomicInteger failedCount = new AtomicInteger();
        AtomicInteger completedCount = new AtomicInteger();

        invokeDeleteAllLedgers(ml, newCountingDeleteCallback(failedCount, completedCount));
        assertThat(recordingBk.deleteCallbacks).hasSize(TOTAL_LEDGER_COUNT);

        // Deliver the failing ledger's callback first, then the successful deletions, all sequentially.
        recordingBk.deleteCallbacks.get(FAILED_LEDGER_ID).deleteComplete(BKException.Code.WriteException, null);
        for (long ledgerId = 1; ledgerId < FAILED_LEDGER_ID; ledgerId++) {
            recordingBk.deleteCallbacks.get(ledgerId).deleteComplete(BKException.Code.OK, null);
        }

        assertThat(failedCount.get())
                .as("deleteLedgerFailed must be called exactly once when a ledger deletion fails")
                .isEqualTo(1);
        assertThat(completedCount.get())
                .as("a failed ledger deletion must not complete the delete callback")
                .isEqualTo(0);
    }

    /**
     * The failing ledger's delete callback must reach {@code deleteLedgerFailed} exactly once even when it races
     * the completion callbacks of sibling ledgers (apache/pulsar#28106).
     */
    @Test(timeOut = 300_000)
    public void testDeleteFailureIsReportedWhenRacingWithSiblingLedgerCompletions() throws Exception {
        ManagedLedgerImpl ml = newManagedLedgerWithFakeLedgers("delete-all-ledgers-race");
        RecordingDeleteBookKeeper recordingBk = (RecordingDeleteBookKeeper) bkc;

        for (int iteration = 0; iteration < RACE_ITERATIONS; iteration++) {
            recordingBk.deleteCallbacks.clear();
            AtomicInteger failedCount = new AtomicInteger();
            AtomicInteger completedCount = new AtomicInteger();

            invokeDeleteAllLedgers(ml, newCountingDeleteCallback(failedCount, completedCount));
            assertThat(recordingBk.deleteCallbacks).hasSize(TOTAL_LEDGER_COUNT);

            // Deliver all callbacks of this run concurrently. The 2000 OK callbacks are fired back-to-back from
            // 8 threads while the failing ledger's callback fires from a 9th thread once half of them are in, so
            // the failure's get()/compareAndSet() races a storm of decrements on the completion counter.
            List<AsyncCallback.DeleteCallback> okCallbacks = new ArrayList<>();
            for (long ledgerId = 1; ledgerId < FAILED_LEDGER_ID; ledgerId++) {
                okCallbacks.add(recordingBk.deleteCallbacks.get(ledgerId));
            }
            AsyncCallback.DeleteCallback failedCallback = recordingBk.deleteCallbacks.get(FAILED_LEDGER_ID);
            Collections.shuffle(okCallbacks, new Random(iteration));
            raceCallbacks(okCallbacks, failedCallback, iteration);

            // All production callbacks have run; the only question left is whether the failure reached
            // deleteLedgerFailed. It must be reported exactly once, and the delete must not complete.
            assertThat(failedCount.get())
                    .as("Iteration %d of %d: deleteLedgerFailed must be called exactly once when a ledger "
                            + "deletion fails, but it was called %d time(s) (deleteLedgerComplete was called %d "
                            + "time(s)). The failure was dropped because it raced a sibling ledger's completion: "
                            + "the delete callback is never called and the delete stays incomplete "
                            + "(apache/pulsar#28106).",
                            iteration, RACE_ITERATIONS, failedCount.get(), completedCount.get())
                    .isEqualTo(1);
            assertThat(completedCount.get())
                    .as("Iteration %d: a failed ledger deletion must not complete the delete callback", iteration)
                    .isEqualTo(0);
        }
    }

    /**
     * Fires the OK callbacks from {@link #OK_WORKER_THREADS} threads and the failing ledger's callback from one more
     * thread, all released at the same time. Each worker fires its share of the OK callbacks back-to-back, without
     * waiting between them, so the decrements on the completion counter are dense and contend for the counter's
     * cache line. The failing ledger's callback fires once {@link #FAILURE_AT_OK_FRACTION} of the OK callbacks have
     * been delivered, so its get()/compareAndSet() lands in the middle of the storm of decrements.
     */
    private void raceCallbacks(List<AsyncCallback.DeleteCallback> okCallbacks,
                               AsyncCallback.DeleteCallback failedCallback, int iteration) throws Exception {
        int workerCount = OK_WORKER_THREADS;
        int share = okCallbacks.size() / workerCount;
        CountDownLatch startGate = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(workerCount + 1);
        AtomicInteger okFired = new AtomicInteger();
        int fireFailureAfter = (int) (okCallbacks.size() * FAILURE_AT_OK_FRACTION);
        List<Thread> threads = new ArrayList<>();

        for (int w = 0; w < workerCount; w++) {
            int from = w * share;
            int to = (w == workerCount - 1) ? okCallbacks.size() : from + share;
            List<AsyncCallback.DeleteCallback> batch = okCallbacks.subList(from, to);
            threads.add(newThread(() -> {
                awaitQuietly(startGate);
                try {
                    for (AsyncCallback.DeleteCallback callback : batch) {
                        callback.deleteComplete(BKException.Code.OK, null);
                        okFired.incrementAndGet();
                    }
                } finally {
                    done.countDown();
                }
            }, "ml-delete-race-ok-" + iteration + "-" + w));
        }

        threads.add(newThread(() -> {
            awaitQuietly(startGate);
            try {
                long deadline = System.nanoTime() + FAILURE_WAIT_MAX_NANOS;
                while (okFired.get() < fireFailureAfter && System.nanoTime() - deadline < 0) {
                    Thread.onSpinWait();
                }
                failedCallback.deleteComplete(BKException.Code.WriteException, null);
            } finally {
                done.countDown();
            }
        }, "ml-delete-race-failed-" + iteration));

        for (Thread thread : threads) {
            thread.start();
        }
        startGate.countDown();
        assertThat(done.await(30, TimeUnit.SECONDS))
                .as("iteration %d: callback delivery threads must finish", iteration)
                .isTrue();
        for (Thread thread : threads) {
            thread.join(TimeUnit.SECONDS.toMillis(5));
        }
    }

    private static Thread newThread(Runnable runnable, String name) {
        Thread thread = new Thread(runnable, name);
        thread.setDaemon(true);
        return thread;
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private DeleteLedgerCallback newCountingDeleteCallback(AtomicInteger failedCount, AtomicInteger completedCount) {
        return new DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                completedCount.incrementAndGet();
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                failedCount.incrementAndGet();
            }
        };
    }

    /**
     * Creates a managed ledger that was never opened or initialized, holding {@link #TOTAL_LEDGER_COUNT} fake
     * ledger entries, and invokes the private {@code deleteAllLedgers} so that one BookKeeper delete callback is
     * recorded per ledger.
     */
    private ManagedLedgerImpl newManagedLedgerWithFakeLedgers(String name) {
        ManagedLedgerImpl ml = new ManagedLedgerImpl(factory, bkc, factory.getMetaStore(), defaultConfig(),
                executor, name);
        for (long ledgerId = 1; ledgerId <= TOTAL_LEDGER_COUNT; ledgerId++) {
            ManagedLedgerInfo.LedgerInfo ledgerInfo =
                    ManagedLedgerInfo.LedgerInfo.newBuilder().setLedgerId(ledgerId).build();
            ml.ledgers.put(ledgerId, ledgerInfo);
        }
        return ml;
    }

    private void invokeDeleteAllLedgers(ManagedLedgerImpl ml, DeleteLedgerCallback callback) throws Exception {
        ml.deleteAllLedgers(callback, null);
    }

    /**
     * A {@link PulsarMockBookKeeper} that records ledger-deletion callbacks instead of delivering them.
     */
    static class RecordingDeleteBookKeeper extends PulsarMockBookKeeper {

        final Map<Long, AsyncCallback.DeleteCallback> deleteCallbacks = new ConcurrentHashMap<>();

        RecordingDeleteBookKeeper(OrderedExecutor orderedExecutor) throws Exception {
            super(orderedExecutor);
        }

        @Override
        public void asyncDeleteLedger(long lId, AsyncCallback.DeleteCallback cb, Object ctx) {
            deleteCallbacks.put(lId, cb);
        }
    }
}
