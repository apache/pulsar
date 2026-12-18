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
import static org.assertj.core.api.Assertions.catchThrowable;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.util.CleanupTask;
import org.testng.annotations.Test;

/**
 * Regression test for apache/pulsar#28105. With the default
 * {@code managedLedgerDeleteMaxConcurrentRequests=1000}, BrokerService wires one shared single-thread
 * {@code pulsar-ledger-deletion} executor into every managed ledger, and {@code BrokerService.closeAsync()}
 * shuts it down before the topics are closed. {@code ManagedLedgerImpl.asyncDeleteLedgerWithConcurrencyLimit}
 * submits a task that acquires a deletion permit and then calls {@code bookKeeper.asyncDeleteLedger}; the
 * delete callback is only invoked from the submitted task. When the executor is shut down after the task has
 * already been accepted, the task either is discarded from the queue (it is not a
 * {@code CleanupTask}) or is interrupted while blocked in {@code acquire()} and the catch
 * block only logs. On both paths the delete callback is never invoked, so {@code deleteAllLedgers} never
 * reaches {@code deleteMetadata} and {@code ManagedLedger.asyncDelete} hangs forever. The delete callback
 * must be failed (for example with {@code BKException.Code.ClientClosedException}) when the task is
 * discarded or interrupted, so the callers complete and clean up.
 */
public class ManagedLedgerDeleteExecutorShutdownCallbackTest extends MockedBookKeeperTestCase {

    /**
     * The deletion tasks are queued behind a blocker task when {@code shutdownNow()} runs. The returned
     * list of discarded tasks is only re-run when a task is a {@link CleanupTask}, so these tasks are dropped and
     * their delete callbacks are never invoked.
     */
    @Test(timeOut = 90_000)
    public void testDeleteCallbackFailsWhenQueuedTaskIsDiscardedByShutdownNow() throws Exception {
        ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>());
        CountDownLatch blockerStarted = new CountDownLatch(1);
        CountDownLatch releaseBlocker = new CountDownLatch(1);
        executor.execute(() -> {
            blockerStarted.countDown();
            try {
                releaseBlocker.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(blockerStarted.await(10, TimeUnit.SECONDS))
                .as("the blocker task should occupy the only executor thread")
                .isTrue();

        ManagedLedger ledger = openLedgerWithLedgerDeletionExecutor(executor, new Semaphore(1),
                "ml-delete-executor-shutdown-queued");

        CompletableFuture<Void> deletion = new CompletableFuture<>();
        ledger.asyncDelete(deleteCallback(deletion), null);

        // Wait until all deletion tasks have been accepted and are queued behind the blocker, so that
        // shutdownNow() discards them instead of rejecting them (a rejected submission is #28086).
        awaitDeletionTasksQueued(executor);

        // Simulate what BrokerService.closeAsync() does before the topics are closed: shut down the
        // shared ledger deletion executor.
        shutdownNowLikeExecutorProvider(executor);

        assertDeleteCallbackIsFailed(deletion);
    }

    /**
     * A deletion task is running and blocked in {@code deleteLedgerSemaphore.acquire()} when
     * {@code shutdownNow()} interrupts it. The {@code catch (InterruptedException e)} block only logs and
     * returns, so the delete callback is never invoked.
     */
    @Test(timeOut = 90_000)
    public void testDeleteCallbackFailsWhenTaskBlockedOnAcquireIsInterruptedByShutdownNow() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        // No permit is ever available, so the worker task blocks in deleteLedgerSemaphore.acquire().
        Semaphore semaphore = new Semaphore(0);

        ManagedLedger ledger = openLedgerWithLedgerDeletionExecutor(executor, semaphore,
                "ml-delete-executor-shutdown-interrupted");

        CompletableFuture<Void> deletion = new CompletableFuture<>();
        ledger.asyncDelete(deleteCallback(deletion), null);

        // Wait until the worker task is running and blocked in acquire().
        awaitDeletionWorkerBlockedOnAcquire(semaphore);

        // shutdownNow() interrupts the worker blocked in acquire() and discards the other deletion tasks.
        shutdownNowLikeExecutorProvider(executor);

        assertDeleteCallbackIsFailed(deletion);
        // No permit was acquired, so none must be released into the semaphore shared by all managed ledgers.
        assertThat(semaphore.availablePermits()).as("no permit was acquired, so none must be released").isZero();
    }

    /**
     * What {@code ExecutorProvider.shutdownNow()} does: shut the executor down, and once it has terminated run the
     * discarded tasks that are {@link CleanupTask}s. managed-ledger can't depend on pulsar-client, which has
     * ExecutorProvider. A task that is not a CleanupTask is dropped, and the deletion hangs.
     */
    private static void shutdownNowLikeExecutorProvider(ExecutorService executor) throws InterruptedException {
        List<Runnable> discardedTasks = executor.shutdownNow();
        assertThat(executor.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        discardedTasks.stream().filter(CleanupTask.class::isInstance).forEach(Runnable::run);
    }

    private ManagedLedger openLedgerWithLedgerDeletionExecutor(ExecutorService executor, Semaphore semaphore,
                                                               String name) throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(ManagedLedgerTestUtil.defaultConfig())
                .setLedgerDeletionSemaphore(semaphore)
                .setLedgerDeleteExecutor(executor)
                .setMaxEntriesPerLedger(1);
        ManagedLedger ledger = factory.open(name, config);
        ledger.addEntry(new byte[] { 1 });
        ledger.addEntry(new byte[] { 2 });
        ledger.addEntry(new byte[] { 3 });
        assertThat(bkc.getLedgers()).hasSizeGreaterThanOrEqualTo(3);
        return ledger;
    }

    private static DeleteLedgerCallback deleteCallback(CompletableFuture<Void> deletion) {
        return new DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                deletion.complete(null);
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                deletion.completeExceptionally(exception);
            }
        };
    }

    /**
     * Waits until the deletion tasks submitted by {@code asyncDelete} are queued behind the blocker task
     * and the queue stops growing, so that every task has been accepted before the executor is shut down.
     */
    private static void awaitDeletionTasksQueued(ThreadPoolExecutor executor) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (executor.getQueue().isEmpty()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("The ledger deletion tasks were never submitted to the executor");
            }
            Thread.sleep(20);
        }
        int lastSize = -1;
        int stableSamples = 0;
        while (stableSamples < 10) {
            int size = executor.getQueue().size();
            stableSamples = (size == lastSize) ? stableSamples + 1 : 0;
            lastSize = size;
            if (System.nanoTime() > deadline) {
                throw new AssertionError("The ledger deletion tasks were still being submitted after 15 seconds");
            }
            Thread.sleep(50);
        }
    }

    /**
     * Waits until a worker task is blocked waiting for a deletion permit on the zero-permit semaphore.
     */
    private static void awaitDeletionWorkerBlockedOnAcquire(Semaphore semaphore) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!semaphore.hasQueuedThreads()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("The ledger deletion task never blocked waiting for a deletion permit");
            }
            Thread.sleep(20);
        }
    }

    /**
     * The delete callback must be failed within 10 seconds so the callers complete and clean up. Before the
     * fix, a task that was accepted before {@code shutdownNow()} is either discarded from the queue or
     * interrupted while blocked in {@code acquire()}, and neither path invokes the delete callback, so
     * {@code deletion.get()} times out and the managed ledger deletion hangs.
     */
    private void assertDeleteCallbackIsFailed(CompletableFuture<Void> deletion) throws Exception {
        Throwable outcome = catchThrowable(() -> deletion.get(10, TimeUnit.SECONDS));
        if (outcome instanceof TimeoutException) {
            throw new AssertionError("The delete callback was never invoked within 10 seconds: the managed"
                    + " ledger deletion hangs because the ledger deletion task that was accepted before"
                    + " shutdownNow() neither completed nor reported a failure to the delete callback", outcome);
        }
        assertThat(outcome)
                .as("The delete callback must be failed when the accepted deletion task is discarded or"
                        + " interrupted, so the callers complete and clean up")
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ManagedLedgerException.class);
    }
}
