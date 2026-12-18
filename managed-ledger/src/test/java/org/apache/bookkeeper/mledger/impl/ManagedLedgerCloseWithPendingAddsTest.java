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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.spy;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.LongStream;
import org.apache.bookkeeper.client.AsyncCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper.DigestType;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks.AddEntryCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.TerminateCallback;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.PublishTrace;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A topic unload or a broker shutdown closes the managed ledger from another thread than the one that completes its
 * adds, while adds are pending.
 */
public class ManagedLedgerCloseWithPendingAddsTest extends MockedBookKeeperTestCase {

    private static final int ADDS = 10;

    private final List<Position> completed = new CopyOnWriteArrayList<>();
    private final List<String> failed = new CopyOnWriteArrayList<>();
    private final List<CountDownLatch> blockedThreads = new CopyOnWriteArrayList<>();
    private Thread bookKeeperThread;

    @Override
    protected void setUpTestCase() throws Exception {
        completed.clear();
        failed.clear();
        CompletableFuture<Thread> thread = new CompletableFuture<>();
        runOnBookKeeperThread(() -> thread.complete(Thread.currentThread()));
        bookKeeperThread = thread.get(10, TimeUnit.SECONDS);
    }

    @Override
    protected void cleanUpTestCase() {
        blockedThreads.forEach(CountDownLatch::countDown);
        blockedThreads.clear();
    }

    @Test(timeOut = 30000)
    public void closeCompletesTheAddsWhoseCompletionWaitsOnTheExecutor() throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        CountDownLatch releaseExecutor = new CountDownLatch(1);
        AtomicBoolean firstFailure = new AtomicBoolean(true);
        holdAcknowledgedAddsOnTheExecutor(ledger, releaseExecutor, () -> {
            if (firstFailure.compareAndSet(true, false)) {
                // Reached when the close fails the pending adds on its own thread: let the executor complete the
                // acknowledged adds while that thread is still failing the rest, as in a broker under load
                releaseExecutor.countDown();
                Awaitility.await().until(() -> completed.size() + failed.size() == ADDS);
            }
        });

        CompletableFuture<Void> closed = closeAsync(ledger);
        releaseExecutor.countDown();
        closed.get(10, TimeUnit.SECONDS);

        assertAllAddsCompleted(ledger);
    }

    @Test(timeOut = 30000)
    public void secondCloseWaitsForTheAddsWhoseCompletionWaitsOnTheExecutor() throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        CountDownLatch releaseExecutor = new CountDownLatch(1);
        holdAcknowledgedAddsOnTheExecutor(ledger, releaseExecutor, () -> { });

        CompletableFuture<Void> closed = closeAsync(ledger);
        CompletableFuture<Integer> addsCompletedAtSecondClose =
                closeAsync(ledger).thenApply(ignore -> completed.size());
        assertThat(addsCompletedAtSecondClose).as("second close while the adds are pending").isNotDone();
        releaseExecutor.countDown();
        closed.get(10, TimeUnit.SECONDS);

        assertThat(addsCompletedAtSecondClose.get(10, TimeUnit.SECONDS))
                .as("adds completed when the second close completed").isEqualTo(ADDS);
    }

    @Test(timeOut = 30000)
    public void closeDoesNotCacheTheAddsThatCompleteAfterIt() throws Exception {
        // With the default eviction by expected read count, the close of the cursor does not clear the cache
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory, new ManagedLedgerConfig());
        ledger.openCursor("cursor").setActive();
        CountDownLatch releaseExecutor = new CountDownLatch(1);
        holdAcknowledgedAddsOnTheExecutor(ledger, releaseExecutor, () -> { });

        CompletableFuture<Void> closed = closeAsync(ledger);
        releaseExecutor.countDown();
        closed.get(10, TimeUnit.SECONDS);

        assertAllAddsCompleted(ledger);
        assertThat(ledger.entryCache.getSize()).as("size of the entry cache that the close removed").isZero();
        assertThat(factory.getEntryCacheManager().getSize()).as("size of the caches of the factory").isZero();
    }

    @Test(timeOut = 30000)
    public void closeWaitsForTheAddThatFilledItsLedger() throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        CompletableFuture<Void> closed = closeWithOneAddInFlightAndTheOthersUnsent(ledger, () -> { });
        // BookKeeper answers the close of the managed ledger, and then no other close of the full ledger
        block("BookKeeper thread", this::runOnBookKeeperThread, new CountDownLatch(1));
        closed.get(10, TimeUnit.SECONDS);

        assertThat(completed).as("positions of the adds completed when the close completed")
                .containsExactly(PositionFactory.create(ledger.currentLedger.getId(), 0));
        assertThat(failed).as("adds that the close failed").hasSize(ADDS - 1);
    }

    @Test(timeOut = 30000)
    public void traceLedgerCloseWaitEndsBeforeRolloverHandoff() throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        List<Runnable> closeCallbacks = holdFullLedgerClose(ledger);
        record Sample(PublishTrace getPublishTrace) implements PublishTrace.Context { }
        var trace = new PublishTrace(0);
        ledger.asyncAddEntry(new byte[]{1}, recordResult(() -> { }), new Sample(trace));
        Awaitility.await().untilAsserted(() -> assertThat(closeCallbacks).hasSize(1));

        CountDownLatch release = new CountDownLatch(1);
        block("managed ledger executor", ledger.getExecutor()::execute, release);
        long beforeCallback = System.nanoTime();
        long afterCallback;
        try {
            closeCallbacks.getFirst().run();
            afterCallback = System.nanoTime();
            assertThat(completed).isEmpty();
        } finally {
            release.countDown();
        }
        Awaitility.await().untilAsserted(() -> assertThat(completed).hasSize(1));

        long now = System.nanoTime();
        var event = ObjectMapperFactory.getMapper().reader().readTree(trace.receipt(ledger.getName(), now, now));
        var close = event.get("spans").findParents("stage").stream()
                .filter(span -> "ledger_close_wait".equals(span.get("stage").asText())).findFirst().orElseThrow();
        assertThat(close.get("start_ns").longValue())
                .isBetween(event.get("trace_start_ns").longValue(), beforeCallback);
        assertThat(close.get("end_ns").longValue()).isBetween(beforeCallback, afterCallback);
    }

    @DataProvider
    public Object[][] rolloverCallbacks() {
        return new Object[][]{{false}, {true}};
    }

    @Test(timeOut = 30000, dataProvider = "rolloverCallbacks")
    public void rolloverCompletesTheLastAddBeforeStartingTheNextLedger(boolean throwFromCallback) throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        List<Runnable> closeCallbacks = holdFullLedgerClose(ledger);
        long firstLedgerId = ledger.currentLedger.getId();
        CompletableFuture<Boolean> firstAddOnLedgerExecutor = new CompletableFuture<>();
        ByteBuf payload = Unpooled.buffer(1).writeByte(1);
        ledger.asyncAddEntry(payload, new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                assertThat(entryData.readByte()).isEqualTo((byte) 1);
                completed.add(position);
                firstAddOnLedgerExecutor.complete(ledger.getExecutor().isCurrentThread());
                if (throwFromCallback) {
                    throw new IllegalStateException("from the callback of the last add");
                }
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                firstAddOnLedgerExecutor.completeExceptionally(exception);
            }
        }, null);
        payload.release();
        Awaitility.await().untilAsserted(() -> assertThat(closeCallbacks).hasSize(1));

        ledger.getConfig().setMaxEntriesPerLedger(2);
        ledger.asyncAddEntry(new byte[]{2}, recordResult(() -> { }), null);
        awaitAddsInFlight(ledger, 1);
        // LedgerHandle can complete its close on a metadata thread, outside the managed ledger executor.
        closeCallbacks.getFirst().run();

        assertThat(firstAddOnLedgerExecutor.get(10, TimeUnit.SECONDS)).isTrue();
        Awaitility.await().untilAsserted(() -> {
            assertThat(ledger.currentLedger.getId()).isGreaterThan(firstLedgerId);
            assertThat(completed).containsExactly(PositionFactory.create(firstLedgerId, 0),
                    PositionFactory.create(ledger.currentLedger.getId(), 0));
            assertThat(payload.refCnt()).isZero();
        });
    }

    @DataProvider
    public Object[][] fenceOperations() {
        return new Object[][]{{false}, {true}};
    }

    @Test(timeOut = 30000, dataProvider = "fenceOperations")
    public void fenceFailsLaterAddsAfterTheRolloverAdd(boolean forDeletion) throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        List<Runnable> closeCallbacks = holdFullLedgerClose(ledger);
        ledger.asyncAddEntry("entry".getBytes(), recordResult(() -> { }), null);
        Awaitility.await().untilAsserted(() -> assertThat(closeCallbacks).hasSize(1));
        CompletableFuture<Integer> addsCompletedAtFailure = new CompletableFuture<>();
        ledger.asyncAddEntry("next".getBytes(), recordResult(() -> addsCompletedAtFailure.complete(completed.size())),
                null);
        awaitAddsInFlight(ledger, 1);

        try {
            if (forDeletion) {
                ledger.setFencedForDeletion();
            } else {
                ledger.setFenced();
            }
            assertThat(addsCompletedAtFailure).as("later add failed before the rollover add").isNotDone();
        } finally {
            closeCallbacks.getFirst().run();
        }

        Awaitility.await().untilAsserted(() -> assertThat(addsCompletedAtFailure).isCompletedWithValue(1));
        assertThat(completed).containsExactly(PositionFactory.create(ledger.currentLedger.getId(), 0));
        assertThat(failed).hasSize(1);
    }

    @DataProvider
    public Object[][] terminalTransitions() {
        return new Object[][]{
            {ManagedLedgerImpl.State.Fenced, false},
            {ManagedLedgerImpl.State.Fenced, true},
            {ManagedLedgerImpl.State.FencedForDeletion, false},
            {ManagedLedgerImpl.State.FencedForDeletion, true},
            {ManagedLedgerImpl.State.Terminated, false}
        };
    }

    @Test(timeOut = 30000, dataProvider = "terminalTransitions")
    public void addsAfterTerminalStateFailAfterTheRolloverAdd(ManagedLedgerImpl.State terminalState,
                                                              boolean addPendingBeforeTransition) throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        List<Runnable> closeCallbacks = holdFullLedgerClose(ledger);
        ledger.asyncAddEntry("entry".getBytes(), recordResult(() -> { }), null);
        Awaitility.await().untilAsserted(() -> assertThat(closeCallbacks).hasSize(1));
        if (addPendingBeforeTransition) {
            ledger.asyncAddEntry("before".getBytes(), recordResult(() -> { }), null);
            awaitAddsInFlight(ledger, 1);
        }

        CompletableFuture<Void> terminated = null;
        if (terminalState == ManagedLedgerImpl.State.Fenced) {
            ledger.setFenced();
        } else if (terminalState == ManagedLedgerImpl.State.FencedForDeletion) {
            ledger.setFencedForDeletion();
        } else {
            assertThat(terminalState).isEqualTo(ManagedLedgerImpl.State.Terminated);
            terminated = terminateAsync(ledger);
            assertThat(closeCallbacks).hasSize(2);
        }

        CompletableFuture<Integer> addsCompletedAtFailure = new CompletableFuture<>();
        ledger.asyncAddEntry("after".getBytes(), recordResult(() -> addsCompletedAtFailure.complete(completed.size())),
                null);
        // Make sure the handover has processed the add before checking whether it completed before the rollover.
        CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(10, TimeUnit.SECONDS);
        boolean failedBeforeRollover = addsCompletedAtFailure.isDone();

        closeCallbacks.getFirst().run();
        if (terminated != null) {
            closeCallbacks.get(1).run();
            terminated.get(10, TimeUnit.SECONDS);
        }

        Awaitility.await().until(addsCompletedAtFailure::isDone);
        assertThat(failedBeforeRollover)
                .as("add after the terminal transition failed before the rollover add")
                .isFalse();
        assertThat(addsCompletedAtFailure).isCompletedWithValue(1);
        assertThat(completed).containsExactly(PositionFactory.create(ledger.currentLedger.getId(), 0));
        assertThat(failed).hasSize(addPendingBeforeTransition ? 2 : 1);
    }

    /**
     * The add filled its ledger and closes it when the close of the managed ledger starts, so both wait for
     * BookKeeper to close the same ledger.
     */
    @Test(timeOut = 30000)
    public void closeWaitsForTheAddThatClosesItsFullLedger() throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        List<Runnable> closeCallbacks = holdFullLedgerClose(ledger);
        ledger.asyncAddEntry("entry".getBytes(), recordResult(() -> { }), null);
        Awaitility.await().untilAsserted(() -> assertThat(closeCallbacks).as("closes of the full ledger").hasSize(1));
        CompletableFuture<Integer> addsCompletedAtFailure = new CompletableFuture<>();
        ledger.asyncAddEntry("next".getBytes(), recordResult(() -> addsCompletedAtFailure.complete(completed.size())),
                null);
        awaitAddsInFlight(ledger, 1);

        CompletableFuture<Void> closed = closeAsync(ledger);
        assertThat(closeCallbacks).as("closes of the full ledger").hasSize(2);
        try {
            // The shared BookKeeper close future can answer the second close first.
            closeCallbacks.get(1).run();
            CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(10, TimeUnit.SECONDS);
            assertThat(addsCompletedAtFailure).isNotDone();
            assertThat(closed).isNotDone();
        } finally {
            closeCallbacks.getFirst().run();
        }

        closed.get(10, TimeUnit.SECONDS);
        assertThat(completed).containsExactly(PositionFactory.create(ledger.currentLedger.getId(), 0));
        assertThat(addsCompletedAtFailure).isCompletedWithValue(1);
        assertThat(failed).hasSize(1);
    }

    /**
     * An add that arrives while the close of the managed ledger is still waiting for the add that filled its ledger
     * must not be failed before that earlier add got its success callback: a producer drops the receipts that arrive
     * after a rejection, and fails the messages they are for.
     */
    @Test(timeOut = 30000)
    public void anAddThatArrivesDuringTheCloseIsFailedAfterTheAcknowledgedAddCompletes() throws Exception {
        List<String> events = addDuringTheCloseOfTheLedgerOfAFullAdd(false);

        assertThat(events).as("the earlier add completes before the later add is failed")
                .containsExactly("first-complete", "second-failed");
    }

    /**
     * Same as above, when BookKeeper answers the close of the managed ledger before the close that the add made.
     */
    @Test(timeOut = 30000)
    public void anAddThatArrivesDuringTheCloseIsFailedAfterTheAcknowledgedAddCompletesWhenTheCloseAnswersFirst()
            throws Exception {
        List<String> events = addDuringTheCloseOfTheLedgerOfAFullAdd(true);

        assertThat(events).as("the earlier add completes before the later add is failed")
                .containsExactly("first-complete", "second-failed");
    }

    private List<String> addDuringTheCloseOfTheLedgerOfAFullAdd(boolean closeOfManagedLedgerAnswersFirst)
            throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        // Hold the closes of the ledger: the add that fills it does not complete until the test releases its close
        List<Runnable> closeCallbacks = holdFullLedgerClose(ledger);

        List<String> events = new CopyOnWriteArrayList<>();

        // The first add fills the ledger: it leaves pendingAddEntries, and its success callback waits for the close
        ledger.asyncAddEntry("entry-1".getBytes(), recordEvent(events, "first"), null);
        Awaitility.await().untilAsserted(() -> assertThat(closeCallbacks).as("closes of the full ledger").hasSize(1));

        // The close of the managed ledger starts: the state becomes Closed and the close of the ledger is held too
        CompletableFuture<Void> closed = closeAsync(ledger);
        assertThat(closeCallbacks).as("closes of the full ledger").hasSize(2);

        // The second add arrives while the first add has not completed yet. Hand it over to the managed ledger
        // executor, so that it is handled before the first add completes
        ledger.asyncAddEntry("entry-2".getBytes(), recordEvent(events, "second"), null);
        CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(10, TimeUnit.SECONDS);

        if (closeOfManagedLedgerAnswersFirst) {
            // LedgerHandle runs the callback of the later close first. The executor then runs the task that the
            // close of the managed ledger queued
            closeCallbacks.get(1).run();
            CompletableFuture.runAsync(() -> { }, ledger.getExecutor()).get(10, TimeUnit.SECONDS);
            closeCallbacks.get(0).run();
        } else {
            closeCallbacks.get(0).run();
            closeCallbacks.get(1).run();
        }
        closed.get(10, TimeUnit.SECONDS);
        return events;
    }

    /**
     * A BookKeeper client that is shut down fails the adds in flight on the thread that closes the ledger, in
     * LedgerHandle.asyncCloseInternal(). The stopped executor then rejects the task of
     * OpAddEntry.handleAddFailure(), and the RejectedExecutionException leaves asyncClose() before BookKeeper calls
     * the callback of the close.
     */
    @Test(timeOut = 30000)
    public void closeFailsThePendingAddsWhenBookKeeperRejectsTheCloseOfTheLedger() throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        LedgerHandle rejectingLedger = spy(ledger.currentLedger);
        doThrow(new RejectedExecutionException("Executor is shutting down"))
                .when(rejectingLedger).asyncClose(any(), any());
        ledger.currentLedger = rejectingLedger;
        block("BookKeeper thread", this::runOnBookKeeperThread, new CountDownLatch(1));
        addEntries(ledger, () -> { });
        awaitAddsInFlight(ledger, ADDS);

        CompletableFuture<Void> closed = closeAsync(ledger);

        assertThat(closed).as("close").failsWithin(10, TimeUnit.SECONDS)
                .withThrowableThat().withRootCauseInstanceOf(RejectedExecutionException.class);
        assertThat(failed).as("adds that the close failed").hasSize(ADDS);
    }

    @Test(timeOut = 30000)
    public void closeFailsTheAddsBehindOneWhoseCallbackThrows() throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        CompletableFuture<Void> closed = closeWithOneAddInFlightAndTheOthersUnsent(ledger, () -> {
            throw new IllegalStateException("from the callback of a failed add");
        });
        closed.get(10, TimeUnit.SECONDS);

        assertThat(failed).as("adds that the close failed").hasSize(ADDS - 1);
    }

    @Test(timeOut = 30000)
    public void closeCompletesTheAddsThatBookKeeperAcknowledgesBeforeItClosesTheLedger() throws Exception {
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(factory);
        CountDownLatch releaseBookKeeper = new CountDownLatch(1);
        block("BookKeeper thread", this::runOnBookKeeperThread, releaseBookKeeper);
        addEntries(ledger, () -> { });
        awaitAddsInFlight(ledger, ADDS);

        CompletableFuture<Void> closed = closeAsync(ledger);
        releaseBookKeeper.countDown();
        closed.get(10, TimeUnit.SECONDS);

        assertAllAddsCompleted(ledger);
    }

    /**
     * A broker that shuts down without unloading its topics stops the cache eviction before it closes the managed
     * ledgers, while a consumer keeps the cursor active.
     */
    @Test(timeOut = 30000)
    public void factoryShutdownCompletesTheAcknowledgedAddThatFillsTheCache() throws Exception {
        ManagedLedgerFactoryConfig config = new ManagedLedgerFactoryConfig();
        config.setMaxCacheSize(1024 * 1024);
        config.setNumManagedLedgerSchedulerThreads(1);
        ManagedLedgerFactoryImpl smallCacheFactory = new ManagedLedgerFactoryImpl(metadataStore, bkc, config);
        ManagedLedgerImpl ledger = openLedgerOffTheBookKeeperThread(smallCacheFactory, new ManagedLedgerConfig());
        ledger.openCursor("cursor").setActive();
        CountDownLatch releaseBookKeeper = new CountDownLatch(1);
        block("BookKeeper thread", this::runOnBookKeeperThread, releaseBookKeeper);
        ledger.asyncAddEntry(new byte[1100 * 1024], recordResult(() -> { }), null);
        awaitAddsInFlight(ledger, 1);
        // The shutdown closes the managed ledger on the scheduler: the add completes before that, with the cache
        // eviction already stopped
        CountDownLatch releaseScheduler = new CountDownLatch(1);
        block("factory scheduler", smallCacheFactory.scheduledExecutor::execute, releaseScheduler);

        CompletableFuture<Void> shutdown = smallCacheFactory.shutdownAsync();
        releaseBookKeeper.countDown();
        Awaitility.await().untilAsserted(() -> assertThat(completed).as("completed adds").hasSize(1));
        releaseScheduler.countDown();
        shutdown.get(10, TimeUnit.SECONDS);

        assertThat(failed).as("adds that failed although BookKeeper acknowledged them").isEmpty();
    }

    /**
     * The managed ledger executor must not be the thread that the mock BookKeeper runs on, so that blocking one of
     * the two leaves the other running.
     */
    private ManagedLedgerImpl openLedgerOffTheBookKeeperThread(ManagedLedgerFactoryImpl factory) throws Exception {
        return openLedgerOffTheBookKeeperThread(factory, initManagedLedgerConfig(new ManagedLedgerConfig()));
    }

    private static List<Runnable> holdFullLedgerClose(ManagedLedgerImpl ledger) {
        ledger.getConfig().setMaxEntriesPerLedger(1);
        LedgerHandle fullLedger = spy(ledger.currentLedger);
        List<Runnable> closeCallbacks = new CopyOnWriteArrayList<>();
        doAnswer(invocation -> {
            AsyncCallback.CloseCallback callback = invocation.getArgument(0);
            Object ctx = invocation.getArgument(1);
            closeCallbacks.add(() -> callback.closeComplete(BKException.Code.OK, fullLedger, ctx));
            return null;
        }).when(fullLedger).asyncClose(any(), any());
        ledger.currentLedger = fullLedger;
        return closeCallbacks;
    }

    private ManagedLedgerImpl openLedgerOffTheBookKeeperThread(ManagedLedgerFactoryImpl factory,
                                                               ManagedLedgerConfig config) throws Exception {
        for (int i = 0;; i++) {
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("close-with-pending-adds-" + i, config);
            Thread ledgerThread = CompletableFuture.supplyAsync(Thread::currentThread, ledger.getExecutor())
                    .get(10, TimeUnit.SECONDS);
            if (ledgerThread != bookKeeperThread) {
                return ledger;
            }
        }
    }

    /**
     * The mock BookKeeper runs every operation and callback on one thread, in the order of the requests: the task
     * runs after the requests made before this call are answered.
     */
    private void runOnBookKeeperThread(Runnable task) {
        bkc.asyncCreateLedger(1, 1, 1, DigestType.CRC32C, new byte[0], (rc, lh, ctx) -> task.run(), null,
                Collections.emptyMap());
    }

    private void block(String threadName, Consumer<Runnable> thread, CountDownLatch release)
            throws InterruptedException {
        blockedThreads.add(release);
        CountDownLatch blocked = new CountDownLatch(1);
        thread.accept(() -> {
            blocked.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(blocked.await(10, TimeUnit.SECONDS)).as("%s is blocked", threadName).isTrue();
    }

    /**
     * Adds the entries, and returns when BookKeeper has acknowledged them and their completions wait on the blocked
     * managed ledger executor.
     */
    private void holdAcknowledgedAddsOnTheExecutor(ManagedLedgerImpl ledger, CountDownLatch releaseExecutor,
                                                   Runnable onFailure) throws Exception {
        CountDownLatch releaseBookKeeper = new CountDownLatch(1);
        block("BookKeeper thread", this::runOnBookKeeperThread, releaseBookKeeper);
        addEntries(ledger, onFailure);
        awaitAddsInFlight(ledger, ADDS);
        block("managed ledger executor", ledger.getExecutor()::execute, releaseExecutor);
        releaseBookKeeper.countDown();
        // BookKeeper runs this after it acknowledged the adds
        CompletableFuture<Void> acknowledged = new CompletableFuture<>();
        runOnBookKeeperThread(() -> acknowledged.complete(null));
        acknowledged.get(10, TimeUnit.SECONDS);
        assertThat(ledger.getPendingAddEntriesCount()).as("adds whose completion waits").isEqualTo(ADDS);
    }

    /**
     * The first add fills the ledger and is in flight when the close starts. The other adds wait for the next ledger,
     * so the close fails them.
     */
    private CompletableFuture<Void> closeWithOneAddInFlightAndTheOthersUnsent(ManagedLedgerImpl ledger,
                                                                            Runnable onFailure) throws Exception {
        ledger.getConfig().setMaxEntriesPerLedger(1);
        CountDownLatch releaseBookKeeper = new CountDownLatch(1);
        block("BookKeeper thread", this::runOnBookKeeperThread, releaseBookKeeper);
        addEntries(ledger, onFailure);
        awaitAddsInFlight(ledger, ADDS);
        CompletableFuture<Void> closed = closeAsync(ledger);
        releaseBookKeeper.countDown();
        return closed;
    }

    private void addEntries(ManagedLedgerImpl ledger, Runnable onFailure) {
        AddEntryCallback callback = recordResult(onFailure);
        for (int i = 0; i < ADDS; i++) {
            ledger.asyncAddEntry(("entry-" + i).getBytes(), callback, null);
        }
    }

    private AddEntryCallback recordResult(Runnable onFailure) {
        return new AddEntryCallback() {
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
    }

    private AddEntryCallback recordEvent(List<String> events, String name) {
        return new AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                events.add(name + "-complete");
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                events.add(name + "-failed");
            }
        };
    }

    private static void awaitAddsInFlight(ManagedLedgerImpl ledger, int adds) {
        Awaitility.await().untilAsserted(() -> assertThat(ledger.getPendingAddEntriesCount())
                .as("adds in flight").isEqualTo(adds));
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

    private static CompletableFuture<Void> terminateAsync(ManagedLedgerImpl ledger) {
        CompletableFuture<Void> terminated = new CompletableFuture<>();
        ledger.asyncTerminate(new TerminateCallback() {
            @Override
            public void terminateComplete(Position lastCommittedPosition, Object ctx) {
                terminated.complete(null);
            }

            @Override
            public void terminateFailed(ManagedLedgerException exception, Object ctx) {
                terminated.completeExceptionally(exception);
            }
        }, null);
        return terminated;
    }

    private void assertAllAddsCompleted(ManagedLedgerImpl ledger) {
        assertThat(failed).as("adds that failed although BookKeeper acknowledged them").isEmpty();
        long ledgerId = ledger.currentLedger.getId();
        assertThat(completed).as("positions of the completed adds").containsExactlyElementsOf(
                LongStream.range(0, ADDS).mapToObj(entryId -> PositionFactory.create(ledgerId, entryId)).toList());
    }
}
