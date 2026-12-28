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
package org.apache.pulsar.broker.transaction.buffer.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.ListeningScheduledExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.HashedWheelTimer;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService.ReferenceCountedWriter;
import org.apache.pulsar.broker.service.TransactionBufferSnapshotServiceFactory;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.broker.transaction.buffer.metadata.TransactionBufferSnapshot;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TopicTransactionBufferAbortQueueTest {

    /**
     * An abort must wait for queued data even when recovery completes before the first snapshot starts.
     */
    @Test(timeOut = 15_000)
    public void testAbortSeesDataQueuedBeforeNoSnapshotTransition() throws Exception {
        try (TestContext context = new TestContext(true, false)) {
            ByteBuf data = context.data();
            CompletableFuture<Position> append = context.append(data);
            // Pause the append recovery continuation before NoSnapshot -> FirstSnapshotting. Recovery is already
            // complete, so abort's continuation can run now even though the queued append has not resumed.
            context.recovery.complete(null);
            assertThat(context.transitionReached.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(context.buffer.getState()).isEqualTo(TopicTransactionBufferState.State.NoSnapshot);
            CompletableFuture<Void> abort = context.buffer.abortTxn(context.txnID, -1);
            assertThat(abort).as("NoSnapshot with queued data must not discard abort").isNotDone();
            context.releaseTransition.countDown();
            context.awaitExecutorsIdle();
            context.snapshot.complete(null);

            append.get(5, TimeUnit.SECONDS);
            abort.get(5, TimeUnit.SECONDS);
            context.assertAborted(data);
        }
    }

    /**
     * Data admitted before recovery finishes must still be rejected if recovery discovers its transaction aborted.
     */
    @Test(timeOut = 15_000)
    public void testRecoveryRejectsQueuedDataForRecoveredAbort() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            assertThat(context.buffer.checkIfInitializing()).isTrue();
            ByteBuf data = context.data();
            CompletableFuture<Position> append = context.append(data);
            assertThat(append).isNotDone();

            // Model a transaction's abort becoming visible as snapshot recovery populates the processor.
            // It was unknown at admission, so the queued write must check the recovered filtering state.
            context.aborted.add(context.txnID);
            context.finishRecovery();
            context.snapshot.complete(null);

            assertThatThrownBy(() -> append.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
            context.awaitExecutorsIdle();
            assertThat(context.writes).isEmpty();
            assertThat(context.buffer.isTxnAborted(context.txnID, null)).isTrue();
            assertThat(context.buffer.isTxnOngoing(context.txnID)).isFalse();
            assertThat(data.refCnt()).isZero();
        }
    }

    /**
     * An abort marker must follow queued data even when the buffer is Ready but its queue has not been flushed.
     */
    @Test(timeOut = 15_000)
    public void testReadyBeforeFlushDoesNotLetAbortPassData() throws Exception {
        try (TestContext context = new TestContext(false, true)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> append = context.append(data);
            // takeFirstSnapshot changes state before completing the future that drives the queue flush.
            context.recoveryExecutor.execute(() -> context.snapshot.complete(null));
            assertThat(context.transitionReached.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(context.buffer.getState()).isEqualTo(TopicTransactionBufferState.State.Ready);
            CompletableFuture<Void> abort = context.buffer.abortTxn(context.txnID, -1);
            assertThat(abort).as("Ready still has data waiting to be flushed").isNotDone();
            context.releaseTransition.countDown();

            append.get(5, TimeUnit.SECONDS);
            abort.get(5, TimeUnit.SECONDS);
            // The marker callback completes abort before addEntry() releases the queue's buffer reference.
            // Wait for the background flush to return before asserting that all references have been released.
            context.awaitExecutorsIdle();
            context.assertAborted(data);
        }
    }

    /**
     * The broker must submit a commit marker after data queued behind the first snapshot.
     */
    @Test(timeOut = 15_000)
    public void testCommitWaitsForQueuedData() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> append = context.append(data);
            CompletableFuture<Void> commit = context.buffer.commitTxn(context.txnID, -1);
            assertThat(commit).isNotDone();
            assertThat(context.writes).isEmpty();

            context.snapshot.complete(null);
            append.get(5, TimeUnit.SECONDS);
            commit.get(5, TimeUnit.SECONDS);
            assertThat(context.writes).hasSize(2);
            assertThat(context.writes.getFirst()).isSameAs(data);
            assertThat(context.buffer.isTxnOngoing(context.txnID)).isFalse();
            assertThat(context.buffer.getMaxReadPosition()).isEqualTo(context.lastConfirmed.get());
            assertThat(context.writes).allSatisfy(entry -> assertThat(entry.refCnt()).isZero());
        }
    }

    /**
     * A failed first snapshot must fail both the queued publish and abort, without writes or buffer leaks.
     */
    @Test(timeOut = 15_000)
    public void testFirstSnapshotFailureFailsQueuedAbort() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> append = context.append(data);
            CompletableFuture<Void> abort = context.buffer.abortTxn(context.txnID, -1);
            assertThat(abort).isNotDone();
            IllegalStateException failure = new IllegalStateException("first snapshot failed");
            context.snapshot.completeExceptionally(failure);

            assertThatThrownBy(() -> append.get(5, TimeUnit.SECONDS)).hasCause(failure);
            assertThatThrownBy(() -> abort.get(5, TimeUnit.SECONDS)).hasRootCause(failure);
            assertThat(context.writes).isEmpty();
            assertThat(context.buffer.checkIfReady()).isFalse();
            assertThat(context.buffer.isTxnAborted(context.txnID, null)).isFalse();
            assertThat(data.refCnt()).isZero();
            assertThat(context.marker.get().refCnt()).isZero();
        }
    }

    /**
     * A real single-snapshot writer failure must fail queued transaction data and end markers, then close the topic.
     * No queued entry may reach the ledger, and each retained buffer must be released.
     */
    @Test(timeOut = 15_000)
    public void testSingleSnapshotWriteFailureFailsQueueAndClosesTopic() throws Exception {
        CompletableFuture<MessageId> snapshotWrite = new CompletableFuture<>();
        try (TestContext context = new TestContext(false, false, snapshotWrite)) {
            context.buffer.checkIfTBRecoverCompletely().get(5, TimeUnit.SECONDS);
            ByteBuf data = context.data();
            CompletableFuture<Position> append = context.append(data);
            CompletableFuture<Void> abort = context.buffer.abortTxn(context.txnID, -1);
            CompletableFuture<Void> commit = context.buffer.commitTxn(new TxnID(1, 2), -1);
            IllegalStateException failure = new IllegalStateException("snapshot writer failed");
            snapshotWrite.completeExceptionally(failure);

            assertThatThrownBy(() -> append.get(5, TimeUnit.SECONDS)).hasRootCause(failure);
            assertThatThrownBy(() -> abort.get(5, TimeUnit.SECONDS)).hasRootCause(failure);
            assertThatThrownBy(() -> commit.get(5, TimeUnit.SECONDS)).hasRootCause(failure);
            context.awaitExecutorsIdle();
            verify(context.topic).close(true);
            assertThat(context.writes).isEmpty();
            assertThat(data.refCnt()).isZero();
            assertThat(context.marker.get().refCnt()).isZero();
        }
    }

    /**
     * Closing must fail queued publishes and aborts, release their buffers, and reject subsequent aborts.
     */
    @Test(timeOut = 15_000)
    public void testCloseFailsQueuedAbortAndReleasesData() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> append = context.append(data);
            CompletableFuture<Void> abort = context.buffer.abortTxn(context.txnID, -1);
            assertThat(abort).isNotDone();
            context.buffer.closeAsync().get(5, TimeUnit.SECONDS);

            assertThat(append).isCompletedExceptionally();
            assertThat(abort).isCompletedExceptionally();
            assertThat(context.writes).isEmpty();
            assertThat(data.refCnt()).isZero();
            assertThat(context.marker.get().refCnt()).isZero();

            // Closing drained the queue; a later abort must fail without reaching marker submission.
            context.marker.set(null);
            CompletableFuture<Void> laterAbort = context.buffer.abortTxn(context.txnID, -1);
            assertThatThrownBy(() -> laterAbort.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
            assertThat(context.writes).isEmpty();
            assertThat(context.marker.get()).isNull();
        }
    }

    /**
     * Abort requests must wait for the first snapshot, then submit data before both retry markers.
     * Both aborts must complete, resolve the ongoing transaction, and release all queued buffers.
     */
    @Test(timeOut = 15_000)
    public void testDuplicateAbortDuringFirstSnapshotCompletesAndReleasesBothMarkers() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> append = context.append(data);
            CompletableFuture<Void> firstAbort = context.buffer.abortTxn(context.txnID, -1);
            assertThat(firstAbort).as("abort must not acknowledge before its marker is stored").isNotDone();
            assertThat(append).isNotDone();
            assertThat(context.writes).isEmpty();
            ByteBuf firstMarker = context.marker.get();
            CompletableFuture<Void> secondAbort = context.buffer.abortTxn(context.txnID, -1);
            ByteBuf secondMarker = context.marker.get();
            assertThat(firstAbort).isNotDone();
            assertThat(secondAbort).isNotDone();
            assertThat(secondMarker).isNotSameAs(firstMarker);

            context.snapshot.complete(null);
            CompletableFuture.allOf(append, firstAbort, secondAbort).get(5, TimeUnit.SECONDS);
            assertThat(append.get(5, TimeUnit.SECONDS)).isEqualTo(PositionFactory.create(1, 1));

            assertThat(context.writes).hasSize(3);
            assertThat(context.writes.get(0)).isSameAs(data);
            assertThat(context.writes.get(1)).isSameAs(firstMarker);
            assertThat(context.writes.get(2)).isSameAs(secondMarker);
            assertThat(context.buffer.getMaxReadPosition()).isEqualTo(context.lastConfirmed.get());
            assertThat(context.buffer.isTxnOngoing(context.txnID)).isFalse();
            assertThat(context.buffer.isTxnAborted(context.txnID, null)).isTrue();
            assertThat(data.refCnt()).isZero();
            assertThat(firstMarker.refCnt()).isZero();
            assertThat(secondMarker.refCnt()).isZero();
        }
    }

    /**
     * A send arriving after the abort is queued must fail, while earlier data still drains before the marker.
     * Successful abort completion must not reopen the transaction to further sends.
     */
    @Test(timeOut = 15_000)
    public void testAbortRejectsLateSendsWithoutRejectingEarlierQueuedData() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> append = context.append(data);
            CompletableFuture<Void> abort = context.buffer.abortTxn(context.txnID, -1);
            assertThat(abort).isNotDone();

            // This models a send already in flight when the coordinator times out, reaching the buffer
            // only after its abort marker has been admitted. The low-water mark does not cover this ID.
            ByteBuf lateData = context.data();
            CompletableFuture<Position> lateAppend = context.append(lateData);
            context.snapshot.complete(null);
            append.get(5, TimeUnit.SECONDS);
            abort.get(5, TimeUnit.SECONDS);
            assertThatThrownBy(() -> lateAppend.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
            context.assertAborted(data);
            assertThat(lateData.refCnt()).isZero();

            ByteBuf afterAbortData = context.data();
            CompletableFuture<Position> afterAbortAppend = context.append(afterAbortData);
            assertThatThrownBy(() -> afterAbortAppend.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
            assertThat(context.writes).hasSize(2);
            assertThat(afterAbortData.refCnt()).isZero();
        }
    }

    @DataProvider
    public Object[][] finalAbortOutcomes() {
        return new Object[][] {{true}, {false}};
    }

    /**
     * Failed callbacks must not reopen an aborted transaction: a marker can have been stored before a write error.
     * The fence must survive retries, filtering-index trimming, and handoff to the coordinator low-water mark.
     */
    @Test(dataProvider = "finalAbortOutcomes", timeOut = 15_000)
    public void testAbortFenceFollowsAllPendingMarkerOutcomes(boolean lastMarkerSucceeds) throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            CompletableFuture<Position> append = context.append(context.data());
            context.snapshot.complete(null);
            append.get(5, TimeUnit.SECONDS);
            context.deferMarkerCallbacks();
            CompletableFuture<Void> firstAbort = context.buffer.abortTxn(context.txnID, -1);
            CompletableFuture<Void> lastAbort = context.buffer.abortTxn(context.txnID, -1);
            assertThat(context.markerCallbacks).hasSize(2);
            ManagedLedgerException failure = new ManagedLedgerException("marker write failed");

            context.markerCallbacks.getFirst().complete(failure);
            assertThatThrownBy(() -> firstAbort.get(5, TimeUnit.SECONDS)).hasRootCause(failure);
            assertThat(lastAbort).isNotDone();
            context.assertSendRejected();

            context.markerCallbacks.getLast().complete(lastMarkerSucceeds ? null : failure);
            if (lastMarkerSucceeds) {
                lastAbort.get(5, TimeUnit.SECONDS);
                context.aborted.clear();
                // Retention may clear the filtering index before the TC's low-water mark covers this ID.
                assertThat(context.buffer.isTxnAborted(context.txnID, null)).isFalse();
                context.assertSendRejected();
                CompletableFuture<Void> commit = context.buffer.commitTxn(new TxnID(1, 2), 1);
                assertThat(context.markerCallbacks).hasSize(3);
                context.markerCallbacks.getLast().complete(null);
                commit.get(5, TimeUnit.SECONDS);
                context.assertSendRejected();
            } else {
                assertThatThrownBy(() -> lastAbort.get(5, TimeUnit.SECONDS)).hasRootCause(failure);
                context.assertSendRejected();
                CompletableFuture<Void> retry = context.buffer.abortTxn(context.txnID, -1);
                assertThat(context.markerCallbacks).hasSize(3);
                context.markerCallbacks.getLast().complete(null);
                retry.get(5, TimeUnit.SECONDS);
                context.assertSendRejected();
            }
            context.awaitExecutorsIdle();
            assertThat(context.writes).allSatisfy(data -> assertThat(data.refCnt()).isZero());
        }
    }

    /**
     * Canceling a caller's future must not release a marker's reservation while the write is still pending.
     */
    @Test(timeOut = 15_000)
    public void testCancelingAbortFutureDoesNotReleasePendingFence() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            CompletableFuture<Position> append = context.append(context.data());
            context.snapshot.complete(null);
            append.get(5, TimeUnit.SECONDS);
            context.deferMarkerCallbacks();
            CompletableFuture<Void> abort = context.buffer.abortTxn(context.txnID, -1);
            assertThat(context.markerCallbacks).hasSize(1);
            assertThat(abort.cancel(false)).isTrue();
            context.assertSendRejected();

            context.markerCallbacks.getFirst().complete(null);
            context.awaitExecutorsIdle();
            assertThat(abort).isCancelled();
            assertThat(context.buffer.isTxnAborted(context.txnID, null)).isTrue();
            context.assertSendRejected();
            assertThat(context.writes).allSatisfy(data -> assertThat(data.refCnt()).isZero());
        }
    }

    /**
     * An empty topic's successful no-op abort must still reject that transaction's delayed first send.
     */
    @Test(timeOut = 15_000)
    public void testNoSnapshotNoOpAbortFencesDelayedFirstSend() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            context.buffer.abortTxn(context.txnID, -1).get(5, TimeUnit.SECONDS);
            assertThat(context.buffer.checkIfNoSnapshot()).isTrue();
            assertThat(context.writes).isEmpty();
            context.assertSendRejected();
            // A newer coordinator watermark may reclaim the reservation, but must keep rejecting the ID.
            context.buffer.abortTxn(new TxnID(1, 2), 1).get(5, TimeUnit.SECONDS);
            context.assertSendRejected();
            assertThat(context.writes).isEmpty();
        }
    }

    /**
     * A failed first snapshot between the initial abort check and submission must reject the marker,
     * even when the ledger itself would still accept it.
     */
    @Test(timeOut = 15_000)
    public void testFirstSnapshotFailureBetweenAbortAdmissionAndMarkerSubmission() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> append = context.append(data);
            CountDownLatch admitted = new CountDownLatch(1);
            CountDownLatch submitMarker = new CountDownLatch(1);
            context.beforeMarkerSubmit.set(() -> {
                admitted.countDown();
                await(submitMarker);
            });
            CompletableFuture<Void> abort = CompletableFuture.supplyAsync(() ->
                    context.buffer.abortTxn(context.txnID, -1), context.transactionExecutor)
                    .thenCompose(future -> future);
            IllegalStateException failure = new IllegalStateException("first snapshot failed before marker submission");
            try {
                assertThat(admitted.await(5, TimeUnit.SECONDS)).isTrue();
                context.snapshot.completeExceptionally(failure);
                assertThatThrownBy(() -> append.get(5, TimeUnit.SECONDS)).hasCause(failure);
            } finally {
                submitMarker.countDown();
            }

            assertThatThrownBy(() -> abort.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
            context.awaitExecutorsIdle();
            assertThat(context.writes).isEmpty();
            assertThat(context.buffer.isTxnAborted(context.txnID, null)).isFalse();
            assertThat(context.buffer.checkIfReady()).isFalse();
            assertThat(data.refCnt()).isZero();
            assertThat(context.marker.get().refCnt()).isZero();
        }
    }

    /**
     * Closing after the initial abort check must reject its marker without relying on the ledger being closed.
     */
    @Test(timeOut = 15_000)
    public void testCloseBetweenAbortAdmissionAndMarkerSubmission() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> append = context.append(data);
            CountDownLatch admitted = new CountDownLatch(1);
            CountDownLatch submitMarker = new CountDownLatch(1);
            context.beforeMarkerSubmit.set(() -> {
                admitted.countDown();
                await(submitMarker);
            });
            CompletableFuture<Void> abort = CompletableFuture.supplyAsync(() ->
                    context.buffer.abortTxn(context.txnID, -1), context.transactionExecutor)
                    .thenCompose(future -> future);
            try {
                assertThat(admitted.await(5, TimeUnit.SECONDS)).isTrue();
                context.buffer.closeAsync().get(5, TimeUnit.SECONDS);
            } finally {
                submitMarker.countDown();
            }
            assertThatThrownBy(() -> abort.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
            assertThat(append).isCompletedExceptionally();
            context.awaitExecutorsIdle();
            assertThat(data.refCnt()).isZero();
            assertThat(context.marker.get().refCnt()).isZero();
            assertThat(context.writes).isEmpty();
            assertThat(context.buffer.isTxnAborted(context.txnID, null)).isFalse();
        }
    }

    /**
     * A flush failure closing the topic must not deadlock with concurrent commit and low-water-mark cleanup.
     * Queued futures must terminate and their buffers must be released.
     */
    @Test(timeOut = 15_000)
    public void testFlushFailureClosingTopicCompetesWithLowWaterMarkCleanup() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            // Keep a commit already submitted to the ledger in flight while the first snapshot queues data.
            context.deferMarkerCallbacks();
            CompletableFuture<Void> commit = context.buffer.commitTxn(new TxnID(1, 2), 1);
            assertThat(context.markerCallbacks).hasSize(1);
            ByteBuf firstData = context.data();
            ByteBuf failedData = context.data();
            CompletableFuture<Position> firstAppend = context.append(firstData);
            CompletableFuture<Position> failedAppend = context.append(failedData);
            CompletableFuture<Void> queuedAbort = context.buffer.abortTxn(context.txnID, -1);
            CountDownLatch failureCallback = new CountDownLatch(1);
            CountDownLatch lowWaterMarkOwnsBuffer = new CountDownLatch(1);
            CountDownLatch closeStarted = new CountDownLatch(1);
            AtomicInteger submissions = new AtomicInteger();
            doAnswer(invocation -> {
                AsyncCallbacks.AddEntryCallback callback = invocation.getArgument(1);
                if (submissions.incrementAndGet() == 2) {
                    callback.addFailed(new ManagedLedgerException.ManagedLedgerFencedException(), null);
                } else {
                    context.add(invocation.getArgument(0), callback);
                }
                return null;
            }).when(context.ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
            // Mirror the production publish failure chain: the callback runs under the queue monitor,
            // takes the topic monitor and closes the buffer while another completion owns its monitor.
            CompletableFuture<Void> closedOnFailure = failedAppend.handle((position, error) -> {
                assertThat(error).isNotNull();
                synchronized (context.topic) {
                    failureCallback.countDown();
                    await(lowWaterMarkOwnsBuffer);
                    closeStarted.countDown();
                    return context.buffer.closeAsync();
                }
            }).thenCompose(future -> future);
            doAnswer(invocation -> {
                if (Thread.currentThread().getName().equals("abort-low-water-mark-test")) {
                    assertThat(Thread.holdsLock(context.buffer)).isTrue();
                    lowWaterMarkOwnsBuffer.countDown();
                    await(closeStarted);
                }
                Position position = invocation.getArgument(0);
                return PositionFactory.create(position.getLedgerId(), position.getEntryId() - 1);
            }).when(context.ledger).getPreviousPosition(any());
            ExecutorService lowWaterMarkExecutor = Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, "abort-low-water-mark-test");
                thread.setDaemon(true);
                return thread;
            });
            try {
                context.recoveryExecutor.execute(() -> context.snapshot.complete(null));
                assertThat(failureCallback.await(5, TimeUnit.SECONDS)).isTrue();
                CompletableFuture<Void> commitCallback = CompletableFuture.runAsync(
                        () -> context.markerCallbacks.getFirst().complete(null), lowWaterMarkExecutor);
                commit.get(5, TimeUnit.SECONDS);
                commitCallback.get(5, TimeUnit.SECONDS);
                closedOnFailure.get(5, TimeUnit.SECONDS);
                firstAppend.get(5, TimeUnit.SECONDS);
                assertThat(failedAppend).isCompletedExceptionally();
                assertThat(queuedAbort).isCompletedExceptionally();
                context.awaitExecutorsIdle();
                assertThat(context.buffer.checkIfClosed()).isTrue();
                assertThat(firstData.refCnt()).isZero();
                assertThat(failedData.refCnt()).isZero();
                assertThat(context.marker.get().refCnt()).isZero();
            } finally {
                lowWaterMarkOwnsBuffer.countDown();
                closeStarted.countDown();
                lowWaterMarkExecutor.shutdownNow();
                assertThat(lowWaterMarkExecutor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }

    @DataProvider
    public Object[][] remainingFlushTasks() {
        return new Object[][] {{false}, {true}};
    }

    /**
     * A synchronous flush failure must stop admission before notifying callers, without holding the queue lock.
     */
    @Test(dataProvider = "remainingFlushTasks", timeOut = 15_000)
    public void testFlushFailureRejectsRequestsBeforeNotifyingPublish(boolean remainingTasks) throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> publish = context.append(data);
            ByteBuf queuedData = context.data();
            CompletableFuture<Position> queuedPublish = remainingTasks ? context.append(queuedData) : null;
            if (!remainingTasks) {
                queuedData.release();
            }
            CompletableFuture<Void> queuedAbort = remainingTasks ? context.buffer.abortTxn(context.txnID, -1) : null;
            CountDownLatch failureNotified = new CountDownLatch(1);
            CountDownLatch finishNotification = new CountDownLatch(1);
            IllegalStateException failure = new IllegalStateException("synchronous ledger submission failure");
            publish.whenComplete((position, error) -> {
                failureNotified.countDown();
                await(finishNotification);
            });
            AtomicInteger submissions = new AtomicInteger();
            doAnswer(invocation -> {
                if (submissions.incrementAndGet() == 1) {
                    throw failure;
                }
                context.add(invocation.getArgument(0), invocation.getArgument(1));
                return null;
            }).when(context.ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
            context.recoveryExecutor.execute(() -> context.snapshot.complete(null));
            try {
                assertThat(failureNotified.await(5, TimeUnit.SECONDS)).isTrue();
                // A competing thread must observe the failure even while the original notification is blocked.
                context.transactionExecutor.submit(() -> {
                    assertThatThrownBy(() -> context.append(context.data()).get(5, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
                    assertThatThrownBy(() -> context.buffer.abortTxn(context.txnID, -1).get(5, TimeUnit.SECONDS))
                            .hasRootCause(failure);
                    assertThatThrownBy(() -> context.buffer.commitTxn(context.txnID, -1).get(5, TimeUnit.SECONDS))
                            .hasRootCause(failure);
                }).get(5, TimeUnit.SECONDS);
                assertThat(context.writes).isEmpty();
            } finally {
                finishNotification.countDown();
            }
            context.awaitExecutorsIdle();
            assertThatThrownBy(() -> publish.get(5, TimeUnit.SECONDS)).hasCause(failure);
            if (remainingTasks) {
                assertThatThrownBy(() -> queuedPublish.get(5, TimeUnit.SECONDS)).hasCause(failure);
                assertThatThrownBy(() -> queuedAbort.get(5, TimeUnit.SECONDS)).hasRootCause(failure);
                assertThat(context.marker.get().refCnt()).isZero();
            }
            assertThat(data.refCnt()).isZero();
            assertThat(queuedData.refCnt()).isZero();
        }
    }

    /**
     * A buffer that stops admitting transactions after a flush failure must close its topic so it can be reloaded.
     */
    @Test(timeOut = 15_000)
    public void testFlushFailureClosesTopic() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> publish = context.append(data);
            IllegalStateException failure = new IllegalStateException("synchronous ledger submission failure");
            doAnswer(invocation -> {
                throw failure;
            }).when(context.ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
            doAnswer(invocation -> context.buffer.closeAsync()).when(context.topic).close(true);

            context.snapshot.complete(null);
            context.awaitExecutorsIdle();

            assertThatThrownBy(() -> publish.get(5, TimeUnit.SECONDS)).hasCause(failure);
            verify(context.topic).close(true);
            assertThat(context.buffer.checkIfClosed()).isTrue();
            assertThat(data.refCnt()).isZero();
        }
    }

    /**
     * Rejected close scheduling must not strand the tasks already detached from the publish queue.
     */
    @Test(timeOut = 15_000)
    public void testFlushFailureReleasesTasksWhenCloseSchedulingIsRejected() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            ByteBuf queuedData = context.data();
            CompletableFuture<Position> publish = context.append(data);
            CompletableFuture<Position> queuedPublish = context.append(queuedData);
            CompletableFuture<Void> abort = context.buffer.abortTxn(context.txnID, -1);
            IllegalStateException failure = new IllegalStateException("synchronous ledger submission failure");
            doAnswer(invocation -> {
                throw failure;
            }).when(context.ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
            context.transactionExecutor.shutdown();
            assertThat(context.transactionExecutor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();

            context.snapshot.complete(null);

            assertThatThrownBy(() -> publish.get(5, TimeUnit.SECONDS)).hasCause(failure);
            assertThatThrownBy(() -> queuedPublish.get(5, TimeUnit.SECONDS)).hasCause(failure);
            assertThatThrownBy(() -> abort.get(5, TimeUnit.SECONDS)).hasRootCause(failure);
            assertThat(data.refCnt()).isZero();
            assertThat(queuedData.refCnt()).isZero();
            assertThat(context.marker.get().refCnt()).isZero();
        }
    }

    /**
     * A throwing failure callback must not prevent the remaining detached tasks from releasing their buffers.
     */
    @Test(timeOut = 15_000)
    public void testFlushFailureContinuesAfterNotificationThrows() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> publish = context.append(data);
            ByteBuf plainData = context.data();
            AsyncCallbacks.AddEntryCallback callback = mock(AsyncCallbacks.AddEntryCallback.class);
            doAnswer(invocation -> {
                throw new IllegalStateException("failure callback threw");
            }).when(callback).addFailed(any(), any());
            try {
                context.buffer.addEntryInPublishOrder(context.ledger, plainData, 1, callback, null);
            } finally {
                plainData.release();
            }
            ByteBuf queuedData = context.data();
            CompletableFuture<Position> queuedPublish = context.append(queuedData);
            IllegalStateException failure = new IllegalStateException("synchronous ledger submission failure");
            doAnswer(invocation -> {
                throw failure;
            }).when(context.ledger).asyncAddEntry(any(ByteBuf.class), any(), any());

            context.snapshot.complete(null);

            assertThatThrownBy(() -> publish.get(5, TimeUnit.SECONDS)).hasCause(failure);
            assertThatThrownBy(() -> queuedPublish.get(5, TimeUnit.SECONDS)).hasCause(failure);
            verify(callback).addFailed(any(), any());
            assertThat(data.refCnt()).isZero();
            assertThat(plainData.refCnt()).isZero();
            assertThat(queuedData.refCnt()).isZero();
        }
    }

    /**
     * Ledger handover rejection must notify outside the queue monitor: a topic failure callback can
     * race a close that already owns the topic lock and is waiting for the queue monitor.
     */
    @Test(timeOut = 15_000)
    public void testQueuedEntrySubmissionFailureDoesNotDeadlockWithClose() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> publish = context.append(data);
            ByteBuf plainData = context.data();
            CompletableFuture<Void> notified = new CompletableFuture<>();
            CountDownLatch topicLocked = new CountDownLatch(1);
            CountDownLatch ledgerSubmission = new CountDownLatch(1);
            // Use an interruptible stand-in for the topic monitor so even a genuine lock cycle
            // on the unpatched implementation can be broken without leaking test threads.
            ReentrantLock topicLock = new ReentrantLock();
            AsyncCallbacks.AddEntryCallback callback = mock(AsyncCallbacks.AddEntryCallback.class);
            doAnswer(invocation -> {
                topicLock.lockInterruptibly();
                try {
                    notified.complete(null);
                } finally {
                    topicLock.unlock();
                }
                return null;
            }).when(callback).addFailed(any(), any());
            try {
                context.buffer.addEntryInPublishOrder(context.ledger, plainData, 1, callback, null);
            } finally {
                plainData.release();
            }
            IllegalStateException failure = new IllegalStateException("ledger handover rejected");
            doAnswer(invocation -> {
                await(topicLocked);
                ledgerSubmission.countDown();
                throw failure;
            }).when(context.ledger).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
            AtomicReference<Throwable> threadFailure = new AtomicReference<>();
            Thread closer = new Thread(() -> {
                topicLock.lock();
                try {
                    topicLocked.countDown();
                    await(ledgerSubmission);
                    context.buffer.closeAsync().get(5, TimeUnit.SECONDS);
                } catch (Throwable error) {
                    threadFailure.compareAndSet(null, error);
                } finally {
                    topicLock.unlock();
                }
            }, "queued-entry-close");
            Thread flusher = new Thread(() -> {
                try {
                    context.snapshot.complete(null);
                } catch (Throwable error) {
                    threadFailure.compareAndSet(null, error);
                }
            }, "queued-entry-flush");
            ThreadMXBean threads = ManagementFactory.getThreadMXBean();
            try {
                closer.start();
                flusher.start();
                Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                        notified.isDone() || threads.findDeadlockedThreads() != null);
                long[] deadlocked = threads.findDeadlockedThreads();
                assertThat(deadlocked).as("close and submission failure must not form a lock cycle").isNull();
                notified.get(5, TimeUnit.SECONDS);
            } finally {
                // lockInterruptibly lets the failure callback relinquish the queue monitor on RED.
                flusher.interrupt();
                closer.join(5_000);
                flusher.join(5_000);
                assertThat(closer.isAlive()).isFalse();
                assertThat(flusher.isAlive()).isFalse();
            }
            assertThat(threadFailure.get()).isNull();
            publish.get(5, TimeUnit.SECONDS);
            verify(callback).addFailed(any(), any());
            assertThat(context.buffer.checkIfClosed()).isTrue();
            assertThat(data.refCnt()).isZero();
            assertThat(plainData.refCnt()).isZero();
        }
    }

    /**
     * A user callback throwing during close must not strand the remaining publishes or abort markers.
     */
    @Test(timeOut = 15_000)
    public void testCloseContinuesAfterFailureNotificationThrows() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> publish = context.append(data);
            ByteBuf plainData = context.data();
            AsyncCallbacks.AddEntryCallback callback = mock(AsyncCallbacks.AddEntryCallback.class);
            doAnswer(invocation -> {
                throw new IllegalStateException("failure callback threw");
            }).when(callback).addFailed(any(), any());
            try {
                context.buffer.addEntryInPublishOrder(context.ledger, plainData, 1, callback, null);
            } finally {
                plainData.release();
            }
            ByteBuf queuedData = context.data();
            CompletableFuture<Position> queuedPublish = context.append(queuedData);
            CompletableFuture<Void> abort = context.buffer.abortTxn(context.txnID, -1);
            try {
                context.buffer.closeAsync().get(5, TimeUnit.SECONDS);
                verify(callback).addFailed(any(), any());
                assertThat(publish).isCompletedExceptionally();
                assertThat(queuedPublish).isCompletedExceptionally();
                assertThat(abort).isCompletedExceptionally();
                assertThat(data.refCnt()).isZero();
                assertThat(plainData.refCnt()).isZero();
                assertThat(queuedData.refCnt()).isZero();
                assertThat(context.marker.get().refCnt()).isZero();
                context.buffer.closeAsync().get(5, TimeUnit.SECONDS);
            } finally {
                // On RED, finish the first snapshot so the stranded tasks release their buffers.
                context.snapshot.complete(null);
            }
        }
    }

    /**
     * While a close notification is blocked, competing requests must observe closure without waiting for it.
     */
    @Test(timeOut = 15_000)
    public void testCloseNotifiesOutsidePublishQueueLock() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            CompletableFuture<Position> publish = context.append(context.data());
            ByteBuf plainData = context.data();
            CountDownLatch notificationStarted = new CountDownLatch(1);
            CountDownLatch finishNotification = new CountDownLatch(1);
            AsyncCallbacks.AddEntryCallback callback = mock(AsyncCallbacks.AddEntryCallback.class);
            doAnswer(invocation -> {
                notificationStarted.countDown();
                await(finishNotification);
                return null;
            }).when(callback).addFailed(any(), any());
            try {
                context.buffer.addEntryInPublishOrder(context.ledger, plainData, 1, callback, null);
            } finally {
                plainData.release();
            }
            CompletableFuture<Void> close = CompletableFuture.runAsync(
                    () -> context.buffer.closeAsync().join(), context.recoveryExecutor);
            try {
                assertThat(notificationStarted.await(5, TimeUnit.SECONDS)).isTrue();
                context.transactionExecutor.submit(() -> {
                    context.buffer.closeAsync().get(5, TimeUnit.SECONDS);
                    assertThatThrownBy(() -> context.append(context.data()).get(5, TimeUnit.SECONDS))
                            .hasRootCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
                    return null;
                }).get(1, TimeUnit.SECONDS);
            } finally {
                finishNotification.countDown();
                close.get(5, TimeUnit.SECONDS);
            }
            context.awaitExecutorsIdle();
            assertThat(publish).isCompletedExceptionally();
            assertThat(plainData.refCnt()).isZero();
        }
    }

    /**
     * Synchronous failure of a queued plain publish must fail the detached suffix even if its callback
     * throws. Every retained buffer, including the failing entry, must be released exactly once.
     */
    @Test(timeOut = 15_000)
    public void testQueuedEntrySubmissionFailureReleasesRemainingTasksWhenCallbackThrows() throws Exception {
        try (TestContext context = new TestContext(false, false)) {
            context.finishRecovery();
            ByteBuf data = context.data();
            CompletableFuture<Position> publish = context.append(data);
            ByteBuf plainData = context.data();
            AsyncCallbacks.AddEntryCallback callback = mock(AsyncCallbacks.AddEntryCallback.class);
            doAnswer(invocation -> {
                throw new IllegalStateException("failure callback threw");
            }).when(callback).addFailed(any(), any());
            try {
                context.buffer.addEntryInPublishOrder(context.ledger, plainData, 1, callback, null);
            } finally {
                plainData.release();
            }
            ByteBuf queuedData = context.data();
            CompletableFuture<Position> queuedPublish = context.append(queuedData);
            CompletableFuture<Void> abort = context.buffer.abortTxn(context.txnID, -1);
            IllegalStateException failure = new IllegalStateException("ledger handover rejected");
            doAnswer(invocation -> {
                throw failure;
            }).when(context.ledger).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
            context.snapshot.complete(null);
            context.awaitExecutorsIdle();

            publish.get(5, TimeUnit.SECONDS);
            assertThatThrownBy(() -> queuedPublish.get(5, TimeUnit.SECONDS)).hasCause(failure);
            assertThatThrownBy(() -> abort.get(5, TimeUnit.SECONDS)).hasRootCause(failure);
            verify(callback).addFailed(any(), any());
            assertThat(context.writes).containsExactly(data);
            assertThat(data.refCnt()).isZero();
            assertThat(plainData.refCnt()).isZero();
            assertThat(queuedData.refCnt()).isZero();
            assertThat(context.marker.get().refCnt()).isZero();
        }
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("concurrent operation did not reach its checkpoint");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new AssertionError(exception);
        }
    }

    private static final class TestContext implements AutoCloseable {
        private final ExecutorService transactionExecutor = Executors.newSingleThreadExecutor();
        private final ListeningScheduledExecutorService recoveryExecutor =
                MoreExecutors.listeningDecorator(Executors.newSingleThreadScheduledExecutor());
        private final CompletableFuture<Position> recovery = new CompletableFuture<>();
        private final CompletableFuture<Void> snapshot = new CompletableFuture<>();
        private final CountDownLatch transitionReached = new CountDownLatch(1);
        private final CountDownLatch releaseTransition = new CountDownLatch(1);
        private final TxnID txnID = new TxnID(1, 1);
        private final List<ByteBuf> writes = new ArrayList<>();
        private final AtomicReference<ByteBuf> marker = new AtomicReference<>();
        private final AtomicReference<Position> lastConfirmed = new AtomicReference<>(PositionFactory.create(1, 0));
        private final Set<TxnID> aborted = ConcurrentHashMap.newKeySet();
        private final List<CompletableFuture<ManagedLedgerException>> markerCallbacks = new ArrayList<>();
        private final TopicTransactionBuffer buffer;
        private final PersistentTopic topic = mock(PersistentTopic.class);
        private final ManagedLedgerImpl ledger = mock(ManagedLedgerImpl.class);
        private final AtomicReference<Runnable> beforeMarkerSubmit = new AtomicReference<>(() -> { });

        private TestContext(boolean pauseFirstSnapshotTransition, boolean pauseReadyTransition) throws Exception {
            this(pauseFirstSnapshotTransition, pauseReadyTransition, null);
        }

        private TestContext(boolean pauseFirstSnapshotTransition, boolean pauseReadyTransition,
                            CompletableFuture<MessageId> snapshotWrite) throws Exception {
            BrokerService broker = mock(BrokerService.class);
            PulsarService pulsar = mock(PulsarService.class);
            ServiceConfiguration configuration = mock(ServiceConfiguration.class);
            ExecutorProvider transactionExecutors = mock(ExecutorProvider.class);
            OrderedScheduler recoveryExecutors = mock(OrderedScheduler.class);
            AbortedTxnProcessor processor = mock(AbortedTxnProcessor.class);
            when(topic.getName()).thenReturn("persistent://public/default/abort-queue");
            when(topic.getBrokerService()).thenReturn(broker);
            when(topic.getManagedLedger()).thenReturn(ledger);
            when(topic.close(true)).thenReturn(CompletableFuture.completedFuture(null));
            when(topic.getMaxReadPositionCallBack())
                    .thenReturn(mock(TopicTransactionBuffer.MaxReadPositionCallBack.class));
            when(broker.getPulsar()).thenReturn(pulsar);
            when(pulsar.getConfiguration()).thenReturn(configuration);
            when(configuration.getTransactionBufferSnapshotMaxTransactionCount()).thenReturn(1000);
            when(configuration.getTransactionBufferSnapshotMinTimeInMillis()).thenReturn(1000);
            when(pulsar.getTransactionTimer()).thenReturn(mock(HashedWheelTimer.class));
            when(pulsar.getTransactionExecutorProvider()).thenReturn(transactionExecutors);
            when(transactionExecutors.getExecutor(any(Object.class))).thenReturn(transactionExecutor);
            when(pulsar.getTransactionSnapshotRecoverExecutorProvider()).thenReturn(recoveryExecutors);
            when(recoveryExecutors.chooseThread(any(Object.class))).thenReturn(recoveryExecutor);
            when(ledger.getLastConfirmedEntry()).thenAnswer(ignored -> lastConfirmed.get());
            when(ledger.getPreviousPosition(any())).thenAnswer(invocation -> {
                Position position = invocation.getArgument(0);
                return PositionFactory.create(position.getLedgerId(), position.getEntryId() - 1);
            });
            when(ledger.getConfig()).thenReturn(new ManagedLedgerConfig());
            when(processor.recoverFromSnapshot()).thenReturn(recovery);
            when(processor.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
            when(processor.takeAbortedTxnsSnapshot(any())).thenReturn(snapshot);
            doAnswer(invocation -> {
                aborted.add(invocation.getArgument(0));
                return null;
            }).when(processor).putAbortedTxnAndPosition(any(), any());
            when(processor.checkAbortedTransaction(any()))
                    .thenAnswer(invocation -> aborted.contains(invocation.getArgument(0)));
            doAnswer(invocation -> {
                add(invocation.getArgument(0), invocation.getArgument(1));
                return null;
            }).when(ledger).asyncAddEntry(any(ByteBuf.class), any(), any());
            doAnswer(invocation -> {
                add(invocation.getArgument(0), invocation.getArgument(2));
                return null;
            }).when(ledger).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
            AbortedTxnProcessor snapshotProcessor = snapshotWrite == null ? processor
                    : singleSnapshotProcessor(pulsar, snapshotWrite);
            buffer = new TopicTransactionBuffer(topic, snapshotProcessor, AbortedTxnProcessor.SnapshotType.Single) {
                @Override
                void appendTxnMarker(ByteBuf entry, AsyncCallbacks.AddEntryCallback callback) {
                    marker.set(entry);
                    beforeMarkerSubmit.get().run();
                    super.appendTxnMarker(entry, callback);
                }

                @Override
                protected boolean changeToFirstSnapshotting() {
                    if (pauseFirstSnapshotTransition) {
                        pauseTransition();
                    }
                    return super.changeToFirstSnapshotting();
                }

                @Override
                protected boolean changeToReadyStateFromNoSnapshot() {
                    boolean changed = super.changeToReadyStateFromNoSnapshot();
                    if (changed && pauseReadyTransition) {
                        pauseTransition();
                    }
                    return changed;
                }
            };
            transactionExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        }

        @SuppressWarnings("unchecked")
        private AbortedTxnProcessor singleSnapshotProcessor(PulsarService pulsar,
                                                           CompletableFuture<MessageId> snapshotWrite) {
            PulsarResources resources = mock(PulsarResources.class);
            TopicResources topicResources = mock(TopicResources.class);
            when(pulsar.getPulsarResources()).thenReturn(resources);
            when(resources.getTopicResources()).thenReturn(topicResources);
            when(topicResources.persistentTopicExists(any())).thenReturn(CompletableFuture.completedFuture(false));
            ServiceConfiguration configuration = pulsar.getConfiguration();
            when(pulsar.getConfig()).thenReturn(configuration);
            when(configuration.getMetadataStoreOperationTimeoutSeconds()).thenReturn(5);
            TransactionBufferSnapshotServiceFactory factory = mock(TransactionBufferSnapshotServiceFactory.class);
            SystemTopicTxnBufferSnapshotService<TransactionBufferSnapshot> service =
                    mock(SystemTopicTxnBufferSnapshotService.class);
            ReferenceCountedWriter<TransactionBufferSnapshot> reference = mock(ReferenceCountedWriter.class);
            SystemTopicClient.Writer<TransactionBufferSnapshot> writer = mock(SystemTopicClient.Writer.class);
            TableView<TransactionBufferSnapshot> snapshots = mock(TableView.class);
            when(pulsar.getTransactionBufferSnapshotServiceFactory()).thenReturn(factory);
            when(factory.getTxnBufferSnapshotService()).thenReturn(service);
            when(service.getTableView(recoveryExecutor)).thenReturn(snapshots);
            when(service.getReferenceWriter(any())).thenReturn(reference);
            when(reference.getFuture()).thenReturn(CompletableFuture.completedFuture(writer));
            when(writer.writeAsync(any(), any())).thenReturn(snapshotWrite);
            return new SingleSnapshotAbortedTxnProcessorImpl(topic);
        }

        private void add(ByteBuf data, AsyncCallbacks.AddEntryCallback callback) {
            writes.add(data);
            Position position = PositionFactory.create(1, writes.size());
            lastConfirmed.set(position);
            callback.addComplete(position, data, null);
        }

        private void deferMarkerCallbacks() {
            doAnswer(invocation -> {
                ByteBuf data = invocation.getArgument(0);
                AsyncCallbacks.AddEntryCallback callback = invocation.getArgument(2);
                data.retain();
                writes.add(data);
                Position position = PositionFactory.create(1, writes.size());
                CompletableFuture<ManagedLedgerException> completion = new CompletableFuture<>();
                markerCallbacks.add(completion);
                completion.thenAccept(error -> {
                    try {
                        if (error == null) {
                            lastConfirmed.set(position);
                            callback.addComplete(position, data, null);
                        } else {
                            callback.addFailed(error, null);
                        }
                    } finally {
                        data.release();
                    }
                });
                return null;
            }).when(ledger).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        }

        private void assertSendRejected() throws Exception {
            ByteBuf data = data();
            CompletableFuture<Position> append = append(data);
            assertThatThrownBy(() -> append.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
            assertThat(data.refCnt()).isZero();
        }

        private void pauseTransition() {
            transitionReached.countDown();
            try {
                if (!releaseTransition.await(5, TimeUnit.SECONDS)) {
                    throw new AssertionError("transition was not released");
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new AssertionError(exception);
            }
        }

        private ByteBuf data() {
            return Unpooled.copiedBuffer("transaction", StandardCharsets.UTF_8);
        }

        private CompletableFuture<Position> append(ByteBuf data) {
            try {
                return buffer.appendBufferToTxn(txnID, 0, data);
            } finally {
                data.release();
            }
        }

        private void finishRecovery() throws Exception {
            recovery.complete(null);
            buffer.checkIfTBRecoverCompletely().get(5, TimeUnit.SECONDS);
        }

        private void awaitExecutorsIdle() throws Exception {
            transactionExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
            recoveryExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        }

        private void assertAborted(ByteBuf data) {
            assertThat(writes).hasSize(2);
            assertThat(writes.getFirst()).isSameAs(data);
            assertThat(buffer.getMaxReadPosition()).isEqualTo(lastConfirmed.get());
            assertThat(buffer.isTxnOngoing(txnID)).isFalse();
            assertThat(buffer.isTxnAborted(txnID, null)).isTrue();
            assertThat(data.refCnt()).isZero();
            assertThat(writes.getLast().refCnt()).isZero();
        }

        @Override
        public void close() throws Exception {
            releaseTransition.countDown();
            try {
                buffer.closeAsync().get(5, TimeUnit.SECONDS);
            } finally {
                markerCallbacks.forEach(completion -> completion.complete(
                        new ManagedLedgerException.ManagedLedgerAlreadyClosedException("test context closed")));
                transactionExecutor.shutdownNow();
                recoveryExecutor.shutdownNow();
                assertThat(transactionExecutor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
                assertThat(recoveryExecutor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }
}
