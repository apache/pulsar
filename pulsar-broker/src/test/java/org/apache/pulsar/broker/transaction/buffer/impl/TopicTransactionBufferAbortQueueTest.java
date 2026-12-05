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
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.ListeningScheduledExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.HashedWheelTimer;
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
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.util.ExecutorProvider;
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
     * If close follows abort admission and the ledger rejects its marker, futures must fail and buffers be released.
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
                // The ledger rejects the already admitted request after the buffer has closed.
                doAnswer(invocation -> {
                    AsyncCallbacks.AddEntryCallback callback = invocation.getArgument(2);
                    callback.addFailed(new ManagedLedgerException.ManagedLedgerAlreadyClosedException(
                            "ledger closed after admission"), null);
                    return null;
                }).when(context.ledger).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
            } finally {
                submitMarker.countDown();
            }
            assertThatThrownBy(() -> abort.get(5, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(ManagedLedgerException.ManagedLedgerAlreadyClosedException.class);
            assertThat(append).isCompletedExceptionally();
            context.awaitExecutorsIdle();
            assertThat(data.refCnt()).isZero();
            assertThat(context.marker.get().refCnt()).isZero();
            assertThat(context.writes).isEmpty();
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
                CompletableFuture<Void> commit = CompletableFuture.supplyAsync(() ->
                        context.buffer.commitTxn(new TxnID(1, 2), 1), lowWaterMarkExecutor)
                        .thenCompose(future -> future);
                commit.get(5, TimeUnit.SECONDS);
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
        private final TopicTransactionBuffer buffer;
        private final PersistentTopic topic = mock(PersistentTopic.class);
        private final ManagedLedgerImpl ledger = mock(ManagedLedgerImpl.class);
        private final AtomicReference<Runnable> beforeMarkerSubmit = new AtomicReference<>(() -> { });

        private TestContext(boolean pauseFirstSnapshotTransition, boolean pauseReadyTransition) throws Exception {
            BrokerService broker = mock(BrokerService.class);
            PulsarService pulsar = mock(PulsarService.class);
            ServiceConfiguration configuration = mock(ServiceConfiguration.class);
            ExecutorProvider transactionExecutors = mock(ExecutorProvider.class);
            OrderedScheduler recoveryExecutors = mock(OrderedScheduler.class);
            AbortedTxnProcessor processor = mock(AbortedTxnProcessor.class);
            when(topic.getName()).thenReturn("persistent://public/default/abort-queue");
            when(topic.getBrokerService()).thenReturn(broker);
            when(topic.getManagedLedger()).thenReturn(ledger);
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
            Set<TxnID> aborted = ConcurrentHashMap.newKeySet();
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
            buffer = new TopicTransactionBuffer(topic, processor, AbortedTxnProcessor.SnapshotType.Single) {
                @Override
                public void addEntryInPublishOrder(ManagedLedger managedLedger, ByteBuf entry, int numberOfMessages,
                                                  AsyncCallbacks.AddEntryCallback callback, Object ctx) {
                    marker.set(entry);
                    beforeMarkerSubmit.get().run();
                    super.addEntryInPublishOrder(managedLedger, entry, numberOfMessages, callback, ctx);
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

        private void add(ByteBuf data, AsyncCallbacks.AddEntryCallback callback) {
            writes.add(data);
            Position position = PositionFactory.create(1, writes.size());
            lastConfirmed.set(position);
            callback.addComplete(position, data, null);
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
                transactionExecutor.shutdownNow();
                recoveryExecutor.shutdownNow();
                assertThat(transactionExecutor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
                assertThat(recoveryExecutor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }
}
