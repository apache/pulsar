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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import com.google.common.util.concurrent.ListeningScheduledExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.util.HashedWheelTimer;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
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
import org.apache.pulsar.common.api.proto.MarkerType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;
import org.awaitility.Awaitility;
import org.mockito.stubbing.Answer;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TopicTransactionBufferCloseTest {

    @DataProvider
    public Object[][] endActions() {
        return new Object[][] {{true}, {false}};
    }

    /**
     * Low-water-mark cleanup triggered by commit or abort must submit outside the buffer monitor.
     * Inline completions must keep draining the range without recursive stack growth.
     */
    @Test(dataProvider = "endActions", timeOut = 10_000)
    public void testLowWaterMarkAbortDoesNotSubmitWhileHoldingBufferLock(boolean abort) throws Exception {
        CompletableFuture<Position> recovery = new CompletableFuture<>();
        Position position = PositionFactory.create(1, 1);
        try (TestContext context = new TestContext(recovery, position)) {
            recovery.complete(position);
            context.transactionBuffer.getTransactionBufferFuture().get(5, TimeUnit.SECONDS);
            when(context.processor.takeAbortedTxnsSnapshot(any()))
                    .thenReturn(CompletableFuture.completedFuture(null));
            when(context.managedLedger.getPreviousPosition(any())).thenReturn(PositionFactory.create(1, 0));
            AtomicBoolean submittedUnderBufferLock = new AtomicBoolean();
            AtomicInteger maxScanDepth = new AtomicInteger();
            Answer<Void> addEntry = invocation -> {
                int scanDepth = StackWalker.getInstance().walk(frames -> (int) frames.filter(frame ->
                        frame.getClassName().equals(TopicTransactionBuffer.class.getName())
                                && frame.getMethodName().equals("handleLowWaterMark")).count());
                maxScanDepth.accumulateAndGet(scanDepth, Math::max);
                if (Thread.holdsLock(context.transactionBuffer)) {
                    submittedUnderBufferLock.set(true);
                }
                int callbackIndex = invocation.getArguments().length == 3 ? 1 : 2;
                AsyncCallbacks.AddEntryCallback callback = invocation.getArgument(callbackIndex);
                callback.addComplete(position, invocation.getArgument(0), null);
                return null;
            };
            doAnswer(addEntry).when(context.managedLedger).asyncAddEntry(any(ByteBuf.class), any(), any());
            doAnswer(addEntry).when(context.managedLedger).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
            int transactionCount = 128;
            TxnID ongoing = new TxnID(1, transactionCount);
            ByteBuf entry = Unpooled.buffer().writeByte(1);
            try {
                for (int i = 1; i <= transactionCount; i++) {
                    context.transactionBuffer.appendBufferToTxn(new TxnID(1, i), 0, entry)
                            .get(5, TimeUnit.SECONDS);
                }
            } finally {
                entry.release();
            }
            TxnID completed = new TxnID(1, transactionCount + 1);
            CompletableFuture<Void> end = abort
                    ? context.transactionBuffer.abortTxn(completed, transactionCount)
                    : context.transactionBuffer.commitTxn(completed, transactionCount);
            end.get(5, TimeUnit.SECONDS);

            // Inline completions must drain the entire range without growing the caller's stack or losing a permit.
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(context.transactionBuffer.isTxnOngoing(ongoing)).isFalse());
            assertThat(submittedUnderBufferLock)
                    .as("low-water-mark abort must not acquire the publish queue lock under the buffer monitor")
                    .isFalse();
            assertThat(maxScanDepth.get())
                    .as("immediately completed aborts must not recursively scan the entire low-water-mark range")
                    .isLessThanOrEqualTo(2);
        }
    }

    /**
     * A failed low-water-mark abort must release its permit so a later completion can retry cleanup.
     */
    @Test(timeOut = 10_000)
    public void testFailedLowWaterMarkAbortReleasesPermitForNextCompletion() throws Exception {
        CompletableFuture<Position> recovery = new CompletableFuture<>();
        Position position = PositionFactory.create(1, 1);
        try (TestContext context = new TestContext(recovery, position)) {
            recovery.complete(position);
            context.transactionBuffer.getTransactionBufferFuture().get(5, TimeUnit.SECONDS);
            when(context.processor.takeAbortedTxnsSnapshot(any()))
                    .thenReturn(CompletableFuture.completedFuture(null));
            when(context.managedLedger.getPreviousPosition(any())).thenReturn(PositionFactory.create(1, 0));
            doAnswer(invocation -> {
                AsyncCallbacks.AddEntryCallback callback = invocation.getArgument(1);
                callback.addComplete(position, invocation.getArgument(0), null);
                return null;
            }).when(context.managedLedger).asyncAddEntry(any(ByteBuf.class), any(), any());
            AtomicInteger abortAttempts = new AtomicInteger();
            doAnswer(invocation -> {
                AsyncCallbacks.AddEntryCallback callback = invocation.getArgument(2);
                ByteBuf marker = invocation.getArgument(0);
                MessageMetadata metadata = Commands.peekMessageMetadata(marker, "low-water-mark-test", -1);
                if (Markers.isTxnAbortMarker(metadata) && abortAttempts.incrementAndGet() == 1) {
                    callback.addFailed(new ManagedLedgerException("abort write failed"), null);
                } else {
                    callback.addComplete(position, marker, null);
                }
                return null;
            }).when(context.managedLedger).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
            TxnID ongoing = new TxnID(1, 1);
            ByteBuf entry = Unpooled.buffer().writeByte(1);
            try {
                context.transactionBuffer.appendBufferToTxn(ongoing, 0, entry).get(5, TimeUnit.SECONDS);
            } finally {
                entry.release();
            }
            context.transactionBuffer.commitTxn(new TxnID(1, 2), 1).get(5, TimeUnit.SECONDS);
            assertThat(context.transactionBuffer.isTxnOngoing(ongoing)).isTrue();

            // A later completion must be able to acquire the permit and retry the failed low-water-mark abort.
            context.transactionBuffer.commitTxn(new TxnID(1, 3), 1).get(5, TimeUnit.SECONDS);
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(context.transactionBuffer.isTxnOngoing(ongoing)).isFalse());
            assertThat(abortAttempts.get()).isEqualTo(2);
        }
    }

    @DataProvider
    public Object[][] transactionCompletionModes() {
        return new Object[][] { { true, false }, { true, true }, { false, false }, { false, true } };
    }

    @Test(timeOut = 10_000)
    public void testStatsCrossingRecoveryCompletion() throws Exception {
        Position snapshotPosition = PositionFactory.create(1, 0);
        CompletableFuture<Position> recovery = new CompletableFuture<>();
        try (TestContext context = new TestContext(recovery, snapshotPosition)) {
            context.awaitExecutorsIdle();
            TxnID txnId = new TxnID(0, 1);
            when(context.processor.checkAbortedTransaction(txnId)).thenAnswer(__ -> recovery.isDone());
            // Complete snapshot recovery after the transaction lookup but before the query returns.
            when(context.managedLedger.getLedgersInfo()).thenAnswer(__ -> {
                recovery.complete(snapshotPosition);
                context.transactionBuffer.checkIfTBRecoverCompletely().get(5, TimeUnit.SECONDS);
                return Collections.emptyNavigableMap();
            });

            var during = context.transactionBuffer.getTransactionInBufferStats(txnId);
            assertThat(during.tbState).isEqualTo("Initializing");
            assertThat(during.startPosition).isNull();
            assertThat(during.aborted).isFalse();
            assertThat(during.firstLedgerId).isNull();

            var after = context.transactionBuffer.getTransactionInBufferStats(txnId);
            assertThat(after.tbState).isEqualTo("Ready");
            assertThat(after.aborted).isTrue();
        }
    }

    @Test(dataProvider = "transactionCompletionModes", timeOut = 10_000)
    public void testTxnCompletionUpdatesTopicOutsideBufferLock(boolean replay, boolean abort) throws Exception {
        Position position = PositionFactory.create(1, 1);
        CompletableFuture<Position> recoveryFuture = new CompletableFuture<>();
        try (TestContext context = new TestContext(recoveryFuture, position)) {
            // Fenced publish failures close the buffer while holding the topic monitor.
            doAnswer(__ -> {
                assertThat(Thread.holdsLock(context.transactionBuffer))
                        .as("updating the topic must not acquire its monitor while holding the buffer monitor")
                        .isFalse();
                return null;
            }).when(context.topic).updateLastDispatchablePosition(null);

            TxnID txnID = new TxnID(1, 1);
            if (replay) {
                Entry marker = mock(Entry.class);
                when(marker.getLedgerId()).thenReturn(position.getLedgerId());
                when(marker.getEntryId()).thenReturn(position.getEntryId());
                when(marker.getMessageMetadata()).thenReturn(new MessageMetadata()
                        .setTxnidMostBits(txnID.getMostSigBits())
                        .setTxnidLeastBits(txnID.getLeastSigBits())
                        .setMarkerType((abort ? MarkerType.TXN_ABORT : MarkerType.TXN_COMMIT).getValue()));
                when(context.managedCursor.hasMoreEntries()).thenReturn(true, false);
                doAnswer(invocation -> {
                    AsyncCallbacks.ReadEntriesCallback callback = invocation.getArgument(1);
                    callback.readEntriesComplete(List.of(marker), null);
                    return null;
                }).when(context.managedCursor).asyncReadEntries(anyInt(), any(), anyLong(), any());

                recoveryFuture.complete(PositionFactory.create(1, 0));
                context.transactionBuffer.getTransactionBufferFuture().get(5, TimeUnit.SECONDS);
                verify(marker).release();
            } else {
                recoveryFuture.complete(position);
                context.transactionBuffer.getTransactionBufferFuture().get(5, TimeUnit.SECONDS);
                doAnswer(invocation -> {
                    AsyncCallbacks.AddEntryCallback callback = invocation.getArgument(1);
                    callback.addComplete(position, invocation.getArgument(0), null);
                    return null;
                }).when(context.managedLedger).asyncAddEntry(any(ByteBuf.class), any(), any());
                doAnswer(invocation -> {
                    AsyncCallbacks.AddEntryCallback callback = invocation.getArgument(2);
                    callback.addComplete(position, invocation.getArgument(0), null);
                    return null;
                }).when(context.managedLedger).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());

                CompletableFuture<Void> completion = abort
                        ? context.transactionBuffer.abortTxn(txnID, 0)
                        : context.transactionBuffer.commitTxn(txnID, 0);
                completion.get(5, TimeUnit.SECONDS);
            }
            verify(context.topic).updateLastDispatchablePosition(null);
        }
    }

    @Test(timeOut = 10_000)
    public void testCloseInducedRecoveryFailureDoesNotCloseTopicAgain() throws Exception {
        CompletableFuture<Position> recoveryFuture = new CompletableFuture<>();
        try (TestContext context = new TestContext(recoveryFuture, PositionFactory.EARLIEST)) {
            context.awaitExecutorsIdle();
            when(context.processor.closeAsync()).thenAnswer(__ -> {
                recoveryFuture.completeExceptionally(
                        new BrokerServiceException.ServiceUnitNotReadyException("processor closed"));
                return CompletableFuture.completedFuture(null);
            });

            context.transactionBuffer.closeAsync().get(5, TimeUnit.SECONDS);
            context.awaitExecutorsIdle();

            verify(context.topic, never()).close(true);
            assertTrue(context.transactionBuffer.getTransactionBufferFuture().isCompletedExceptionally());
        }
    }

    @Test(timeOut = 10_000)
    public void testRecoveryContinuationDoesNotStartAfterClose() throws Exception {
        CompletableFuture<Position> recoveryFuture = new CompletableFuture<>();
        try (TestContext context = new TestContext(recoveryFuture, PositionFactory.EARLIEST)) {
            context.awaitExecutorsIdle();

            context.transactionBuffer.closeAsync().get(5, TimeUnit.SECONDS);
            recoveryFuture.complete(PositionFactory.EARLIEST);
            context.awaitExecutorsIdle();

            verify(context.managedLedger, never()).newNonDurableCursor(any(), anyString());
            assertTrue(context.transactionBuffer.getTransactionBufferFuture().isCompletedExceptionally());
        }
    }

    @Test(timeOut = 10_000)
    public void testCloseCancelsQueuedRecoveryReplay() throws Exception {
        CompletableFuture<Position> recoveryFuture = new CompletableFuture<>();
        CountDownLatch blockerStarted = new CountDownLatch(1);
        CountDownLatch releaseBlocker = new CountDownLatch(1);
        try (TestContext context = new TestContext(recoveryFuture, PositionFactory.EARLIEST)) {
            try {
                context.awaitExecutorsIdle();
                AtomicReference<Future<?>> submittedTask = new AtomicReference<>();
                doAnswer(invocation -> {
                    Future<?> task = (Future<?>) invocation.callRealMethod();
                    submittedTask.set(task);
                    return task;
                }).when(context.recoveryExecutor).submit(any(Runnable.class));
                context.recoveryExecutor.execute(() -> {
                    blockerStarted.countDown();
                    try {
                        releaseBlocker.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
                assertTrue(blockerStarted.await(5, TimeUnit.SECONDS));

                recoveryFuture.complete(PositionFactory.EARLIEST);
                Future<?> replayTask = submittedTask.get();
                assertNotNull(replayTask);

                context.transactionBuffer.closeAsync().get(5, TimeUnit.SECONDS);

                assertTrue(replayTask.isCancelled());
            } finally {
                releaseBlocker.countDown();
            }
        }
    }

    @Test(timeOut = 10_000)
    public void testDowngradeWithTrimmedLedgersDoesNotWaitForSnapshot() throws Exception {
        CompletableFuture<Position> snapshot = new CompletableFuture<>();
        Position trimmed = PositionFactory.create(1, 10);
        try (TestContext context = new TestContext(snapshot, trimmed)) {
            when(context.managedCursor.hasMoreEntries()).thenReturn(false);
            CompletableFuture<Void> write = new CompletableFuture<>();
            when(context.processor.takeAbortedTxnsSnapshot(trimmed)).thenReturn(write);

            snapshot.complete(PositionFactory.EARLIEST);
            context.transactionBuffer.checkIfTBRecoverCompletely().get(5, TimeUnit.SECONDS);
            verify(context.processor).takeAbortedTxnsSnapshot(trimmed);
            assertThat(context.transactionBuffer.checkIfReady()).isTrue();
            write.complete(null);
        }
    }

    @Test(timeOut = 10_000)
    public void testDowngradeDoesNotCheckpointPrematureCursorClosure() throws Exception {
        CompletableFuture<Position> snapshot = new CompletableFuture<>();
        try (TestContext context = new TestContext(snapshot, PositionFactory.create(1, 10))) {
            var closed = new ManagedLedgerException.CursorAlreadyClosedException("closed during replay");
            when(context.managedCursor.hasMoreEntries()).thenReturn(true);
            doAnswer(invocation -> {
                AsyncCallbacks.ReadEntriesCallback callback = invocation.getArgument(1);
                callback.readEntriesFailed(closed, invocation.getArgument(2));
                return null;
            }).when(context.managedCursor).asyncReadEntries(anyInt(), any(), anyLong(), any());

            snapshot.complete(PositionFactory.EARLIEST);
            assertThatThrownBy(() -> context.transactionBuffer.checkIfTBRecoverCompletely().get(5, TimeUnit.SECONDS))
                    .hasCause(closed);
            verify(context.processor, never()).takeAbortedTxnsSnapshot(any());
        }
    }

    @Test(timeOut = 10_000)
    public void testReplayFailsWhenLedgerIsFencedBeforeLastConfirmedEntry() throws Exception {
        CompletableFuture<Position> snapshot = new CompletableFuture<>();
        try (TestContext context = new TestContext(snapshot, PositionFactory.create(1, 10))) {
            var fenced = new ManagedLedgerFencedException();
            when(context.managedCursor.hasMoreEntries()).thenReturn(true);
            doAnswer(invocation -> {
                AsyncCallbacks.ReadEntriesCallback callback = invocation.getArgument(1);
                callback.readEntriesFailed(fenced, invocation.getArgument(2));
                return null;
            }).when(context.managedCursor).asyncReadEntries(anyInt(), any(), anyLong(), any());

            snapshot.complete(PositionFactory.create(1, 1));
            assertThatThrownBy(() -> context.transactionBuffer.checkIfTBRecoverCompletely().get(5, TimeUnit.SECONDS))
                    .hasCause(fenced);
            assertThat(context.transactionBuffer.checkIfReady()).isFalse();
        }
    }

    @Test(timeOut = 10_000)
    public void testLateRecoveryReadIsReleasedAfterClose() throws Exception {
        Position startPosition = PositionFactory.create(1, 0);
        Position lastPosition = PositionFactory.create(1, 3);
        CompletableFuture<Position> recoveryFuture = new CompletableFuture<>();
        CountDownLatch readStarted = new CountDownLatch(1);
        AtomicReference<AsyncCallbacks.ReadEntriesCallback> readCallback = new AtomicReference<>();
        try (TestContext context = new TestContext(recoveryFuture, lastPosition)) {
            when(context.managedCursor.hasMoreEntries()).thenReturn(true);
            doAnswer(invocation -> {
                readCallback.set(invocation.getArgument(1));
                readStarted.countDown();
                return null;
            }).when(context.managedCursor).asyncReadEntries(anyInt(), any(), anyLong(), any());

            recoveryFuture.complete(startPosition);
            assertTrue(readStarted.await(5, TimeUnit.SECONDS));
            // Live transaction work must still run while the recovery read is outstanding.
            context.transactionExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
            context.transactionBuffer.closeAsync().get(5, TimeUnit.SECONDS);
            context.awaitExecutorsIdle();

            Entry lateEntry = mock(Entry.class);
            readCallback.get().readEntriesComplete(List.of(lateEntry), null);

            verify(lateEntry).release();
            verify(context.managedCursor).asyncReadEntries(anyInt(), any(), anyLong(), any());
        }
    }

    @Test(timeOut = 10_000)
    public void testCloseFailsPlainEntriesQueuedBehindTransactionalAppends() throws Exception {
        CompletableFuture<Position> recoveryFuture = new CompletableFuture<>();
        try (TestContext context = new TestContext(recoveryFuture, PositionFactory.EARLIEST)) {
            context.awaitExecutorsIdle();
            // While the buffer recovers, it holds back transactional appends, and the plain entries published after
            // them.
            ByteBuf txnEntry = Unpooled.copiedBuffer("txn".getBytes());
            CompletableFuture<Position> txnAppend =
                    context.transactionBuffer.appendBufferToTxn(new TxnID(1, 1), 0, txnEntry);
            txnEntry.release();
            ByteBuf plainEntry = Unpooled.copiedBuffer("plain".getBytes());
            CompletableFuture<Position> plainAdd = addPlainEntry(context, plainEntry);
            // The publisher releases the entry once the publish call returns: the buffer holds on to it.
            plainEntry.release();
            assertThat(plainEntry.refCnt()).isOne();

            context.transactionBuffer.closeAsync().get(5, TimeUnit.SECONDS);
            assertThatThrownBy(txnAppend::get)
                    .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
            assertThatThrownBy(plainAdd::get)
                    .hasCauseInstanceOf(ManagedLedgerException.class)
                    .hasRootCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
            assertThat(txnEntry.refCnt()).isZero();
            assertThat(plainEntry.refCnt()).isZero();
            verify(context.managedLedger, never()).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());

            // Nothing is queued anymore: a plain entry goes straight to the ledger, without the buffer holding it.
            ByteBuf laterEntry = Unpooled.copiedBuffer("later".getBytes());
            addPlainEntry(context, laterEntry);
            verify(context.managedLedger).asyncAddEntry(same(laterEntry), eq(1), any(), any());
            assertThat(laterEntry.refCnt()).isOne();
            laterEntry.release();
        }
    }

    /** Add a non-transactional entry through the buffer, as a publish on the topic does. */
    private static CompletableFuture<Position> addPlainEntry(TestContext context, ByteBuf entry) {
        CompletableFuture<Position> added = new CompletableFuture<>();
        context.transactionBuffer.addEntryInPublishOrder(context.managedLedger, entry, 1,
                new AsyncCallbacks.AddEntryCallback() {
                    @Override
                    public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                        added.complete(position);
                    }

                    @Override
                    public void addFailed(ManagedLedgerException exception, Object ctx) {
                        added.completeExceptionally(exception);
                    }
                }, null);
        return added;
    }

    private static final class TestContext implements AutoCloseable {
        private final ExecutorService transactionExecutor = Executors.newSingleThreadExecutor();
        private final ListeningScheduledExecutorService recoveryExecutor =
                spy(MoreExecutors.listeningDecorator(Executors.newSingleThreadScheduledExecutor()));
        private final AbortedTxnProcessor processor = mock(AbortedTxnProcessor.class);
        private final PersistentTopic topic = mock(PersistentTopic.class);
        private final ManagedLedgerImpl managedLedger = mock(ManagedLedgerImpl.class);
        private final ManagedCursor managedCursor = mock(ManagedCursor.class);
        private final TopicTransactionBuffer transactionBuffer;

        private TestContext(CompletableFuture<Position> recoveryFuture, Position lastConfirmedEntry) throws Exception {
            BrokerService brokerService = mock(BrokerService.class);
            PulsarService pulsar = mock(PulsarService.class);
            ServiceConfiguration configuration = mock(ServiceConfiguration.class);
            ExecutorProvider executorProvider = mock(ExecutorProvider.class);
            OrderedScheduler recoveryScheduler = mock(OrderedScheduler.class);

            when(topic.getName()).thenReturn("persistent://public/default/test-close-during-recovery");
            when(topic.getBrokerService()).thenReturn(brokerService);
            when(topic.getManagedLedger()).thenReturn(managedLedger);
            when(topic.getMaxReadPositionCallBack())
                    .thenReturn(mock(TopicTransactionBuffer.MaxReadPositionCallBack.class));
            when(brokerService.getPulsar()).thenReturn(pulsar);
            when(pulsar.getConfiguration()).thenReturn(configuration);
            when(pulsar.getTransactionTimer()).thenReturn(mock(HashedWheelTimer.class));
            when(pulsar.getTransactionExecutorProvider()).thenReturn(executorProvider);
            when(executorProvider.getExecutor(any(Object.class))).thenReturn(transactionExecutor);
            when(pulsar.getTransactionSnapshotRecoverExecutorProvider()).thenReturn(recoveryScheduler);
            when(recoveryScheduler.chooseThread(any(Object.class))).thenReturn(recoveryExecutor);
            when(managedLedger.getLastConfirmedEntry()).thenReturn(lastConfirmedEntry);
            when(managedLedger.getConfig()).thenReturn(new ManagedLedgerConfig());
            when(managedLedger.newNonDurableCursor(any(), anyString())).thenReturn(managedCursor);
            when(processor.recoverFromSnapshot()).thenReturn(recoveryFuture);
            when(processor.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));

            transactionBuffer = new TopicTransactionBuffer(topic, processor, AbortedTxnProcessor.SnapshotType.Single);
        }

        private void awaitExecutorsIdle() throws Exception {
            transactionExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
            recoveryExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        }

        @Override
        public void close() throws Exception {
            transactionBuffer.closeAsync().get(5, TimeUnit.SECONDS);
            transactionExecutor.shutdownNow();
            recoveryExecutor.shutdownNow();
            assertTrue(transactionExecutor.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(recoveryExecutor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

}
