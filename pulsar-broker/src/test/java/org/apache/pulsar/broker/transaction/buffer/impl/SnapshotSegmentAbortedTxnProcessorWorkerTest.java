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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import com.google.common.util.concurrent.MoreExecutors;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.broker.transaction.buffer.impl.SnapshotSegmentAbortedTxnProcessorImpl.PersistentWorker;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndexes;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotSegment;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class SnapshotSegmentAbortedTxnProcessorWorkerTest {

    private ExecutorService executor;
    private SnapshotSegmentAbortedTxnProcessorImpl processor;
    private PersistentWorker worker;
    private SystemTopicClient.Writer<TransactionBufferSnapshotSegment> segmentWriter;
    private SystemTopicClient.Writer<TransactionBufferSnapshotIndexes> indexWriter;

    @BeforeMethod
    @SuppressWarnings("unchecked")
    public void setup() {
        PersistentTopic topic = mock(PersistentTopic.class, RETURNS_DEEP_STUBS);
        String topicName = "persistent://public/default/snapshot-worker";
        when(topic.getName()).thenReturn(topicName);
        executor = MoreExecutors.newDirectExecutorService();
        when(topic.getBrokerService().getPulsar().getTransactionExecutorProvider().getExecutor(any(Object.class)))
                .thenReturn(executor);
        // Seal one segment per abort and expire all segments on trim.
        when(topic.getBrokerService().getPulsar().getConfiguration().getTransactionBufferSnapshotSegmentSize())
                .thenReturn(8 + topicName.length() + 3);
        when(topic.getManagedLedger().getLedgersInfo()).thenReturn(new TreeMap<>());
        when(topic.getMaxReadPosition()).thenReturn(PositionFactory.create(2, 0));
        var factory = topic.getBrokerService().getPulsar().getTransactionBufferSnapshotServiceFactory();
        segmentWriter = mock(SystemTopicClient.Writer.class);
        indexWriter = mock(SystemTopicClient.Writer.class);
        when(factory.getTxnBufferSnapshotSegmentService().getReferenceWriter(any()).getFuture())
                .thenReturn(CompletableFuture.completedFuture(segmentWriter));
        when(factory.getTxnBufferSnapshotIndexService().getReferenceWriter(any()).getFuture())
                .thenReturn(CompletableFuture.completedFuture(indexWriter));
        when(segmentWriter.writeAsync(anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(new MessageIdImpl(10, 0, -1)));
        when(indexWriter.writeAsync(anyString(), any()))
                .thenReturn(CompletableFuture.completedFuture(MessageId.earliest));
        processor = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
        worker = processor.new PersistentWorker(topic);
    }

    @Test(timeOut = 10_000)
    public void testRetryIndexWriteAfterSegmentDeletion() throws Exception {
        processor.putAbortedTxnAndPosition(new TxnID(0, 1), PositionFactory.create(1, 1));
        assertEquals(processor.generateSnapshotStats(false).segmentsStats.segmentsSize, 1);
        when(segmentWriter.deleteAsync(anyString(), isNull()))
                .thenReturn(CompletableFuture.completedFuture(MessageId.earliest));
        when(indexWriter.writeAsync(anyString(), any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("index write failed")))
                .thenReturn(CompletableFuture.completedFuture(MessageId.earliest));
        processor.trimExpiredAbortedTxns();
        assertEquals(processor.generateSnapshotStats(false).segmentsStats.segmentsSize, 0);

        // A periodic snapshot retries the queued deletion instead of writing its own index.
        var position = PositionFactory.create(2, 0);
        var snapshot = processor.takeAbortedTxnsSnapshot(position);
        assertThatThrownBy(() -> snapshot.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
        verify(segmentWriter).deleteAsync(anyString(), isNull());
        verify(indexWriter, times(2)).writeAsync(anyString(), argThat(index -> index.getIndexList().isEmpty()));
        processor.takeAbortedTxnsSnapshot(position).get(5, TimeUnit.SECONDS);
    }

    @Test(timeOut = 10_000)
    public void testRetryPartiallyDeletedSegments() throws Exception {
        processor.putAbortedTxnAndPosition(new TxnID(0, 1), PositionFactory.create(1, 1));
        processor.putAbortedTxnAndPosition(new TxnID(0, 2), PositionFactory.create(1, 2));
        when(segmentWriter.deleteAsync(anyString(), isNull()))
                .thenReturn(CompletableFuture.completedFuture(MessageId.earliest))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("delete failed")))
                .thenReturn(CompletableFuture.completedFuture(MessageId.earliest));
        processor.trimExpiredAbortedTxns();
        assertEquals(processor.generateSnapshotStats(false).segmentsStats.segmentsSize, 1);

        // Sealing another segment must retry the remaining deletion before writing the new segment.
        processor.putAbortedTxnAndPosition(new TxnID(0, 3), PositionFactory.create(2, 0));
        verify(segmentWriter, times(3)).deleteAsync(anyString(), isNull());
        verify(indexWriter).writeAsync(anyString(), argThat(index -> index.getIndexList().size() == 1
                && index.getIndexList().get(0).getAbortedMarkLedgerID() == 2));
        processor.takeAbortedTxnsSnapshot(PositionFactory.create(2, 0)).get(5, TimeUnit.SECONDS);
    }

    @Test(timeOut = 10_000)
    public void testSynchronousFailureReleasesWorkerForRetry() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        var failure = new IllegalStateException("injected");
        var result = worker.appendTask(PersistentWorker.OperationType.DeleteSegment, () -> {
            if (attempts.incrementAndGet() == 1) {
                throw failure;
            }
            return CompletableFuture.completedFuture(null);
        });
        assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS)).hasCause(failure);
        worker.appendTask(PersistentWorker.OperationType.WriteSegment, () -> CompletableFuture.completedFuture(null))
                .get(5, TimeUnit.SECONDS);
        assertEquals(attempts.get(), 2);
    }

    @Test(timeOut = 10_000)
    public void testSynchronousIndexUpdateFailureReleasesWorker() throws Exception {
        var failure = new IllegalStateException("injected");
        var result = worker.appendTask(PersistentWorker.OperationType.UpdateIndex, () -> {
            throw failure;
        });
        assertThatThrownBy(() -> result.get(5, TimeUnit.SECONDS)).hasCause(failure);
        worker.appendTask(PersistentWorker.OperationType.UpdateIndex, () -> CompletableFuture.completedFuture(null))
                .get(5, TimeUnit.SECONDS);
    }

    @Test(timeOut = 10_000)
    public void testQueuedTasksContinueWhenExecutorRunsImmediately() throws Exception {
        CompletableFuture<Void> firstWrite = new CompletableFuture<>();
        CompletableFuture<Void> secondWrite = new CompletableFuture<>();
        AtomicBoolean secondStarted = new AtomicBoolean();
        AtomicBoolean thirdStarted = new AtomicBoolean();
        CompletableFuture<Void> firstResult = worker.appendTask(PersistentWorker.OperationType.WriteSegment,
                () -> firstWrite);
        CompletableFuture<Void> secondResult = worker.appendTask(PersistentWorker.OperationType.WriteSegment, () -> {
            secondStarted.set(true);
            return secondWrite;
        });
        assertFalse(secondStarted.get());

        firstWrite.complete(null);
        firstResult.get(5, TimeUnit.SECONDS);
        assertTrue(secondStarted.get(), "The queued write must start when the previous write completes");

        CompletableFuture<Void> thirdResult = worker.appendTask(PersistentWorker.OperationType.WriteSegment, () -> {
            thirdStarted.set(true);
            return CompletableFuture.completedFuture(null);
        });
        assertFalse(thirdStarted.get(), "The next write must wait for the in-flight write");
        secondWrite.complete(null);
        secondResult.get(5, TimeUnit.SECONDS);
        thirdResult.get(5, TimeUnit.SECONDS);
        assertTrue(thirdStarted.get());
    }

    @Test(timeOut = 10_000)
    public void testQueueDrainedBeforeAcquiringOperation() throws Exception {
        AtomicInteger stage = new AtomicInteger();
        AtomicReference<CompletableFuture<Void>> appendedWhileOperating = new AtomicReference<>();
        worker.taskQueue = new ConcurrentLinkedDeque<>() {
            @Override
            public boolean isEmpty() {
                boolean empty = super.isEmpty();
                if (!empty && stage.compareAndSet(0, 1)) {
                    // Another caller drains the queue after the initial snapshot, before ownership is acquired.
                    worker.appendTask(PersistentWorker.OperationType.WriteSegment,
                            () -> CompletableFuture.completedFuture(null));
                    stage.set(2);
                } else if (empty && stage.compareAndSet(2, 3)) {
                    // An append observes Operating after the second empty snapshot, before ownership is released.
                    appendedWhileOperating.set(worker.appendTask(PersistentWorker.OperationType.WriteSegment,
                            () -> CompletableFuture.completedFuture(null)));
                }
                return empty;
            }
        };
        worker.appendTask(PersistentWorker.OperationType.WriteSegment,
                () -> CompletableFuture.completedFuture(null)).get(5, TimeUnit.SECONDS);
        assertEquals(stage.get(), 3, "Both queue observations must be exercised");
        appendedWhileOperating.get().get(5, TimeUnit.SECONDS);
        worker.appendTask(PersistentWorker.OperationType.WriteSegment,
                () -> CompletableFuture.completedFuture(null)).get(5, TimeUnit.SECONDS);
    }

    /** A failed write stays in the queue, and the ones behind it wait for the next operation. */
    @Test(timeOut = 10_000)
    public void testClearCancelsQueuedTasksWithoutRunningThem() throws Exception {
        CompletableFuture<Void> firstWrite = new CompletableFuture<>();
        AtomicInteger firstRuns = new AtomicInteger();
        AtomicInteger secondRuns = new AtomicInteger();
        CompletableFuture<Void> firstResult = worker.appendTask(PersistentWorker.OperationType.WriteSegment, () -> {
            firstRuns.incrementAndGet();
            return firstWrite;
        });
        CompletableFuture<Void> secondResult = worker.appendTask(PersistentWorker.OperationType.DeleteSegment, () -> {
            secondRuns.incrementAndGet();
            return new CompletableFuture<>();
        });
        firstWrite.completeExceptionally(new IllegalStateException("injected"));
        assertThatThrownBy(() -> firstResult.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(IllegalStateException.class);
        assertFalse(secondResult.isDone());

        AtomicBoolean cleared = new AtomicBoolean();
        worker.appendTask(PersistentWorker.OperationType.Clear, () -> {
            cleared.set(true);
            return CompletableFuture.completedFuture(null);
        }).get(5, TimeUnit.SECONDS);

        assertTrue(cleared.get());
        assertThatThrownBy(() -> secondResult.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(BrokerServiceException.ServiceUnitNotReadyException.class);
        assertEquals(firstRuns.get(), 1, "The failed write must not be started again");
        assertEquals(secondRuns.get(), 0, "The queued operation must not be started");
        assertTrue(worker.taskQueue.isEmpty());
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        worker.closeAsync().get(5, TimeUnit.SECONDS);
        processor.closeAsync().get(5, TimeUnit.SECONDS);
        executor.shutdownNow();
    }
}
