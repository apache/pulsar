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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import com.google.common.util.concurrent.ListeningScheduledExecutorService;
import com.google.common.util.concurrent.MoreExecutors;
import java.util.List;
import java.util.NavigableMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService.ReferenceCountedWriter;
import org.apache.pulsar.broker.service.TransactionBufferSnapshotServiceFactory;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.broker.transaction.buffer.metadata.AbortTxnMetadata;
import org.apache.pulsar.broker.transaction.buffer.metadata.TransactionBufferSnapshot;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class SingleSnapshotAbortedTxnProcessorTest {

    @DataProvider
    public Object[][] snapshotOrigins() {
        return new Object[][] {{false}, {true}};
    }

    /**
     * Retrying A in a newer ledger must not pin expired B and C behind it, including old snapshots
     * that stored the new position at A's original insertion index.
     */
    @Test(dataProvider = "snapshotOrigins", timeOut = 10_000)
    public void testDuplicateAbortDoesNotBlockTrimming(boolean legacySnapshot) throws Exception {
        try (TestContext context = new TestContext()) {
            TxnID repeated = new TxnID(1, 1);
            TxnID expired = new TxnID(1, 2);
            TxnID middle = new TxnID(1, 3);
            Position readPosition = PositionFactory.create(30, 0);
            if (legacySnapshot) {
                context.snapshot.set(new TransactionBufferSnapshot(context.topic.getName(), 30, 0, List.of(
                        new AbortTxnMetadata(1, 1, 30, 0),
                        new AbortTxnMetadata(1, 2, 10, 1),
                        new AbortTxnMetadata(1, 3, 20, 0))));
                assertThat(context.processor.recoverFromSnapshot().get(5, TimeUnit.SECONDS)).isEqualTo(readPosition);
            } else {
                context.processor.putAbortedTxnAndPosition(repeated, PositionFactory.create(10, 0));
                context.processor.putAbortedTxnAndPosition(expired, PositionFactory.create(10, 1));
                context.processor.putAbortedTxnAndPosition(middle, PositionFactory.create(20, 0));
                context.processor.putAbortedTxnAndPosition(repeated, readPosition);
            }
            context.ledgers.remove(10L);
            context.processor.trimExpiredAbortedTxns();
            assertThat(context.processor.checkAbortedTransaction(expired)).as("B's ledger has expired").isFalse();
            assertThat(context.processor.checkAbortedTransaction(middle)).isTrue();
            assertThat(context.processor.checkAbortedTransaction(repeated)).isTrue();

            context.processor.takeAbortedTxnsSnapshot(readPosition).get(5, TimeUnit.SECONDS);
            context.processor.closeAsync().get(5, TimeUnit.SECONDS);
            context.processor = new SingleSnapshotAbortedTxnProcessorImpl(context.topic);
            assertThat(context.processor.recoverFromSnapshot().get(5, TimeUnit.SECONDS)).isEqualTo(readPosition);
            assertThat(context.processor.checkAbortedTransaction(expired)).isFalse();
            context.ledgers.remove(20L);
            context.processor.trimExpiredAbortedTxns();
            assertThat(context.processor.checkAbortedTransaction(middle)).as("C's ledger has expired").isFalse();
            assertThat(context.processor.checkAbortedTransaction(repeated)).isTrue();
            context.ledgers.remove(30L);
            context.processor.trimExpiredAbortedTxns();
            assertThat(context.processor.checkAbortedTransaction(repeated)).isFalse();
        }
    }

    /**
     * Recovery can replay from before a retry already recorded in the snapshot. The older marker
     * must not shorten that transaction's lifetime or move its registration ahead of newer entries.
     */
    @Test(timeOut = 10_000)
    public void testReplayedOlderAbortDoesNotReplaceNewerPosition() throws Exception {
        try (TestContext context = new TestContext()) {
            TxnID repeated = new TxnID(1, 1);
            context.snapshot.set(new TransactionBufferSnapshot(context.topic.getName(), 10, 0,
                    List.of(new AbortTxnMetadata(1, 1, 30, 0))));
            context.processor.recoverFromSnapshot().get(5, TimeUnit.SECONDS);
            context.processor.recoverAbortedTxn(repeated, PositionFactory.create(10, 1));
            context.ledgers.remove(10L);
            context.processor.trimExpiredAbortedTxns();
            assertThat(context.processor.checkAbortedTransaction(repeated))
                    .as("the newer abort position is still retained").isTrue();
            context.processor.takeAbortedTxnsSnapshot(PositionFactory.create(30, 0)).get(5, TimeUnit.SECONDS);
            assertThat(context.snapshot.get().getAborts()).singleElement().satisfies(abort -> {
                assertThat(abort.getLedgerId()).isEqualTo(30);
                assertThat(abort.getEntryId()).isZero();
            });
            context.ledgers.clear();
            context.processor.trimExpiredAbortedTxns();
            assertThat(context.processor.checkAbortedTransaction(repeated)).isFalse();
        }
    }

    private static final class TestContext implements AutoCloseable {
        private final ListeningScheduledExecutorService executor =
                MoreExecutors.listeningDecorator(Executors.newSingleThreadScheduledExecutor());
        private final PersistentTopic topic = mock(PersistentTopic.class);
        private final AtomicReference<TransactionBufferSnapshot> snapshot = new AtomicReference<>();
        private final NavigableMap<Long, LedgerInfo> ledgers = new ConcurrentSkipListMap<>();
        private SingleSnapshotAbortedTxnProcessorImpl processor;

        @SuppressWarnings("unchecked")
        private TestContext() throws Exception {
            BrokerService broker = mock(BrokerService.class);
            PulsarService pulsar = mock(PulsarService.class);
            ManagedLedger ledger = mock(ManagedLedger.class);
            OrderedScheduler executors = mock(OrderedScheduler.class);
            TransactionBufferSnapshotServiceFactory factory = mock(TransactionBufferSnapshotServiceFactory.class);
            SystemTopicTxnBufferSnapshotService<TransactionBufferSnapshot> service =
                    mock(SystemTopicTxnBufferSnapshotService.class);
            ReferenceCountedWriter<TransactionBufferSnapshot> reference = mock(ReferenceCountedWriter.class);
            SystemTopicClient.Writer<TransactionBufferSnapshot> writer = mock(SystemTopicClient.Writer.class);
            TableView<TransactionBufferSnapshot> table = mock(TableView.class);
            when(topic.getName()).thenReturn("persistent://public/default/single-snapshot-trim");
            when(topic.getBrokerService()).thenReturn(broker);
            when(topic.getManagedLedger()).thenReturn(ledger);
            when(broker.getPulsar()).thenReturn(pulsar);
            when(pulsar.getTransactionSnapshotRecoverExecutorProvider()).thenReturn(executors);
            when(executors.chooseThread(any(Object.class))).thenReturn(executor);
            when(pulsar.getTransactionBufferSnapshotServiceFactory()).thenReturn(factory);
            when(factory.getTxnBufferSnapshotService()).thenReturn(service);
            when(service.getReferenceWriter(any())).thenReturn(reference);
            when(reference.getFuture()).thenReturn(CompletableFuture.completedFuture(writer));
            when(service.getTableView(executor)).thenReturn(table);
            when(table.readLatest(topic.getName())).thenAnswer(invocation -> snapshot.get());
            when(writer.writeAsync(any(), any())).thenAnswer(invocation -> {
                snapshot.set(invocation.getArgument(1));
                return CompletableFuture.completedFuture(MessageId.earliest);
            });
            for (long ledgerId : List.of(10L, 20L, 30L)) {
                ledgers.put(ledgerId, new LedgerInfo().setLedgerId(ledgerId));
            }
            when(ledger.getLedgersInfo()).thenReturn(ledgers);
            processor = new SingleSnapshotAbortedTxnProcessorImpl(topic);
        }

        @Override
        public void close() throws Exception {
            try {
                processor.closeAsync().get(5, TimeUnit.SECONDS);
            } finally {
                executor.shutdownNow();
                assertThat(executor.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            }
        }
    }
}
