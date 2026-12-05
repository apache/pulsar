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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService.ReferenceCountedWriter;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndex;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndexes;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndexesMetadata;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotSegment;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TxnIDData;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.naming.TopicName;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** Real segment persistence and recovery with a controlled view of the data-topic ledgers retained after trimming. */
@Test(groups = "broker")
public class SnapshotSegmentDuplicateAbortTest extends SharedPulsarBaseTest {

    @DataProvider
    public Object[][] snapshotOrigins() {
        return new Object[][] {{false}, {true}};
    }

    /**
     * Current snapshots must deduplicate aborts and preserve live IDs through trimming and recovery.
     * Legacy duplicate boundaries must not remove live IDs when an abort is retried between two trims.
     */
    @Test(dataProvider = "snapshotOrigins", timeOut = 60_000)
    public void testDuplicateAbortAcrossSegmentsSurvivesTrimmingAndRecovery(boolean legacySnapshot) throws Exception {
        String topicName = newTopicName();
        int originalCapacity = getConfig().getTransactionBufferSnapshotSegmentSize();
        getConfig().setTransactionBufferSnapshotSegmentSize(8 + topicName.length() + 2 * 3);
        NavigableMap<Long, LedgerInfo> retainedLedgers = new ConcurrentSkipListMap<>();
        for (long ledgerId : List.of(10L, 20L, 30L)) {
            retainedLedgers.put(ledgerId, new LedgerInfo().setLedgerId(ledgerId));
        }
        // Only the data-ledger retention view is controlled: snapshot segments and indexes use the real broker,
        // system-topic writers, storage, and recovery reader. No private state is changed through reflection.
        ManagedLedger ledger = mock(ManagedLedger.class);
        when(ledger.getLedgersInfo()).thenReturn(retainedLedgers);
        when(ledger.getConfig()).thenReturn(new ManagedLedgerConfig());
        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn(topicName);
        when(topic.getManagedLedger()).thenReturn(ledger);
        when(topic.getBrokerService()).thenReturn(getPulsar().getBrokerService());
        Position maxReadPosition = PositionFactory.create(30, 2);
        when(topic.getMaxReadPosition()).thenReturn(maxReadPosition);
        List<SnapshotSegmentAbortedTxnProcessorImpl> processors = new ArrayList<>();
        TxnID first = new TxnID(1, 1);
        TxnID repeated = new TxnID(1, 2);
        TxnID middle = new TxnID(1, 3);
        TxnID retainedFirst = new TxnID(1, 4);
        TxnID retainedLast = new TxnID(1, 5);
        try {
            if (legacySnapshot) {
                // Force the on-disk shape emitted before duplicate registration is fixed. The same transaction
                // closes two segments, but the in-memory aborted map has only one entry for that transaction.
                writeLegacySegments(topicName, List.of(
                        List.of(first, repeated), List.of(middle, repeated), List.of(retainedFirst, retainedLast)));
            } else {
                SnapshotSegmentAbortedTxnProcessorImpl writer = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
                processors.add(writer);
                writer.putAbortedTxnAndPosition(first, PositionFactory.create(10, 0));
                writer.putAbortedTxnAndPosition(repeated, PositionFactory.create(10, 1));
                writer.putAbortedTxnAndPosition(middle, PositionFactory.create(20, 0));
                writer.putAbortedTxnAndPosition(repeated, PositionFactory.create(20, 1));
                writer.putAbortedTxnAndPosition(retainedFirst, PositionFactory.create(30, 0));
                writer.putAbortedTxnAndPosition(retainedLast, PositionFactory.create(30, 1));
                // Keep the deduplicated unique-ID count divisible by the segment capacity. Otherwise the
                // final unique ID remains unsealed and cannot be removed by segment-based trimming.
                writer.putAbortedTxnAndPosition(new TxnID(1, 6), PositionFactory.create(30, 2));
                snapshot(writer, maxReadPosition);
                assertThat(writer.generateSnapshotStats(false).segmentsStats.unsealedAbortTxnIDSize).isZero();
            }
            SnapshotSegmentAbortedTxnProcessorImpl recovered = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
            processors.add(recovered);
            assertThat(recovered.recoverFromSnapshot().get(10, TimeUnit.SECONDS)).isEqualTo(maxReadPosition);
            assertThat(recovered.checkAbortedTransaction(retainedFirst)).isTrue();
            assertThat(recovered.checkAbortedTransaction(retainedLast)).isTrue();

            retainedLedgers.remove(10L);
            recovered.trimExpiredAbortedTxns();

            if (legacySnapshot) {
                assertThat(recovered.checkAbortedTransaction(first)).isFalse();
                assertThat(recovered.checkAbortedTransaction(repeated)).isFalse();
                // A retry after the first segment expires creates a new registration of B at ledger 40. The
                // duplicate B boundary in the still-expired ledger-20 segment must not trim through this new
                // registration and the valid D/E entries from ledger 30.
                recovered.putAbortedTxnAndPosition(repeated, PositionFactory.create(40, 0));
            }

            retainedLedgers.remove(20L);
            recovered.trimExpiredAbortedTxns();
            if (legacySnapshot) {
                assertThat(recovered.checkAbortedTransaction(repeated)).isTrue();
            }
            assertThat(recovered.checkAbortedTransaction(retainedFirst)).isTrue();
            assertThat(recovered.checkAbortedTransaction(retainedLast)).isTrue();
            Position currentSnapshotPosition = legacySnapshot ? PositionFactory.create(40, 0) : maxReadPosition;
            snapshot(recovered, currentSnapshotPosition);

            SnapshotSegmentAbortedTxnProcessorImpl reloaded = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
            processors.add(reloaded);
            assertThat(reloaded.recoverFromSnapshot().get(10, TimeUnit.SECONDS)).isEqualTo(currentSnapshotPosition);
            assertThat(reloaded.checkAbortedTransaction(retainedFirst)).isTrue();
            assertThat(reloaded.checkAbortedTransaction(retainedLast)).isTrue();
            assertThat(reloaded.checkAbortedTransaction(first)).isFalse();
            assertThat(reloaded.checkAbortedTransaction(repeated)).isEqualTo(legacySnapshot);
            if (!legacySnapshot) {
                retainedLedgers.clear();
                reloaded.trimExpiredAbortedTxns();
                snapshot(reloaded, maxReadPosition);
                assertThat(reloaded.checkAbortedTransaction(retainedFirst)).isFalse();
                assertThat(reloaded.checkAbortedTransaction(retainedLast)).isFalse();
            }
        } finally {
            try {
                CompletableFuture.allOf(processors.stream()
                                .map(SnapshotSegmentAbortedTxnProcessorImpl::closeAsync)
                                .toArray(CompletableFuture[]::new))
                        .get(10, TimeUnit.SECONDS);
            } finally {
                getConfig().setTransactionBufferSnapshotSegmentSize(originalCapacity);
            }
        }
    }

    private void snapshot(SnapshotSegmentAbortedTxnProcessorImpl processor, Position position) {
        // The worker can reject an index update while a segment write/delete is in flight. Retry only after
        // that operation yields, using the public snapshot future as the synchronization barrier.
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(processor.takeAbortedTxnsSnapshot(position).handle((ignored, error) -> error)
                        .get(5, TimeUnit.SECONDS)).isNull());
    }

    private void writeLegacySegments(String topicName, List<List<TxnID>> segments) throws Exception {
        var services = getPulsar().getTransactionBufferSnapshotServiceFactory();
        ReferenceCountedWriter<TransactionBufferSnapshotSegment> segmentReference = services
                .getTxnBufferSnapshotSegmentService().getReferenceWriter(TopicName.get(topicName).getNamespaceObject());
        ReferenceCountedWriter<TransactionBufferSnapshotIndexes> indexReference = services
                .getTxnBufferSnapshotIndexService().getReferenceWriter(TopicName.get(topicName).getNamespaceObject());
        try {
            var writer = segmentReference.getFuture().get(10, TimeUnit.SECONDS);
            List<TransactionBufferSnapshotIndex> indexes = new ArrayList<>();
            for (int i = 0; i < segments.size(); i++) {
                long dataLedger = (i + 1) * 10L;
                List<TxnIDData> ids = segments.get(i).stream()
                        .map(id -> new TxnIDData(id.getMostSigBits(), id.getLeastSigBits())).toList();
                TransactionBufferSnapshotSegment segment =
                        new TransactionBufferSnapshotSegment(topicName, i, dataLedger, 1, ids);
                MessageIdImpl receipt = (MessageIdImpl) writer.writeAsync("multiple-" + i + "-" + topicName, segment)
                        .get(10, TimeUnit.SECONDS);
                indexes.add(new TransactionBufferSnapshotIndex(i, dataLedger, 1,
                        receipt.getLedgerId(), receipt.getEntryId()));
            }
            TransactionBufferSnapshotIndexes index = new TransactionBufferSnapshotIndexes();
            index.setTopicName(topicName);
            index.setIndexList(indexes);
            index.setSnapshot(new TransactionBufferSnapshotIndexesMetadata(30, 2, List.of()));
            indexReference.getFuture().get(10, TimeUnit.SECONDS).writeAsync(topicName, index)
                    .get(10, TimeUnit.SECONDS);
        } finally {
            segmentReference.release();
            indexReference.release();
        }
    }
}
