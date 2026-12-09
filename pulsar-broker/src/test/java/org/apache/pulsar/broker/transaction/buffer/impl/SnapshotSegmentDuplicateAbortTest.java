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
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntriesCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService.ReferenceCountedWriter;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor.SnapshotType;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndex;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndexes;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndexesMetadata;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotSegment;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TxnIDData;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.Markers;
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
     * Legacy duplicate IDs must survive until their last segment expires, independently of other IDs.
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
                // B closes both segments and first appears before A. Retaining B must not keep A behind it.
                writeLegacySegments(topicName, List.of(
                        List.of(repeated, first, repeated), List.of(middle, repeated),
                        List.of(retainedFirst, retainedLast)));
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
                assertThat(recovered.checkAbortedTransaction(repeated))
                        .as("B must still be filtered while ledger 20 is retained")
                        .isTrue();
            }

            retainedLedgers.remove(20L);
            recovered.trimExpiredAbortedTxns();
            if (legacySnapshot) {
                assertThat(recovered.checkAbortedTransaction(repeated)).isFalse();
                assertThat(recovered.checkAbortedTransaction(middle)).isFalse();
                recovered.putAbortedTxnAndPosition(repeated, PositionFactory.create(40, 0));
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

    /**
     * An abort marker replayed after the snapshot's read position must extend the life of an old abort.
     */
    @Test(timeOut = 60_000)
    public void testReplayedDuplicateAbortSurvivesTrimmingAndReload() throws Exception {
        String topicName = newTopicName();
        int originalCapacity = getConfig().getTransactionBufferSnapshotSegmentSize();
        getConfig().setTransactionBufferSnapshotSegmentSize(8 + topicName.length() + 2 * 3);
        Position snapshotPosition = PositionFactory.create(10, 1);
        Position lastConfirmed = PositionFactory.create(20, 1);
        NavigableMap<Long, LedgerInfo> retainedLedgers = new ConcurrentSkipListMap<>();
        for (long ledgerId : List.of(10L, 15L, 16L, 20L, 30L)) {
            retainedLedgers.put(ledgerId, new LedgerInfo().setLedgerId(ledgerId));
        }
        ManagedLedger ledger = mock(ManagedLedger.class);
        when(ledger.getLedgersInfo()).thenReturn(retainedLedgers);
        when(ledger.getConfig()).thenReturn(new ManagedLedgerConfig());
        when(ledger.getLastConfirmedEntry()).thenReturn(lastConfirmed);
        ManagedCursor cursor = mock(ManagedCursor.class);
        when(ledger.newNonDurableCursor(any(Position.class), any(String.class))).thenReturn(cursor);
        when(cursor.hasMoreEntries()).thenReturn(true, false);
        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn(topicName);
        when(topic.getManagedLedger()).thenReturn(ledger);
        when(topic.getBrokerService()).thenReturn(getPulsar().getBrokerService());
        when(topic.getMaxReadPosition()).thenReturn(lastConfirmed);
        when(topic.getMaxReadPositionCallBack()).thenReturn((previous, current) -> { });

        TxnID expired = new TxnID(1, 1);
        TxnID repeated = new TxnID(1, 2);
        TxnID replayOnly = new TxnID(1, 3);
        TxnID retained = new TxnID(1, 4);
        doAnswer(invocation -> {
            ReadEntriesCallback callback = invocation.getArgument(1);
            callback.readEntriesComplete(List.of(abortEntry(repeated, 15, 0), abortEntry(repeated, 16, 0),
                    abortEntry(replayOnly, 16, 1), abortEntry(retained, 20, 1)), invocation.getArgument(2));
            return null;
        }).when(cursor).asyncReadEntries(anyInt(), any(ReadEntriesCallback.class), any(), any(Position.class));

        try {
            // Snapshot read position can lag behind its latest sealed segment if another transaction is ongoing.
            writeLegacySegments(topicName, List.of(List.of(expired, repeated), List.of(retained)),
                    List.of(), snapshotPosition);
            SnapshotSegmentAbortedTxnProcessorImpl recovered = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
            TopicTransactionBuffer buffer = new TopicTransactionBuffer(topic, recovered, SnapshotType.Segment);
            try {
                buffer.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);
                retainedLedgers.remove(10L);
                recovered.trimExpiredAbortedTxns();
                assertThat(buffer.isTxnAborted(expired, snapshotPosition)).isFalse();
                assertThat(buffer.isTxnAborted(repeated, PositionFactory.create(15, 0))).isTrue();
                assertThat(recovered.generateSnapshotStats(false).segmentsStats.unsealedAbortTxnIDSize)
                        .isEqualTo(2);
                snapshot(recovered, lastConfirmed);
            } finally {
                buffer.closeAsync().get(10, TimeUnit.SECONDS);
            }
            SnapshotSegmentAbortedTxnProcessorImpl reloaded = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
            try {
                assertThat(reloaded.recoverFromSnapshot().get(10, TimeUnit.SECONDS)).isEqualTo(lastConfirmed);
                assertThat(reloaded.checkAbortedTransaction(expired)).isFalse();
                assertThat(reloaded.checkAbortedTransaction(repeated)).isTrue();
                assertThat(reloaded.checkAbortedTransaction(replayOnly)).isTrue();
                assertThat(reloaded.checkAbortedTransaction(retained)).isTrue();
                Position nextMarker = PositionFactory.create(30, 0);
                reloaded.putAbortedTxnAndPosition(new TxnID(1, 5), nextMarker);
                assertThat(reloaded.generateSnapshotStats(false).segmentsStats.unsealedAbortTxnIDSize).isZero();
                snapshot(reloaded, nextMarker);
                retainedLedgers.clear();
                reloaded.trimExpiredAbortedTxns();
                assertThat(reloaded.checkAbortedTransaction(repeated)).isFalse();
                assertThat(reloaded.checkAbortedTransaction(replayOnly)).isFalse();
                assertThat(reloaded.checkAbortedTransaction(retained)).isFalse();
            } finally {
                reloaded.closeAsync().get(10, TimeUnit.SECONDS);
            }
        } finally {
            getConfig().setTransactionBufferSnapshotSegmentSize(originalCapacity);
        }
    }

    private static EntryImpl abortEntry(TxnID txnId, long ledgerId, long entryId) {
        ByteBuf marker = Markers.newTxnAbortMarker(-1L, txnId.getMostSigBits(), txnId.getLeastSigBits());
        try {
            return EntryImpl.create(ledgerId, entryId, marker);
        } finally {
            marker.release();
        }
    }

    private void snapshot(SnapshotSegmentAbortedTxnProcessorImpl processor, Position position) {
        // The worker can reject an index update while a segment write/delete is in flight. Retry only after
        // that operation yields, using the public snapshot future as the synchronization barrier.
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(processor.takeAbortedTxnsSnapshot(position).handle((ignored, error) -> error)
                        .get(5, TimeUnit.SECONDS)).isNull());
    }

    @DataProvider
    public Object[][] recoveredTails() {
        return new Object[][] {{false, false}, {true, false}, {false, true}, {true, true}};
    }

    /**
     * A legacy tail may record a newer abort for an ID also in a sealed segment. Preserve it through sealing,
     * trimming older segments, and reloading the resulting snapshot.
     * Repeated recovery must also keep tail-only IDs in the next persisted snapshot.
     */
    @Test(dataProvider = "recoveredTails", timeOut = 60_000)
    public void testRecoveredDuplicateTailDoesNotPreventTrimming(boolean tailHasUniqueId,
                                                                boolean repeatRecovery) throws Exception {
        String topicName = newTopicName();
        int capacity = tailHasUniqueId ? 4 : 2;
        int originalCapacity = getConfig().getTransactionBufferSnapshotSegmentSize();
        getConfig().setTransactionBufferSnapshotSegmentSize(8 + topicName.length() + capacity * 3);
        NavigableMap<Long, LedgerInfo> retainedLedgers = new ConcurrentSkipListMap<>();
        for (long ledgerId : List.of(10L, 20L, 30L)) {
            retainedLedgers.put(ledgerId, new LedgerInfo().setLedgerId(ledgerId));
        }
        ManagedLedger ledger = mock(ManagedLedger.class);
        when(ledger.getLedgersInfo()).thenReturn(retainedLedgers);
        when(ledger.getConfig()).thenReturn(new ManagedLedgerConfig());
        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn(topicName);
        when(topic.getManagedLedger()).thenReturn(ledger);
        when(topic.getBrokerService()).thenReturn(getPulsar().getBrokerService());
        Position maxReadPosition = PositionFactory.create(30, 2);
        when(topic.getMaxReadPosition()).thenReturn(maxReadPosition);
        List<TxnID> oldIds = new ArrayList<>();
        for (int id = 1; id <= 2 * capacity; id++) {
            oldIds.add(new TxnID(1, id));
        }
        TxnID tailOnly = new TxnID(1, 2 * capacity + 1);
        TxnID repeated = oldIds.getFirst();
        List<TxnID> tail = tailHasUniqueId
                ? List.of(repeated, tailOnly, tailOnly) : List.of(repeated);
        List<TxnID> retainedIds = new ArrayList<>();
        retainedIds.add(repeated);
        if (tailHasUniqueId) {
            retainedIds.add(tailOnly);
        }
        List<SnapshotSegmentAbortedTxnProcessorImpl> processors = new ArrayList<>();
        try {
            writeLegacySegments(topicName,
                    List.of(oldIds.subList(0, capacity), oldIds.subList(capacity, 2 * capacity)), tail);
            SnapshotSegmentAbortedTxnProcessorImpl recovered = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
            processors.add(recovered);
            assertThat(recovered.recoverFromSnapshot().get(10, TimeUnit.SECONDS)).isEqualTo(maxReadPosition);
            if (repeatRecovery) {
                assertThat(recovered.recoverFromSnapshot().get(10, TimeUnit.SECONDS)).isEqualTo(maxReadPosition);
                // Verify the next persisted snapshot with a fresh processor: the old map alone could still
                // report U aborted even after a second recovery incorrectly removed it from the unsealed tail.
                snapshot(recovered, maxReadPosition);
                recovered = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
                processors.add(recovered);
                assertThat(recovered.recoverFromSnapshot().get(10, TimeUnit.SECONDS)).isEqualTo(maxReadPosition);
                assertThat(recovered.generateSnapshotStats(false).segmentsStats.unsealedAbortTxnIDSize)
                        .isEqualTo(retainedIds.size());
            }
            if (tailHasUniqueId) {
                // An unsealed-only ID has no marker position in the legacy metadata and must survive old trims.
                assertThat(recovered.checkAbortedTransaction(tailOnly)).isTrue();
            }
            while (retainedIds.size() < capacity) {
                TxnID id = new TxnID(1, 2 * capacity + 2 + retainedIds.size());
                recovered.putAbortedTxnAndPosition(id, PositionFactory.create(30, retainedIds.size()));
                retainedIds.add(id);
            }
            for (int segment = 0; segment < 2; segment++) {
                retainedLedgers.remove((segment + 1) * 10L);
                recovered.trimExpiredAbortedTxns();
                for (TxnID id : oldIds.subList(1, (segment + 1) * capacity)) {
                    assertThat(recovered.checkAbortedTransaction(id)).as("expired transaction %s", id).isFalse();
                }
                for (TxnID id : retainedIds) {
                    assertThat(recovered.checkAbortedTransaction(id)).as("retained transaction %s", id).isTrue();
                }
            }
            assertThat(recovered.generateSnapshotStats(false).segmentsStats.unsealedAbortTxnIDSize).isZero();
            snapshot(recovered, maxReadPosition);
            SnapshotSegmentAbortedTxnProcessorImpl reloaded = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
            processors.add(reloaded);
            assertThat(reloaded.recoverFromSnapshot().get(10, TimeUnit.SECONDS)).isEqualTo(maxReadPosition);
            for (TxnID id : oldIds.subList(1, oldIds.size())) {
                assertThat(reloaded.checkAbortedTransaction(id)).isFalse();
            }
            for (TxnID id : retainedIds) {
                assertThat(reloaded.checkAbortedTransaction(id)).isTrue();
            }
            retainedLedgers.clear();
            reloaded.trimExpiredAbortedTxns();
            for (TxnID id : retainedIds) {
                assertThat(reloaded.checkAbortedTransaction(id)).isFalse();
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

    private void writeLegacySegments(String topicName, List<List<TxnID>> segments) throws Exception {
        writeLegacySegments(topicName, segments, List.of());
    }

    private void writeLegacySegments(String topicName, List<List<TxnID>> segments, List<TxnID> tail) throws Exception {
        writeLegacySegments(topicName, segments, tail, PositionFactory.create(30, 2));
    }

    private void writeLegacySegments(String topicName, List<List<TxnID>> segments, List<TxnID> tail,
                                     Position snapshotPosition) throws Exception {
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
            index.setSnapshot(new TransactionBufferSnapshotIndexesMetadata(snapshotPosition.getLedgerId(),
                    snapshotPosition.getEntryId(), tail.stream()
                    .map(id -> new TxnIDData(id.getMostSigBits(), id.getLeastSigBits())).toList()));
            indexReference.getFuture().get(10, TimeUnit.SECONDS).writeAsync(topicName, index)
                    .get(10, TimeUnit.SECONDS);
        } finally {
            segmentReference.release();
            indexReference.release();
        }
    }
}
