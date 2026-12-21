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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.PublishTrace;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.Topic.PublishContext;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.TransactionBuffer;
import org.apache.pulsar.broker.transaction.metadata.AbortedTxnRecord;
import org.apache.pulsar.broker.transaction.metadata.SegmentWatermark;
import org.apache.pulsar.broker.transaction.metadata.TxnEvent;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnOp;
import org.apache.pulsar.broker.transaction.metadata.TxnOpKind;
import org.apache.pulsar.broker.transaction.metadata.TxnPaths;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.broker.transaction.metadata.Versioned;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.Stat;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link MetadataTransactionBuffer} against the in-memory {@code MetadataStore}.
 * The TB's collaborators ({@link PersistentTopic}, {@link ManagedLedger}) are mocked so the test
 * focuses on the buffer's state machine and metadata interactions.
 */
public class MetadataTransactionBufferTest {

    private static final String SEGMENT = "segment://public/default/topic/0000-ffff-0";

    private MetadataStore store;
    private TxnMetadataStore txnStore;
    private ManagedLedger ledger;
    private PersistentTopic topic;
    private AtomicLong nextEntryId;

    @BeforeMethod
    public void setUp() throws Exception {
        store = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        txnStore = new TxnMetadataStore(store);
        nextEntryId = new AtomicLong(1);
        ledger = mockManagedLedger();
        topic = mockTopic(SEGMENT, ledger);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (store != null) {
            store.close();
        }
    }

    @Test
    public void openTxnAppend_pinsMaxReadPosition() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        Position firstPos = tb.appendBufferToTxn(txnId, 0, payload("a")).get();

        // maxReadPosition should be just before the first txn entry.
        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getPreviousPosition(firstPos));
        assertThat(tb.isTxnAborted(txnId, firstPos)).isFalse();
        assertThat(tb.getOngoingTxnCount()).isOne();
    }

    @Test
    public void concurrentOpenTxns_minPositionPins() throws Exception {
        TxnID t1 = new TxnID(1, 1);
        TxnID t2 = new TxnID(1, 2);
        createOpenHeader(t1);
        createOpenHeader(t2);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        Position p1 = tb.appendBufferToTxn(t1, 0, payload("a")).get();
        tb.appendBufferToTxn(t2, 0, payload("b")).get();

        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getPreviousPosition(p1));
    }

    @Test
    public void commitEvent_dropsTxn_advancesMaxReadPosition() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        tb.appendBufferToTxn(txnId, 0, payload("a")).get();

        // TC-side: flip header to COMMITTED + publish segment event.
        commitTxn(txnId);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txnId), TxnState.COMMITTED)).get();

        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.getOngoingTxnCount()).isZero();
            assertThat(tb.getCommittedTxnCount()).isOne();
        });

        // No OPEN txns pin the read position — should now sit at LAC.
        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
    }

    @Test
    public void abortEvent_marksAborted_isTxnAbortedTrue() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        Position firstPos = tb.appendBufferToTxn(txnId, 0, payload("a")).get();

        abortTxn(txnId);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txnId), TxnState.ABORTED)).get();

        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.isTxnAborted(txnId, firstPos)).isTrue();
            assertThat(tb.getAbortedTxnCount()).isOne();
            assertThat(tb.getOngoingTxnCount()).isZero();
        });
    }

    @Test
    public void terminalTxns_prunedFromCache_visibilityUnchanged() throws Exception {
        // Resolve many transactions (mixed commit/abort) and confirm the in-memory per-txn cache is
        // pruned back to empty rather than growing for the segment's lifetime, while visibility stays
        // correct: aborted txns remain filtered (via the durable aborted set) and committed/unknown
        // txns remain visible.
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        int n = 20;
        TxnID lastAborted = null;
        Position lastAbortedPos = null;
        TxnID lastCommitted = null;
        for (int i = 1; i <= n; i++) {
            TxnID txnId = new TxnID(1, i);
            createOpenHeader(txnId);
            Position p = tb.appendBufferToTxn(txnId, 0, payload("v" + i)).get();
            if (i % 2 == 0) {
                commitTxn(txnId);
                txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txnId), TxnState.COMMITTED)).get();
                lastCommitted = txnId;
            } else {
                abortTxn(txnId);
                txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txnId), TxnState.ABORTED)).get();
                lastAborted = txnId;
                lastAbortedPos = p;
            }
        }

        // Once every txn is terminal, the cache holds nothing (no OPEN txns remain).
        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.getOngoingTxnCount()).isZero();
            assertThat(tb.trackedTxnCount()).isZero();
        });

        // Visibility correctness survives pruning.
        assertThat(tb.isTxnAborted(lastAborted, lastAbortedPos)).isTrue();
        assertThat(tb.isTxnAborted(lastCommitted, PositionFactory.create(1, 0))).isFalse();
        assertThat(tb.getCommittedTxnCount()).isEqualTo(n / 2);
        assertThat(tb.getAbortedTxnCount()).isEqualTo(n / 2);
    }

    @Test
    public void appendToCommittedTxn_failsTxnConflict() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        // Pre-set header to COMMITTED — txn is terminal before any append.
        Stat created = txnStore.createHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.COMMITTED, Duration.ofMillis(5000),
                        Instant.ofEpochMilli(1000), Instant.ofEpochMilli(2000), null)).get();
        assertThat(created.getVersion()).isZero();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        assertThatThrownBy(() -> tb.appendBufferToTxn(txnId, 0, payload("a")).get())
                .hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
    }

    @Test
    public void unknownTxn_isTxnAbortedReturnsFalse() throws Exception {
        // P3.5 semantics: "below watermark + not in aborted set → visible". Unknown txns default
        // visible — orphans are eliminated by the publish-path ordering reversal (op-record
        // before ML append), so a txnId we have no record of is either long-cleaned-up
        // (committed) or never existed. Either way: visible/committed-default.
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        assertThat(tb.isTxnAborted(new TxnID(99, 99), PositionFactory.create(1, 0))).isFalse();
    }

    @Test
    public void restartAfterCommit_committedDataStillVisible() throws Exception {
        // The bug P3.5 fixes: after a TB restart on a topic with old committed transactional
        // data, the original /txn/id/<txnId> headers may have been GC'd. With P3's
        // "unknown → aborted" default + cleanup-on-apply, the committed messages would be
        // wrongly filtered. With P3.5's "unknown → visible (committed) below watermark", they
        // are not.
        //
        // Simulate: pre-populate the durable per-segment watermark (representing a TB instance
        // that previously processed commits and persisted the resolved-below mark). The header
        // and /txn/op records are absent — GC ran. Construct a fresh TB and verify the
        // committed txn's messages are visible.

        TxnID oldCommittedTxn = new TxnID(7, 42);
        // Watermark sits at 5:0 — below this is fully resolved per the previous TB instance.
        txnStore.casSegmentWatermark(SEGMENT,
                new org.apache.pulsar.broker.transaction.metadata.SegmentWatermark(5, 0),
                Optional.of(-1L)).get();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        // The bug fix: isTxnAborted no longer treats unknown-below-watermark as aborted, so
        // committed messages whose original /txn/id headers have been GC'd are still visible.
        assertThat(tb.isTxnAborted(oldCommittedTxn, PositionFactory.create(3, 5))).isFalse();
        // With no open txns recovered, maxReadPosition can advance past the watermark to LAC —
        // the absence of /txn/op records is positive evidence (by the orphan-elimination
        // invariant) that no unresolved txn data sits above the watermark.
        assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
    }

    @Test
    public void restartAfterAbort_abortedTxnStillFiltered() throws Exception {
        // Mirror of the commit scenario: an aborted txn's durable record persists in
        // /txn/segment-state/<segment>/aborted/<txnId> with an index entry on max position.
        // Across restarts, isTxnAborted continues to return true even if the original
        // /txn/id/<txnId> header has been GC'd.

        TxnID oldAbortedTxn = new TxnID(7, 99);
        String txnIdKey = TxnIds.toKey(oldAbortedTxn);
        txnStore.casSegmentWatermark(SEGMENT,
                new org.apache.pulsar.broker.transaction.metadata.SegmentWatermark(5, 0),
                Optional.of(-1L)).get();
        // Persisted aborted record. Header doesn't exist (GC'd).
        txnStore.putAbortedTxn(SEGMENT, txnIdKey, 3L, 5L).get();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        assertThat(tb.isTxnAborted(oldAbortedTxn, PositionFactory.create(3, 5))).isTrue();
    }

    @Test
    public void pruneTrimmedAborted_dropsBelowFirstValid_retainsAbove() throws Exception {
        // An aborted txn whose data the ML has fully trimmed (max position below the first valid
        // position) is dropped from both the durable aborted records and the in-memory set; an
        // aborted txn whose data is still readable is retained.
        TxnID trimmedTxn = new TxnID(1, 100);   // max position on ledger 1 — will be trimmed away
        TxnID liveTxn = new TxnID(1, 200);      // max position on ledger 10 — still readable
        txnStore.putAbortedTxn(SEGMENT, TxnIds.toKey(trimmedTxn), 1L, 5L).get();
        txnStore.putAbortedTxn(SEGMENT, TxnIds.toKey(liveTxn), 10L, 5L).get();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        assertThat(tb.isTxnAborted(trimmedTxn, PositionFactory.create(1, 5))).isTrue();
        assertThat(tb.isTxnAborted(liveTxn, PositionFactory.create(10, 5))).isTrue();

        // The ML has trimmed everything below ledger 5.
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(5, 0));
        tb.pruneTrimmedAbortedTxns().get();

        // In-memory: trimmed dropped, live retained.
        assertThat(tb.isTxnAborted(trimmedTxn, PositionFactory.create(1, 5))).isFalse();
        assertThat(tb.isTxnAborted(liveTxn, PositionFactory.create(10, 5))).isTrue();

        // Durable record also deleted: a fresh TB recovers only the live txn.
        MetadataTransactionBuffer tb2 = new MetadataTransactionBuffer(topic, txnStore);
        tb2.checkIfTBRecoverCompletely().get();
        assertThat(tb2.isTxnAborted(trimmedTxn, PositionFactory.create(1, 5))).isFalse();
        assertThat(tb2.isTxnAborted(liveTxn, PositionFactory.create(10, 5))).isTrue();
    }

    @Test
    public void clearSnapshotAndClose_waitsForStateUpdateInProgress_thenStopsUpdates() throws Exception {
        // The segment delete deletes the durable state after the topic: deleting the topic must wait for the
        // state update in progress, and no update may start afterwards, or it would re-create the state.
        TxnMetadataStore spyStore = spy(txnStore);
        CompletableFuture<Stat> watermarkWrite = new CompletableFuture<>();
        doReturn(watermarkWrite).when(spyStore).casSegmentWatermark(eq(SEGMENT), any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        tb.checkIfTBRecoverCompletely().get();

        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 1));
        tb.syncMaxReadPositionForNormalPublish(PositionFactory.create(10, 1), false);
        verify(spyStore).casSegmentWatermark(eq(SEGMENT), any(), any());

        CompletableFuture<Void> deleted = tb.clearSnapshotAndClose();
        assertThat(deleted).as("topic delete with a watermark write in progress").isNotDone();
        watermarkWrite.complete(new Stat(TxnPaths.segmentWatermarkPath(SEGMENT), 0, 0, 0, false, true));
        deleted.get();

        // No update starts once the topic delete has started
        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 2));
        tb.syncMaxReadPositionForNormalPublish(PositionFactory.create(10, 2), false);
        verify(spyStore, times(1)).casSegmentWatermark(eq(SEGMENT), any(), any());
    }

    @Test
    public void clearSnapshotAndClose_leavesStateOfTxnRecoveredAfterwards() throws Exception {
        // A terminal txn that recovery finds only once the topic delete has started: its outcome is neither
        // persisted nor are its op records deleted, so that it is recovered when the topic is loaded again, should
        // the delete fail.
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        Stat opRecord = txnStore.appendOp(TxnIds.toKey(txnId),
                new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        abortTxn(txnId);
        TxnMetadataStore spyStore = spy(txnStore);
        CompletableFuture<Void> opScanReleased = new CompletableFuture<>();
        doAnswer(inv -> opScanReleased.thenCompose(__ ->
                txnStore.listWritesBySegment(SEGMENT, inv.getArgument(1))))
                .when(spyStore).listWritesBySegment(eq(SEGMENT), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);

        tb.clearSnapshotAndClose().get();
        opScanReleased.complete(null);
        // Recovery applies the terminal txns it finds before it completes: stateTail was complete
        tb.checkIfTBRecoverCompletely().get();

        verify(spyStore, never()).putAbortedTxn(any(), any(), anyLong(), anyLong());
        assertThat(store.exists(opRecord.getPath()).get()).as("op record of the recovered txn").isTrue();
    }

    @Test
    public void clearSnapshotAndClose_stillAppliesQueuedOutcomeInMemory() throws Exception {
        // An outcome queued behind the state update in progress when the topic delete starts. Should the delete
        // fail, the topic keeps serving with this buffer: the outcome must still apply in memory, or the txn stays
        // open and keeps pinning maxReadPosition. Only its durable side effects are skipped.
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        TxnMetadataStore spyStore = spy(txnStore);
        CompletableFuture<Stat> watermarkWrite = new CompletableFuture<>();
        doReturn(watermarkWrite).when(spyStore).casSegmentWatermark(eq(SEGMENT), any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spyStore);
        tb.checkIfTBRecoverCompletely().get();
        Position txnPos = tb.appendBufferToTxn(txnId, 0, payload("a")).get();
        when(ledger.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 2));
        tb.syncMaxReadPositionForNormalPublish(PositionFactory.create(10, 2), false);
        verify(spyStore).casSegmentWatermark(eq(SEGMENT), any(), any());

        abortTxn(txnId);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(txnId), TxnState.ABORTED)).get();
        // The reconcile triggered by the event reads the header (the first read is the append's) and queues the
        // outcome behind the watermark write
        verify(spyStore, timeout(10_000).atLeast(2)).getHeader(TxnIds.toKey(txnId));
        CompletableFuture<Void> deleted = tb.clearSnapshotAndClose();
        watermarkWrite.complete(new Stat(TxnPaths.segmentWatermarkPath(SEGMENT), 0, 0, 0, false, true));
        deleted.get();

        Awaitility.await().untilAsserted(() -> {
            assertThat(tb.getOngoingTxnCount()).as("open txns once the abort is applied").isZero();
            assertThat(tb.isTxnAborted(txnId, txnPos)).isTrue();
        });
        assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(10, 2));
        verify(spyStore, never()).putAbortedTxn(any(), any(), anyLong(), anyLong());
        List<String> writeRecords = new ArrayList<>();
        txnStore.listWritesBySegment(SEGMENT, new ScanConsumer() {
            @Override
            public void onNext(GetResult r) {
                writeRecords.add(r.getStat().getPath());
            }

            @Override
            public void onError(Throwable throwable) {
            }

            @Override
            public void onCompleted() {
            }
        }).get();
        assertThat(writeRecords).as("op records of the aborted txn").hasSize(1);
    }

    @Test
    public void watermarkRecordDeletedUnderLiveBuffer_isCreatedAgain() throws Exception {
        // A versioned write of a record that is gone fails with BadVersion, like one against a newer version: the
        // buffer must then create the record again rather than keep writing against the version of the deleted one.
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        publish(tb, 1);
        Awaitility.await().untilAsserted(() -> assertThat(txnStore.getSegmentWatermark(SEGMENT).get()).isPresent());
        txnStore.deleteSegmentWatermark(SEGMENT).get();

        // The write after the delete finds the record gone, the next one creates it again
        publish(tb, 2);
        publish(tb, 3);

        Awaitility.await().untilAsserted(() -> assertThat(txnStore.getSegmentWatermark(SEGMENT).get())
                .as("watermark record after it was deleted under the live buffer")
                .hasValueSatisfying(v -> assertThat(v.value()).isEqualTo(new SegmentWatermark(10, 3))));
    }

    @Test
    public void recoveryDiscoveredOpenTxn_pinsAtWatermark() throws Exception {
        // /txn/op records exist for an open txn (broker was processing publishes for txn T;
        // T's resolution hadn't yet completed; watermark was persisted at 5:0 before the crash).
        // On restart the TB pins maxReadPosition at the persisted watermark — it doesn't know
        // T's real positions and must not expose any segment data above the watermark until T
        // resolves.

        TxnID openTxn = new TxnID(1, 1);
        createOpenHeader(openTxn);
        // Position values in the legacy /txn/op format are no longer read by recovery; only the
        // existence of the record matters (it tells recovery this txn is involved on this segment).
        txnStore.appendOp(TxnIds.toKey(openTxn),
                new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        // An OPEN txn whose only op record is on a *different* segment must not be recovered here.
        TxnID otherSegmentTxn = new TxnID(2, 2);
        createOpenHeader(otherSegmentTxn);
        txnStore.appendOp(TxnIds.toKey(otherSegmentTxn),
                new TxnOp(TxnOpKind.WRITE, "segment://public/default/topic/0000-ffff-1",
                        null, 0L, 0L, null)).get();
        txnStore.casSegmentWatermark(SEGMENT,
                new org.apache.pulsar.broker.transaction.metadata.SegmentWatermark(5, 0),
                Optional.of(-1L)).get();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.create(5, 0));
        // Only the same-segment txn is tracked; the other-segment op record isn't recovered here.
        assertThat(tb.getOngoingTxnCount()).isOne();
        // An OPEN recovery-discovered txn is not in the aborted set.
        assertThat(tb.isTxnAborted(openTxn, PositionFactory.create(5, 0))).isFalse();
    }

    @DataProvider
    public Object[][] recoveryWatermarks() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "recoveryWatermarks")
    public void recoveryBlocksDispatchUntilAllVisibilityStateIsLoaded(boolean hasWatermark) throws Exception {
        if (hasWatermark) {
            txnStore.casSegmentWatermark(SEGMENT, new SegmentWatermark(5, 0), Optional.of(-1L)).get();
        }
        TxnID abortedTxn = new TxnID(1, 1);
        txnStore.putAbortedTxn(SEGMENT, TxnIds.toKey(abortedTxn), 5, 0).get();
        Optional<Versioned<SegmentWatermark>> persistedWatermark = txnStore.getSegmentWatermark(SEGMENT).get();
        TxnMetadataStore delayedStore = spy(txnStore);
        CompletableFuture<Optional<Versioned<SegmentWatermark>>> watermarkRead = new CompletableFuture<>();
        CompletableFuture<Void> abortedScanReleased = new CompletableFuture<>();
        CompletableFuture<Void> writeScanReleased = new CompletableFuture<>();
        doReturn(watermarkRead).when(delayedStore).getSegmentWatermark(SEGMENT);
        doAnswer(inv -> abortedScanReleased.thenCompose(__ -> txnStore.scanAbortedTxns(
                inv.getArgument(0), inv.getArgument(1), inv.getArgument(2), inv.getArgument(3))))
                .when(delayedStore).scanAbortedTxns(eq(SEGMENT), any(), any(), any());
        doAnswer(inv -> writeScanReleased.thenCompose(__ ->
                txnStore.listWritesBySegment(SEGMENT, inv.getArgument(1))))
                .when(delayedStore).listWritesBySegment(eq(SEGMENT), any());
        TopicTransactionBuffer.MaxReadPositionCallBack callback =
                mock(TopicTransactionBuffer.MaxReadPositionCallBack.class);
        when(topic.getMaxReadPositionCallBack()).thenReturn(callback);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, delayedStore);
        try {
            assertThat(tb.checkIfTBRecoverCompletely()).isNotDone();
            assertThat(tb.getMaxReadPosition()).as("before the watermark read").isEqualTo(PositionFactory.EARLIEST);
            tb.syncMaxReadPositionForNormalPublish(ledger.getLastConfirmedEntry(), false);
            assertThat(tb.getMaxReadPosition()).as("normal publish during recovery")
                    .isEqualTo(PositionFactory.EARLIEST);

            watermarkRead.complete(persistedWatermark);
            verify(delayedStore, timeout(10_000)).scanAbortedTxns(eq(SEGMENT), any(), any(), any());
            assertThat(tb.getMaxReadPosition()).as("before aborted records are loaded")
                    .isEqualTo(PositionFactory.EARLIEST);
            abortedScanReleased.complete(null);
            verify(delayedStore, timeout(10_000)).listWritesBySegment(eq(SEGMENT), any());
            assertThat(tb.isTxnAborted(abortedTxn, PositionFactory.create(5, 0))).isTrue();
            assertThat(tb.getMaxReadPosition()).as("before unresolved writes are loaded")
                    .isEqualTo(PositionFactory.EARLIEST);
            tb.syncMaxReadPositionForNormalPublish(ledger.getLastConfirmedEntry(), false);
            assertThat(tb.getMaxReadPosition()).isEqualTo(PositionFactory.EARLIEST);
            verify(delayedStore, never()).casSegmentWatermark(any(), any(), any());

            writeScanReleased.complete(null);
            tb.checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);
            assertThat(tb.getMaxReadPosition()).isEqualTo(ledger.getLastConfirmedEntry());
            verify(callback).maxReadPositionMovedForward(PositionFactory.EARLIEST, ledger.getLastConfirmedEntry());
        } finally {
            watermarkRead.complete(persistedWatermark);
            abortedScanReleased.complete(null);
            writeScanReleased.complete(null);
            tb.closeAsync().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    public void recoveryDiscoveredAbortedTxns_filteredImmediatelyAfterRecovery() throws Exception {
        // Regression for the recovery race: txns whose headers are ABORTED and whose only remaining
        // trace is a leftover /txn/op record — no durable aborted record was ever written (the
        // previous broker crashed before applyTerminalNow persisted it). isTxnAborted must return
        // true for every such txn the instant recovery completes. ABORTED recovery entries aren't
        // watermark-pinned, so any visibility window here would expose the aborted data.
        //
        // The race only opens with multiple terminal txns: the first applyTerminalNow runs
        // synchronously (stateTail was complete) and adds itself, but a second is queued behind the
        // first's in-flight persist chain. We force exactly that by hanging the first putAbortedTxn,
        // so the second txn's queued apply cannot run before recovery completes — only the
        // synchronous hydrate in applyHeaderForRecovery makes it filtered in time.

        TxnID abortedA = new TxnID(7, 42);
        TxnID abortedB = new TxnID(7, 43);
        for (TxnID t : new TxnID[] {abortedA, abortedB}) {
            createOpenHeader(t);
            abortTxn(t);
            // Leftover op record on this segment; no putAbortedTxn — durable aborted record is gone.
            txnStore.appendOp(TxnIds.toKey(t),
                    new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        }

        // Spy the store and hang the first persisted-aborted-record write so its apply chain stays
        // in flight, blocking any txn queued behind it on stateTail.
        TxnMetadataStore spied = org.mockito.Mockito.spy(txnStore);
        CompletableFuture<Stat> firstPut = new CompletableFuture<>();
        java.util.concurrent.atomic.AtomicBoolean first = new java.util.concurrent.atomic.AtomicBoolean(true);
        doAnswer(inv -> {
            if (first.getAndSet(false)) {
                return firstPut;
            }
            return inv.callRealMethod();
        }).when(spied).putAbortedTxn(any(), any(), org.mockito.ArgumentMatchers.anyLong(),
                org.mockito.ArgumentMatchers.anyLong());

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, spied);
        tb.checkIfTBRecoverCompletely().get();

        // Both must be filtered as of recovery completion — without the synchronous hydrate, the
        // txn queued behind the hung persist would still read as visible here.
        assertThat(tb.isTxnAborted(abortedA, PositionFactory.create(10, 0))).isTrue();
        assertThat(tb.isTxnAborted(abortedB, PositionFactory.create(10, 0))).isTrue();

        // Release the hung write so the apply chain can drain cleanly.
        firstPut.complete(null);
    }

    @Test
    public void recoveryDiscoveredAbortedTxn_persistsAbortedRecordAtSegmentLac() throws Exception {
        // Regression for the prune-key bug: a recovery-discovered aborted txn has unknown
        // positions, so persistAbortedRecord falls back to the segment LAC — NOT the durable
        // watermark. The txn's data sits above the watermark, so keying the record on the
        // watermark would let trim-pruning drop it while the data is still readable.
        TxnID abortedTxn = new TxnID(8, 99);
        String txnIdKey = TxnIds.toKey(abortedTxn);
        createOpenHeader(abortedTxn);
        abortTxn(abortedTxn);
        txnStore.appendOp(txnIdKey, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 0L, 0L, null)).get();
        // Watermark (5,0) is well below the segment LAC (10,0).
        txnStore.casSegmentWatermark(SEGMENT,
                new org.apache.pulsar.broker.transaction.metadata.SegmentWatermark(5, 0),
                Optional.of(-1L)).get();

        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        // The aborted record is persisted on stateTail after recovery completes; await it and
        // assert its stored max position is the LAC (10,0), not the watermark (5,0).
        Awaitility.await().untilAsserted(() -> {
            var opt = store.get(TxnPaths.segmentAbortedTxnPath(SEGMENT, txnIdKey)).get();
            assertThat(opt).isPresent();
            AbortedTxnRecord rec = TxnMetadataStore.fromJson(opt.get().getValue(), AbortedTxnRecord.class);
            assertThat(rec.maxLedgerId()).isEqualTo(10L);
            assertThat(rec.maxEntryId()).isEqualTo(0L);
        });
    }

    @Test
    public void publishOrdering_opRecordWrittenBeforeMlAppend() throws Exception {
        // The orphan-elimination invariant: when appendBufferToTxn returns, both /txn/op and
        // the ML entry exist. With the reversed ordering, the op record is written first; if
        // the ML append then fails, the op record is still present and the TC's timeout sweep
        // will abort the txn and clean up. The reverse — entry without op — cannot happen by
        // construction.

        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        tb.appendBufferToTxn(txnId, 0, payload("a")).get();

        // /txn/op record should exist for this txn on this segment.
        java.util.List<TxnOp> hits = new java.util.ArrayList<>();
        txnStore.listWritesBySegment(SEGMENT,
                new org.apache.pulsar.metadata.api.ScanConsumer() {
                    @Override
                    public void onNext(org.apache.pulsar.metadata.api.GetResult r) {
                        hits.add(TxnMetadataStore.fromJson(r.getValue(), TxnOp.class));
                    }
                    @Override public void onError(Throwable t) { }
                    @Override public void onCompleted() { }
                }).get();
        assertThat(hits).hasSize(1);
        assertThat(hits.get(0).getKind()).isEqualTo(TxnOpKind.WRITE);
        // The WRITE op record carries sentinel positions (0/0); positions live in TB's
        // in-memory tracking, not in the op record.
        assertThat(hits.get(0).getLedgerId()).isZero();
        assertThat(hits.get(0).getEntryId()).isZero();
    }

    @Test
    public void publishOrdering_entriesLandInPublishOrderWhenOpRecordsAreWrittenOutOfOrder() throws Exception {
        // The op records of concurrent appends can be written in any order: on a store without native
        // sequence keys, two appends to a txn race on its sequence counter and the loser retries. The
        // entries must still land, and the publishes be acknowledged, in publish order: a producer
        // acknowledged out of order drops its connection and re-sends its pending messages.
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Void> firstOpRecordHeld = new CompletableFuture<>();
        TxnMetadataStore store = holdingFirstOpRecordWrite(firstOpRecordHeld);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();

        var firstTrace = new PublishTrace(0);
        var secondTrace = new PublishTrace(0);
        var firstContext = mock(PublishContext.class);
        var secondContext = mock(PublishContext.class);
        when(firstContext.getPublishTrace()).thenReturn(firstTrace);
        when(secondContext.getPublishTrace()).thenReturn(secondTrace);
        ByteBuf firstBytes = payload("a");
        ByteBuf secondBytes = payload("b");
        CompletableFuture<Position> first = tb.appendBufferToTxn(txnId, 0, firstBytes, firstContext);
        CompletableFuture<Position> second = tb.appendBufferToTxn(txnId, 1, secondBytes, secondContext);

        // The in-memory store has written the second op record, while the first one is held back.
        verify(store, times(2)).appendOp(any(), any());
        assertThat(second).as("the append whose op record is written first").isNotDone();
        verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());

        firstOpRecordHeld.complete(null);
        assertThat(first.get()).isLessThan(second.get());
        verify(ledger).asyncAddEntry(eq(firstBytes), any(), eq(firstContext));
        verify(ledger).asyncAddEntry(eq(secondBytes), any(), eq(secondContext));
        for (var trace : List.of(firstTrace, secondTrace)) {
            long now = System.nanoTime();
            assertThat(trace.receipt(SEGMENT, now, now)).contains("topic_v5_txn", "transaction_buffer_write_op_record",
                    "transaction_buffer_publish_queue", "transaction_buffer_handoff_lock_wait",
                    "transaction_buffer_track_position");
        }
        firstBytes.release();
        secondBytes.release();
    }

    @Test
    public void publishOrdering_metadataFailureRejectsTheQueuedPublishGeneration() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Stat> firstOpRecordWrite = new CompletableFuture<>();
        TxnMetadataStore store = spy(txnStore);
        doReturn(firstOpRecordWrite).doCallRealMethod().when(store).appendOp(any(), any());
        List<CompletableFuture<Void>> closes = captureTopicCloses();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf firstBytes = payload("a");
        ByteBuf secondBytes = payload("b");
        ByteBuf plainBytes = payload("plain");
        try {
            CompletableFuture<Position> first = tb.appendBufferToTxn(txnId, 120, firstBytes);
            CompletableFuture<Position> second = tb.appendBufferToTxn(txnId, 121, secondBytes);
            AtomicInteger plainCallbacks = new AtomicInteger();
            CompletableFuture<Position> plain = addPlainEntry(tb, plainBytes, plainCallbacks);
            assertThat(second).isNotDone();
            MetadataStoreException injected = new MetadataStoreException("injected pre-ledger failure");
            firstOpRecordWrite.completeExceptionally(injected);
            assertThatThrownBy(first::get).hasCause(injected);
            assertThatThrownBy(second::get).hasCause(injected);
            assertThatThrownBy(plain::get).hasRootCauseInstanceOf(MetadataStoreException.class);
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
            assertThat(firstBytes.refCnt()).isOne();
            assertThat(secondBytes.refCnt()).isOne();
            assertThat(plainBytes.refCnt()).isOne();
            assertThat(plainCallbacks).hasValue(1);
            assertThat(closes).hasSize(1);
            verify(topic, times(1)).close(true);
            closes.get(0).complete(null);
            verify(topic, times(1)).close(true);
            assertThat(plainCallbacks).hasValue(1);

            // A loaded replacement buffer has a new ordering generation. No permanent poisoned
            // tail or persisted format change prevents its lower sequence from reaching the ledger.
            MetadataTransactionBuffer replacement = new MetadataTransactionBuffer(topic, store);
            replacement.checkIfTBRecoverCompletely().get();
            ByteBuf retry = payload("a");
            try {
                assertThat(replacement.appendBufferToTxn(txnId, 120, retry).get())
                        .isEqualTo(PositionFactory.create(10, 1));
            } finally {
                retry.release();
                replacement.closeAsync().get();
            }
        } finally {
            firstBytes.release();
            secondBytes.release();
            plainBytes.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_queuedFailureDoesNotWaitForAnotherMetadataWriteOrClose() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Stat> firstWrite = new CompletableFuture<>();
        CompletableFuture<Stat> laterWrite = new CompletableFuture<>();
        TxnMetadataStore store = spy(txnStore);
        doReturn(firstWrite, laterWrite).when(store).appendOp(any(), any());
        List<CompletableFuture<Void>> closes = captureTopicCloses();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf firstBytes = payload("first");
        ByteBuf laterBytes = payload("later");
        try {
            CompletableFuture<Position> first = tb.appendBufferToTxn(txnId, 120, firstBytes);
            CompletableFuture<Position> later = tb.appendBufferToTxn(txnId, 121, laterBytes);
            AtomicInteger laterCompletions = new AtomicInteger();
            later.whenComplete((__, error) -> laterCompletions.incrementAndGet());
            MetadataStoreException injected = new MetadataStoreException("metadata unavailable");
            firstWrite.completeExceptionally(injected);
            assertThatThrownBy(first::get).hasCause(injected);
            assertThat(later).isCompletedExceptionally();
            assertThatThrownBy(later::get).hasCause(injected);
            assertThat(laterWrite).isNotDone();
            laterWrite.completeExceptionally(new MetadataStoreException("late metadata failure"));
            assertThat(laterCompletions).hasValue(1);
            assertThat(closes).hasSize(1);
            verify(topic, times(1)).close(true);
            assertThat(firstBytes.refCnt()).isOne();
            assertThat(laterBytes.refCnt()).isOne();
        } finally {
            laterWrite.completeExceptionally(new MetadataStoreException("late metadata failure"));
            firstBytes.release();
            laterBytes.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_metadataStoreReentryCannotPassTheFailedFirstPublish() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Stat> firstWrite = new CompletableFuture<>();
        TxnMetadataStore store = spy(txnStore);
        AtomicReference<MetadataTransactionBuffer> buffer = new AtomicReference<>();
        AtomicReference<CompletableFuture<Position>> reentered = new AtomicReference<>();
        AtomicInteger writes = new AtomicInteger();
        List<CompletableFuture<Void>> closes = captureTopicCloses();
        ByteBuf firstBytes = payload("first");
        ByteBuf laterBytes = payload("reentered");
        doAnswer(invocation -> {
            if (writes.getAndIncrement() == 0) {
                reentered.set(buffer.get().appendBufferToTxn(txnId, 121, laterBytes));
                return firstWrite;
            }
            return invocation.callRealMethod();
        }).when(store).appendOp(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        buffer.set(tb);
        tb.checkIfTBRecoverCompletely().get();
        try {
            CompletableFuture<Position> first = tb.appendBufferToTxn(txnId, 120, firstBytes);
            assertThat(reentered.get()).isNotDone();
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());
            MetadataStoreException injected = new MetadataStoreException("reentered metadata failure");
            firstWrite.completeExceptionally(injected);
            assertThatThrownBy(first::get).hasCause(injected);
            assertThatThrownBy(() -> reentered.get().get()).hasCause(injected);
            assertThat(closes).hasSize(1);
            assertThat(firstBytes.refCnt()).isOne();
            assertThat(laterBytes.refCnt()).isOne();
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());
        } finally {
            firstBytes.release();
            laterBytes.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_closeAdmissionPrecedesFailureCallbacks() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        captureTopicCloses();
        AtomicBoolean closeStarted = new AtomicBoolean();
        CompletableFuture<Void> close = new CompletableFuture<>();
        when(topic.close(true)).thenAnswer(invocation -> {
            closeStarted.set(true);
            return close;
        });
        TxnMetadataStore store = spy(txnStore);
        CompletableFuture<Stat> nativeWrite = new CompletableFuture<>();
        doReturn(nativeWrite).when(store).appendOp(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf bytes = payload("first");
        AtomicReference<Boolean> closeAtFailure = new AtomicReference<>();
        try {
            CompletableFuture<Position> append = tb.appendBufferToTxn(txnId, 120, bytes);
            append.whenComplete((__, error) -> closeAtFailure.set(closeStarted.get()));
            MetadataStoreException injected = new MetadataStoreException("metadata unavailable");
            nativeWrite.completeExceptionally(injected);
            assertThatThrownBy(append::get).hasCause(injected);
            assertThat(closeAtFailure.get()).as("topic admission must close before the failed send callback").isTrue();
            assertThat(close).as("the send failure need not await asynchronous close completion").isNotDone();
            assertThat(bytes.refCnt()).isOne();
            verify(topic, times(1)).close(true);
        } finally {
            close.complete(null);
            bytes.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_synchronousCloseFailurePreservesTheOriginalMetadataFailure() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        captureTopicCloses();
        doThrow(new RejectedExecutionException("close rejected")).when(topic).close(true);
        TxnMetadataStore store = spy(txnStore);
        MetadataStoreException injected = new MetadataStoreException("metadata unavailable");
        doReturn(CompletableFuture.failedFuture(injected)).when(store).appendOp(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf bytes = payload("first");
        try {
            assertThatThrownBy(() -> tb.appendBufferToTxn(txnId, 120, bytes).get()).hasCause(injected);
            assertThat(bytes.refCnt()).isOne();
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), any(), any());
        } finally {
            bytes.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_appendQueuedPastTheAbortOfItsTxnIsRejected() throws Exception {
        // An append whose op record is written waits for the appends before it. An abort of its txn
        // applied meanwhile records the positions known then (none here, so the LAC): an entry
        // appended afterwards would sit above the aborted record, and be read as committed once the
        // record is pruned because the ledger trimmed past it.
        TxnID heldTxn = new TxnID(1, 1);
        TxnID abortedTxn = new TxnID(1, 2);
        createOpenHeader(heldTxn);
        createOpenHeader(abortedTxn);
        CompletableFuture<Void> firstOpRecordHeld = new CompletableFuture<>();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic,
                holdingFirstOpRecordWrite(firstOpRecordHeld));
        tb.checkIfTBRecoverCompletely().get();

        CompletableFuture<Position> first = tb.appendBufferToTxn(heldTxn, 0, payload("a"));
        CompletableFuture<Position> second = tb.appendBufferToTxn(abortedTxn, 0, payload("b"));
        abortTxn(abortedTxn);
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(TxnIds.toKey(abortedTxn), TxnState.ABORTED)).get();
        Awaitility.await().untilAsserted(() -> assertThat(tb.getAbortedTxnCount()).isOne());

        firstOpRecordHeld.complete(null);
        assertThat(first.get()).isEqualTo(PositionFactory.create(10, 1));
        assertThatThrownBy(second::get).hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
        verify(ledger, times(1)).asyncAddEntry(any(ByteBuf.class), any(), any());
    }

    @Test
    public void publishOrdering_plainEntriesLandAfterTheTransactionalAppendsPublishedBeforeThem() throws Exception {
        // A transactional append writes its op record before its entry goes to the ledger, while a non-transactional
        // entry would go right away. One published after a pending append must still land, and its publish be
        // acknowledged, after it: a producer acknowledged out of order drops its connection and re-sends.
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Void> opRecordHeld = new CompletableFuture<>();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, holdingFirstOpRecordWrite(opRecordHeld));
        tb.checkIfTBRecoverCompletely().get();

        CompletableFuture<Position> txnAppend = tb.appendBufferToTxn(txnId, 0, payload("a"));
        ByteBuf plain = payload("b");
        CompletableFuture<Position> plainAdd = addPlainEntry(tb, plain);
        CompletableFuture<Position> laterPlainAdd = addPlainEntry(tb, payload("c"));
        // The publisher releases the entry once the publish call returns: the buffer holds it until it adds it.
        plain.release();
        assertThat(plain.refCnt()).isOne();
        assertThat(plainAdd).isNotDone();
        verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());

        opRecordHeld.complete(null);
        assertThat(txnAppend.get()).isEqualTo(PositionFactory.create(10, 1));
        assertThat(plainAdd).isCompletedWithValue(PositionFactory.create(10, 2));
        assertThat(laterPlainAdd).isCompletedWithValue(PositionFactory.create(10, 3));
        assertThat(plain.refCnt()).isZero();
    }

    @Test
    public void publishOrdering_plainEntryGoesStraightToTheLedgerWhenNoAppendIsPending() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();

        ByteBuf plain = payload("a");
        assertThat(addPlainEntry(tb, plain)).isCompletedWithValue(PositionFactory.create(10, 1));
        assertThat(plain.refCnt()).as("not retained by the buffer").isOne();
        // The in-memory store writes the op record right away, so the append's entry is already in the ledger.
        assertThat(tb.appendBufferToTxn(txnId, 0, payload("b"))).isCompletedWithValue(PositionFactory.create(10, 2));
        assertThat(addPlainEntry(tb, payload("c"))).isCompletedWithValue(PositionFactory.create(10, 3));
    }

    @Test
    public void publishOrdering_permanentTxnRejectionDoesNotHoldUpThePlainEntriesBehindIt() throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Stat> opRecordWrite = new CompletableFuture<>();
        TxnMetadataStore store = spy(txnStore);
        doReturn(opRecordWrite).when(store).appendOp(any(), any());
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf txnBytes = payload("a");
        ByteBuf firstPlain = payload("b");
        ByteBuf secondPlain = payload("c");
        try {
            CompletableFuture<Position> txnAppend = tb.appendBufferToTxn(txnId, 0, txnBytes);
            CompletableFuture<Position> firstAdd = addPlainEntry(tb, firstPlain);
            CompletableFuture<Position> secondAdd = addPlainEntry(tb, secondPlain);
            assertThat(firstAdd).isNotDone();
            assertThat(secondAdd).isNotDone();

            // A typed terminal rejection is a permanent SDK failure, not a retryable sequence gap.
            opRecordWrite.completeExceptionally(new BrokerServiceException.NotAllowedException("TxnConflict"));
            assertThatThrownBy(txnAppend::get).hasCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
            assertThat(firstAdd).isCompletedWithValue(PositionFactory.create(10, 1));
            assertThat(secondAdd).isCompletedWithValue(PositionFactory.create(10, 2));
            verify(topic, never()).close(true);
            assertThat(txnBytes.refCnt()).isOne();
            assertThat(firstPlain.refCnt()).isOne();
            assertThat(secondPlain.refCnt()).isOne();
        } finally {
            txnBytes.release();
            firstPlain.release();
            secondPlain.release();
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_burstQueuedBehindAWrittenOpRecordIsHandedOverWithoutGrowingTheStack()
            throws Exception {
        // The publishes queued behind a pending op-record write all go once it completes, on the thread
        // completing it: handing each one over from the callback of the one before overflows the stack.
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Void> opRecordHeld = new CompletableFuture<>();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, holdingFirstOpRecordWrite(opRecordHeld));
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf txnBytes = payload("txn");
        List<ByteBuf> plainBytes = new ArrayList<>();
        try {
            CompletableFuture<Position> txnAppend = tb.appendBufferToTxn(txnId, 0, txnBytes);
            AtomicInteger plainCallbacks = new AtomicInteger();
            List<CompletableFuture<Position>> plainAdds = addPlainEntryBurst(tb, plainBytes, plainCallbacks);
            assertThat(plainAdds).noneMatch(CompletableFuture::isDone);

            opRecordHeld.complete(null);

            assertThat(txnAppend.get()).isEqualTo(PositionFactory.create(10, 1));
            assertThat(plainCallbacks).hasValue(PUBLISH_BURST);
            for (int i = 0; i < PUBLISH_BURST; i++) {
                assertThat(plainAdds.get(i)).isCompletedWithValue(PositionFactory.create(10, i + 2));
                assertThat(plainBytes.get(i).refCnt()).as("released by the buffer").isOne();
            }
            assertThat(txnBytes.refCnt()).isOne();
        } finally {
            txnBytes.release();
            plainBytes.forEach(ByteBuf::release);
            tb.closeAsync().get();
        }
    }

    @Test
    public void publishOrdering_burstQueuedBehindAFailedOpRecordIsRejectedWithoutGrowingTheStack()
            throws Exception {
        TxnID txnId = new TxnID(1, 1);
        createOpenHeader(txnId);
        CompletableFuture<Stat> opRecordWrite = new CompletableFuture<>();
        TxnMetadataStore store = spy(txnStore);
        doReturn(opRecordWrite).when(store).appendOp(any(), any());
        captureTopicCloses();
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, store);
        tb.checkIfTBRecoverCompletely().get();
        ByteBuf txnBytes = payload("txn");
        List<ByteBuf> plainBytes = new ArrayList<>();
        try {
            CompletableFuture<Position> txnAppend = tb.appendBufferToTxn(txnId, 0, txnBytes);
            AtomicInteger plainCallbacks = new AtomicInteger();
            List<CompletableFuture<Position>> plainAdds = addPlainEntryBurst(tb, plainBytes, plainCallbacks);
            assertThat(plainAdds).noneMatch(CompletableFuture::isDone);

            MetadataStoreException injected = new MetadataStoreException("injected pre-ledger failure");
            opRecordWrite.completeExceptionally(injected);

            assertThatThrownBy(txnAppend::get).hasCause(injected);
            assertThat(plainCallbacks).hasValue(PUBLISH_BURST);
            for (int i = 0; i < PUBLISH_BURST; i++) {
                assertThat(plainAdds.get(i)).isCompletedExceptionally();
                assertThat(plainBytes.get(i).refCnt()).as("released by the buffer").isOne();
            }
            assertThatThrownBy(plainAdds.get(PUBLISH_BURST - 1)::get)
                    .hasRootCauseInstanceOf(MetadataStoreException.class);
            verify(ledger, never()).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
            verify(topic, times(1)).close(true);
            assertThat(txnBytes.refCnt()).isOne();
        } finally {
            txnBytes.release();
            plainBytes.forEach(ByteBuf::release);
            tb.closeAsync().get();
        }
    }

    // ---- helpers -----------------------------------------------------------

    /** Enough publishes queued at once to overflow the stack if each is handed over by the one before. */
    private static final int PUBLISH_BURST = 4096;

    /** Queue {@link #PUBLISH_BURST} non-transactional entries, adding each one's bytes to {@code entries}. */
    private List<CompletableFuture<Position>> addPlainEntryBurst(MetadataTransactionBuffer tb, List<ByteBuf> entries,
                                                                 AtomicInteger callbacks) {
        List<CompletableFuture<Position>> adds = new ArrayList<>(PUBLISH_BURST);
        for (int i = 0; i < PUBLISH_BURST; i++) {
            ByteBuf entry = payload("plain-" + i);
            entries.add(entry);
            adds.add(addPlainEntry(tb, entry, callbacks));
        }
        return adds;
    }

    @Test
    public void recoveryFailure_closesTheTopicSoThatItReloads() throws Exception {
        TxnMetadataStore failing = spy(txnStore);
        CompletableFuture<Optional<Versioned<SegmentWatermark>>> watermark = new CompletableFuture<>();
        doReturn(watermark).when(failing).getSegmentWatermark(SEGMENT);
        AtomicReference<TransactionBuffer> published = new AtomicReference<>();
        runTopicTasksInline(published);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, failing);
        published.set(tb);

        MetadataStoreException injected = new MetadataStoreException("injected watermark read failure");
        watermark.completeExceptionally(injected);
        assertThatThrownBy(() -> tb.checkIfTBRecoverCompletely().get(5, TimeUnit.SECONDS)).hasCause(injected);
        // Without the close, nothing ever completes recovery: no retained entry would become dispatchable again.
        verify(topic).close(true);
    }

    @Test
    public void recoveryFailureInTheConstructor_closesTheTopicOnceItPublishedTheBuffer() throws Exception {
        TxnMetadataStore failing = spy(txnStore);
        doThrow(new MetadataStoreException("injected subscription failure"))
                .when(failing).subscribeSegmentEvents(eq(SEGMENT), any());
        AtomicReference<TransactionBuffer> published = new AtomicReference<>();
        List<Runnable> delayed = runTopicTasksInline(published);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, failing);

        assertThatThrownBy(() -> tb.checkIfTBRecoverCompletely().get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(MetadataStoreException.class);
        // The topic's close() closes its buffer, which the topic constructor has not published yet.
        verify(topic, never()).close(true);
        published.set(tb);
        assertThat(delayed).hasSize(1);
        delayed.remove(0).run();
        verify(topic).close(true);
    }

    /**
     * Runs the broker executor's tasks inline, keeps its delayed tasks for the test to run, and makes the topic
     * report {@code published} as its transaction buffer.
     */
    private List<Runnable> runTopicTasksInline(AtomicReference<TransactionBuffer> published) {
        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        doAnswer(invocation -> {
            invocation.<Runnable>getArgument(0).run();
            return null;
        }).when(executor).execute(any(Runnable.class));
        List<Runnable> delayed = new ArrayList<>();
        doAnswer(invocation -> {
            delayed.add(invocation.getArgument(0));
            return mock(ScheduledFuture.class);
        }).when(executor).schedule(any(Runnable.class), anyLong(), any(TimeUnit.class));
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getExecutor()).thenReturn(executor);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        BrokerService broker = mock(BrokerService.class);
        when(broker.getPulsar()).thenReturn(pulsar);
        when(topic.getBrokerService()).thenReturn(broker);
        when(topic.getTransactionBuffer()).thenAnswer(invocation -> published.get());
        when(topic.close(true)).thenReturn(CompletableFuture.completedFuture(null));
        return delayed;
    }

    private List<CompletableFuture<Void>> captureTopicCloses() {
        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getExecutor()).thenReturn(executor);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        BrokerService broker = mock(BrokerService.class);
        when(broker.getPulsar()).thenReturn(pulsar);
        when(topic.getBrokerService()).thenReturn(broker);
        List<CompletableFuture<Void>> closes = new ArrayList<>();
        when(topic.close(true)).thenAnswer(invocation -> {
            CompletableFuture<Void> closing = new CompletableFuture<>();
            closes.add(closing);
            return closing;
        });
        return closes;
    }

    private static ByteBuf payload(String s) {
        return Unpooled.copiedBuffer(s.getBytes());
    }

    /** {@link #txnStore}, with the first op-record write completing only once {@code release} does. */
    private TxnMetadataStore holdingFirstOpRecordWrite(CompletableFuture<Void> release) {
        AtomicInteger opRecordWrites = new AtomicInteger();
        TxnMetadataStore store = spy(txnStore);
        doAnswer(inv -> {
            CompletableFuture<?> written = (CompletableFuture<?>) inv.callRealMethod();
            return opRecordWrites.getAndIncrement() == 0
                    ? written.thenCombine(release, (stat, __) -> stat) : written;
        }).when(store).appendOp(any(), any());
        return store;
    }

    /** Add a non-transactional entry through the buffer, as a publish on the topic does. */
    private CompletableFuture<Position> addPlainEntry(MetadataTransactionBuffer tb, ByteBuf entry) {
        return addPlainEntry(tb, entry, null);
    }

    private CompletableFuture<Position> addPlainEntry(MetadataTransactionBuffer tb, ByteBuf entry,
                                                     AtomicInteger callbacks) {
        CompletableFuture<Position> added = new CompletableFuture<>();
        tb.addEntryInPublishOrder(ledger, entry, 1, new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                if (callbacks != null) {
                    callbacks.incrementAndGet();
                }
                added.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                if (callbacks != null) {
                    callbacks.incrementAndGet();
                }
                added.completeExceptionally(exception);
            }
        }, null);
        return added;
    }

    /** A non-transactional publish at {@code 10:entryId}, the last entry of the segment from then on. */
    private void publish(MetadataTransactionBuffer tb, long entryId) {
        Position position = PositionFactory.create(10, entryId);
        when(ledger.getLastConfirmedEntry()).thenReturn(position);
        tb.syncMaxReadPositionForNormalPublish(position, false);
    }

    private void createOpenHeader(TxnID txnId) throws Exception {
        txnStore.createHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.OPEN, Duration.ofMillis(60_000),
                        Instant.ofEpochMilli(1000), null, null)).get();
    }

    private void commitTxn(TxnID txnId) throws Exception {
        var v = txnStore.getHeader(TxnIds.toKey(txnId)).get().orElseThrow();
        var h = v.value();
        txnStore.updateHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.COMMITTED, h.getTimeout(), h.getCreatedAt(), Instant.now(), null),
                v.version()).get();
    }

    private void abortTxn(TxnID txnId) throws Exception {
        var v = txnStore.getHeader(TxnIds.toKey(txnId)).get().orElseThrow();
        var h = v.value();
        txnStore.updateHeader(TxnIds.toKey(txnId),
                new TxnHeader(TxnState.ABORTED, h.getTimeout(), h.getCreatedAt(), Instant.now(), null),
                v.version()).get();
    }

    private ManagedLedger mockManagedLedger() {
        ManagedLedger ml = mock(ManagedLedger.class);
        when(ml.getLastConfirmedEntry()).thenReturn(PositionFactory.create(10, 0));
        // asyncAddEntry: synthesize a unique increasing position, invoke addComplete.
        doAnswer(inv -> {
            AsyncCallbacks.AddEntryCallback cb = inv.getArgument(1);
            Position p = PositionFactory.create(10, nextEntryId.getAndIncrement());
            cb.addComplete(p, inv.getArgument(0), inv.getArgument(2));
            return null;
        }).when(ml).asyncAddEntry(any(ByteBuf.class), any(), any());
        doAnswer(inv -> {
            AsyncCallbacks.AddEntryCallback cb = inv.getArgument(2);
            Position p = PositionFactory.create(10, nextEntryId.getAndIncrement());
            cb.addComplete(p, inv.getArgument(0), inv.getArgument(3));
            return null;
        }).when(ml).asyncAddEntry(any(ByteBuf.class), anyInt(), any(), any());
        when(ml.getPreviousPosition(any())).thenAnswer(inv -> {
            Position p = inv.getArgument(0);
            return PositionFactory.create(p.getLedgerId(), p.getEntryId() - 1);
        });
        return ml;
    }

    private PersistentTopic mockTopic(String name, ManagedLedger ml) {
        PersistentTopic t = mock(PersistentTopic.class);
        when(t.getName()).thenReturn(name);
        when(t.getManagedLedger()).thenReturn(ml);
        when(t.getMaxReadPositionCallBack()).thenReturn(null);
        return t;
    }

    @SuppressWarnings("unused") // referenced from Optional to suppress unused-imports
    private static <T> Optional<T> emptyOpt() {
        return Optional.empty();
    }
}
