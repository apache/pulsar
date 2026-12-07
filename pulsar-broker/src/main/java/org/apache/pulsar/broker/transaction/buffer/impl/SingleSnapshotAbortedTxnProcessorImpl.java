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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService.ReferenceCountedWriter;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.systopic.NamespaceEventsSystemTopicFactory;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.broker.transaction.buffer.metadata.AbortTxnMetadata;
import org.apache.pulsar.broker.transaction.buffer.metadata.TransactionBufferSnapshot;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.events.EventType;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TransactionBufferStats;

@CustomLog
public class SingleSnapshotAbortedTxnProcessorImpl extends AbstractSnapshotAbortedTxnProcessor {
    private final PersistentTopic topic;
    private final ReferenceCountedWriter<TransactionBufferSnapshot> takeSnapshotWriter;
    /**
     * Aborts, map for jude message is aborted, linked for remove abort txn in memory when this
     * position have been deleted.
     */
    private final LinkedMap<TxnID, Position> aborts = new LinkedMap<>();

    private volatile long lastSnapshotTimestamps;
    // Serialize the downgrade checkpoint with a snapshot tombstone or release of the writer on unload.
    private CompletableFuture<Void> rebuiltSnapshotWrite = CompletableFuture.completedFuture(null);
    private boolean clearingSnapshot;

    public SingleSnapshotAbortedTxnProcessorImpl(PersistentTopic topic) {
        super(topic.getBrokerService().getPulsar().getTransactionSnapshotRecoverExecutorProvider()
                .chooseThread(TopicName.get(topic.getName()).getNamespace()));
        this.topic = topic;
        this.takeSnapshotWriter = topic.getBrokerService().getPulsar()
                .getTransactionBufferSnapshotServiceFactory()
                .getTxnBufferSnapshotService().getReferenceWriter(TopicName.get(topic.getName()).getNamespaceObject());
        this.takeSnapshotWriter.getFuture().exceptionally((ex) -> {
                    log.error().attr("topic", topic.getName()).log("Failed to create snapshot writer");
                    topic.close();
                    return null;
                });
    }

    @Override
    public void putAbortedTxnAndPosition(TxnID abortedTxnId, Position abortedMarkerPersistentPosition) {
        aborts.put(abortedTxnId, abortedMarkerPersistentPosition);
    }

    //In this implementation we clear the invalid aborted txn ID one by one.
    @Override
    public void trimExpiredAbortedTxns() {
        while (!aborts.isEmpty() && !topic.getManagedLedger().getLedgersInfo()
                .containsKey(aborts.get(aborts.firstKey()).getLedgerId())) {
                log.debug()
                        .attr("topic", topic.getName())
                        .attr("txnId", aborts.firstKey())
                        .attr("position", aborts.get(aborts.firstKey()))
                        .log("Topic transaction buffer clear aborted transaction");
                        aborts.remove(aborts.firstKey());
        }
    }

    @Override
    public boolean checkAbortedTransaction(TxnID txnID) {
        return aborts.containsKey(txnID);
    }

    @Override
    Position doRecoverFromSnapshot(ScheduledExecutorService executor) throws Exception {
        final var pulsar = topic.getBrokerService().getPulsar();
        final var snapshot = pulsar.getTransactionBufferSnapshotServiceFactory().getTxnBufferSnapshotService()
                .getTableView(executor).readLatest(topic.getName());
        if (isClosed()) {
            return null;
        }
        if (snapshot == null) {
            // Segments lack individual abort marker positions. Rebuild those from retained topic entries.
            return hasSegmentedSnapshot(executor) ? PositionFactory.EARLIEST : null;
        }
        handleSnapshot(snapshot);
        return PositionFactory.create(snapshot.getMaxReadPositionLedgerId(), snapshot.getMaxReadPositionEntryId());
    }

    private boolean hasSegmentedSnapshot(ScheduledExecutorService executor) throws Exception {
        // Avoid creating an index system topic on clusters that only use single snapshots.
        var pulsar = topic.getBrokerService().getPulsar();
        var namespace = TopicName.get(topic.getName()).getNamespaceObject();
        if (!NamespaceEventsSystemTopicFactory.checkSystemTopicExists(namespace,
                EventType.TRANSACTION_BUFFER_SNAPSHOT_INDEXES, pulsar)
                .get(pulsar.getConfig().getMetadataStoreOperationTimeoutSeconds(), TimeUnit.SECONDS) || isClosed()) {
            return false;
        }
        return pulsar.getTransactionBufferSnapshotServiceFactory().getTxnBufferSnapshotIndexService()
                .getTableView(executor).readLatest(topic.getName()) != null;
    }

    @Override
    public CompletableFuture<Void> clearAbortedTxnSnapshot() {
        CompletableFuture<Void> pendingWrite;
        synchronized (this) {
            clearingSnapshot = true;
            pendingWrite = rebuiltSnapshotWrite;
        }
        return pendingWrite.handle((__, error) -> null).thenCompose(__ -> deleteSnapshot());
    }

    private CompletableFuture<Void> deleteSnapshot() {
        NamespaceName namespaceName = TopicName.get(topic.getName()).getNamespaceObject();
        PulsarService pulsar = topic.getBrokerService().getPulsar();
        return NamespaceEventsSystemTopicFactory.checkSystemTopicExists(
                    namespaceName, EventType.TRANSACTION_BUFFER_SNAPSHOT, pulsar)
            .thenCompose(exists -> {
                if (exists) {
                    return this.takeSnapshotWriter.getFuture().thenCompose(writer -> {
                        TransactionBufferSnapshot snapshot = new TransactionBufferSnapshot();
                        snapshot.setTopicName(topic.getName());
                        return writer.deleteAsync(snapshot.getTopicName(), snapshot);
                    }).thenRun(() -> log.info()
                            .attr("topic", this.topic)
                            .log("Successes to delete the aborted transaction snapshot"));
                }
                return CompletableFuture.completedFuture(null);
            });
    }

    @Override
    public CompletableFuture<Void> takeAbortedTxnsSnapshot(Position maxReadPosition) {
        return takeSnapshotWriter.getFuture().thenCompose(writer -> writeSnapshot(writer, maxReadPosition)
                .exceptionally(e -> {
                    log.warn().attr("topic", topic.getName()).exception(e)
                            .log("Transaction buffer take snapshot fail!");
                    return null;
                }));
    }

    // Downgrade recovery must observe the write acknowledgement before it can mark the buffer ready.
    synchronized CompletableFuture<Void> persistRebuiltSnapshot(Position maxReadPosition) {
        if (isClosed() || clearingSnapshot) {
            return CompletableFuture.failedFuture(new BrokerServiceException.ServiceUnitNotReadyException(
                    "Cannot persist a recovered snapshot while closing or clearing " + topic.getName()));
        }
        rebuiltSnapshotWrite = takeSnapshotWriter.getFuture().thenCompose(writer -> writeSnapshot(writer,
                maxReadPosition));
        return rebuiltSnapshotWrite;
    }

    private CompletableFuture<Void> writeSnapshot(SystemTopicClient.Writer<TransactionBufferSnapshot> writer,
                                                  Position maxReadPosition) {
        TransactionBufferSnapshot snapshot = new TransactionBufferSnapshot();
        snapshot.setTopicName(topic.getName());
        snapshot.setMaxReadPositionLedgerId(maxReadPosition.getLedgerId());
        snapshot.setMaxReadPositionEntryId(maxReadPosition.getEntryId());
        List<AbortTxnMetadata> list = new ArrayList<>();
        aborts.forEach((k, v) -> {
            AbortTxnMetadata abortTxnMetadata = new AbortTxnMetadata();
            abortTxnMetadata.setTxnIdMostBits(k.getMostSigBits());
            abortTxnMetadata.setTxnIdLeastBits(k.getLeastSigBits());
            abortTxnMetadata.setLedgerId(v.getLedgerId());
            abortTxnMetadata.setEntryId(v.getEntryId());
            list.add(abortTxnMetadata);
        });
        snapshot.setAborts(list);
        return writer.writeAsync(snapshot.getTopicName(), snapshot).thenAccept(messageId -> {
            this.lastSnapshotTimestamps = System.currentTimeMillis();
            log.debug()
                    .attr("topic", topic.getName())
                    .attr("messageId", messageId)
                    .log("Transaction buffer take snapshot success");
        });
    }

    @Override
    public TransactionBufferStats generateSnapshotStats(boolean segmentStats) {
        TransactionBufferStats transactionBufferStats = new TransactionBufferStats();
        transactionBufferStats.lastSnapshotTimestamps = this.lastSnapshotTimestamps;
        transactionBufferStats.totalAbortedTransactions = aborts.size();
        return transactionBufferStats;
    }

    @Override
    CompletableFuture<Void> closeResources() {
        return rebuiltSnapshotWrite.handle((__, error) -> {
            takeSnapshotWriter.release();
            return null;
        });
    }

    private void handleSnapshot(TransactionBufferSnapshot snapshot) {
        if (snapshot.getAborts() != null) {
            snapshot.getAborts().forEach(abortTxnMetadata ->
                    aborts.put(new TxnID(abortTxnMetadata.getTxnIdMostBits(),
                                    abortTxnMetadata.getTxnIdLeastBits()),
                            PositionFactory.create(abortTxnMetadata.getLedgerId(),
                                    abortTxnMetadata.getEntryId())));
        }
    }

}
