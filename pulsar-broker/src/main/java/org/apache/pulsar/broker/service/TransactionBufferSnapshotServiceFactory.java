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
package org.apache.pulsar.broker.service;

import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import lombok.Getter;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.systopic.NamespaceEventsSystemTopicFactory;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.broker.transaction.buffer.impl.SnapshotSegmentAbortedTxnProcessorImpl;
import org.apache.pulsar.broker.transaction.buffer.metadata.TransactionBufferSnapshot;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndexes;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotSegment;
import org.apache.pulsar.common.events.EventType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.FutureUtil;

@Getter
public class TransactionBufferSnapshotServiceFactory {

    private SystemTopicTxnBufferSnapshotService<TransactionBufferSnapshot> txnBufferSnapshotService;

    private SystemTopicTxnBufferSnapshotService<TransactionBufferSnapshotSegment>
            txnBufferSnapshotSegmentService;

    private SystemTopicTxnBufferSnapshotService<TransactionBufferSnapshotIndexes> txnBufferSnapshotIndexService;

    public TransactionBufferSnapshotServiceFactory(PulsarService pulsar) throws PulsarServerException {
        this.txnBufferSnapshotSegmentService = new SystemTopicTxnBufferSnapshotService<>(pulsar,
                EventType.TRANSACTION_BUFFER_SNAPSHOT_SEGMENTS,
                TransactionBufferSnapshotSegment.class);
        this.txnBufferSnapshotIndexService = new SystemTopicTxnBufferSnapshotService<>(pulsar,
                EventType.TRANSACTION_BUFFER_SNAPSHOT_INDEXES, TransactionBufferSnapshotIndexes.class);
        this.txnBufferSnapshotService = new SystemTopicTxnBufferSnapshotService<>(pulsar,
                EventType.TRANSACTION_BUFFER_SNAPSHOT, TransactionBufferSnapshot.class);
    }

    CompletableFuture<Void> clearSnapshotForUnloadedTopic(PulsarService pulsar, TopicName topic) {
        // Recovery can fall back to the other format if the broker's snapshot mode has changed since unload.
        var single = withWriterIfExists(pulsar, topic, txnBufferSnapshotService,
                writer -> writer.deleteAsync(topic.toString(), null));
        var segmented = withWriterIfExists(pulsar, topic, txnBufferSnapshotSegmentService,
                writer -> SnapshotSegmentAbortedTxnProcessorImpl.clearAllSnapshotSegments(pulsar, topic, writer))
                .thenCompose(__ -> withWriterIfExists(pulsar, topic, txnBufferSnapshotIndexService,
                        writer -> writer.deleteAsync(topic.toString(), null)));
        return CompletableFuture.allOf(single, segmented);
    }

    private static <T, R> CompletableFuture<R> withWriterIfExists(PulsarService pulsar, TopicName topic,
            SystemTopicTxnBufferSnapshotService<T> service,
            Function<SystemTopicClient.Writer<T>, CompletableFuture<R>> operation) {
        var namespace = topic.getNamespaceObject();
        return FutureUtil.supplySafely(() -> NamespaceEventsSystemTopicFactory
                .checkSystemTopicExists(namespace, service.systemTopicType, pulsar))
                .thenCompose(exists -> {
                    if (!exists) {
                        return CompletableFuture.completedFuture(null);
                    }
                    var reference = service.getReferenceWriter(namespace);
                    return reference.getFuture().thenCompose(operation)
                            .whenComplete((__, error) -> reference.release());
                });
    }

    public void close() throws Exception {
        if (this.txnBufferSnapshotIndexService != null) {
            this.txnBufferSnapshotIndexService.close();
            this.txnBufferSnapshotIndexService = null;
        }
        if (this.txnBufferSnapshotSegmentService != null) {
            this.txnBufferSnapshotSegmentService.close();
            this.txnBufferSnapshotSegmentService = null;
        }
        if (this.txnBufferSnapshotService != null) {
            this.txnBufferSnapshotService.close();
            this.txnBufferSnapshotService = null;
        }
    }
}
