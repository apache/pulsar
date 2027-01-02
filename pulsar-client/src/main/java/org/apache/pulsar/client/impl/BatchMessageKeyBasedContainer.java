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
package org.apache.pulsar.client.impl;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import lombok.CustomLog;
import org.apache.pulsar.common.protocol.Commands;

/**
 * Key based batch message container.
 *
 * incoming single messages:
 * (k1, v1), (k2, v1), (k3, v1), (k1, v2), (k2, v2), (k3, v2), (k1, v3), (k2, v3), (k3, v3)
 *
 * batched into multiple batch messages:
 * [(k1, v1), (k1, v2), (k1, v3)], [(k2, v1), (k2, v2), (k2, v3)], [(k3, v1), (k3, v2), (k3, v3)]
 */
@CustomLog
class BatchMessageKeyBasedContainer extends AbstractBatchMessageContainer {

    private final Map<String, BatchMessageContainerImpl> batches = new HashMap<>();

    @Override
    public boolean add(MessageImpl<?> msg, SendCallback callback) {
            log.debug().attr("topic", topicName)
                    .attr("producerName", producer.getProducerName())
                    .attr("numMessagesInBatch", numMessagesInBatch)
                    .log("add message to batch");
        if (numMessagesInBatch == 0) {
            // The whole container shares one transaction identity; hasSameTxn keeps later messages consistent
            // with it. Capturing it here rather than in hasSameTxn keeps that check side-effect free.
            //
            // Both fields are assigned unconditionally, so a plain first message resets them. An inner batch
            // whose first add fails to allocate clears itself and stays empty, which leaves the count at zero
            // without clearing this container: a leftover transaction id would then be inherited by the next,
            // plain, first message and would wrongly admit later messages of that transaction.
            boolean msgHasTxn = msg.getMessageBuilder().hasTxnidMostBits()
                    && msg.getMessageBuilder().hasTxnidLeastBits();
            currentTxnidMostBits = msgHasTxn ? msg.getMessageBuilder().getTxnidMostBits() : -1L;
            currentTxnidLeastBits = msgHasTxn ? msg.getMessageBuilder().getTxnidLeastBits() : -1L;
        }
        String key = getKey(msg);
        final BatchMessageContainerImpl batchMessageContainer = batches.computeIfAbsent(key,
                __ -> new BatchMessageContainerImpl(producer));
        batchMessageContainer.add(msg, callback);
        // The `add` method fails iff the container is empty, i.e. the `msg` is the first message to add, while `msg`
        // was failed to add. In this case, `clear` method will be called and the batch container is empty and there is
        // no need to update the stats.
        if (!batchMessageContainer.isEmpty()) {
            numMessagesInBatch++;
            currentBatchSizeBytes += msg.getDataBuffer().readableBytes();
        } else {
            // A failed first add clears the child. Keeping it would make later flushes build an empty batch.
            batches.remove(key);
        }
        tryUpdateTimestamp();
        return isBatchFull();
    }

    @Override
    public void clear() {
        clearTimestamp();
        numMessagesInBatch = 0;
        currentBatchSizeBytes = 0;
        batches.clear();
        currentTxnidMostBits = -1L;
        currentTxnidLeastBits = -1L;
        batchAllocatedSizeBytes = 0;
    }

    @Override
    public boolean isEmpty() {
        return batches.isEmpty();
    }

    @Override
    public void discard(Exception ex) {
        batches.forEach((k, v) -> v.discard(ex));
        clear();
    }

    @Override
    public boolean isMultiBatches() {
        return true;
    }

    @Override
    public int getBatchAllocatedSizeBytes() {
        return batches.values().stream().mapToInt(AbstractBatchMessageContainer::getBatchAllocatedSizeBytes).sum();
    }

    @Override
    public List<ProducerImpl.OpSendMsg> createOpSendMsgs() throws IOException {
        // In key based batching, the sequence ids might not be ordered, for example,
        // | key | sequence id list |
        // | :-- | :--------------- |
        // | A | 0, 3, 4 |
        // | B | 1, 2 |
        // The message order should be 1, 2, 0, 3, 4 so that a message with a sequence id <= 4 should be dropped.
        // However, for a MessageMetadata with both `sequence_id` and `highest_sequence_id` fields, the broker will
        // expect a strict order so that the batch of key "A" (0, 3, 4) will be dropped.
        // Therefore, we should update the `sequence_id` field to the highest sequence id and remove the
        // `highest_sequence_id` field to allow the weak order.
        batches.values().forEach(batchMessageContainer -> {
            batchMessageContainer.setLowestSequenceId(batchMessageContainer.getHighestSequenceId());
        });
        List<BatchMessageContainerImpl> sorted = batches.values().stream()
                .sorted(Comparator.comparingLong(BatchMessageContainerImpl::getLowestSequenceId))
                .collect(Collectors.toList());
        // Build the sub-batches in order: when a later sub-batch fails to build, the operations already built
        // never reach the send queue and must be released here, or their commands leak.
        List<ProducerImpl.OpSendMsg> ops = new ArrayList<>(sorted.size());
        try {
            for (BatchMessageContainerImpl batchMessageContainer : sorted) {
                ops.add(batchMessageContainer.createOpSendMsg());
            }
        } catch (Throwable t) {
            for (int i = 0; i < ops.size(); i++) {
                ProducerImpl.OpSendMsg op = ops.get(i);
                if (op != null) {
                    sorted.get(i).releaseOrphanedOpCmd(op);
                }
            }
            throw t;
        }
        return ops;
    }

    @Override
    public void resetPayloadAfterFailedPublishing() {
        for (BatchMessageContainerImpl batch : batches.values()) {
            batch.resetPayloadAfterFailedPublishing();
        }
    }

    @Override
    public boolean hasSameSchema(MessageImpl<?> msg) {
        String key = getKey(msg);
        BatchMessageContainerImpl batchMessageContainer = batches.get(key);
        return batchMessageContainer == null || batchMessageContainer.hasSameSchema(msg);
    }

    @Override
    public boolean hasSameReplication(MessageImpl<?> msg) {
        BatchMessageContainerImpl batchMessageContainer = batches.get(getKey(msg));
        return batchMessageContainer == null || batchMessageContainer.hasSameReplication(msg);
    }

    private String getKey(MessageImpl<?> msg) {
        if (!msg.hasOrderingKey() && msg.hasKey() && !msg.hasBase64EncodedKey()) {
            String key = msg.getKey();
            // ASCII partition keys already match the canonical byte representation, without allocating.
            if (isAscii(key)) {
                return key;
            }
        }
        if (msg.hasOrderingKey() || msg.hasKey()) {
            // ISO-8859-1 maps every byte to one character without loss and snapshots mutable ordering keys.
            // This representation is only for the map key; each message's wire metadata stays unchanged.
            return new String(Commands.resolveStickyKey(msg.getMessageBuilder()), StandardCharsets.ISO_8859_1);
        }
        // Keep unkeyed messages together instead of using the per-message producer/sequence fallback.
        return null;
    }

    private static boolean isAscii(String key) {
        for (int i = 0; i < key.length(); i++) {
            if (key.charAt(i) > 0x7f) {
                return false;
            }
        }
        return true;
    }

}
