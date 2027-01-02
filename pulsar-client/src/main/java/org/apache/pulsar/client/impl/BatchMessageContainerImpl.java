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

import static com.google.common.base.Preconditions.checkState;
import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.ReferenceCountUtil;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import lombok.CustomLog;
import lombok.Getter;
import lombok.Setter;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.ProducerImpl.OpSendMsg;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.CompressionType;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;

/**
 * Default batch message container.
 *
 * incoming single messages:
 * (k1, v1), (k2, v1), (k3, v1), (k1, v2), (k2, v2), (k3, v2), (k1, v3), (k2, v3), (k3, v3)
 *
 * batched into single batch message:
 * [(k1, v1), (k2, v1), (k3, v1), (k1, v2), (k2, v2), (k3, v2), (k1, v3), (k2, v3), (k3, v3)]
 */
@CustomLog
class BatchMessageContainerImpl extends AbstractBatchMessageContainer {

    protected MessageMetadata messageMetadata = new MessageMetadata();
    // sequence id for this batch which will be persisted as a single entry by broker
    @Getter
    @Setter
    protected long lowestSequenceId = -1L;
    @Getter
    @Setter
    protected long highestSequenceId = -1L;
    protected ByteBuf batchedMessageMetadataAndPayload;
    // Whether the container still owns batchedMessageMetadataAndPayload. A build may release or hand the buffer
    // over (compression / encryption); failure recovery then reallocates instead of reusing that buffer.
    private boolean batchPayloadOwned;
    protected List<MessageImpl<?>> messages = new ArrayList<>(maxMessagesNum);
    protected SendCallback previousCallback = null;
    // keep track of callbacks for individual messages being published in a batch
    protected SendCallback firstCallback;

    // PIP-486: createOpSendMsg() stamps the min/max entry-bucket hash maintained by the three-argument add.
    private int minEntryBucketHash = Integer.MAX_VALUE;
    private int maxEntryBucketHash = Integer.MIN_VALUE;

    /** PIP-486: stamp the entry-bucket hash range maintained while messages are added to the batch. */
    private void stampEntryBucketRange() {
        if (minEntryBucketHash > maxEntryBucketHash) {
            return;
        }
        messageMetadata.setEntryHashMin(minEntryBucketHash);
        messageMetadata.setEntryHashMax(maxEntryBucketHash);
    }

    protected final ByteBufAllocator allocator;
    private static final int SHRINK_COOLING_OFF_PERIOD = 10;
    private int consecutiveShrinkTime = 0;

    public BatchMessageContainerImpl() {
        this(PulsarByteBufAllocator.DEFAULT);
    }

    /**
     * This constructor is for testing only. The global allocator is always
     * {@link PulsarByteBufAllocator#DEFAULT}.
     */
    @VisibleForTesting
    BatchMessageContainerImpl(ByteBufAllocator allocator) {
        this.allocator = allocator;
    }

    public BatchMessageContainerImpl(ProducerImpl<?> producer) {
        this();
        setProducer(producer);
    }

    @Override
    public boolean add(MessageImpl<?> msg, SendCallback callback) {
        log.debug().attr("topic", topicName)
                .attr("producerName", () -> producer != null ? producer.getProducerName() : null)
                .attr("numMessagesInBatch", numMessagesInBatch)
                .log("add message to batch");

        if (++numMessagesInBatch == 1) {
            try {
                // some properties are common amongst the different messages in the batch, hence we just pick it up from
                // the first message
                messageMetadata.setSequenceId(msg.getSequenceId());
                lowestSequenceId = Commands.initBatchMessageMetadata(messageMetadata, msg.getMessageBuilder());
                this.firstCallback = callback;
                batchedMessageMetadataAndPayload = allocator.buffer(
                        Math.min(maxBatchSize, getMaxMessageSize()));
                batchPayloadOwned = true;
                updateAndReserveBatchAllocatedSize(batchedMessageMetadataAndPayload.capacity());
                if (msg.getMessageBuilder().hasTxnidMostBits() && currentTxnidMostBits == -1) {
                    currentTxnidMostBits = msg.getMessageBuilder().getTxnidMostBits();
                }
                if (msg.getMessageBuilder().hasTxnidLeastBits() && currentTxnidLeastBits == -1) {
                    currentTxnidLeastBits = msg.getMessageBuilder().getTxnidLeastBits();
                }
            } catch (Throwable e) {
                log.error().exception(e).log("construct first message failed, exception is ");
                if (producer != null) {
                    producer.semaphoreRelease(getNumMessagesInBatch());
                    producer.client.getMemoryLimitController().releaseMemory(msg.getUncompressedSize()
                            + batchAllocatedSizeBytes);
                }
                discard(new PulsarClientException(e));
                return false;
            }
        }

        if (previousCallback != null) {
            previousCallback.addCallback(msg, callback);
        }
        previousCallback = callback;
        currentBatchSizeBytes += msg.getDataBuffer().readableBytes();
        messages.add(msg);
        tryUpdateTimestamp();

        if (lowestSequenceId == -1L) {
            lowestSequenceId = msg.getSequenceId();
            messageMetadata.setSequenceId(lowestSequenceId);
        }
        highestSequenceId = msg.getSequenceId();
        if (producer != null) {
            ProducerImpl.LAST_SEQ_ID_PUSHED_UPDATER.getAndUpdate(producer, prev -> Math.max(prev, msg.getSequenceId()));
        }

        return isBatchFull();
    }

    /**
     * Adds a message whose entry-bucket hash has already been computed, avoiding a second hash
     * calculation when the send operation is created.
     */
    boolean add(MessageImpl<?> msg, SendCallback callback, int entryBucketHash) {
        boolean isBatchFull = add(msg, callback);
        if (!isEmpty()) {
            minEntryBucketHash = Math.min(minEntryBucketHash, entryBucketHash);
            maxEntryBucketHash = Math.max(maxEntryBucketHash, entryBucketHash);
        }
        return isBatchFull;
    }

    protected ByteBuf getCompressedBatchMetadataAndPayload() {
        return getCompressedBatchMetadataAndPayload(true);
    }

    protected ByteBuf getCompressedBatchMetadataAndPayload(boolean clientOperation) {
        // A build may only start while the container owns its batch buffer, allocated by add() or reallocated by
        // resetPayloadAfterFailedPublishing(). After compression/encryption released it, a build must not be
        // re-entered without going through resetPayloadAfterFailedPublishing() first.
        checkState(batchPayloadOwned,
                "Batch payload buffer is missing or not owned when building a non-empty batch");
        int batchWriteIndex = batchedMessageMetadataAndPayload.writerIndex();
        int batchReadIndex = batchedMessageMetadataAndPayload.readerIndex();

        for (int i = 0, n = messages.size(); i < n; i++) {
            MessageImpl<?> msg = messages.get(i);
            msg.getDataBuffer().markReaderIndex();
            try {
                if (n == 1) {
                    batchedMessageMetadataAndPayload.writeBytes(msg.getDataBuffer());
                } else {
                    batchedMessageMetadataAndPayload = Commands.serializeSingleMessageInBatchWithPayload(
                        msg.getMessageBuilder(), msg.getDataBuffer(), batchedMessageMetadataAndPayload);
                }
            } catch (Throwable th) {
                // serializing batch message can corrupt the index of message and batch-message. Reset the index so,
                // next iteration doesn't send corrupt message to broker.
                batchedMessageMetadataAndPayload.writerIndex(batchWriteIndex);
                batchedMessageMetadataAndPayload.readerIndex(batchReadIndex);
                throw new RuntimeException(th);
            } finally {
                msg.getDataBuffer().resetReaderIndex();
            }
        }

        int uncompressedSize = batchedMessageMetadataAndPayload.readableBytes();
        ByteBuf compressedPayload;
        if (clientOperation && producer != null) {
            if (compressionType != CompressionType.NONE
                    && uncompressedSize > producer.conf.getCompressMinMsgBodySize()) {
                compressedPayload = producer.applyCompression(batchedMessageMetadataAndPayload);
                // applyCompression released the batch buffer: the container no longer owns it.
                batchPayloadOwned = false;
                messageMetadata.setCompression(compressionType);
                messageMetadata.setUncompressedSize(uncompressedSize);
            } else {
                compressedPayload = batchedMessageMetadataAndPayload;
            }
        } else {
            compressedPayload = compressor.encode(batchedMessageMetadataAndPayload);
            batchedMessageMetadataAndPayload.release();
            batchPayloadOwned = false;
            if (compressionType != CompressionType.NONE) {
                messageMetadata.setCompression(compressionType);
                messageMetadata.setUncompressedSize(uncompressedSize);
            }
        }

        // Update the current max batch size using the uncompressed size, which is what we need in any case to
        // accumulate the batch content
        updateMaxBatchSize(uncompressedSize);
        maxMessagesNum = Math.max(maxMessagesNum, numMessagesInBatch);
        return compressedPayload;
    }

    /**
     * Builds the batch payload (compressing it when configured) and encrypts it, returning the buffer that now owns
     * the data. When compression or encryption replaced the container buffer, {@link #batchPayloadOwned} is cleared
     * so failure recovery reallocates instead of reusing released memory; otherwise the container keeps ownership.
     * If encryption fails, a payload the container no longer owns is released before rethrowing.
     */
    private ByteBuf buildAndEncryptBatchPayload() throws PulsarClientException {
        ByteBuf compressedPayload = getCompressedBatchMetadataAndPayload();
        try {
            ByteBuf encryptedPayload = producer.encryptMessage(messageMetadata, compressedPayload);
            if (encryptedPayload != compressedPayload) {
                // Encryption allocated a new buffer and released the source payload.
                batchPayloadOwned = false;
            }
            return encryptedPayload;
        } catch (Throwable t) {
            // Encryption failed: release the payload unless the container still owns it. A buffer the container
            // owns is left for resetPayloadAfterFailedPublishing() to reuse.
            if (!batchPayloadOwned) {
                compressedPayload.release();
            }
            throw t;
        }
    }

    /**
     * Releases a payload whose ownership left the container when the command serialization failed and no op ever
     * took it. A buffer the container still owns is left for {@link #resetPayloadAfterFailedPublishing()} to reuse.
     */
    private void releasePayloadIfOrphaned(ByteBuf payload) {
        if (!batchPayloadOwned) {
            payload.release();
        }
    }

    /**
     * Releases the command of an operation that was built from this container but never reached the send queue:
     * in multi-batch mode a later sub-batch can fail to build after this one already produced its operation.
     * The payload claim is shared with the container when its ownership never left (no compression or
     * encryption): take it out of the pair before releasing, so the container keeps the buffer and
     * {@link #resetPayloadAfterFailedPublishing()} reuses it when the messages are retried.
     */
    void releaseOrphanedOpCmd(ProducerImpl.OpSendMsg op) {
        if (batchPayloadOwned) {
            op.cmd.getSecond().retain();
        }
        op.cmd.release();
        op.recycle();
    }

    void updateMaxBatchSize(int uncompressedSize) {
        if (uncompressedSize > maxBatchSize) {
            maxBatchSize = uncompressedSize;
            consecutiveShrinkTime = 0;
        } else {
            int shrank = maxBatchSize - (maxBatchSize >> 2);
            if (uncompressedSize <= shrank) {
                if (consecutiveShrinkTime <= SHRINK_COOLING_OFF_PERIOD) {
                    consecutiveShrinkTime++;
                } else {
                    maxBatchSize = shrank;
                    consecutiveShrinkTime = 0;
                }
            } else {
                consecutiveShrinkTime = 0;
            }
        }
    }

    @Override
    public void clear() {
        clearTimestamp();
        messages = new ArrayList<>(maxMessagesNum);
        firstCallback = null;
        previousCallback = null;
        messageMetadata.clear();
        numMessagesInBatch = 0;
        currentBatchSizeBytes = 0;
        lowestSequenceId = -1L;
        highestSequenceId = -1L;
        minEntryBucketHash = Integer.MAX_VALUE;
        maxEntryBucketHash = Integer.MIN_VALUE;
        batchedMessageMetadataAndPayload = null;
        batchPayloadOwned = false;
        currentTxnidMostBits = -1L;
        currentTxnidLeastBits = -1L;
        batchAllocatedSizeBytes = 0;
    }

    @Override
    public boolean isEmpty() {
        return messages.isEmpty();
    }

    @Override
    public void discard(Exception ex) {
        try {
            // Need to protect ourselves from any exception being thrown in the future handler from the application
            if (firstCallback != null) {
                firstCallback.sendComplete(ex, null);
            }
        } catch (Throwable t) {
            log.warn().attr("topic", topicName)
                    .attr("producerName", producer.getProducerName())
                    .attr("lowestSequenceId", lowestSequenceId)
                    .exception(t)
                    .log("Got exception while completing the callback for msg");
        } finally {
            // In the finally: the callback is application code, and an exception escaping it must not
            // skip the release - clear() below drops the reference without freeing the buffer.
            if (batchPayloadOwned && batchedMessageMetadataAndPayload != null) {
                ReferenceCountUtil.safeRelease(batchedMessageMetadataAndPayload);
            }
            batchPayloadOwned = false;
            clear();
        }
    }

    @Override
    public boolean isMultiBatches() {
        return false;
    }

    @Override
    public OpSendMsg createOpSendMsg() throws IOException {
        if (messages.size() == 1) {
            messageMetadata.clear();
            messageMetadata.copyFrom(messages.get(0).getMessageBuilder());
            stampEntryBucketRange();
            ByteBuf encryptedPayload = buildAndEncryptBatchPayload();
            updateAndReserveBatchAllocatedSize(encryptedPayload.capacity());
            ByteBufPair cmd;
            try {
                cmd = producer.sendMessage(producer.producerId, messageMetadata.getSequenceId(),
                        1, null, messageMetadata, encryptedPayload);
            } catch (Throwable t) {
                releasePayloadIfOrphaned(encryptedPayload);
                throw t;
            }
            final OpSendMsg op;

            // Shouldn't call create(MessageImpl<?> msg, ByteBufPair cmd, long sequenceId, SendCallback callback),
            // otherwise it will bring message out of order problem.
            // Because when invoke `ProducerImpl.processOpSendMsg` on flush,
            // if `op.msg != null && isBatchMessagingEnabled()` checks true, it will call `batchMessageAndSend` to flush
            // messageContainers before publishing this one-batch message.
            op = OpSendMsg.create(producer.rpcLatencyHistogram, messages, cmd, messageMetadata.getSequenceId(),
                    firstCallback, batchAllocatedSizeBytes);

            // NumMessagesInBatch and BatchSizeByte will not be serialized to the binary cmd. It's just useful for the
            // ProducerStats
            op.setNumMessagesInBatch(1);
            op.setBatchSizeByte(encryptedPayload.readableBytes());

            // handle mgs size check as non-batched in `ProducerImpl.isMessageSizeExceeded`
            if (op.getMessageHeaderAndPayloadSize() > getMaxMessageSize()) {
                // The pair took the payload without retaining it, so cmd.release() also releases the
                // container's claim: clear the ownership flag first, or discard() would double-release.
                batchPayloadOwned = false;
                cmd.release();
                producer.semaphoreRelease(1);
                producer.client.getMemoryLimitController().releaseMemory(
                        messages.get(0).getUncompressedSize() + batchAllocatedSizeBytes);
                discard(new PulsarClientException.InvalidMessageException(
                    "Message size is bigger than " + getMaxMessageSize() + " bytes"));
                return null;
            }
            lowestSequenceId = -1L;
            return op;
        }
        ByteBuf encryptedPayload = buildAndEncryptBatchPayload();
        updateAndReserveBatchAllocatedSize(encryptedPayload.capacity());
        if (encryptedPayload.readableBytes() > getMaxMessageSize()) {
            // Release only the payload whose ownership left the container (compression or encryption
            // replaced the batch buffer); the container's own buffer is released by discard() below.
            releasePayloadIfOrphaned(encryptedPayload);
            producer.semaphoreRelease(messages.size());
            messages.forEach(msg -> producer.client.getMemoryLimitController()
                    .releaseMemory(msg.getUncompressedSize()));
            producer.client.getMemoryLimitController().releaseMemory(batchAllocatedSizeBytes);
            discard(new PulsarClientException.InvalidMessageException("Message size "
                    + encryptedPayload.readableBytes() + " is bigger than " + getMaxMessageSize() + " bytes"));
            return null;
        }
        messageMetadata.setNumMessagesInBatch(numMessagesInBatch);
        messageMetadata.setSequenceId(lowestSequenceId);
        messageMetadata.setHighestSequenceId(highestSequenceId);
        if (currentTxnidMostBits != -1) {
            messageMetadata.setTxnidMostBits(currentTxnidMostBits);
        }
        if (currentTxnidLeastBits != -1) {
            messageMetadata.setTxnidLeastBits(currentTxnidLeastBits);
        }
        stampEntryBucketRange();
        ByteBufPair cmd;
        try {
            cmd = producer.sendMessage(producer.producerId, messageMetadata.getSequenceId(),
                    messageMetadata.getHighestSequenceId(), numMessagesInBatch, messageMetadata, encryptedPayload);
        } catch (Throwable t) {
            releasePayloadIfOrphaned(encryptedPayload);
            throw t;
        }
        log.debug(e -> e.attr("topic", topicName)
                .attr("producerName", producer.getProducerName())
                .attr("seq", messageMetadata.getSequenceId())
                .attr("numMessagesInBatch", messageMetadata.getNumMessagesInBatch())
                .attr("highestSeq", messageMetadata.getHighestSequenceId())
                .attr("uncompressedsize", messageMetadata.getUncompressedSize())
                .attr("payloadsize", encryptedPayload.readableBytes())
                .log("Build batch message")
        );

        OpSendMsg op = OpSendMsg.create(producer.rpcLatencyHistogram, messages, cmd, messageMetadata.getSequenceId(),
                messageMetadata.getHighestSequenceId(), firstCallback, batchAllocatedSizeBytes);

        op.setNumMessagesInBatch(numMessagesInBatch);
        op.setBatchSizeByte(currentBatchSizeBytes);
        lowestSequenceId = -1L;
        return op;
    }

    @Override
    public void resetPayloadAfterFailedPublishing() {
        if (messages.isEmpty()) {
            // Nothing to rebuild: add() allocates a fresh buffer when the next batch starts.
            return;
        }
        if (!batchPayloadOwned) {
            // The failed build released the batch buffer (compression or encryption): reallocate instead of
            // reusing memory that may already have been handed to another buffer.
            batchedMessageMetadataAndPayload = allocator.buffer(
                    Math.min(maxBatchSize, getMaxMessageSize()));
            batchPayloadOwned = true;
            updateAndReserveBatchAllocatedSize(batchedMessageMetadataAndPayload.capacity());
        } else {
            // The container still owns the buffer: discard the partially written content.
            batchedMessageMetadataAndPayload.readerIndex(0);
            batchedMessageMetadataAndPayload.writerIndex(0);
        }
    }

    protected void updateAndReserveBatchAllocatedSize(int updatedSizeBytes) {
        int delta = updatedSizeBytes - batchAllocatedSizeBytes;
        batchAllocatedSizeBytes = updatedSizeBytes;
        if (producer != null) {
            if (delta > 0) {
                producer.client.getMemoryLimitController().forceReserveMemory(delta);
            } else if (delta < 0) {
                producer.client.getMemoryLimitController().releaseMemory(-delta);
            }
        }
    }

    @Override
    public boolean hasSameSchema(MessageImpl<?> msg) {
        if (numMessagesInBatch == 0) {
            return true;
        }
        if (messageMetadata.hasSchemaId() && msg.getSchemaId().isPresent()) {
            return Arrays.equals(msg.getSchemaId().get(), messageMetadata.getSchemaId())
                    && Arrays.equals(msg.getSchemaVersion(), messageMetadata.getSchemaVersion());
        }
        if (!messageMetadata.hasSchemaVersion()) {
            return msg.getSchemaVersion() == null;
        }
        return Arrays.equals(msg.getSchemaVersion(), messageMetadata.getSchemaVersion());
    }

    @Override
    public boolean hasSameReplication(MessageImpl<?> msg) {
        if (numMessagesInBatch == 0) {
            return true;
        }
        MessageMetadata msgMetadata = msg.getMessageBuilder();
        if (messageMetadata.getReplicateTosCount() == 0 && msgMetadata.getReplicateTosCount() == 0) {
            return true;
        }
        if (messageMetadata.getReplicateTosList().equals(msgMetadata.getReplicateTosList())) {
            return true;
        }
        return new HashSet<>(messageMetadata.getReplicateTosList())
                .equals(new HashSet<>(msgMetadata.getReplicateTosList()));
    }
}
