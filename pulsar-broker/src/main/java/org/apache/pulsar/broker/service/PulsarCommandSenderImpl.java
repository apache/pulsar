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

import static org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiterUtil.acquireDirectMemoryPermitsAndWriteAndFlush;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.service.scalable.ScalableTopicMetrics.RequestType;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandLookupTopicResponse;
import org.apache.pulsar.common.api.proto.CommandTopicMigrated.ResourceType;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.api.proto.ServerError;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.apache.pulsar.common.util.netty.NettyChannelUtil;

@CustomLog
public class PulsarCommandSenderImpl implements PulsarCommandSender {
    // A dispatched message whose metadata and payload are at most this size is copied into a buffer with the
    // messages around it, instead of being written with a reference to the entry's buffer
    static final int MAX_COPIED_MESSAGE_BYTES = 2048;
    // The size at which a buffer of copied messages is written, and a new one started
    static final int MAX_COALESCED_BYTES = 64 * 1024;
    // More than the bytes of a message command without an ack set, to size a buffer of copied messages
    private static final int MESSAGE_COMMAND_BYTES_ESTIMATE = 64;

    private final BrokerInterceptor interceptor;
    private final ServerCnx cnx;
    private final AsyncDualMemoryLimiter maxTopicListInFlightLimiter;

    public PulsarCommandSenderImpl(BrokerInterceptor interceptor, ServerCnx cnx,
                                   AsyncDualMemoryLimiter maxTopicListInFlightLimiter) {
        this.interceptor = interceptor;
        this.cnx = cnx;
        this.maxTopicListInFlightLimiter = maxTopicListInFlightLimiter;
    }

    @Override
    public void sendPartitionMetadataResponse(ServerError error, String errorMsg, long requestId) {
        BaseCommand command = Commands.newPartitionMetadataResponseCommand(error, errorMsg, requestId);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendPartitionMetadataResponse(int partitions, long requestId) {
        BaseCommand command = Commands.newPartitionMetadataResponseCommand(partitions, requestId);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendSuccessResponse(long requestId) {
        BaseCommand command = Commands.newSuccessCommand(requestId);
        ByteBuf outBuf = serializeAndIntercept(command);
        cnx.writeScalableTopicResponse(cnx.ctx(), outBuf, RequestType.UNSUBSCRIBE, requestId, true);
    }

    @Override
    public void sendErrorResponse(long requestId, ServerError error, String message) {
        BaseCommand command = Commands.newErrorCommand(requestId, error, message);
        ByteBuf outBuf = serializeAndIntercept(command);
        cnx.writeScalableTopicResponse(cnx.ctx(), outBuf, RequestType.UNSUBSCRIBE, requestId, false);
    }

    @Override
    public void sendProducerSuccessResponse(long requestId, String producerName, SchemaVersion schemaVersion) {
        BaseCommand command = Commands.newProducerSuccessCommand(requestId, producerName, schemaVersion);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendProducerSuccessResponse(long requestId, String producerName, long lastSequenceId,
                                            SchemaVersion schemaVersion, Optional<Long> topicEpoch,
                                            boolean isProducerReady) {
        BaseCommand command = Commands.newProducerSuccessCommand(requestId, producerName, lastSequenceId,
                schemaVersion, topicEpoch, isProducerReady);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendSendReceiptResponse(long producerId, long sequenceId, long highestId, long ledgerId,
                                        long entryId) {
        BaseCommand command = Commands.newSendReceiptCommand(producerId, sequenceId, highestId, ledgerId,
                entryId);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendSendError(long producerId, long sequenceId, ServerError error, String errorMsg) {
        sendReplicationSendError(producerId, sequenceId, error, errorMsg, null, false);
    }

    @Override
    public void sendReplicationSendError(long producerId, long sequenceId, ServerError error, String errorMsg,
                                         long[] sourcePosition, boolean deduplicationUndecided) {
        BaseCommand command = Commands.newSendErrorCommand(producerId, sequenceId, error, errorMsg);
        if (sourcePosition != null) {
            command.getSendError().setSourcePosition().setLedgerId(sourcePosition[0]).setEntryId(sourcePosition[1]);
        }
        if (deduplicationUndecided) {
            command.getSendError().setDeduplicationUndecided(true);
        }
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public CompletableFuture<Void> sendGetTopicsOfNamespaceResponse(List<String> topics, String topicsHash,
                                                                    boolean filtered, boolean changed, long requestId,
                                                                    Function<Throwable,
                                                                            CompletableFuture<Void>>
                                                                                permitAcquireErrorHandler) {
        BaseCommand command = Commands.newGetTopicsOfNamespaceResponseCommand(topics, topicsHash,
                filtered, changed, requestId);
        safeIntercept(command, cnx);
        return acquireDirectMemoryPermitsAndWriteAndFlush(cnx.ctx(), maxTopicListInFlightLimiter, () -> !cnx.isActive(),
                command, permitAcquireErrorHandler);
    }

    @Override
    public void sendGetSchemaResponse(long requestId, SchemaInfo schema, SchemaVersion version) {
        BaseCommand command = Commands.newGetSchemaResponseCommand(requestId, schema, version);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendGetSchemaErrorResponse(long requestId, ServerError error, String errorMessage) {
        BaseCommand command = Commands.newGetSchemaResponseErrorCommand(requestId, error, errorMessage);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendGetOrCreateSchemaResponse(long requestId, SchemaVersion schemaVersion) {
        BaseCommand command = Commands.newGetOrCreateSchemaResponseCommand(requestId, schemaVersion);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendGetOrCreateSchemaErrorResponse(long requestId, ServerError error, String errorMessage) {
        BaseCommand command =
                Commands.newGetOrCreateSchemaResponseErrorCommand(requestId, error, errorMessage);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendConnectedResponse(int clientProtocolVersion, int maxMessageSize, boolean supportsTopicWatchers,
                                      boolean supportsScalableTopics) {
        BaseCommand command = Commands.newConnectedCommand(
                clientProtocolVersion, maxMessageSize, supportsTopicWatchers, supportsScalableTopics);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendLookupResponse(String brokerServiceUrl, String brokerServiceUrlTls, boolean authoritative,
                                   CommandLookupTopicResponse.LookupType response,
                                   long requestId, boolean proxyThroughServiceUrl) {
        BaseCommand command = Commands.newLookupResponseCommand(brokerServiceUrl, brokerServiceUrlTls,
                authoritative, response, requestId, proxyThroughServiceUrl);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendLookupResponse(ServerError error, String errorMsg, long requestId) {
        BaseCommand command = Commands.newLookupErrorResponseCommand(error, errorMsg, requestId);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendActiveConsumerChange(long consumerId, boolean isActive) {
        if (!Commands.peerSupportsActiveConsumerListener(cnx.getRemoteEndpointProtocolVersion())) {
            // if the client is older than `v12`, we don't need to send consumer group changes.
            return;
        }
        writeAndFlush(Commands.newActiveConsumerChange(consumerId, isActive));
    }

    @Override
    public void sendReachedEndOfTopic(long consumerId) {
        // Only send notification if the client understand the command
        if (cnx.getRemoteEndpointProtocolVersion() >= ProtocolVersion.v9.getValue()) {
            log.info().attr("this", this).log("Notifying consumer that end of topic has been reached");
            writeAndFlush(Commands.newReachedEndOfTopic(consumerId));
        }
    }

    @Override
    public boolean sendTopicMigrated(ResourceType type, long resourceId, String brokerUrl, String brokerUrlTls) {
        // Only send notification if the client understand the command
        if (cnx.getRemoteEndpointProtocolVersion() >= ProtocolVersion.v20.getValue()) {
            log.info().attr("name", type.name()).attr("resourceId", resourceId).log("Notifying that topic is migrated");
            writeAndFlush(Commands.newTopicMigrated(type, resourceId, brokerUrl, brokerUrlTls));
            return true;
        }
        return false;
    }

    @Override
    public ChannelPromise sendMessagesToConsumer(long consumerId, String topicName, Subscription subscription,
                                                 int partitionIdx, List<? extends Entry> entries,
                                                 EntryBatchSizes batchSizes, EntryBatchIndexesAcks batchIndexesAcks,
                                                 RedeliveryTracker redeliveryTracker, long epoch) {
        final ChannelHandlerContext ctx = cnx.ctx();
        final ChannelPromise writePromise = ctx.newPromise();
        ctx.channel().eventLoop().execute(() -> {
            // this list is always accessed in the same thread (the eventLoop here)
            // and in the completion of the writePromise
            // it is safe to use a simple ArrayList
            List<Entry> entriesToRelease = new ArrayList<>(entries.size());
            // Small messages are copied into one buffer, written as one: a message of its own would cost a
            // ByteBufPair, two writes and two entries of the channel's outbound buffer, and a retain and a release of
            // the entry's buffer, which every subscription that dispatches the cached entry shares
            ByteBuf coalesced = null;
            // what the remaining small messages are expected to take, to size the buffer for them
            int copiedBytesRemaining = estimateCopiedBytes(entries);
            // the entries before this index have been handed to the channel or released
            int i = 0;
            try {
                for (; i < entries.size(); i++) {
                    Entry entry = entries.get(i);
                    if (entry == null) {
                        // Entry was filtered out
                        continue;
                    }

                    int batchSize = batchSizes.getBatchSize(i);

                    if (batchSize > 1 && !cnx.isBatchMessageCompatibleVersion()) {
                        log.warn()
                                .attr("topic", topicName)
                                .attr("subscription", subscription)
                                .attr("consumerId", consumerId)
                                .attr("ledgerId", entry.getLedgerId())
                                .attr("entryId", entry.getEntryId())
                                .log("- Consumer doesn't support batch messages - consumerId, msg id");
                        ctx.close();
                        entry.release();
                        continue;
                    }

                    ByteBuf metadataAndPayload = entry.getDataBuffer();
                    // skip broker entry metadata if consumer-client doesn't support broker entry metadata or the
                    // features is not enabled
                    if (cnx.getRemoteEndpointProtocolVersion() < ProtocolVersion.v18.getValue()
                            || !cnx.supportBrokerMetadata()
                            || !cnx.getBrokerService().getPulsar().getConfig()
                            .isExposingBrokerEntryMetadataToClientEnabled()) {
                        Commands.skipBrokerEntryMetadataIfExist(metadataAndPayload);
                    }
                    // skip checksum by incrementing reader-index if consumer-client doesn't support checksum
                    // verification
                    if (cnx.getRemoteEndpointProtocolVersion() < ProtocolVersion.v11.getValue()) {
                        Commands.skipChecksumIfPresent(metadataAndPayload);
                    }

                    log.debug()
                            .attr("topic", topicName)
                            .attr("subscription", subscription)
                            .attr("consumerId", consumerId)
                            .attr("ledgerId", entry.getLedgerId())
                            .attr("entryId", entry.getEntryId())
                            .attr("batchSize", batchSize)
                            .log("- Sending message to consumerId, msg id- with batchSize");

                    int redeliveryCount = redeliveryTracker
                            .getRedeliveryCount(entry.getLedgerId(), entry.getEntryId());

                    long[] ackSet = batchIndexesAcks == null ? null : batchIndexesAcks.getAckSet(i);
                    if (metadataAndPayload.readableBytes() <= MAX_COPIED_MESSAGE_BYTES) {
                        int frameBytes = estimateFrameBytes(metadataAndPayload.readableBytes(), ackSet);
                        if (coalesced != null && coalesced.readableBytes() + frameBytes > MAX_COALESCED_BYTES) {
                            // write the buffer before it would have to grow beyond the limit
                            ctx.write(coalesced, ctx.voidPromise());
                            coalesced = null;
                        }
                        if (coalesced == null) {
                            coalesced = PulsarByteBufAllocator.DEFAULT.buffer(
                                    Math.max(frameBytes, Math.min(copiedBytesRemaining, MAX_COALESCED_BYTES)));
                        }
                        cnx.writeMessageAndIntercept(coalesced, consumerId, entry.getLedgerId(), entry.getEntryId(),
                                partitionIdx, redeliveryCount, metadataAndPayload, ackSet, epoch);
                        copiedBytesRemaining -= frameBytes;
                    } else {
                        // keep the order of the messages
                        if (coalesced != null) {
                            ctx.write(coalesced, ctx.voidPromise());
                            coalesced = null;
                        }
                        ByteBufPair message = cnx.newMessageAndIntercept(consumerId, entry.getLedgerId(),
                                entry.getEntryId(), partitionIdx, redeliveryCount, metadataAndPayload, ackSet,
                                topicName, epoch);
                        // Retain only after construction succeeds; the entry owns the payload until then.
                        metadataAndPayload.retain();
                        ctx.write(message, ctx.voidPromise());
                    }
                    entriesToRelease.add(entry);
                }
                if (coalesced != null) {
                    ctx.write(coalesced, ctx.voidPromise());
                    coalesced = null;
                }
            } catch (Throwable t) {
                log.error()
                        .attr("topic", topicName)
                        .attr("subscription", subscription)
                        .attr("consumerId", consumerId)
                        .exception(t)
                        .log("Failed to send messages to the consumer, closing the connection");
                if (coalesced != null) {
                    coalesced.release();
                }
                // the consumer gets the messages again after it reconnects; the entries that weren't handed to the
                // channel are released with the others once the write below fails on the closed channel
                for (; i < entries.size(); i++) {
                    if (entries.get(i) != null) {
                        entriesToRelease.add(entries.get(i));
                    }
                }
                ctx.close();
            }

            // Use an empty write here so that we can just tie the flush with the write promise for last entry
            ctx.writeAndFlush(Unpooled.EMPTY_BUFFER, writePromise);
            writePromise.addListener((future) -> {
                // release the entries only after flushing the channel
                //
                // InflightReadsLimiter tracks the amount of memory retained by in-flight data to the
                // consumer. It counts the memory as being released when the entry is deallocated
                // that is that it reaches refcnt=0.
                // so we need to call release only when we are sure that Netty released the internal ByteBuf
                entriesToRelease.forEach(Entry::release);
            });
            batchSizes.recyle();
            if (batchIndexesAcks != null) {
                batchIndexesAcks.recycle();
            }
        });

        return writePromise;
    }

    private static int estimateCopiedBytes(List<? extends Entry> entries) {
        int bytes = 0;
        for (int i = 0; i < entries.size(); i++) {
            Entry entry = entries.get(i);
            if (entry != null && entry.getLength() <= MAX_COPIED_MESSAGE_BYTES) {
                bytes += estimateFrameBytes(entry.getLength(), null);
                if (bytes >= MAX_COALESCED_BYTES) {
                    return bytes;
                }
            }
        }
        return bytes;
    }

    /** The bytes that a copied message takes: the frame's sizes, its command, its metadata and payload. */
    private static int estimateFrameBytes(int metadataAndPayloadBytes, long[] ackSet) {
        return 4 + 4 + MESSAGE_COMMAND_BYTES_ESTIMATE + (ackSet != null ? ackSet.length * 10 : 0)
                + metadataAndPayloadBytes;
    }

    @Override
    public void sendTcClientConnectResponse(long requestId, ServerError error, String message) {
        BaseCommand command = Commands.newTcClientConnectResponse(requestId, error, message);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendTcClientConnectResponse(long requestId) {
        sendTcClientConnectResponse(requestId, null, null);
    }

    @Override
    public void sendNewTxnResponse(long requestId, TxnID txnID, long tcID) {
        BaseCommand command = Commands.newTxnResponse(requestId, txnID.getLeastSigBits(),
                txnID.getMostSigBits());
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
        if (this.interceptor != null) {
            this.interceptor.txnOpened(tcID, txnID.toString());
        }
    }

    @Override
    public void sendNewTxnErrorResponse(long requestId, long tcID, ServerError error, String message) {
        BaseCommand command = Commands.newTxnResponse(requestId, tcID, error, message);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    @Override
    public void sendEndTxnResponse(long requestId, TxnID txnID, int txnAction) {
        BaseCommand command = Commands.newEndTxnResponse(requestId, txnID.getLeastSigBits(),
                txnID.getMostSigBits());
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
        if (this.interceptor != null) {
            this.interceptor.txnEnded(txnID.toString(), txnAction);
        }
    }

    @Override
    public void sendEndTxnErrorResponse(long requestId, TxnID txnID, ServerError error, String message) {
        BaseCommand command = Commands.newEndTxnResponse(requestId, txnID.getLeastSigBits(),
                txnID.getMostSigBits(), error, message);
        ByteBuf outBuf = serializeAndIntercept(command);
        writeAndFlush(outBuf);
    }

    /***
     * @param topics topic names which are matching, the topic name contains the partition suffix.
     * @return a CompletableFuture&lt;Void&gt; that completes when the operation finishes
     */
    @Override
    public CompletableFuture<Void> sendWatchTopicListSuccess(long requestId, long watcherId, String topicsHash,
                                                             Collection<String> topics,
                                                             Function<Throwable, CompletableFuture<Void>>
                                                                         permitAcquireErrorHandler,
                                                             BooleanSupplier isCancelled) {
        BaseCommand command = Commands.newWatchTopicListSuccess(requestId, watcherId, topicsHash, topics);
        safeIntercept(command, cnx);
        return acquireDirectMemoryPermitsAndWriteAndFlush(cnx.ctx(), maxTopicListInFlightLimiter,
                () -> !cnx.isActive() || isCancelled.getAsBoolean(), command, permitAcquireErrorHandler);
    }

    /***
     * {@inheritDoc}
     * @return a CompletableFuture that completes when the watch topic list update operation finishes
     */
    @Override
    public CompletableFuture<Void> sendWatchTopicListUpdate(long watcherId, List<String> newTopics,
                                                            List<String> deletedTopics, String topicsHash,
                                                            Function<Throwable, CompletableFuture<Void>>
                                                                        permitAcquireErrorHandler,
                                                            BooleanSupplier isCancelled) {
        BaseCommand command = Commands.newWatchTopicUpdate(watcherId, newTopics, deletedTopics, topicsHash);
        safeIntercept(command, cnx);
        return acquireDirectMemoryPermitsAndWriteAndFlush(cnx.ctx(), maxTopicListInFlightLimiter,
                () -> !cnx.isActive() || isCancelled.getAsBoolean(), command, permitAcquireErrorHandler);
    }

    @Override
    public void sendScalableTopicSubscribeResponse(long requestId,
            org.apache.pulsar.common.api.proto.ScalableConsumerAssignment assignment) {
        ByteBuf outBuf = Commands.newScalableTopicSubscribeResponse(requestId, assignment);
        cnx.writeScalableTopicResponse(cnx.ctx(), outBuf, RequestType.SUBSCRIBE, requestId, true);
    }

    @Override
    public void sendScalableTopicSubscribeError(long requestId, ServerError error, String message) {
        ByteBuf outBuf = Commands.newScalableTopicSubscribeError(requestId, error, message);
        cnx.writeScalableTopicResponse(cnx.ctx(), outBuf, RequestType.SUBSCRIBE, requestId, false);
    }

    @Override
    public void sendScalableTopicAssignmentUpdate(long consumerId,
            org.apache.pulsar.common.api.proto.ScalableConsumerAssignment assignment) {
        writeAndFlush(Commands.newScalableTopicAssignmentUpdate(consumerId, assignment));
    }

    private void writeAndFlush(ByteBuf outBuf) {
        NettyChannelUtil.writeAndFlushWithVoidPromise(cnx.ctx(), outBuf);
    }

    /**
     * Serializes the command before passing it to the interceptors, as {@link ServerCnx#newMessageAndIntercept} does:
     * the command is usually a thread-local one, which an interceptor can reuse, for example by sending a message
     * with a producer, and the response would then be another command.
     */
    private ByteBuf serializeAndIntercept(BaseCommand command) {
        ByteBuf outBuf = Commands.serializeWithSize(command);
        safeIntercept(command, cnx);
        return outBuf;
    }

    private void safeIntercept(BaseCommand command, ServerCnx cnx) {
        if (this.interceptor != null) {
            try {
                this.interceptor.onPulsarCommand(command, cnx);
            } catch (Exception e) {
                log.error()
                        .attr("type", command.getType())
                        .exception(e)
                        .log("Failed to execute command on broker interceptor.");
            }
        }
    }
}
