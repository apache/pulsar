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

import static java.lang.String.format;
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessagePayload;
import org.apache.pulsar.client.api.MessagePayloadContext;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.BrokerEntryMetadata;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.util.CompletableFutureCancellationHandler;

public class ZeroQueueConsumerImpl<T> extends ConsumerImpl<T> {

    private final Lock zeroQueueLock = new ReentrantLock();

    private volatile boolean waitingOnReceiveForZeroQueueSize = false;
    private volatile boolean waitingOnListenerForZeroQueueSize = false;
    // A cancelled receive leaves its permit at the broker or its message in incomingMessages.
    // Count both as available to the next receive, under the same lock as reconnect.
    private int unclaimedPermits;

    public ZeroQueueConsumerImpl(PulsarClientImpl client, String topic, ConsumerConfigurationData<T> conf,
             ExecutorProvider executorProvider, int partitionIndex, boolean hasParentConsumer,
             CompletableFuture<Consumer<T>> subscribeFuture, MessageId startMessageId, Schema<T> schema,
             ConsumerInterceptors<T> interceptors,
             boolean createTopicIfDoesNotExist) {
        this(client, topic, conf, executorProvider, partitionIndex, hasParentConsumer, subscribeFuture,
                startMessageId, schema, interceptors, createTopicIfDoesNotExist, null);
    }

    public ZeroQueueConsumerImpl(PulsarClientImpl client, String topic, ConsumerConfigurationData<T> conf,
             ExecutorProvider executorProvider, int partitionIndex, boolean hasParentConsumer,
             CompletableFuture<Consumer<T>> subscribeFuture, MessageId startMessageId, Schema<T> schema,
             ConsumerInterceptors<T> interceptors,
             boolean createTopicIfDoesNotExist, String parentConsumerInstanceId) {
        super(client, topic, conf, executorProvider, partitionIndex, hasParentConsumer, false, subscribeFuture,
                startMessageId, 0 /* startMessageRollbackDurationInSec */, schema, interceptors,
                createTopicIfDoesNotExist, parentConsumerInstanceId);
    }

    @Override
    public int minReceiverQueueSize() {
        return 0;
    }

    @Override
    public void initReceiverQueueSize() {
        if (conf.isAutoScaledReceiverQueueSizeEnabled()) {
            throw new NotImplementedException("AutoScaledReceiverQueueSize is not supported in ZeroQueueConsumerImpl");
        } else {
            CURRENT_RECEIVER_QUEUE_SIZE_UPDATER.set(this, 0);
        }
    }

    @Override
    protected Message<T> internalReceive() throws PulsarClientException {
        zeroQueueLock.lock();
        try {
            Message<T> msg = fetchSingleMessageFromBroker();
            trackMessage(msg);
            return beforeConsume(msg);
        } finally {
            zeroQueueLock.unlock();
        }
    }

    @Override
    protected CompletableFuture<Message<T>> internalReceiveAsync() {
        CompletableFutureCancellationHandler cancellationHandler = new CompletableFutureCancellationHandler();
        CompletableFuture<Message<T>> result = cancellationHandler.createFuture();
        internalPinnedExecutor.execute(() -> {
            Message<T> message;
            synchronized (ZeroQueueConsumerImpl.this) {
                if (result.isDone()) {
                    return;
                }
                message = incomingMessages.poll();
                reservePermit(message != null);
                if (message == null) {
                    pendingReceives.add(result);
                    cancellationHandler.setCancelAction(() -> cancelPendingReceive(result));
                    return;
                }
                messageProcessed(message);
            }
            result.complete(beforeConsume(message));
        });
        return result;
    }

    private void reservePermit(boolean hasQueuedMessage) {
        reclaimCompletedReceives();
        if (unclaimedPermits > 0) {
            unclaimedPermits--;
        } else if ((!hasQueuedMessage || waitingOnReceiveForZeroQueueSize) && isConnected()) {
            // An async receive can take the message that was waking a blocking receive.
            increaseAvailablePermits(cnx());
        }
    }

    private synchronized void cancelPendingReceive(CompletableFuture<Message<T>> receive) {
        if (pendingReceives.remove(receive)) {
            unclaimedPermits++;
        }
    }

    // A retry or delivery can run before the cancellation callback removes the old receive.
    private void reclaimCompletedReceives() {
        CompletableFuture<Message<T>> receive;
        while ((receive = pendingReceives.peek()) != null && receive.isDone()) {
            cancelPendingReceive(receive);
        }
    }

    @Override
    protected synchronized CompletableFuture<Message<T>> nextPendingReceive() {
        reclaimCompletedReceives();
        return pendingReceives.poll();
    }

    private Message<T> fetchSingleMessageFromBroker() throws PulsarClientException {
        Message<T> message;
        try {
            do {
                synchronized (this) {
                    // A cancelled or interrupted receive may have left a message in the queue.
                    message = incomingMessages.poll();
                    // Reconnect supplies the permit if we are already waiting.
                    if (!waitingOnReceiveForZeroQueueSize) {
                        reservePermit(message != null);
                        waitingOnReceiveForZeroQueueSize = message == null;
                    }
                }
                if (message == null) {
                    message = incomingMessages.takeWithTerminationSignal();
                }
                if (message == null) {
                    // Queue was terminated during close(). Preserve the existing exception type
                    // (generic PulsarClientException wrapping the synthetic signal). Do NOT touch
                    // the interrupt flag — close() is the signal, not a thread interrupt. Count
                    // the failed receive on the public stats counter so termination matches the
                    // other failure paths that go through the InterruptedException catch.
                    stats.incrementNumReceiveFailed();
                    throw new PulsarClientException(new InterruptedException("Queue is terminated"));
                }
                decreaseIncomingMessageSize(message);
                ClientCnx msgCnx = ((MessageImpl<?>) message).getCnx();
                // synchronized need to prevent race between connectionOpened and the check "msgCnx == cnx()"
                synchronized (this) {
                    // if message received due to an old flow - discard it and wait for the message from the
                    // latest flow command
                    if (msgCnx == cnx()) {
                        lastDequeuedMessageId = message.getMessageId();
                        waitingOnReceiveForZeroQueueSize = false;
                        break;
                    }
                }
                message.release();
            } while (true);

            stats.updateNumMsgsReceived(message);
            return message;
        } catch (InterruptedException e) {
            // A real interrupt cleared the thread's flag when the wait aborted. Restore it so
            // callers can detect the interrupt after they receive PulsarClientException.
            Thread.currentThread().interrupt();
            stats.incrementNumReceiveFailed();
            throw PulsarClientException.unwrap(e);
        } finally {
            if (waitingOnReceiveForZeroQueueSize) {
                synchronized (this) {
                    waitingOnReceiveForZeroQueueSize = false;
                    unclaimedPermits++;
                }
            }
        }
    }

    @Override
    protected void consumerIsReconnectedToBroker(ClientCnx cnx, int currentQueueSize) {
        super.consumerIsReconnectedToBroker(cnx, currentQueueSize);

        // Neither old permits nor the discarded queue carry over to the new subscription.
        // Remove completed receives so a late cancellation cannot reclaim a permit we did not grant.
        unclaimedPermits = 0;
        pendingReceives.removeIf(CompletableFuture::isDone);
        boolean shouldSendPermit = waitingOnReceiveForZeroQueueSize
                || (listener != null && !waitingOnListenerForZeroQueueSize);
        int permits = pendingReceives.size() + (shouldSendPermit ? 1 : 0);
        if (permits > 0) {
            increaseAvailablePermits(cnx, permits);
        }
    }

    @Override
    protected boolean canEnqueueMessage(Message<T> message) {
        if (listener != null) {
            triggerZeroQueueSizeListener(message);
            return false;
        } else {
            return true;
        }
    }

    private void triggerZeroQueueSizeListener(final Message<T> message) {
        Objects.requireNonNull(listener, "listener can't be null");
        Objects.requireNonNull(message, "unqueued message can't be null");

        externalPinnedExecutor.get().execute(() -> {
            stats.updateNumMsgsReceived(message);
            try {
                    log.debug().attr("messageId", message.getMessageId())
                            .log("Calling message listener for unqueued message");
                waitingOnListenerForZeroQueueSize = true;
                trackMessage(message);
                if (isAckTimeoutTrackingEnabled()) {
                    unAckedMessageTracker.add(
                            MessageIdAdvUtils.discardBatch(message.getMessageId()), message.getRedeliveryCount());
                }
                if (decryptFailListener != null
                        && message.getEncryptionCtx().isPresent()
                        && message.getEncryptionCtx().get().isEncrypted()
                ) {
                    decryptFailListener.received(ZeroQueueConsumerImpl.this, beforeConsume(message));
                } else {
                    listener.received(ZeroQueueConsumerImpl.this, beforeConsume(message));
                }
            } catch (Throwable t) {
                log.error().attr("messageId", message.getMessageId())
                        .exception(t)
                        .log("Message listener error in processing unqueued message");
            }
            synchronized (ZeroQueueConsumerImpl.this) {
                waitingOnListenerForZeroQueueSize = false;
                // A reconnect replaces old credits with its initial grant after flushing pending ACKs.
                // A failed unsubscribe keeps the subscription and must return any deferred credit instead.
                if (isConnected()) {
                    increaseAvailablePermits(cnx());
                } else {
                    addAvailablePermits(1);
                }
            }
        });
    }

    @Override
    protected void tryTriggerListener() {
        // Ignore since it was already triggered in the triggerZeroQueueSizeListener() call
    }

    @Override
    void receiveIndividualMessagesFromBatch(BrokerEntryMetadata brokerEntryMetadata, MessageMetadata msgMetadata,
                                            int redeliveryCount, long[] ackSet, ByteBuf uncompressedPayload,
                                            MessageIdData messageId, ClientCnx cnx, long consumerEpoch,
                                            boolean isEncrypted) {

        rejectEntryByClosingConsumer(
                new MessageIdImpl(messageId.getLedgerId(), messageId.getEntryId(), getPartitionIndex()),
                "Batch message"
        );
    }

    @Override
    protected void setCurrentReceiverQueueSize(int newSize) {
        //receiver queue size is fixed as 0.
        throw new NotImplementedException("Receiver queue size can't be changed in ZeroQueueConsumerImpl");
    }

    @Override
    protected void processPayloadByProcessor(BrokerEntryMetadata brokerEntryMetadata,
                                             MessageMetadata messageMetadata, ByteBuf byteBuf,
                                             MessageIdImpl messageId, Schema<T> schema,
                                             int redeliveryCount, List<Long> ackSet, long consumerEpoch) {
        if (this.isBatch(messageMetadata)) {
            // The caller expects this method to release byteBuf even when it rejects the batch.
            byteBuf.release();
            rejectEntryByClosingConsumer(messageId, "Batch message");
        } else {
            super.processPayloadByProcessor(brokerEntryMetadata, messageMetadata, byteBuf, messageId, schema,
                    redeliveryCount, ackSet, consumerEpoch);
        }
    }

    /**
     * The metadata of an entry in a custom format doesn't have to tell that the entry holds several messages, so hold
     * back the messages until the processor returns, and reject the entry like a batch if there is more than one.
     */
    @Override
    protected void invokePayloadProcessor(MessagePayload payload, MessagePayloadContext context,
                                          MessageIdImpl messageId, Schema<T> schema,
                                          java.util.function.Consumer<Message<T>> messageConsumer) throws Exception {
        final List<Message<T>> messages = new ArrayList<>(1);
        try {
            super.invokePayloadProcessor(payload, context, messageId, schema, message -> {
                if (message != null) {
                    messages.add(message);
                } else {
                    messageConsumer.accept(null);
                }
            });
        } catch (Throwable t) {
            if (messages.size() <= 1) {
                messages.forEach(messageConsumer);
                throw t;
            }
            // The caller would acknowledge the entry as corrupted, and the messages held back would be lost.
            log.warn().attr("messageId", messageId).exception(t)
                    .log("Payload processor failed on an entry with more than one message");
        }
        if (messages.size() <= 1) {
            messages.forEach(messageConsumer);
        } else {
            messages.forEach(Message::release);
            rejectEntryByClosingConsumer(messageId, "multi-message entry");
        }
    }

    private void rejectEntryByClosingConsumer(MessageIdImpl messageId, String entryType) {
        log.warn().attr("messageId", messageId)
                .attr("entryType", entryType)
                .log("Closing consumer - due to unsupported received entry with zero receiver queue size");
        internalPinnedExecutor.execute(() -> {
            // notify callback with failure result before closing, since closing fails the pending receives
            // with a generic AlreadyClosedException
            notifyPendingReceivedCallback(null,
                    new PulsarClientException.InvalidMessageException(
                            format("Unsupported %s with 0 size receiver queue for [%s]-[%s] ",
                                    entryType, subscription, consumerName)));
            // close connection
            closeAsync();
        });
    }
}
