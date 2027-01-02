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
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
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
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.common.api.proto.BrokerEntryMetadata;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.util.CompletableFutureCancellationHandler;

public class ZeroQueueConsumerImpl<T> extends ConsumerImpl<T> {

    @SuppressWarnings("rawtypes")
    private static final AtomicIntegerFieldUpdater<ZeroQueueConsumerImpl> IN_FLIGHT_ZERO_QUEUE_LISTENER_TASKS_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(ZeroQueueConsumerImpl.class, "inFlightZeroQueueListenerTasks");

    private final Lock zeroQueueLock = new ReentrantLock();

    private volatile boolean waitingOnReceiveForZeroQueueSize = false;
    // Rely on JVM default zero-initialization (no explicit '= 0'/'= false' initializer) so any
    // callback triggered by super-constructor grabCnx() is never overwritten after super() returns.
    private volatile int inFlightZeroQueueListenerTasks;
    // Guarded by synchronized (ZeroQueueConsumerImpl.this): whether an in-flight listener task owns
    // the current connection's single permit (e.g. deferred by reconnect or handed off across queued tasks).
    private boolean listenerOwnsCurrentPermit;
    private volatile boolean closingByClose;
    // The following temporary handoff fields are confined to the single-threaded internalPinnedExecutor
    // across onArrival() -> enqueueMessageAndCheckBatchReceive() -> triggerZeroQueueSizeListener().
    private ArrivalTransportMetadata lastArrivalMetadata;
    private Message<T> failedListenerSubmissionMessage;
    private ClientCnx failedListenerSubmissionCnx;

    private record ArrivalTransportMetadata(Message<?> interceptedMessage, long consumerEpoch, ClientCnx cnx,
                                            MessageId messageId) {
    }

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
            Message<T> message = incomingMessages.poll();
            if (message != null) {
                messageProcessed(message);
                result.complete(beforeConsume(message));
                return;
            }
            // Hold the same lock as consumerIsReconnectedToBroker() so exactly one permit is sent:
            // either reconnect counts this future, or this task sends it after reconnection.
            synchronized (ZeroQueueConsumerImpl.this) {
                pendingReceives.add(result);
                cancellationHandler.setCancelAction(() -> pendingReceives.remove(result));
                // Cancellation or timeout may have completed the future before registration.
                if (!result.isDone() && isConnected()) {
                    increaseAvailablePermits(cnx());
                }
            }
        });
        return result;
    }

    private Message<T> fetchSingleMessageFromBroker() throws PulsarClientException {
        Message<T> message;
        try {
            do {
                synchronized (this) {
                    // A cancelled or interrupted receive may have left a message in the queue.
                    message = incomingMessages.poll();
                    // Reconnect supplies the permit if we are already waiting.
                    if (message == null && !waitingOnReceiveForZeroQueueSize) {
                        waitingOnReceiveForZeroQueueSize = true;
                        if (isConnected()) {
                            increaseAvailablePermits(cnx());
                        }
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
            waitingOnReceiveForZeroQueueSize = false;
        }
    }

    @Override
    protected void consumerIsReconnectedToBroker(ClientCnx cnx, int currentQueueSize) {
        super.consumerIsReconnectedToBroker(cnx, currentQueueSize);

        // Send one permit per pending receiveAsync(), plus one for a blocking receive(),
        // idle listener, or non-empty queue.
        int pendingAsyncReceives = 0;
        for (CompletableFuture<Message<T>> pendingReceive : pendingReceives) {
            if (!pendingReceive.isDone()) {
                pendingAsyncReceives++;
            }
        }
        boolean deferListenerPermit = listener != null && inFlightZeroQueueListenerTasks > 0;
        listenerOwnsCurrentPermit = deferListenerPermit;
        boolean shouldSendPermit = waitingOnReceiveForZeroQueueSize
                || currentQueueSize > 0
                || (listener != null && !deferListenerPermit);
        int permits = pendingAsyncReceives + (shouldSendPermit ? 1 : 0);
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

        ArrivalTransportMetadata arrivalMeta = lastArrivalMetadata;
        lastArrivalMetadata = null;
        final long msgEpoch;
        final ClientCnx msgCnx;
        final MessageId msgId;
        if (arrivalMeta != null && arrivalMeta.interceptedMessage() == message) {
            msgEpoch = arrivalMeta.consumerEpoch();
            msgCnx = arrivalMeta.cnx();
            msgId = arrivalMeta.messageId();
        } else {
            MessageImpl<?> msgImpl = unwrapMessageImpl(message);
            msgEpoch = msgImpl != null ? msgImpl.getConsumerEpoch() : DEFAULT_CONSUMER_EPOCH;
            msgCnx = msgImpl != null ? msgImpl.getCnx() : null;
            msgId = message.getMessageId();
        }

        // Claim the listener permit slot before submitting to externalPinnedExecutor (without taking
        // synchronized (this), since canEnqueueMessage() runs under incomingQueueLock).
        IN_FLIGHT_ZERO_QUEUE_LISTENER_TASKS_UPDATER.incrementAndGet(this);
        try {
            externalPinnedExecutor.get().execute(new ZeroQueueListenerTask(message, msgEpoch, msgCnx, msgId));
        } catch (Throwable t) {
            // Defer message release and permit accounting until enqueueMessageAndCheckBatchReceive()
            // unlocks incomingQueueLock, avoiding lock-order inversion from custom Message.release().
            failedListenerSubmissionMessage = message;
            failedListenerSubmissionCnx = msgCnx;
            throw t;
        }
    }

    @Override
    protected boolean enqueueMessageAndCheckBatchReceive(Message<T> message) {
        try {
            return super.enqueueMessageAndCheckBatchReceive(message);
        } finally {
            lastArrivalMetadata = null;
            Message<T> failedMessage = failedListenerSubmissionMessage;
            ClientCnx failedCnx = failedListenerSubmissionCnx;
            failedListenerSubmissionMessage = null;
            failedListenerSubmissionCnx = null;
            if (failedMessage != null) {
                try {
                    failedMessage.release();
                } catch (Throwable releaseError) {
                    log.warn().exception(releaseError)
                            .log("Failed to release unqueued message after listener submission failure");
                } finally {
                    // Do not grant a new permit after submission failure: doing so would either advance
                    // a later message past this undelivered message or loop on persistent rejection.
                    finishZeroQueueListenerTask(failedCnx, false);
                }
            }
        }
    }

    @Override
    synchronized CompletableFuture<Void> closeAsync(boolean closeSchema) {
        if (getState() != State.Closing && getState() != State.Closed) {
            closingByClose = true;
        }
        return super.closeAsync(closeSchema);
    }

    private void finishZeroQueueListenerTask(ClientCnx msgCnx, boolean returnPermit) {
        synchronized (ZeroQueueConsumerImpl.this) {
            boolean taskOwnsCurrentPermit = returnPermit && (msgCnx == null || msgCnx == cnx());
            boolean shouldReturnPermit = listenerOwnsCurrentPermit || taskOwnsCurrentPermit;
            if (IN_FLIGHT_ZERO_QUEUE_LISTENER_TASKS_UPDATER.decrementAndGet(this) == 0) {
                listenerOwnsCurrentPermit = false;
                if (shouldReturnPermit && !executorProvider.isShutdown()
                        && !externalPinnedExecutor.get().isShutdown()) {
                    // A reconnect replaces old credits with its initial grant after flushing pending ACKs.
                    // A failed unsubscribe keeps the subscription and must return any deferred credit instead.
                    if (isConnected()) {
                        increaseAvailablePermits(cnx());
                    } else if (getState() == State.Closing && !closingByClose) {
                        addAvailablePermits(1);
                    }
                }
            } else {
                listenerOwnsCurrentPermit = shouldReturnPermit;
            }
        }
    }

    private final class ZeroQueueListenerTask implements ExecutorProvider.CleanupTask {
        private final Message<T> message;
        private final long msgEpoch;
        private final ClientCnx msgCnx;
        private final MessageId msgId;

        private ZeroQueueListenerTask(Message<T> message, long msgEpoch, ClientCnx msgCnx, MessageId msgId) {
            this.message = message;
            this.msgEpoch = msgEpoch;
            this.msgCnx = msgCnx;
            this.msgId = msgId;
        }

        @Override
        public void run() {
            Message<T> activeMessage = message;
            boolean releaseUndeliveredMessage = true;
            boolean returnPermit = true;
            try {
                if (getState() == State.Closed || closingByClose || executorProvider.isShutdown()
                        || externalPinnedExecutor.get().isShutdown()) {
                    log.debug().attr("messageId", msgId)
                            .log("Consumer is closing or closed. Skipping unqueued message.");
                    returnPermit = false;
                    return;
                }
                if (isStaleConsumerEpoch(msgEpoch)) {
                    log.debug().attr("messageId", msgId)
                            .attr("messageConsumerEpoch", msgEpoch)
                            .attr("consumerEpoch", CONSUMER_EPOCH.get(ZeroQueueConsumerImpl.this))
                            .log("Consumer filter old epoch message");
                    return;
                }
                // Capture decrypt-fail routing before beforeConsume() can wrap or replace the message.
                boolean deliverToDecryptFailListener = decryptFailListener != null
                        && activeMessage.getEncryptionCtx()
                                .filter(EncryptionContext::isEncrypted)
                                .isPresent();
                activeMessage = beforeConsume(activeMessage);
                if (getState() == State.Closed || closingByClose) {
                    log.debug().attr("messageId", msgId)
                            .log("Consumer closed during beforeConsume. Skipping unqueued message.");
                    returnPermit = false;
                    return;
                }
                if (isStaleConsumerEpoch(msgEpoch)) {
                    log.debug().attr("messageId", msgId)
                            .attr("messageConsumerEpoch", msgEpoch)
                            .attr("consumerEpoch", CONSUMER_EPOCH.get(ZeroQueueConsumerImpl.this))
                            .log("Consumer filter old epoch message after beforeConsume");
                    return;
                }
                if (activeMessage != null) {
                    stats.updateNumMsgsReceived(activeMessage);
                    log.debug().attr("messageId", msgId)
                            .log("Calling message listener for unqueued message");
                    trackMessage(activeMessage);
                    if (isAckTimeoutTrackingEnabled() && msgId != null) {
                        unAckedMessageTracker.add(
                                MessageIdAdvUtils.discardBatch(msgId), activeMessage.getRedeliveryCount());
                    }
                }
                releaseUndeliveredMessage = false;
                if (deliverToDecryptFailListener) {
                    decryptFailListener.received(ZeroQueueConsumerImpl.this, activeMessage);
                } else {
                    listener.received(ZeroQueueConsumerImpl.this, activeMessage);
                }
            } catch (Throwable t) {
                log.error().attr("messageId", msgId)
                        .exception(t)
                        .log("Message listener error in processing unqueued message");
                if (releaseUndeliveredMessage) {
                    // Do not grant a new permit after an internal pre-delivery failure: doing so would either
                    // let a later message advance a cumulative ACK over this undelivered message or risk an
                    // infinite redelivery loop on persistent failures.
                    returnPermit = false;
                }
            } finally {
                if (releaseUndeliveredMessage && activeMessage != null) {
                    releaseUndeliveredMessage = false;
                    try {
                        activeMessage.release();
                    } catch (Throwable releaseError) {
                        log.warn().attr("messageId", msgId)
                                .exception(releaseError)
                                .log("Failed to release undelivered unqueued message");
                    }
                }
                finishZeroQueueListenerTask(msgCnx, returnPermit);
            }
        }
    }

    @Override
    protected Message<T> onArrival(Message<T> message) {
        MessageImpl<?> rawImpl = unwrapMessageImpl(message);
        long msgEpoch = rawImpl != null ? rawImpl.getConsumerEpoch() : DEFAULT_CONSUMER_EPOCH;
        ClientCnx msgCnx = rawImpl != null ? rawImpl.getCnx() : null;
        MessageId msgId = message != null ? message.getMessageId() : null;
        Message<T> intercepted = super.onArrival(message);
        if (listener != null && intercepted != null && intercepted != message) {
            lastArrivalMetadata = new ArrivalTransportMetadata(intercepted, msgEpoch, msgCnx, msgId);
        } else {
            lastArrivalMetadata = null;
        }
        return intercepted;
    }

    private boolean isStaleConsumerEpoch(long messageConsumerEpoch) {
        return (getSubType() == CommandSubscribe.SubType.Failover
                || getSubType() == CommandSubscribe.SubType.Exclusive)
                && messageConsumerEpoch != DEFAULT_CONSUMER_EPOCH
                && messageConsumerEpoch < CONSUMER_EPOCH.get(this);
    }

    private static MessageImpl<?> unwrapMessageImpl(Message<?> message) {
        if (message instanceof MessageImpl<?> msgImpl) {
            return msgImpl;
        }
        if (message instanceof TopicMessageImpl<?> topicMessage
                && topicMessage.getMessage() instanceof MessageImpl<?> inner) {
            return inner;
        }
        return null;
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
