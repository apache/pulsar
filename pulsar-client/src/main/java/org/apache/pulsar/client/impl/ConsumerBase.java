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

import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import com.google.common.collect.Queues;
import io.github.merlimat.slog.Logger;
import io.netty.util.Timeout;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.pulsar.client.api.BatchReceivePolicy;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.ConsumerEventListener;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.DecryptFailListener;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.MessageListenerExecutor;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.NoOpLock;
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandSubscribe;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.util.CompletableFutureCancellationHandler;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.apache.pulsar.common.util.collections.GrowableArrayBlockingQueue;

public abstract class ConsumerBase<T> extends HandlerState implements Consumer<T> {
    private static final Logger LOG = Logger.get(ConsumerBase.class);
    protected final Logger log;

    protected static final int INITIAL_RECEIVER_QUEUE_SIZE = 1;
    protected static final double MEMORY_THRESHOLD_FOR_RECEIVER_QUEUE_SIZE_EXPANSION = 0.75;

    protected final String subscription;
    @Getter
    protected final ConsumerConfigurationData<T> conf;
    protected final String consumerName;
    protected final CompletableFuture<Consumer<T>> subscribeFuture;
    protected final MessageListener<T> listener;
    protected final DecryptFailListener<T> decryptFailListener;
    protected final ConsumerEventListener consumerEventListener;
    protected final ExecutorProvider executorProvider;
    protected final MessageListenerExecutor messageListenerExecutor;
    protected final Supplier<ExecutorService> externalPinnedExecutor;
    protected final ExecutorService internalPinnedExecutor;
    private final ListenerTaskScheduler listenerTaskScheduler;
    protected final UnAckedMessageTracker unAckedMessageTracker;
    final GrowableArrayBlockingQueue<Message<T>> incomingMessages;
    // Reserved messages still hold their memory reservation and flow permits.
    private volatile ReaderBatchDelivery readerBatchDelivery;

    protected Map<MessageIdAdv, MessageIdImpl[]> unAckedChunkedMessageIdSequenceMap = new ConcurrentHashMap<>();
    protected final ConcurrentLinkedQueue<CompletableFuture<Message<T>>> pendingReceives;
    protected final int maxReceiverQueueSize;
    private volatile int currentReceiverQueueSize;

    @SuppressWarnings("rawtypes")
    protected static final AtomicIntegerFieldUpdater<ConsumerBase> MESSAGE_LISTENER_QUEUE_SIZE_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(ConsumerBase.class, "messageListenerQueueSize");
    protected volatile int messageListenerQueueSize = 0;

    @SuppressWarnings("rawtypes")
    protected static final AtomicIntegerFieldUpdater<ConsumerBase> CURRENT_RECEIVER_QUEUE_SIZE_UPDATER =
            AtomicIntegerFieldUpdater.newUpdater(ConsumerBase.class, "currentReceiverQueueSize");
    protected final Schema<T> schema;
    protected final ConsumerInterceptors<T> interceptors;
    private final AtomicBoolean interceptorsClosed = new AtomicBoolean();
    protected final BatchReceivePolicy batchReceivePolicy;
    protected final ConcurrentLinkedQueue<OpBatchReceive<T>> pendingBatchReceives;
    @SuppressWarnings("rawtypes")
    private static final AtomicLongFieldUpdater<ConsumerBase> INCOMING_MESSAGES_SIZE_UPDATER = AtomicLongFieldUpdater
            .newUpdater(ConsumerBase.class, "incomingMessagesSize");
    protected volatile long incomingMessagesSize = 0;
    protected volatile Timeout batchReceiveTimeout = null;

    // Only work when subscription type is Failover or Exclusive
    protected final Lock incomingQueueLock;

    @SuppressWarnings("rawtypes")
    protected static final AtomicLongFieldUpdater<ConsumerBase> CONSUMER_EPOCH =
            AtomicLongFieldUpdater.newUpdater(ConsumerBase.class, "consumerEpoch");

    private static final String RECONSUME_LATER_ERROR_MSG =
            "reconsumeLater method not supported because retryEnabled is set to false. "
          + "You can enable it via ConsumerBuilder.";

    @Setter
    @Getter
    protected volatile long consumerEpoch;

    protected final AtomicBoolean scaleReceiverQueueHint = new AtomicBoolean(false);

    protected ConsumerBase(PulsarClientImpl client, String topic, ConsumerConfigurationData<T> conf,
                           int receiverQueueSize, ExecutorProvider executorProvider,
                           CompletableFuture<Consumer<T>> subscribeFuture, Schema<T> schema,
                           ConsumerInterceptors<T> interceptors) {
        super(client, topic);
        this.maxReceiverQueueSize = receiverQueueSize;
        this.subscription = conf.getSubscriptionName();
        this.conf = conf;
        this.consumerName =
                conf.getConsumerName() == null ? RandomStringUtils.insecure().nextAlphanumeric(5)
                        : conf.getConsumerName();
        this.log = LOG.with()
                .attr("topic", topic)
                .attr("subscription", subscription)
                .attr("consumerName", consumerName)
                .build();
        this.subscribeFuture = subscribeFuture;
        this.listener = conf.getMessageListener();
        this.decryptFailListener = conf.getDecryptFailListener();
        this.consumerEventListener = conf.getConsumerEventListener();
        // Always use growable queue since items can exceed the advertised size
        this.incomingMessages = new GrowableArrayBlockingQueue<>();
        this.executorProvider = executorProvider;
        this.messageListenerExecutor = conf.getMessageListenerExecutor() == null
                ? (conf.getSubscriptionType() == SubscriptionType.Key_Shared
                   ? this::executeKeySharedMessageListener
                   : this::executeMessageListener)
                : conf.getMessageListenerExecutor();
        this.externalPinnedExecutor = Suppliers.memoize(executorProvider::getExecutor);
        this.internalPinnedExecutor = client.getInternalExecutorService();
        this.listenerTaskScheduler = listener == null
                ? null : new ListenerTaskScheduler(internalPinnedExecutor, this::drainListener);
        this.pendingReceives = Queues.newConcurrentLinkedQueue();
        this.pendingBatchReceives = Queues.newConcurrentLinkedQueue();
        this.schema = schema;
        this.interceptors = interceptors;
        if (conf.getBatchReceivePolicy() != null) {
            BatchReceivePolicy userBatchReceivePolicy = conf.getBatchReceivePolicy();
            if (userBatchReceivePolicy.getMaxNumMessages() > this.maxReceiverQueueSize) {
                this.batchReceivePolicy = BatchReceivePolicy.builder()
                        .maxNumMessages(this.maxReceiverQueueSize)
                        .maxNumBytes(userBatchReceivePolicy.getMaxNumBytes())
                        .messagesFromMultiTopicsEnabled(userBatchReceivePolicy.isMessagesFromMultiTopicsEnabled())
                        .timeout((int) userBatchReceivePolicy.getTimeoutMs(), TimeUnit.MILLISECONDS)
                        .build();
                log.warn().attr("maxnummessages", userBatchReceivePolicy.getMaxNumMessages())
                        .attr("maxreceiverqueuesize", this.maxReceiverQueueSize)
                        .attr("batchreceivepolicy", this.batchReceivePolicy.toString())
                        .log("BatchReceivePolicy maxNumMessages is greater than"
                                + " maxReceiverQueueSize, reset to maxReceiverQueueSize");
            } else if (userBatchReceivePolicy.getMaxNumMessages() <= 0
                    && userBatchReceivePolicy.getMaxNumBytes() <= 0) {
                this.batchReceivePolicy = BatchReceivePolicy.builder()
                        .maxNumMessages(BatchReceivePolicy.DEFAULT_POLICY.getMaxNumMessages())
                        .maxNumBytes(BatchReceivePolicy.DEFAULT_POLICY.getMaxNumBytes())
                        .messagesFromMultiTopicsEnabled(userBatchReceivePolicy.isMessagesFromMultiTopicsEnabled())
                        .timeout((int) userBatchReceivePolicy.getTimeoutMs(), TimeUnit.MILLISECONDS)
                        .build();
                log.warn().attr("maxnummessages", userBatchReceivePolicy.getMaxNumMessages())
                        .attr("maxnumbytes", userBatchReceivePolicy.getMaxNumBytes())
                        .attr("batchreceivepolicy", this.batchReceivePolicy.toString())
                        .log("BatchReceivePolicy maxNumMessages or maxNumBytes"
                                + " is less than 0, reset to DEFAULT_POLICY");
            } else {
                this.batchReceivePolicy = conf.getBatchReceivePolicy();
            }
        } else {
            this.batchReceivePolicy = BatchReceivePolicy.DEFAULT_POLICY;
        }
        if (getSubType() == CommandSubscribe.SubType.Failover || getSubType() == CommandSubscribe.SubType.Exclusive) {
            incomingQueueLock = new ReentrantLock();
        } else {
            incomingQueueLock = new NoOpLock();
        }

        if (conf.getAckTimeoutMillis() != 0) {
            if (conf.getAckTimeoutRedeliveryBackoff() != null) {
                this.unAckedMessageTracker = new UnAckedTopicMessageRedeliveryTracker(client, this, conf);
            } else {
                this.unAckedMessageTracker = new UnAckedTopicMessageTracker(client, this, conf);
            }
        } else {
            this.unAckedMessageTracker = UnAckedMessageTracker.UNACKED_MESSAGE_TRACKER_DISABLED;
        }

        initReceiverQueueSize();
    }

    protected UnAckedMessageTracker getUnAckedMessageTracker() {
        return unAckedMessageTracker;
    }

    protected void triggerBatchReceiveTimeoutTask() {
        if (!hasBatchReceiveTimeout() && batchReceivePolicy.getTimeoutMs() > 0) {
            batchReceiveTimeout = client.timer().newTimeout(this::pendingBatchReceiveTask,
                    batchReceivePolicy.getTimeoutMs(), TimeUnit.MILLISECONDS);
        }
    }

    public void initReceiverQueueSize() {
        if (conf.isAutoScaledReceiverQueueSizeEnabled()) {
            CURRENT_RECEIVER_QUEUE_SIZE_UPDATER.set(this, minReceiverQueueSize());
        } else {
            CURRENT_RECEIVER_QUEUE_SIZE_UPDATER.set(this, maxReceiverQueueSize);
        }
    }

    public abstract int minReceiverQueueSize();

    protected void expectMoreIncomingMessages() {
        if (!conf.isAutoScaledReceiverQueueSizeEnabled()) {
            return;
        }
        double usage = getMemoryLimitController().map(MemoryLimitController::currentUsagePercent).orElse(0d);
        if (usage < MEMORY_THRESHOLD_FOR_RECEIVER_QUEUE_SIZE_EXPANSION
                 && scaleReceiverQueueHint.compareAndSet(true, false)) {
            int oldSize = getCurrentReceiverQueueSize();
            int newSize = Math.min(maxReceiverQueueSize, oldSize * 2);
            setCurrentReceiverQueueSize(newSize);
        }
    }

    /**
     * Whether unacknowledged messages should be tracked so that the ack timeout can redeliver them.
     * Overridden by {@link ConsumerImpl} to exclude non-persistent topics, where the broker keeps nothing to
     * replay and a timeout can therefore never produce a redelivery.
     */
    protected boolean isAckTimeoutTrackingEnabled() {
        return conf.getAckTimeoutMillis() > 0;
    }

    // if listener is not null, we will track unAcked msg in callMessageListener
    protected void trackUnAckedMsgIfNoListener(MessageId messageId, int redeliveryCount) {
        if (listener == null && isAckTimeoutTrackingEnabled()) {
            unAckedMessageTracker.add(messageId, redeliveryCount);
        }
    }

    protected void reduceCurrentReceiverQueueSize() {
        if (!conf.isAutoScaledReceiverQueueSizeEnabled()) {
            return;
        }
        int oldSize = getCurrentReceiverQueueSize();
        int newSize = Math.max(minReceiverQueueSize(), oldSize / 2);
        if (oldSize > newSize) {
            setCurrentReceiverQueueSize(newSize);
        }
    }

    @Override
    public Message<T> receive() throws PulsarClientException {
        if (listener != null) {
            throw new PulsarClientException.InvalidConfigurationException(
                    "Cannot use receive() when a listener has been set");
        }
        verifyConsumerState();
        settleDeliveredReaderBatch();
        return internalReceive();
    }

    @Override
    public CompletableFuture<Message<T>> receiveAsync() {
        if (listener != null) {
            return FutureUtil.failedFuture(new PulsarClientException.InvalidConfigurationException(
                    "Cannot use receive() when a listener has been set"));
        }
        try {
            verifyConsumerState();
        } catch (PulsarClientException e) {
            return FutureUtil.failedFuture(e);
        }
        return internalReceiveAsync();
    }

    protected abstract Message<T> internalReceive() throws PulsarClientException;

    protected abstract CompletableFuture<Message<T>> internalReceiveAsync();

    @Override
    public Message<T> receive(int timeout, TimeUnit unit) throws PulsarClientException {
        if (getCurrentReceiverQueueSize() == 0) {
            throw new PulsarClientException.InvalidConfigurationException(
                    "Can't use receive with timeout, if the queue size is 0");
        }
        if (listener != null) {
            throw new PulsarClientException.InvalidConfigurationException(
                    "Cannot use receive() when a listener has been set");
        }

        verifyConsumerState();
        settleDeliveredReaderBatch();
        return internalReceive(timeout, unit);
    }

    protected abstract Message<T> internalReceive(long timeout, TimeUnit unit) throws PulsarClientException;

    @Override
    public Messages<T> batchReceive() throws PulsarClientException {
        verifyBatchReceive();
        verifyConsumerState();
        return internalBatchReceive();
    }

    @Override
    public CompletableFuture<Messages<T>> batchReceiveAsync() {
        try {
            verifyBatchReceive();
            verifyConsumerState();
            return internalBatchReceiveAsync();
        } catch (PulsarClientException e) {
            return FutureUtil.failedFuture(e);
        }
    }

    protected boolean hasNextPendingReceive() {
        return !pendingReceives.isEmpty();
    }

    protected CompletableFuture<Message<T>> nextPendingReceive() {
        CompletableFuture<Message<T>> receivedFuture;
        do {
            receivedFuture = pendingReceives.poll();
            // skip done futures (cancelling a future could mark it done)
        } while (receivedFuture != null && receivedFuture.isDone());
        return receivedFuture;
    }

    protected void completePendingReceive(CompletableFuture<Message<T>> receivedFuture, Message<T> message) {
        getInternalExecutor(message).execute(() -> {
            if (!receivedFuture.complete(message) && getState() != State.Closing && getState() != State.Closed) {
                log.error().attr("cancelled", receivedFuture.isCancelled())
                    .attr("message", message)
                    .log("Race condition detected, receive future was already completed and message was dropped."
                        + " In other words, the message was dropped internally, the client-side will encounter a"
                        + " crucial issue: this message will never be consumed until the consumer is restarted or"
                        + " the topic is unloaded. Under normal circumstances, this won't happen. It only occurs when"
                        + " user itself has completed the completable future object returned by"
                        + " \"consumer.receiveAsync()\"");
            }
        });
    }

    protected CompletableFuture<Void> failPendingReceive() {
        if (internalPinnedExecutor.isShutdown()) {
            // we need to fail any pending receives no matter what,
            // to avoid blocking user code
            failPendingReceives();
            failPendingBatchReceives();
            return CompletableFuture.completedFuture(null);
        } else {
            CompletableFuture<Void> future = new CompletableFuture<>();
            internalPinnedExecutor.execute(() -> {
                try {
                    failPendingReceives();
                    failPendingBatchReceives();
                } finally {
                    future.complete(null);
                }
            });
            return future;
        }
    }

    private void failPendingReceives() {
        while (!pendingReceives.isEmpty()) {
            CompletableFuture<Message<T>> receiveFuture = pendingReceives.poll();
            if (receiveFuture == null) {
                break;
            }
            if (!receiveFuture.isDone()) {
                receiveFuture.completeExceptionally(
                        new PulsarClientException.AlreadyClosedException(
                                String.format("The consumer which subscribes the topic %s with subscription name %s "
                                        + "was already closed when cleaning and closing the consumers",
                                        topic, subscription)));
            }
        }
    }

    private void failPendingBatchReceives() {
        while (hasNextBatchReceive()) {
            OpBatchReceive<T> opBatchReceive = nextBatchReceive();
            if (opBatchReceive == null || opBatchReceive.future == null) {
                break;
            }
            if (!opBatchReceive.future.isDone()) {
                opBatchReceive.future.completeExceptionally(
                        new PulsarClientException.AlreadyClosedException(
                                String.format("The consumer which subscribes the topic %s with subscription name %s was"
                                                + " already closed when cleaning and closing the consumers",
                                        topic, subscription)));
            }
        }
    }

    protected abstract Messages<T> internalBatchReceive() throws PulsarClientException;

    protected void receiveBatchOnPinnedExecutor(CompletableFuture<Messages<T>> future) {
        if (hasEnoughMessagesForBatchReceive()) {
            notifyPendingBatchReceivedCallBack(future);
        } else {
            expectMoreIncomingMessages();
            enqueueBatchReceive(future);
        }
    }

    protected CompletableFuture<Messages<T>> internalBatchReceiveAsync() {
        CompletableFuture<Messages<T>> future = new CompletableFuture<>();
        internalPinnedExecutor.execute(() -> receiveBatchOnPinnedExecutor(future));
        return future;
    }

    final void receiveReaderBatch(ReaderBatchReceiveFuture<T> future) {
        try {
            verifyConsumerState();
            verifyBatchReceive();
            internalPinnedExecutor.execute(() -> {
                try {
                    // Close drains pending receives on this executor.
                    verifyConsumerState();
                    if (!future.isDone()) {
                        receiveBatchOnPinnedExecutor(future);
                    }
                } catch (PulsarClientException e) {
                    future.completeExceptionally(e);
                } catch (RuntimeException | Error e) {
                    future.completeExceptionally(e);
                    throw e;
                }
            });
        } catch (PulsarClientException e) {
            future.completeExceptionally(e);
        } catch (RejectedExecutionException e) {
            try {
                verifyConsumerState();
                future.completeExceptionally(e);
            } catch (PulsarClientException closed) {
                future.completeExceptionally(closed);
            }
        }
    }

    private static void validateMessageId(Message<?> message) throws PulsarClientException {
        if (message == null) {
            throw new PulsarClientException.InvalidMessageException("Non-null message is required");
        }
        if (message.getMessageId() == null) {
            throw new PulsarClientException.InvalidMessageException("Cannot handle message with null messageId");
        }
    }

    private static void validateMessageId(MessageId messageId) throws PulsarClientException {
        if (messageId == null) {
            throw new PulsarClientException.InvalidMessageException("Cannot handle message with null messageId");
        }
    }

    private static void validateMessageIds(List<MessageId> messageIdList) throws PulsarClientException {
        if (messageIdList == null) {
            throw new PulsarClientException.InvalidMessageException("Cannot handle messages with null messageIdList");
        }
        for (MessageId messageId : messageIdList) {
            validateMessageId(messageId);
        }
    }

    private static void validateMessages(Messages<?> messages) throws PulsarClientException {
        if (messages == null) {
            throw new PulsarClientException.InvalidMessageException("Cannot handle messages with null messages");
        }
        for (Message<?> message : messages) {
            validateMessageId(message);
        }
    }
    @Override
    public void acknowledge(Message<?> message) throws PulsarClientException {
        validateMessageId(message);
        acknowledge(message.getMessageId());
    }

    @Override
    public void acknowledge(MessageId messageId) throws PulsarClientException {
        validateMessageId(messageId);
        try {
            acknowledgeAsync(messageId).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PulsarClientException.unwrap(e);
        } catch (ExecutionException e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public void acknowledge(List<MessageId> messageIdList) throws PulsarClientException {
        try {
            validateMessageIds(messageIdList);
            acknowledgeAsync(messageIdList).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PulsarClientException.unwrap(e);
        } catch (ExecutionException e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public void acknowledge(Messages<?> messages) throws PulsarClientException {
        try {
            validateMessages(messages);
            acknowledgeAsync(messages).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PulsarClientException.unwrap(e);
        } catch (ExecutionException e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public void reconsumeLater(Message<?> message, long delayTime, TimeUnit unit) throws PulsarClientException {
        reconsumeLater(message, null, delayTime, unit);
    }

    @Override
    public void reconsumeLater(Message<?> message, Map<String, String> customProperties, long delayTime, TimeUnit unit)
            throws PulsarClientException {
        if (!conf.isRetryEnable()) {
            throw new PulsarClientException(RECONSUME_LATER_ERROR_MSG);
        }
        try {
            reconsumeLaterAsync(message, customProperties, delayTime, unit).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PulsarClientException.unwrap(e);
        } catch (ExecutionException e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public void reconsumeLater(Messages<?> messages, long delayTime, TimeUnit unit) throws PulsarClientException {
        try {
            reconsumeLaterAsync(messages, delayTime, unit).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PulsarClientException.unwrap(e);
        } catch (ExecutionException e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public void acknowledgeCumulative(Message<?> message) throws PulsarClientException {
        validateMessageId(message);
        acknowledgeCumulative(message.getMessageId());
    }

    @Override
    public void acknowledgeCumulative(MessageId messageId) throws PulsarClientException {
        validateMessageId(messageId);
        try {
            acknowledgeCumulativeAsync(messageId).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PulsarClientException.unwrap(e);
        } catch (ExecutionException e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public void reconsumeLaterCumulative(Message<?> message, long delayTime, TimeUnit unit)
            throws PulsarClientException {
        try {
            reconsumeLaterCumulativeAsync(message, delayTime, unit).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PulsarClientException.unwrap(e);
        } catch (ExecutionException e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public CompletableFuture<Void> acknowledgeAsync(Message<?> message) {
        try {
            validateMessageId(message);
        } catch (PulsarClientException e) {
            return FutureUtil.failedFuture(e);
        }
        return acknowledgeAsync(message.getMessageId());
    }

    @Override
    public CompletableFuture<Void> acknowledgeAsync(Messages<?> messages) {
        return acknowledgeAsync(messages, null);
    }

    @Override
    public CompletableFuture<Void> acknowledgeAsync(Messages<?> messages, Transaction txn) {
        List<MessageId> messageIds = new ArrayList<>(messages.size());
        for (Message<?> message: messages) {
            try {
                validateMessageId(message);
            } catch (PulsarClientException e) {
                return FutureUtil.failedFuture(e);
            }
            messageIds.add(message.getMessageId());
        }
        if (txn != null) {
            return acknowledgeAsync(messageIds, txn);
        } else {
            return acknowledgeAsync(messageIds);
        }
    }

    @Override
    public CompletableFuture<Void> acknowledgeAsync(List<MessageId> messageIdList) {
        return doAcknowledgeWithTxn(messageIdList, AckType.Individual, Collections.emptyMap(), null);
    }

    @Override
    public CompletableFuture<Void> acknowledgeAsync(List<MessageId> messageIdList, Transaction txn) {
        return doAcknowledgeWithTxn(messageIdList, AckType.Individual, Collections.emptyMap(), (TransactionImpl) txn);
    }

    @Override
    public CompletableFuture<Void> reconsumeLaterAsync(Message<?> message, long delayTime, TimeUnit unit) {
        return reconsumeLaterAsync(message, null, delayTime, unit);
    }

    @Override
    public CompletableFuture<Void> reconsumeLaterAsync(
            Message<?> message, Map<String, String> customProperties, long delayTime, TimeUnit unit) {
        if (!conf.isRetryEnable()) {
            return FutureUtil.failedFuture(new PulsarClientException(RECONSUME_LATER_ERROR_MSG));
        }
        try {
            validateMessageId(message);
        } catch (PulsarClientException e) {
            return FutureUtil.failedFuture(e);
        }
        return doReconsumeLater(message, AckType.Individual, customProperties, delayTime, unit);
    }

    @Override
    public CompletableFuture<Void> reconsumeLaterAsync(Messages<?> messages, long delayTime, TimeUnit unit) {
        for (Message<?> message: messages) {
            try {
                validateMessageId(message);
            } catch (PulsarClientException e) {
                return FutureUtil.failedFuture(e);
            }
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>(messages.size());
        messages.forEach(message -> futures.add(reconsumeLaterAsync(message, delayTime, unit)));
        return FutureUtil.waitForAll(futures);
    }

    @Override
    public CompletableFuture<Void> acknowledgeCumulativeAsync(Message<?> message) {
        try {
            validateMessageId(message);
        } catch (PulsarClientException e) {
            return FutureUtil.failedFuture(e);
        }
        return acknowledgeCumulativeAsync(message.getMessageId());
    }

    @Override
    public CompletableFuture<Void> reconsumeLaterCumulativeAsync(Message<?> message, long delayTime, TimeUnit unit) {
        return reconsumeLaterCumulativeAsync(message, null, delayTime, unit);
    }

    @Override
    public CompletableFuture<Void> reconsumeLaterCumulativeAsync(
            Message<?> message, Map<String, String> customProperties, long delayTime, TimeUnit unit) {
        if (!conf.isRetryEnable()) {
            return FutureUtil.failedFuture(new PulsarClientException(RECONSUME_LATER_ERROR_MSG));
        }
        if (!isCumulativeAcknowledgementAllowed(conf.getSubscriptionType())) {
            return FutureUtil.failedFuture(new PulsarClientException.InvalidConfigurationException(
                    "Cannot use cumulative acks on a non-exclusive subscription"));
        }
        return doReconsumeLater(message, AckType.Cumulative, customProperties, delayTime, unit);
    }

    @Override
    public CompletableFuture<Void> acknowledgeAsync(MessageId messageId) {
        return acknowledgeAsync(messageId, null);
    }

    @Override
    public CompletableFuture<Void> acknowledgeAsync(MessageId messageId,
                                                    Transaction txn) {
        try {
            validateMessageId(messageId);
        } catch (PulsarClientException e) {
            return FutureUtil.failedFuture(e);
        }
        TransactionImpl txnImpl = null;
        if (null != txn) {
            if (!(txn instanceof TransactionImpl)) {
                return FutureUtil.failedFuture(new IllegalArgumentException(
                        "Expected txn to be an instance of TransactionImpl, but got " + txn.getClass().getName()));
            }
            txnImpl = (TransactionImpl) txn;
            CompletableFuture<Void> completableFuture = new CompletableFuture<>();
           if (!txnImpl.checkIfOpen(completableFuture)) {
               return completableFuture;
           }
        }
        return doAcknowledgeWithTxn(messageId, AckType.Individual, Collections.emptyMap(), txnImpl);
    }

    @Override
    public CompletableFuture<Void> acknowledgeCumulativeAsync(MessageId messageId) {
        return acknowledgeCumulativeAsync(messageId, null);
    }

    @Override
    public CompletableFuture<Void> acknowledgeCumulativeAsync(MessageId messageId, Transaction txn) {
        try {
            validateMessageId(messageId);
        } catch (PulsarClientException e) {
            return FutureUtil.failedFuture(e);
        }
        if (!isCumulativeAcknowledgementAllowed(conf.getSubscriptionType())) {
            return FutureUtil.failedFuture(new PulsarClientException.InvalidConfigurationException(
                    "Cannot use cumulative acks on a non-exclusive/non-failover subscription"));
        }

        TransactionImpl txnImpl = null;
        if (null != txn) {
            if (!(txn instanceof TransactionImpl)) {
                return FutureUtil.failedFuture(new IllegalArgumentException(
                        "Expected txn to be an instance of TransactionImpl, but got " + txn.getClass().getName()));
            }
            txnImpl = (TransactionImpl) txn;
        }
        return doAcknowledgeWithTxn(messageId, AckType.Cumulative, Collections.emptyMap(), txnImpl);
    }

    @Override
    public void negativeAcknowledge(Message<?> message) {
        negativeAcknowledge(message.getMessageId());
    }

    protected CompletableFuture<Void> doAcknowledgeWithTxn(List<MessageId> messageIdList, AckType ackType,
                                                           Map<String, Long> properties,
                                                           TransactionImpl txn) {
        try {
            validateMessageIds(messageIdList);
        } catch (PulsarClientException e) {
            return FutureUtil.failedFuture(e);
        }
        CompletableFuture<Void> ackFuture;
        if (txn != null && this instanceof ConsumerImpl) {
            ackFuture = txn.registerAckedTopic(getTopic(), subscription)
                    .thenCompose(ignored -> doAcknowledge(messageIdList, ackType, properties, txn));
            // register the ackFuture as part of the transaction
            txn.registerAckOp(ackFuture);
        } else {
            ackFuture = doAcknowledge(messageIdList, ackType, properties, txn);
        }
        return ackFuture;
    }

    protected CompletableFuture<Void> doAcknowledgeWithTxn(MessageId messageId, AckType ackType,
                                                           Map<String, Long> properties,
                                                           TransactionImpl txn) {
        CompletableFuture<Void> ackFuture;
        if (txn != null && (this instanceof ConsumerImpl)) {
            ackFuture = txn.registerAckedTopic(getTopic(), subscription)
                    .thenCompose(ignored -> doAcknowledge(messageId, ackType, properties, txn));
            // register the ackFuture as part of the transaction
            txn.registerAckOp(ackFuture);
            return ackFuture;
        } else {
            ackFuture = doAcknowledge(messageId, ackType, properties, txn);
        }
        return ackFuture;
    }

    protected abstract CompletableFuture<Void> doAcknowledge(MessageId messageId, AckType ackType,
                                                             Map<String, Long> properties,
                                                             TransactionImpl txn);

    protected abstract CompletableFuture<Void> doAcknowledge(List<MessageId> messageIdList, AckType ackType,
                                                    Map<String, Long> properties,
                                                    TransactionImpl txn);

    protected abstract CompletableFuture<Void> doReconsumeLater(Message<?> message, AckType ackType,
                                                                Map<String, String> customProperties,
                                                                long delayTime,
                                                                TimeUnit unit);

    @Override
    public void negativeAcknowledge(Messages<?> messages) {
        messages.forEach(this::negativeAcknowledge);
    }


    @Override
    public void unsubscribe() throws PulsarClientException {
        unsubscribe(false);
    }

    @Override
    public void unsubscribe(boolean force) throws PulsarClientException {
        try {
            unsubscribeAsync(force).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PulsarClientException.unwrap(e);
        } catch (ExecutionException e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public CompletableFuture<Void> unsubscribeAsync() {
        return unsubscribeAsync(false);
    }

    @Override
    public abstract CompletableFuture<Void> unsubscribeAsync(boolean force);

    @Override
    public void close() throws PulsarClientException {
        try {
            closeAsync().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PulsarClientException.unwrap(e);
        } catch (ExecutionException e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public abstract CompletableFuture<Void> closeAsync();

    /** Whether the consumer has reached a state it does not leave: closing, closed or failed. */
    protected boolean isTerminalState() {
        State state = getState();
        return state == State.Closing || state == State.Closed || state == State.Failed;
    }

    @Deprecated
    @Override
    public MessageId getLastMessageId() throws PulsarClientException {
        try {
            return getLastMessageIdAsync().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PulsarClientException.unwrap(e);
        } catch (ExecutionException e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Deprecated
    @Override
    public abstract CompletableFuture<MessageId> getLastMessageIdAsync();

    @Override
    public List<TopicMessageId> getLastMessageIds() throws PulsarClientException {
        try {
            return getLastMessageIdsAsync().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw PulsarClientException.unwrap(e);
        } catch (ExecutionException e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    private boolean isCumulativeAcknowledgementAllowed(SubscriptionType type) {
        return SubscriptionType.Shared != type && SubscriptionType.Key_Shared != type;
    }

    protected SubType getSubType() {
        // For retry topic, we always use Shared subscription
        // Because we will produce delayed messages to retry topic.
        DeadLetterPolicy deadLetterPolicy = conf.getDeadLetterPolicy();
        if (deadLetterPolicy != null && topic.equals(deadLetterPolicy.getRetryLetterTopic())) {
            return SubType.Shared;
        }

        SubscriptionType type = conf.getSubscriptionType();
        switch (type) {
        case Exclusive:
            return SubType.Exclusive;

        case Shared:
            return SubType.Shared;

        case Failover:
            return SubType.Failover;

        case Key_Shared:
            return SubType.Key_Shared;
        }

        // Should not happen since we cover all cases above
        return null;
    }

    public abstract int getAvailablePermits();

    public abstract int numMessagesInQueue();

    public CompletableFuture<Consumer<T>> subscribeFuture() {
        return subscribeFuture;
    }

    @Override
    public String getTopic() {
        return topic;
    }

    @Override
    public String getSubscription() {
        return subscription;
    }

    @Override
    public String getConsumerName() {
        return this.consumerName;
    }

    /**
     * Redelivers the given unacknowledged messages. In Failover mode, the request is ignored if the consumer is not
     * active for the given topic. In Shared mode, the consumers messages to be redelivered are distributed across all
     * the connected consumers. This is a non blocking call and doesn't throw an exception. In case the connection
     * breaks, the messages are redelivered after reconnect.
     */
    protected abstract void redeliverUnacknowledgedMessages(Set<MessageId> messageIds);

    @Override
    public String toString() {
        return "ConsumerBase{"
                + "subscription='" + subscription + '\''
                + ", consumerName='" + consumerName + '\''
                + ", topic='" + topic + '\''
                + '}';
    }

    protected Message<T> onArrival(Message<T> message) {
        if (interceptors != null) {
            return interceptors.onArrival(this, message);
        } else {
            return message;
        }
    }

    protected Message<T> beforeConsume(Message<T> message) {
        MessageImpl<T> raw = conf.isReaderBatchReceiveEnabled() ? ReaderBatchMessage.unwrap(message) : null;
        if (raw != null && raw.readerBatchMessage != null) {
            ReaderBatchMessage<T> retained = raw.readerBatchMessage;
            raw.readerBatchMessage = null;
            if (retained.result != null) {
                return retained.result;
            }
        }
        return interceptBeforeConsume(message);
    }

    final Message<T> interceptBeforeConsume(Message<T> message) {
        if (interceptors != null) {
            return interceptors.beforeConsume(this, message);
        } else {
            return message;
        }
    }

    protected void onAcknowledge(MessageId messageId, Throwable exception) {
        if (interceptors != null) {
            interceptors.onAcknowledge(this, messageId, exception);
        }
    }

    protected void onAcknowledge(List<MessageId> messageIds, Throwable exception) {
        if (interceptors != null) {
            messageIds.forEach(messageId -> interceptors.onAcknowledge(this, messageId, exception));
        }
    }

    protected void onAcknowledgeCumulative(MessageId messageId, Throwable exception) {
        if (interceptors != null) {
            interceptors.onAcknowledgeCumulative(this, messageId, exception);
        }
    }

    protected void onAcknowledgeCumulative(List<MessageId> messageIds, Throwable exception) {
        if (interceptors != null) {
            messageIds.forEach(messageId -> interceptors.onAcknowledgeCumulative(this, messageId, exception));
        }
    }


    protected void onNegativeAcksSend(Set<MessageId> messageIds) {
        if (interceptors != null) {
            interceptors.onNegativeAcksSend(this, messageIds);
        }
    }

    protected void onAckTimeoutSend(Set<MessageId> messageIds) {
        if (interceptors != null) {
            interceptors.onAckTimeoutSend(this, messageIds);
        }
    }

    protected void onPartitionsChange(String topicName, int partitions) {
        if (interceptors != null) {
            interceptors.onPartitionsChange(topicName, partitions);
        }
    }

    /**
     * Close the interceptors once this consumer is closed. Later calls do nothing.
     */
    protected void closeInterceptors() {
        if (interceptors != null && interceptorsClosed.compareAndSet(false, true)) {
            interceptors.close();
        }
    }

    protected boolean canEnqueueMessage(Message<T> message) {
        // Default behavior, can be overridden in subclasses
        return true;
    }

    protected boolean enqueueMessageAndCheckBatchReceive(Message<T> message) {
        int messageSize = message.size();
        // synchronize redeliverUnacknowledgedMessages().
        incomingQueueLock.lock();
        try {
            if (canEnqueueMessage(message)) {
                INCOMING_MESSAGES_SIZE_UPDATER.addAndGet(this, messageSize);
                // Reserve before the message becomes visible: a receive() takes it without incomingQueueLock and
                // releases its size, which must not run ahead of the reservation and drop the shared usage below
                // what the queues hold.
                Optional<MemoryLimitController> memoryLimitController = getMemoryLimitController();
                memoryLimitController.ifPresent(limiter -> limiter.forceReserveMemory(messageSize));
                if (incomingMessages.offer(message)) {
                    // After we have enqueued the messages on `incomingMessages` queue, we cannot touch the message
                    // instance anymore, since for pooled messages, this instance was possibly already been released
                    // and recycled.
                    updateAutoScaleReceiverQueueHint();
                } else {
                    INCOMING_MESSAGES_SIZE_UPDATER.addAndGet(this, -messageSize);
                    memoryLimitController.ifPresent(limiter -> limiter.releaseMemory(messageSize));
                }
            }
        } finally {
            incomingQueueLock.unlock();
        }
        return hasEnoughMessagesForBatchReceive();
    }

    protected abstract void updateAutoScaleReceiverQueueHint();

    protected boolean hasEnoughMessagesForBatchReceive() {
        if (batchReceivePolicy.getMaxNumMessages() <= 0 && batchReceivePolicy.getMaxNumBytes() <= 0) {
            return false;
        }
        return (batchReceivePolicy.getMaxNumMessages() > 0
                && incomingMessages.size() >= batchReceivePolicy.getMaxNumMessages())
                || (batchReceivePolicy.getMaxNumBytes() > 0
                && getIncomingMessageSize() >= batchReceivePolicy.getMaxNumBytes());
    }

    private void verifyConsumerState() throws PulsarClientException {
        switch (getState()) {
            case Ready:
            case Connecting:
                break; // Ok
            case Closing:
            case Closed:
                throw  new PulsarClientException.AlreadyClosedException("Consumer already closed");
            case Terminated:
                throw new PulsarClientException.AlreadyClosedException("Topic was terminated");
            case Failed:
            case Uninitialized:
                throw new PulsarClientException.NotConnectedException();
            default:
                break;
        }
    }

    private void verifyBatchReceive() throws PulsarClientException {
        if (listener != null) {
            throw new PulsarClientException.InvalidConfigurationException(
                "Cannot use receive() when a listener has been set");
        }
        if (getCurrentReceiverQueueSize() == 0) {
            throw new PulsarClientException.InvalidConfigurationException(
                "Can't use batch receive, if the queue size is 0");
        }
    }

    private void enqueueBatchReceive(CompletableFuture<Messages<T>> future) {
        OpBatchReceive<T> op = new OpBatchReceive<>(future);
        pendingBatchReceives.add(op);
        Runnable remove = () -> pendingBatchReceives.remove(op);
        CompletableFutureCancellationHandler handler = new CompletableFutureCancellationHandler();
        handler.attachToFuture(future);
        handler.setCancelAction(remove);
        if (hasNextBatchReceive()) {
            triggerBatchReceiveTimeoutTask();
        }
    }

    protected static final class OpBatchReceive<T> {
        final CompletableFuture<Messages<T>> future;
        final long createdAt;

        private OpBatchReceive(CompletableFuture<Messages<T>> future) {
            this.future = future;
            this.createdAt = System.nanoTime();
        }
    }

    protected void notifyPendingBatchReceivedCallBack() {
        OpBatchReceive<T> op;
        while ((op = nextBatchReceive()) != null) {
            if (notifyPendingBatchReceivedCallBack(op.future)
                    && (!(op.future instanceof ReaderBatchReceiveFuture<?>) || !hasEnoughMessagesForBatchReceive())) {
                return;
            }
        }
    }

    private boolean hasNextBatchReceive() {
        return !pendingBatchReceives.isEmpty();
    }


    private OpBatchReceive<T> nextBatchReceive() {
        OpBatchReceive<T> opBatchReceive = null;
        while (opBatchReceive == null) {
            opBatchReceive = pendingBatchReceives.poll();

            // no entry available
            if (opBatchReceive == null) {
                return null;
            }
            // skip entries where future is null or has been completed (cancel / timeout)
            if (opBatchReceive.future == null || opBatchReceive.future.isDone()) {
                opBatchReceive = null;
            }
        }
        return opBatchReceive;
    }

    protected final boolean notifyPendingBatchReceivedCallBack(CompletableFuture<Messages<T>> future) {
        if (future.isDone()) {
            return false;
        }
        if (future instanceof ReaderBatchReceiveFuture<T> readerRequest) {
            return deliverReaderBatch(readerRequest);
        }

        try {
            MessagesImpl<T> messages = getNewMessagesImpl();
            // Check and remove the same message even when another thread is clearing the queue.
            Message<T> msg;
            while ((msg = incomingMessages.pollIf(m -> canAddToBatchReceive(messages, m))) != null) {
                messageProcessed(msg);
                messages.add(beforeConsume(msg));
            }
            completePendingBatchReceive(future, messages);
        } catch (RuntimeException | Error e) {
            future.completeExceptionally(e);
            throw e;
        }
        return true;
    }

    private boolean deliverReaderBatch(ReaderBatchReceiveFuture<T> request) {
        if (!request.claimDelivery()) {
            return false;
        }
        ReaderBatchDelivery delivery = new ReaderBatchDelivery(request);
        List<ReaderBatchMessage<T>> reserved = delivery.reserved;
        MessagesImpl<T> messages = delivery.messages;
        boolean delivered = false;
        incomingMessages.pauseBlockingPolls();
        readerBatchDelivery = delivery;
        try {
            verifyConsumerState();
            String batchTopic = null;
            while (!request.isDone()) {
                String firstTopic = batchTopic;
                Message<T> raw = incomingMessages.pollIf(message ->
                        messages.canAdd(message)
                                && (batchReceivePolicy.isMessagesFromMultiTopicsEnabled() || firstTopic == null
                                        || firstTopic.equals(message.getTopicName())));
                if (raw == null) {
                    break;
                }
                ReaderBatchMessage<T> entry = ReaderBatchMessage.of(this, raw);
                reserved.add(entry);
                delivery.reservedCount++;
                if (batchTopic == null) {
                    batchTopic = raw.getTopicName();
                }
                entry.intercept(this);
                messages.add(entry.result, entry.size);
            }

            verifyConsumerState();
            // The interceptor and seek can run concurrently. Discard entries invalidated during assembly.
            for (int i = reserved.size() - 1; i >= 0; i--) {
                ReaderBatchMessage<T> entry = reserved.get(i);
                if (!entry.isCurrent()) {
                    messages.getMessageList().remove(i);
                    reserved.remove(i);
                    delivery.reservedCount--;
                    discardReaderBatchMessage(entry);
                }
            }

            delivered = request.complete(messages);
        } catch (PulsarClientException e) {
            request.completeExceptionally(e);
        } catch (RuntimeException | Error e) {
            request.completeExceptionally(e);
            throw e;
        } finally {
            delivery.settle(delivered);
            readerBatchSettled();
        }
        if (delivered) {
            acknowledgeReaderBatch(reserved);
        }
        return true;
    }

    private void restoreReaderBatch(List<ReaderBatchMessage<T>> reserved) {
        List<Message<T>> prefix = new ArrayList<>(reserved.size());
        for (ReaderBatchMessage<T> entry : reserved) {
            entry.message.readerBatchMessage = entry;
            prefix.add(entry.raw);
        }
        List<ReaderBatchMessage<T>> discarded = new ArrayList<>();
        incomingMessages.resumeBlockingPolls(prefix, raw -> {
            ReaderBatchMessage<T> entry = ReaderBatchMessage.unwrap(raw).readerBatchMessage;
            if (getState() == State.Closing || getState() == State.Closed || !entry.isCurrent()) {
                discarded.add(entry);
                return false;
            }
            return true;
        });
        discarded.forEach(this::discardReaderBatchMessage);
    }

    private void discardReaderBatchMessage(ReaderBatchMessage<?> entry) {
        entry.message.readerBatchMessage = null;
        if (entry.owner != null && entry.chunkIds != null) {
            entry.owner.unAckedChunkedMessageIdSequenceMap.remove(entry.id, entry.chunkIds);
        }
        readerBatchMessageDiscarded(entry.size);
        decreaseIncomingMessageSize(entry.size);
        entry.release();
    }

    void acknowledgeReaderBatch(List<ReaderBatchMessage<T>> entries) {
        Map<ConsumerImpl<T>, ReaderBatchMessage.Acknowledgment<T>> owners = new IdentityHashMap<>();
        for (ReaderBatchMessage<T> entry : entries) {
            if (entry.owner == null) {
                logReaderBatchAckFailure(entry.id, FutureUtil.supplySafely(() -> acknowledgeCumulativeAsync(entry.id)));
            } else {
                owners.computeIfAbsent(entry.owner, ignored -> new ReaderBatchMessage.Acknowledgment<>()).add(entry);
            }
        }
        owners.forEach((owner, acknowledgment) -> {
            ReaderBatchMessage<T> last = acknowledgment.last;
            logReaderBatchAckFailure(last.id,
                    owner.acknowledgeCumulativeBatchAsync(last.id, acknowledgment.chunks, last.generation));
        });
    }

    private void logReaderBatchAckFailure(MessageId id, CompletableFuture<Void> acknowledgment) {
        acknowledgment.exceptionally(error -> {
            log.warn().attr("messageId", id).exception(error).log("acknowledge message cumulative fail");
            return null;
        });
    }

    protected void readerBatchMessageProcessed(ReaderBatchMessage<T> entry) {
        decreaseIncomingMessageSize(entry.size);
    }

    protected void readerBatchMessageDiscarded(int size) {
    }

    protected void readerBatchSettled() {
    }

    final int reservedReaderMessages() {
        ReaderBatchDelivery delivery = readerBatchDelivery;
        return delivery == null || delivery.isHandedOff() ? 0 : delivery.reservedCount;
    }

    private void settleDeliveredReaderBatch() {
        ReaderBatchDelivery delivery = readerBatchDelivery;
        if (delivery != null && delivery.isHandedOff()) {
            // CompletableFuture invokes callbacks inline. A callback can read from the same queue.
            delivery.settle(true);
        }
    }

    private final class ReaderBatchDelivery {
        final ReaderBatchReceiveFuture<T> request;
        final MessagesImpl<T> messages = getNewMessagesImpl();
        final List<ReaderBatchMessage<T>> reserved = new ArrayList<>();
        volatile int reservedCount;
        private boolean settled;

        ReaderBatchDelivery(ReaderBatchReceiveFuture<T> request) {
            this.request = request;
        }

        boolean isHandedOff() {
            return request.isDone() && !request.isCompletedExceptionally() && request.getNow(null) == messages;
        }

        synchronized void settle(boolean delivered) {
            if (settled) {
                return;
            }
            settled = true;
            try {
                if (delivered) {
                    // Callbacks can release pooled messages or seek. Use the original metadata for accounting.
                    reserved.forEach(ConsumerBase.this::readerBatchMessageProcessed);
                }
            } finally {
                restoreReaderBatch(delivered ? List.of() : reserved);
                readerBatchDelivery = null;
            }
        }
    }

    private boolean canAddToBatchReceive(MessagesImpl<T> messages, Message<T> msg) {
        if (!messages.canAdd(msg)) {
            return false;
        }
        // one batch receive request only can receive the same topic partition
        // messages to ensure cumulative ack is not lost.
        if (this.batchReceivePolicy.isMessagesFromMultiTopicsEnabled() || messages.size() == 0) {
            return true;
        }
        String topicName = messages.getMessageList().get(0).getTopicName();
        return topicName == null || topicName.equals(msg.getTopicName());
    }

    protected void completePendingBatchReceive(CompletableFuture<Messages<T>> future, Messages<T> messages) {
        if (!future.complete(messages)) {
            log.warn().attr("cancelled", future.isCancelled())
                .attr("messages", messages)
                .log("Race condition detected, receive future was already completed and message was dropped."
                    + " In other words, the message was dropped internally, the client-side will encounter a"
                    + " crucial issue: these message will never be consumed until the consumer is restarted or"
                    + " the topic is unloaded. Under normal circumstances, this won't happen. It only occurs when"
                    + " user itself has completed the completable future object returned by"
                    + " \"consumer.batchReceiveAsync()\"");
        }
    }

    protected abstract void messageProcessed(Message<?> msg);

    private void pendingBatchReceiveTask(Timeout timeout) {
        internalPinnedExecutor.execute(() -> doPendingBatchReceiveTask(timeout));
    }

    private void doPendingBatchReceiveTask(Timeout timeout) {
        if (timeout.isCancelled()) {
            return;
        }

        long timeToWaitMs;
        boolean hasPendingReceives = false;
        // If it's closing/closed we need to ignore this timeout and not schedule next timeout.
        if (getState() == State.Closing || getState() == State.Closed) {
            return;
        }

        timeToWaitMs = batchReceivePolicy.getTimeoutMs();
        OpBatchReceive<T> opBatchReceive = pendingBatchReceives.peek();

        while (opBatchReceive != null) {
            // If there is at least one batch receive, calculate the diff between the batch receive timeout
            // and the elapsed time since the operation was created.
            long diff = batchReceivePolicy.getTimeoutMs()
                    - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - opBatchReceive.createdAt);

            if (diff <= 0) {
                // Cancellation can remove this operation while the timeout task is handling it.
                if (pendingBatchReceives.remove(opBatchReceive)) {
                    completeOpBatchReceive(opBatchReceive);
                }

            } else {
                // The diff is greater than zero, set the timeout to the diff value
                timeToWaitMs = diff;
                hasPendingReceives = true;
                break;
            }

            opBatchReceive = pendingBatchReceives.peek();
        }
        if (hasPendingReceives && getState() != State.Closing && getState() != State.Closed) {
            Timeout next = client.timer().newTimeout(this::pendingBatchReceiveTask,
                    timeToWaitMs, TimeUnit.MILLISECONDS);
            batchReceiveTimeout = next;
            if (getState() == State.Closing || getState() == State.Closed) {
                next.cancel();
            }
        } else {
            batchReceiveTimeout = null;
        }
    }

    protected void tryTriggerListener() {
        if (listener != null) {
            triggerListener();
        }
    }

    private void triggerListener() {
        // The messages are added into the receiver queue by the internal pinned executor,
        // so need to use internal pinned executor to avoid race condition which message
        // might be added into the receiver queue but not able to read here.
        listenerTaskScheduler.trigger();
    }

    private void drainListener() {
        try {
            Message<T> msg;
            do {
                msg = internalReceive(0, TimeUnit.MILLISECONDS);
                if (msg != null) {
                    // Trigger the notification on the message listener in a separate thread to avoid blocking the
                    // internal pinned executor thread while the message processing happens
                    final Message<T> finalMsg = msg;
                    MESSAGE_LISTENER_QUEUE_SIZE_UPDATER.incrementAndGet(this);
                    try {
                        messageListenerExecutor.execute(msg, () -> callMessageListener(finalMsg));
                    } catch (RuntimeException | Error error) {
                        // A failed submission has dequeued a message, but may leave more messages to drain.
                        // Preserve a later turn even when earlier failures consumed the coalesced notification.
                        // Retrying here makes progress; retrying a failed dequeue could loop indefinitely.
                        listenerTaskScheduler.trigger();
                        throw error;
                    }
                } else {
                    log.debug("Message has been cleared from the queue");
                }
            } while (msg != null);
        } catch (PulsarClientException e) {
            log.warn().exception(e)
                    .log("Failed to dequeue the message for listener");
        }
    }

    private void executeMessageListener(Message<?> message, Runnable runnable) {
        getExternalExecutor(message).execute(runnable);
    }

    private void executeKeySharedMessageListener(Message<?> message, Runnable runnable) {
        executorProvider.getExecutor(peekMessageKey(message)).execute(runnable);
    }

    protected void callMessageListener(Message<T> msg) {
        try {
            State state = getState();
            if (state == State.Closing || state == State.Closed) {
                    log.debug().attr("messageId", msg.getMessageId())
                            .log("Consumer has been closed. Skipping message.");
                msg.release();
                return;
            }
                log.debug().attr("messageId", msg.getMessageId())
                        .log("Calling message listener for message");
            ConsumerImpl<T> receivedConsumer = (msg instanceof TopicMessageImpl)
                    ? ((TopicMessageImpl<T>) msg).receivedByconsumer : (ConsumerImpl<T>) this;

            // check the internal consumer state
            if (receivedConsumer != this) {
                State receivedByConsumerState = receivedConsumer.getState();
                if (receivedByConsumerState == State.Closing || receivedByConsumerState == State.Closed) {
                        log.debug().attr("messageId", msg.getMessageId())
                                .log("Consumer that received the message has been closed. Skipping message.");
                    msg.release();
                    return;
                }
            }

            // Increase the permits here since we will not increase permits while receive messages from consumer
            // after enabled message listener.
            receivedConsumer.increaseAvailablePermits((MessageImpl<?>) (msg instanceof TopicMessageImpl
                                ? ((TopicMessageImpl<T>) msg).getMessage() : msg));

            MessageImpl<T> innerMessage = (MessageImpl<T>) (msg instanceof TopicMessageImpl
                    ? ((TopicMessageImpl<T>) msg).getMessage() : msg);
            if (!receivedConsumer.isValidConsumerEpoch(innerMessage)) {
                    log.debug().attr("messageId", msg.getMessageId())
                            .log("Skipping processing message since the consumer epoch is not valid.");
                return;
            }

            MessageId id;
            if (this instanceof ConsumerImpl) {
                id = MessageIdAdvUtils.discardBatch(msg.getMessageId());
            } else {
                id = msg.getMessageId();
            }
            if (isAckTimeoutTrackingEnabled()) {
                unAckedMessageTracker.add(id, msg.getRedeliveryCount());
            }
            beforeConsume(msg);
            Optional<EncryptionContext> encryptionCtx = msg.getEncryptionCtx();
            if (decryptFailListener != null && encryptionCtx.isPresent() && encryptionCtx.get().isEncrypted()) {
                decryptFailListener.received(ConsumerBase.this, msg);
            } else {
                listener.received(ConsumerBase.this, msg);
            }
        } catch (Throwable t) {
            log.error().attr("messageId", msg.getMessageId())
                    .exception(t)
                    .log("Message listener error in processing message");
        } finally {
            MESSAGE_LISTENER_QUEUE_SIZE_UPDATER.decrementAndGet(this);
        }
    }

    static final byte[] NONE_KEY = "NONE_KEY".getBytes(StandardCharsets.UTF_8);
    protected byte[] peekMessageKey(Message<?> msg) {
        byte[] key = NONE_KEY;
        if (msg.hasOrderingKey()) {
            key = msg.getOrderingKey();
        } else if (msg.hasKey()) {
            key = msg.getKeyBytes();
        } else if (msg.getProducerName() != null) {
            String fallbackKey = msg.getProducerName() + "-" + msg.getSequenceId();
            key = fallbackKey.getBytes(StandardCharsets.UTF_8);
        }
        return key;
    }

    protected MessagesImpl<T> getNewMessagesImpl() {
        return new MessagesImpl<>(batchReceivePolicy.getMaxNumMessages(),
                batchReceivePolicy.getMaxNumBytes());
    }

    protected boolean hasPendingBatchReceive() {
        return pendingBatchReceives != null && hasNextBatchReceive();
    }

    Optional<MemoryLimitController> getMemoryLimitController() {
        if (!conf.isAutoScaledReceiverQueueSizeEnabled()) {
            //disable memory limit.
            return Optional.empty();
        } else {
            return Optional.of(client.getMemoryLimitController());
        }
    }

    protected void decreaseIncomingMessageSize(final Message<?> message) {
        decreaseIncomingMessageSize(message.size());
    }

    protected void decreaseIncomingMessageSize(int size) {
        INCOMING_MESSAGES_SIZE_UPDATER.addAndGet(this, -size);
        getMemoryLimitController().ifPresent(limiter -> limiter.releaseMemory(size));
    }

    protected void increaseIncomingMessageSize(final Message<?> message) {
        INCOMING_MESSAGES_SIZE_UPDATER.addAndGet(this, message.size());
        getMemoryLimitController().ifPresent(limiter -> limiter.forceReserveMemory(message.size()));
    }

    public long getIncomingMessageSize() {
        return INCOMING_MESSAGES_SIZE_UPDATER.get(this);
    }

    public int getTotalIncomingMessages() {
        return incomingMessages.size() + reservedReaderMessages();
    }

    /**
     * Remove and discard all messages in the incoming queue.
     *
     * <p>Messages are removed one at a time, so that a message enqueued or dequeued concurrently (which is
     * possible for Shared and Key_Shared subscriptions, where {@link #incomingQueueLock} is a no-op lock) is
     * either discarded here or left in the queue, but never released twice, left unreleased, or left with its
     * size unaccounted for.
     *
     * @return the number of discarded messages
     */
    protected int clearIncomingMessages() {
        int discarded = 0;
        Message<T> message;
        while ((message = incomingMessages.poll()) != null) {
            discardIncomingMessage(message);
            discarded++;
        }
        return discarded;
    }

    /**
     * Discard a message that was removed from the incoming queue without being delivered to the application:
     * give back its size to the incoming message size and the memory limit, and release it if it is pooled.
     */
    protected void discardIncomingMessage(Message<?> message) {
        MessageImpl<?> raw = ReaderBatchMessage.unwrap(message);
        if (raw != null && raw.readerBatchMessage != null) {
            discardReaderBatchMessage(raw.readerBatchMessage);
        } else {
            if (raw != null && raw.readerChunkIds != null) {
                if (message instanceof TopicMessageImpl<?> topicMessage) {
                    topicMessage.receivedByconsumer.retireReaderChunkMapping(raw);
                } else if (this instanceof ConsumerImpl<?> consumer) {
                    consumer.retireReaderChunkMapping(raw);
                }
            }
            decreaseIncomingMessageSize(message);
            message.release();
        }
    }

    /**
     * Update the size of the consumer receive queue.
     * See {@link ConsumerBuilder#receiverQueueSize(int)}.
     * @param newSize new size of the receiver queue.
     */
    protected abstract void setCurrentReceiverQueueSize(int newSize);

    public int getCurrentReceiverQueueSize() {
        return CURRENT_RECEIVER_QUEUE_SIZE_UPDATER.get(this);
    }

    protected abstract void completeOpBatchReceive(OpBatchReceive<T> op);

    private ExecutorService getExternalExecutor(Message<?> msg) {
        ConsumerImpl<?> receivedConsumer = (msg instanceof TopicMessageImpl<?>)
                ? ((TopicMessageImpl<?>) msg).receivedByconsumer : null;
        ExecutorService executor = receivedConsumer != null && receivedConsumer.externalPinnedExecutor != null
                ? receivedConsumer.externalPinnedExecutor.get()
                : externalPinnedExecutor.get();
        return executor;
    }

    private ExecutorService getInternalExecutor(Message<T> msg) {
        ConsumerImpl<?> receivedConsumer = (msg instanceof TopicMessageImpl<?>)
                ? ((TopicMessageImpl<?>) msg).receivedByconsumer : null;
        ExecutorService executor = receivedConsumer != null && receivedConsumer.internalPinnedExecutor != null
                ? receivedConsumer.internalPinnedExecutor
                : internalPinnedExecutor;
        return executor;
    }

    // If message consumer epoch is smaller than consumer epoch present that
    // it has been sent to the client before the user calls redeliverUnacknowledgedMessages, this message is invalid.
    // so we should release this message and receive again
    protected boolean isValidConsumerEpoch(MessageImpl<T> message) {
        if ((getSubType() == CommandSubscribe.SubType.Failover
                || getSubType() == CommandSubscribe.SubType.Exclusive)
                && message.getConsumerEpoch() != DEFAULT_CONSUMER_EPOCH
                && message.getConsumerEpoch() < CONSUMER_EPOCH.get(this)) {
            log.info().attr("messageId", message.getMessageId())
                    .attr("messageConsumerEpoch", message.getConsumerEpoch())
                    .attr("consumerEpoch", consumerEpoch)
                    .log("Consumer filter old epoch message");
            message.release();
            return false;
        }
        return true;
    }

    protected boolean isSingleMessageAcked(BitSetRecyclable ackBitSet, int batchIndex) {
        return ackBitSet != null && !ackBitSet.get(batchIndex);
    }

    public boolean hasBatchReceiveTimeout() {
        return batchReceiveTimeout != null;
    }

    @VisibleForTesting
    CompletableFuture<Consumer<T>> getSubscribeFuture() {
        return subscribeFuture;
    }
}
