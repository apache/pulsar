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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMap.Builder;
import com.google.common.collect.Lists;
import io.github.merlimat.slog.Logger;
import io.netty.util.Timeout;
import io.netty.util.TimerTask;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.client.api.BatchReceivePolicy;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.ConsumerStats;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.NotSupportedException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.util.CompletableFutureCancellationHandler;
import org.apache.pulsar.common.util.ExceptionHandler;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.Nullable;

public class MultiTopicsConsumerImpl<T> extends ConsumerBase<T> {
    private static final Logger LOG = Logger.get(MultiTopicsConsumerImpl.class);
    private final Logger log;

    public static final String DUMMY_TOPIC_NAME_PREFIX = "MultiTopicsConsumer-";

    // Map <topic+partition, consumer>, when get do ACK, consumer will by find by topic name
    protected final ConcurrentHashMap<String, ConsumerImpl<T>> consumers;

    // Map <topic, numPartitions>, store partition number for each topic
    protected final ConcurrentHashMap<String, Integer> partitionedTopics;
    // Only topics whose initial partition subscriptions succeeded are eligible for automatic updates.
    @VisibleForTesting
    final Set<String> topicsForPartitionUpdate = ConcurrentHashMap.newKeySet();

    // A close waits for child construction and publication, independently of the broker's subscribe reply.
    private final Set<CompletableFuture<Void>> partitionPublications = new HashSet<>();
    private volatile CompletableFuture<Void> closeCompletion = CompletableFuture.completedFuture(null);

    // Topics whose per-topic unsubscribe is still waiting on its child RPCs. While a topic is
    // marked, re-subscribing it is rejected and partition refreshes skip it, so a subscribe that
    // lands mid-unsubscribe cannot reuse a child that cleanup is about to remove. The entry is
    // kept until cleanup finishes and cleared once the children are gone.
    private final Set<String> unsubscribingTopics = ConcurrentHashMap.newKeySet();

    // Queue of partition consumers on which we have stopped calling receiveAsync() because the
    // shared incoming queue was full
    protected final ConcurrentLinkedQueue<ConsumerImpl<T>> pausedConsumers;

    // sum of topicPartitions, simple topic has 1, partitioned topic equals to partition number.
    AtomicInteger allTopicPartitionsNumber;

    private volatile boolean paused = false;
    private final Object pauseMutex = new Object();
    // timeout related to auto check and subscribe partition increasement
    private volatile Timeout partitionsAutoUpdateTimeout = null;
    TopicsPartitionChangedListener topicsPartitionChangedListener;
    CompletableFuture<Void> partitionsAutoUpdateFuture = null;
    private final MultiTopicConsumerStatsRecorderImpl stats;
    private final ConsumerConfigurationData<T> internalConfig;

    private final MessageIdAdv startMessageId;
    // The consumers that are seeking: receiving from them pauses, and the messages they hand over are dropped. A
    // consumer that replaces one of them during the seek, for the same topic, is not seeking.
    private final Set<ConsumerImpl<T>> seekingConsumers = ConcurrentHashMap.newKeySet();
    // The seeking consumers whose receive loop stopped for the seek, which afterSeek() restarts
    private final Set<ConsumerImpl<T>> consumersPausedForSeek = ConcurrentHashMap.newKeySet();
    private final long startMessageRollbackDurationInSec;
    private final ConsumerInterceptors<T> internalConsumerInterceptors;
    MultiTopicsConsumerImpl(PulsarClientImpl client, ConsumerConfigurationData<T> conf,
            ExecutorProvider executorProvider, CompletableFuture<Consumer<T>> subscribeFuture, Schema<T> schema,
            ConsumerInterceptors<T> interceptors, boolean createTopicIfDoesNotExist) {
        this(client, DUMMY_TOPIC_NAME_PREFIX + RandomStringUtils.insecure().nextAlphanumeric(5), conf, executorProvider,
                subscribeFuture, schema, interceptors, createTopicIfDoesNotExist);
    }

    MultiTopicsConsumerImpl(PulsarClientImpl client, ConsumerConfigurationData<T> conf,
            ExecutorProvider executorProvider, CompletableFuture<Consumer<T>> subscribeFuture, Schema<T> schema,
            ConsumerInterceptors<T> interceptors, boolean createTopicIfDoesNotExist, MessageId startMessageId,
            long startMessageRollbackDurationInSec) {
        this(client, DUMMY_TOPIC_NAME_PREFIX + RandomStringUtils.insecure().nextAlphanumeric(5), conf, executorProvider,
                subscribeFuture, schema, interceptors, createTopicIfDoesNotExist, startMessageId,
                startMessageRollbackDurationInSec);
    }

    MultiTopicsConsumerImpl(PulsarClientImpl client, String singleTopic, ConsumerConfigurationData<T> conf,
            ExecutorProvider executorProvider, CompletableFuture<Consumer<T>> subscribeFuture, Schema<T> schema,
            ConsumerInterceptors<T> interceptors, boolean createTopicIfDoesNotExist) {
        this(client, singleTopic, conf, executorProvider, subscribeFuture, schema, interceptors,
                createTopicIfDoesNotExist, null, 0);
    }

    MultiTopicsConsumerImpl(PulsarClientImpl client, String singleTopic, ConsumerConfigurationData<T> conf,
            ExecutorProvider executorProvider, CompletableFuture<Consumer<T>> subscribeFuture, Schema<T> schema,
            ConsumerInterceptors<T> interceptors, boolean createTopicIfDoesNotExist, MessageId startMessageId,
            long startMessageRollbackDurationInSec) {
        super(client, singleTopic, conf, Math.max(2, conf.getReceiverQueueSize()), executorProvider, subscribeFuture,
                schema, interceptors);
        this.log = LOG.with()
                .attr("topic", singleTopic)
                .attr("subscription", subscription)
                .attr("consumerName", consumerName)
                .attr("state", () -> getState())
                .build();
        if (interceptors != null) {
           this.internalConsumerInterceptors = getInternalConsumerInterceptors(interceptors);
        } else {
            this.internalConsumerInterceptors = null;
        }

        checkArgument(conf.getReceiverQueueSize() > 0,
            "Receiver queue size needs to be greater than 0 for Topics Consumer");

        this.partitionedTopics = new ConcurrentHashMap<>();
        this.consumers = new ConcurrentHashMap<>();
        this.pausedConsumers = new ConcurrentLinkedQueue<>();
        this.allTopicPartitionsNumber = new AtomicInteger(0);
        this.startMessageId = (MessageIdAdv) startMessageId;
        this.startMessageRollbackDurationInSec = startMessageRollbackDurationInSec;
        this.paused = conf.isStartPaused();

        this.internalConfig = getInternalConsumerConfig();
        this.stats = client.getConfiguration().getStatsIntervalSeconds() > 0
                ? new MultiTopicConsumerStatsRecorderImpl(this)
                : null;

        // start track and auto subscribe partition increment
        if (conf.isAutoUpdatePartitions()) {
            topicsPartitionChangedListener = new TopicsPartitionChangedListener();
            partitionsAutoUpdateTimeout = client.timer()
                .newTimeout(partitionsAutoUpdateTimerTask, conf.getAutoUpdatePartitionsIntervalSeconds(),
                        TimeUnit.SECONDS);
        }

        if (conf.getTopicNames().isEmpty()) {
            setState(State.Ready);
            subscribeFuture().complete(MultiTopicsConsumerImpl.this);
            return;
        }

        checkArgument(topicNamesValid(conf.getTopicNames()), "Subscription topics include duplicate items"
                + " or invalid names.");

        List<CompletableFuture<Void>> futures = conf.getTopicNames().stream()
                .map(t -> subscribeAsync(t, createTopicIfDoesNotExist))
                .collect(Collectors.toList());
        FutureUtil.waitForAll(futures)
            .thenAccept(finalFuture -> {
                if (allTopicPartitionsNumber.get() > getCurrentReceiverQueueSize()) {
                    setCurrentReceiverQueueSize(allTopicPartitionsNumber.get());
                }
                setState(State.Ready);
                // We have successfully created N consumers, so we can start receiving messages now
                startReceivingMessages(new ArrayList<>(consumers.values()));
                log.info().attr("allTopicPartitionsNumber", allTopicPartitionsNumber.get())
                        .log("Created topics consumer with sub-consumers");
                subscribeFuture().complete(MultiTopicsConsumerImpl.this);
            })
            .exceptionally(ex -> {
                log.warn().exceptionMessage(ex)
                        .log("Failed to subscribe topics, closing consumer");
                closeAsync().whenComplete((res, closeEx) -> {
                    if (closeEx != null) {
                        log.error().exceptionMessage(closeEx)
                                .log("Failed to unsubscribe after failed consumer creation");
                    }
                    subscribeFuture.completeExceptionally(ex);
                });
                return null;
            });
    }

    // Check topics are valid.
    // - each topic is valid,
    // - topic names are unique.
    private static boolean topicNamesValid(Collection<String> topics) {
        checkState(topics != null && topics.size() >= 1,
            "topics should contain more than 1 topic");

        Set<TopicName> topicNames = new HashSet<>();

        for (String topic : topics) {
            if (!TopicName.isValid(topic)) {
                LOG.warn().attr("topic", topic).log("Received invalid topic name");
                return false;
            }
            topicNames.add(TopicName.get(topic));
        }

        // check topic names are unique
        if (topicNames.size() == topics.size()) {
            return true;
        } else {
            LOG.warn().attr("uniqueCount", topicNames.size())
                    .attr("totalCount", topics.size())
                    .log("Topic names not unique");
            return false;
        }
    }

    private void startReceivingMessages(List<ConsumerImpl<T>> newConsumers) {
            log.debug().attr("consumersCount", newConsumers.size())
                    .log("startReceivingMessages for new consumers");

        if (getState() == State.Ready) {
            newConsumers.forEach(consumer -> {
                consumer.initializeReceiverQueuePermits();
                internalPinnedExecutor.execute(() -> receiveMessageFromConsumer(consumer, true));
            });
        }
    }

    @VisibleForTesting
    void receiveMessageFromConsumer(ConsumerImpl<T> consumer, boolean batchReceive) {
        if (seekingConsumers.contains(consumer)) {
            consumersPausedForSeek.add(consumer);
            // If the seek completed before the consumer was added, afterSeek() may have missed it. Whichever of the
            // two removes the consumer continues its loop.
            if (seekingConsumers.contains(consumer) || !consumersPausedForSeek.remove(consumer)) {
                log.info().attr("topic", consumer.getTopic())
                        .log("Pause receiving messages for topic due to seek");
                return;
            }
        }
        CompletableFuture<List<Message<T>>> messagesFuture;
        if (batchReceive) {
            messagesFuture = consumer.batchReceiveAsync().thenApply(msgs -> ((MessagesImpl<T>) msgs).getMessageList());
        } else {
            messagesFuture = consumer.receiveAsync().thenApply(Collections::singletonList);
        }
        messagesFuture.thenAcceptAsync(messages -> {
                log.debug().attr("topic", consumer.getTopic())
                        .log("Receive message from sub consumer");
            // Stop to process the remaining message after the consumer is closed.
            if (getState() == State.Closed) {
                // The application never gets these messages, so release them here if they are pooled
                messages.forEach(Message::release);
                return;
            }
            // Process the message, add to the queue and trigger listener or async callback
            messages.forEach(msg -> {
                MessageImpl<T> msgImpl = (MessageImpl<T>) msg;
                // Drop a message from before a seek of its consumer. It can reach here after the seek completed: it
                // may still be on its way through the consumer then, in a task of its executor or in the receive that
                // hands it over. The consumer counts the seek before the seek completes, so checking for a seek in
                // progress first leaves no gap between the two checks.
                final boolean skipDueToSeek = seekingConsumers.contains(consumer)
                        || msgImpl.getConsumerSeekCount() != consumer.getSeekCount();
                ClientCnx cnx = msgImpl.getCnx();
                boolean isValidEpoch = isValidConsumerEpoch(msgImpl);
                if (isValidEpoch && !skipDueToSeek) {
                    messageReceived(consumer, msg);
                } else if (!isValidEpoch) {
                    // Only a listener's messages still hold their permit here. Without a listener, the sub consumer
                    // gave it back when it handed over the message.
                    if (listener != null) {
                        consumer.increaseAvailablePermits(cnx);
                    }
                } else if (skipDueToSeek) {
                    log.info().attr("messageId", msg.getMessageId())
                            .log("Skip processing message received during seek");
                    // The application never gets this message, so release it here if it is pooled. A message of
                    // an older epoch needs no release: isValidConsumerEpoch() released it.
                    msg.release();
                }
            });

            int size = incomingMessages.size();
            int maxReceiverQueueSize = getCurrentReceiverQueueSize();
            int sharedQueueResumeThreshold = maxReceiverQueueSize / 2;
            if (size >= maxReceiverQueueSize
                    || (size > sharedQueueResumeThreshold && !pausedConsumers.isEmpty())) {
                // mark this consumer to be resumed later: if No more space left in shared queue,
                // or if any consumer is already paused (to create fair chance for already paused consumers)
                pausedConsumers.add(consumer);

                // Since we didn't get a mutex, the condition on the incoming queue might have changed after
                // we have paused the current consumer. We need to re-check in order to avoid this consumer
                // from getting stalled.
                resumeReceivingFromPausedConsumersIfNeeded();
            } else {
                // Call receiveAsync() if the incoming queue is not full. Because this block is run with
                // thenAcceptAsync, there is no chance for recursion that would lead to stack overflow.
                // A batch receive takes the consumer's queued messages; when there are none, it would wait for its
                // timeout with a timer task and a hand-off to this executor for each received message, so a
                // receiveAsync() waits for the next message instead.
                receiveMessageFromConsumer(consumer, messages.size() > 0 && consumer.numMessagesInQueue() > 0);
            }
        }, internalPinnedExecutor).exceptionally(ex -> {
            if (ex instanceof PulsarClientException.AlreadyClosedException
                    || ex.getCause() instanceof PulsarClientException.AlreadyClosedException) {
                // ignore the exception that happens when the consumer is closed
                return null;
            }
            log.error().attr("topic", consumer.getTopic())
                    .exception(ex)
                    .log("Receive operation failed on consumer - Retrying later");
            ((ScheduledExecutorService) client.getScheduledExecutorProvider().getExecutor())
                    .schedule(() -> receiveMessageFromConsumer(consumer, true), 10, TimeUnit.SECONDS);
            return null;
        });
    }

    // Must be called from the internalPinnedExecutor thread
    private void messageReceived(ConsumerImpl<T> consumer, Message<T> message) {
        checkArgument(message instanceof MessageImpl);
        TopicMessageImpl<T> topicMessage = new TopicMessageImpl<>(consumer.getTopic(), message, consumer);
            log.debug().attr("messageId", message.getMessageId())
                    .log("Received message from topics-consumer");

        // if asyncReceive is waiting : return message to callback without adding to incomingMessages queue
        CompletableFuture<Message<T>> receivedFuture = nextPendingReceive();
        if (receivedFuture != null) {
            unAckedMessageTracker.add(topicMessage.getMessageId(), topicMessage.getRedeliveryCount());
            final Message<T> interceptMessage = beforeConsume(topicMessage);
            completePendingReceive(receivedFuture, interceptMessage);
        } else if (enqueueMessageAndCheckBatchReceive(topicMessage) && hasPendingBatchReceive()) {
            notifyPendingBatchReceivedCallBack();
        }

        tryTriggerListener();
    }

    @Override
    protected synchronized void messageProcessed(Message<?> msg) {
        unAckedMessageTracker.add(msg.getMessageId(), msg.getRedeliveryCount());
        decreaseIncomingMessageSize(msg);
    }

    @Override
    protected void discardIncomingMessage(Message<?> message) {
        TopicMessageImpl<?> topicMessage = (TopicMessageImpl<?>) message;
        if (listener != null && !seekingConsumers.contains(topicMessage.receivedByconsumer)) {
            // With a listener, the consumer that received the message gives back its permit only when the listener
            // gets the message, see callMessageListener(). Give it back before the release clears the connection
            // that a pooled message was received on. Not for a consumer that is seeking: afterSeek() refills its
            // receiver queue.
            topicMessage.receivedByconsumer.increaseAvailablePermits((MessageImpl<?>) topicMessage.getMessage());
        }
        super.discardIncomingMessage(message);
    }

    private void resumeReceivingFromPausedConsumersIfNeeded() {
        if (pausedConsumers.isEmpty()) {
            return;
        }
        int size = incomingMessages.size();
        int maxReceiverQueueSize = getCurrentReceiverQueueSize();
        // A batch receive waits for more messages than the queue holds, and nothing takes from the queue until it
        // completes: without a resume below the full queue, a batch larger than half of the queue would wait for
        // its timeout, or forever without one.
        if (size <= maxReceiverQueueSize / 2 || (size < maxReceiverQueueSize && hasPendingBatchReceive())) {
            while (true) {
                ConsumerImpl<T> consumer = pausedConsumers.poll();
                if (consumer == null) {
                    break;
                }

                internalPinnedExecutor.execute(() -> {
                    receiveMessageFromConsumer(consumer, true);
                });
            }
        }
    }

    @Override
    public int minReceiverQueueSize() {
        int size = Math.min(INITIAL_RECEIVER_QUEUE_SIZE, maxReceiverQueueSize);
        if (batchReceivePolicy.getMaxNumMessages() > 0) {
            size = Math.max(size, batchReceivePolicy.getMaxNumMessages());
        }
        if (allTopicPartitionsNumber != null) {
            size = Math.max(allTopicPartitionsNumber.get(), size);
        }
        return size;
    }

    @Override
    protected Message<T> internalReceive() throws PulsarClientException {
        Message<T> message;
        try {
            if (incomingMessages.isEmpty()) {
                expectMoreIncomingMessages();
            }
            do {
                message = incomingMessages.take();
                decreaseIncomingMessageSize(message);
                checkState(message instanceof TopicMessageImpl);
            } while (!isValidConsumerEpoch((TopicMessageImpl<T>) message));
            unAckedMessageTracker.add(message.getMessageId(), message.getRedeliveryCount());
            resumeReceivingFromPausedConsumersIfNeeded();
            return beforeConsume(message);
        } catch (Exception e) {
            ExceptionHandler.handleInterruptedException(e);
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    protected Message<T> internalReceive(long timeout, TimeUnit unit) throws PulsarClientException {
        Message<T> message;
        try {
            if (incomingMessages.isEmpty()) {
                expectMoreIncomingMessages();
            }
            long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
            message = incomingMessages.poll(timeout, unit);
            while (message != null) {
                decreaseIncomingMessageSize(message);
                checkArgument(message instanceof TopicMessageImpl);
                // The listener drain also takes messages here. Keep them: callMessageListener() gives back the
                // permits that a listener's messages hold, before it drops the messages from an older epoch.
                if (listener != null || isValidConsumerEpoch((TopicMessageImpl<T>) message)) {
                    break;
                }
                message = incomingMessages.poll(deadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
            }
            if (message != null) {
                trackUnAckedMsgIfNoListener(message.getMessageId(), message.getRedeliveryCount());
                message = listener == null ? beforeConsume(message) : message;
            }
            resumeReceivingFromPausedConsumersIfNeeded();
            return message;
        } catch (Exception e) {
            ExceptionHandler.handleInterruptedException(e);
            throw PulsarClientException.unwrap(e);
        }
    }

    // The synchronous receive paths take from incomingMessages on the caller's thread, so they can run before the
    // redeliverUnacknowledgedMessages() task on internalPinnedExecutor clears the queue. Drop the messages that the
    // clear would have dropped.
    private boolean isValidConsumerEpoch(TopicMessageImpl<T> message) {
        return isValidConsumerEpoch((MessageImpl<T>) message.getMessage());
    }

    @Override
    protected Messages<T> internalBatchReceive() throws PulsarClientException {
        try {
            return internalBatchReceiveAsync().get();
        } catch (InterruptedException | ExecutionException e) {
            ExceptionHandler.handleInterruptedException(e);
            State state = getState();
            if (state != State.Closing && state != State.Closed) {
                stats.incrementNumBatchReceiveFailed();
                throw PulsarClientException.unwrap(e);
            } else {
                return null;
            }
        }
    }

    @Override
    protected CompletableFuture<Messages<T>> internalBatchReceiveAsync() {
        CompletableFutureCancellationHandler cancellationHandler = new CompletableFutureCancellationHandler();
        CompletableFuture<Messages<T>> result = cancellationHandler.createFuture();
        internalPinnedExecutor.execute(() -> {
            if (hasEnoughMessagesForBatchReceive()) {
                notifyPendingBatchReceivedCallBack(result);
            } else {
                expectMoreIncomingMessages();
                OpBatchReceive<T> opBatchReceive = OpBatchReceive.of(result);
                pendingBatchReceives.add(opBatchReceive);
                triggerBatchReceiveTimeoutTask();
                cancellationHandler.setCancelAction(() -> pendingBatchReceives.remove(opBatchReceive));
            }
            resumeReceivingFromPausedConsumersIfNeeded();
        });
        return result;
    }

    @Override
    protected CompletableFuture<Message<T>> internalReceiveAsync() {
        CompletableFutureCancellationHandler cancellationHandler = new CompletableFutureCancellationHandler();
        CompletableFuture<Message<T>> result = cancellationHandler.createFuture();
        internalPinnedExecutor.execute(() -> {
            Message<T> message = incomingMessages.poll();
            if (message == null) {
                expectMoreIncomingMessages();
                pendingReceives.add(result);
                cancellationHandler.setCancelAction(() -> pendingReceives.remove(result));
            } else {
                decreaseIncomingMessageSize(message);
                checkState(message instanceof TopicMessageImpl);
                unAckedMessageTracker.add(message.getMessageId(), message.getRedeliveryCount());
                resumeReceivingFromPausedConsumersIfNeeded();
                result.complete(beforeConsume(message));
            }
        });
        return result;
    }

    @Override
    protected CompletableFuture<Void> doAcknowledge(MessageId messageId, AckType ackType,
                                                    Map<String, Long> properties,
                                                    TransactionImpl txnImpl) {
        if (!(messageId instanceof TopicMessageId)) {
            return FutureUtil.failedFuture(new PulsarClientException.NotAllowedException(
                    "Only TopicMessageId is allowed to acknowledge for a multi-topics consumer, while messageId is "
                            + messageId.getClass().getName()));
        }

        if (getState() != State.Ready) {
            return FutureUtil.failedFuture(new PulsarClientException("Consumer already closed"));
        }

        ConsumerImpl<T> consumer = consumers.get(((TopicMessageId) messageId).getOwnerTopic());
        if (consumer == null) {
            return FutureUtil.failedFuture(new PulsarClientException.NotConnectedException());
        }
        if (ackType == AckType.Cumulative) {
            return consumer.acknowledgeCumulativeAsync(messageId, txnImpl);
        } else {
            return consumer.doAcknowledgeWithTxn(messageId, ackType, properties, txnImpl)
                .thenRun(() -> unAckedMessageTracker.remove(messageId));
        }
    }

    @Override
    protected CompletableFuture<Void> doAcknowledge(List<MessageId> messageIdList,
                                                    AckType ackType,
                                                    Map<String, Long> properties,
                                                    TransactionImpl txn) {
        for (MessageId messageId : messageIdList) {
            if (!(messageId instanceof TopicMessageId)) {
                return FutureUtil.failedFuture(new PulsarClientException.NotAllowedException(
                        "Only TopicMessageId is allowed to acknowledge for a multi-topics consumer, while messageId is "
                                + messageId.getClass().getName()));
            }
        }
        List<CompletableFuture<Void>> resultFutures = new ArrayList<>();
        if (ackType == AckType.Cumulative) {
            messageIdList.forEach(messageId -> resultFutures.add(doAcknowledge(messageId, ackType, properties, txn)));
        } else {
            if (getState() != State.Ready) {
                return FutureUtil.failedFuture(new PulsarClientException("Consumer already closed"));
            }
            Map<String, List<MessageId>> topicToMessageIdMap = new HashMap<>();
            for (MessageId messageId : messageIdList) {
                String ownerTopic = ((TopicMessageId) messageId).getOwnerTopic();
                topicToMessageIdMap.putIfAbsent(ownerTopic, new ArrayList<>());
                topicToMessageIdMap.get(ownerTopic).add(messageId);
            }
            final Map<ConsumerImpl<T>, List<MessageId>> consumerToMessageIds = new IdentityHashMap<>();
            for (Map.Entry<String, List<MessageId>> entry : topicToMessageIdMap.entrySet()) {
                ConsumerImpl<T> consumer = consumers.get(entry.getKey());
                if (consumer == null) {
                    return FutureUtil.failedFuture(new PulsarClientException.NotConnectedException());
                }
                // Trigger the acknowledgment later to avoid sending partial acknowledgments
                consumerToMessageIds.put(consumer, entry.getValue());
            }
            consumerToMessageIds.forEach((consumer, messageIds) -> {
                resultFutures.add(consumer.doAcknowledgeWithTxn(messageIds, ackType, properties, txn)
                        .thenAccept((res) -> messageIds.forEach(unAckedMessageTracker::remove)));
            });
        }
        return CompletableFuture.allOf(resultFutures.toArray(new CompletableFuture[0]));
    }

    @Override
    protected CompletableFuture<Void> doReconsumeLater(Message<?> message, AckType ackType,
                                                       Map<String, String> customProperties,
                                                       long delayTime,
                                                       TimeUnit unit) {
        MessageId messageId = message.getMessageId();
        if (messageId == null) {
            return FutureUtil.failedFuture(new PulsarClientException
                    .InvalidMessageException("Cannot handle message with null messageId"));
        }
        if (!(messageId instanceof TopicMessageId)) {
            return FutureUtil.failedFuture(new PulsarClientException.NotAllowedException(
                    "Only TopicMessageId is allowed for reconsumeLater for a multi-topics consumer, while messageId is "
                            + message.getClass().getName()));
        }
        TopicMessageId topicMessageId = (TopicMessageId) messageId;
        if (getState() != State.Ready) {
            return FutureUtil.failedFuture(new PulsarClientException("Consumer already closed"));
        }

        if (ackType == AckType.Cumulative) {
            Consumer<T> individualConsumer = consumers.get(topicMessageId.getOwnerTopic());
            if (individualConsumer != null) {
                return individualConsumer.reconsumeLaterCumulativeAsync(message, customProperties, delayTime, unit);
            } else {
                return FutureUtil.failedFuture(new PulsarClientException.NotConnectedException());
            }
        } else {
            ConsumerImpl<T> consumer = consumers.get(topicMessageId.getOwnerTopic());
            return consumer.doReconsumeLater(message, ackType, customProperties, delayTime, unit)
                     .thenRun(() ->unAckedMessageTracker.remove(topicMessageId));
        }
    }

    @Override
    public void negativeAcknowledge(MessageId messageId) {
        if (getState() != State.Ready) {
            log.warn().attr("messageId", messageId)
                    .log("Cannot negative acknowledge message - consumer is not ready");
            return;
        }
        checkArgument(messageId instanceof TopicMessageId);
        ConsumerImpl<T> consumer = consumers.get(((TopicMessageId) messageId).getOwnerTopic());
        consumer.negativeAcknowledge(messageId);
        unAckedMessageTracker.remove(messageId);
    }

    @Override
    public void negativeAcknowledge(Message<?> message) {
        if (getState() != State.Ready) {
            log.warn().attr("messageId", message.getMessageId())
                    .log("Cannot negative acknowledge message - consumer is not ready (state: )");
            return;
        }
        MessageId messageId = message.getMessageId();
        checkArgument(messageId instanceof TopicMessageId);
        ConsumerImpl<T> consumer = consumers.get(((TopicMessageId) messageId).getOwnerTopic());
        consumer.negativeAcknowledge(message);
        unAckedMessageTracker.remove(messageId);
    }

    @Override
    public CompletableFuture<Void> unsubscribeAsync(boolean force) {
        CompletableFuture<Void> unsubscribeFuture = new CompletableFuture<>();
        CompletableFuture<Void> publications = beginClosing(unsubscribeFuture);
        if (publications == null) {
            return FutureUtil.failedFuture(
                    new PulsarClientException.AlreadyClosedException("Topics Consumer was already closed"));
        }

        publications.thenCompose(__ -> FutureUtil.waitForAll(consumers.values().stream()
                .map(c -> c.unsubscribeAsync(force)).toList()))
            .thenComposeAsync((r) -> {
                setState(State.Closed);
                cleanupMultiConsumer();
                log.info("Unsubscribed Topics Consumer");
                // fail all pending-receive futures to notify application
                return failPendingReceive();
            }, internalPinnedExecutor)
            .whenComplete((r, ex) -> {
                if (ex == null) {
                    closeInterceptors();
                    unsubscribeFuture.complete(null);
                } else {
                    setState(State.Failed);
                    unsubscribeFuture.completeExceptionally(ex);
                    log.error().exception(ex.getCause())
                            .log("Could not unsubscribe Topics Consumer");
                }
            });

        return unsubscribeFuture.copy();
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        CompletableFuture<Void> closeFuture = new CompletableFuture<>();
        CompletableFuture<Void> publications = beginClosing(closeFuture);
        if (publications == null) {
            if (unAckedMessageTracker != null) {
                unAckedMessageTracker.close();
            }
            return getState() == State.Closed ? CompletableFuture.completedFuture(null) : closeCompletion.copy();
        }

        publications.thenCompose(__ -> FutureUtil.waitForAll(consumers.values().stream()
                .map(consumer -> consumer.closeAsync().exceptionally(t -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(t);
                    if (!(cause instanceof PulsarClientException.AlreadyClosedException)) {
                        log.warn().attr("topic", consumer.getTopic())
                                .exception(cause)
                                .log("Error closing individual consumer");
                    }
                    return null;
                })).toList()))
            .thenComposeAsync((r) -> {
                setState(State.Closed);
                cleanupMultiConsumer();
                log.info("Closed Topics Consumer");
                // fail all pending-receive futures to notify application
                return failPendingReceive();
            }, internalPinnedExecutor)
            .whenComplete((r, ex) -> {
                closeInterceptors();
                if (ex == null) {
                    closeFuture.complete(null);
                } else {
                    setState(State.Failed);
                    closeFuture.completeExceptionally(ex);
                    log.error().exception(ex.getCause())
                            .log("Could not close Topics Consumer");
                }
            });

        return closeFuture.copy();
    }

    @Nullable
    private CompletableFuture<Void> beginClosing(CompletableFuture<Void> completion) {
        synchronized (partitionPublications) {
            if (getState() == State.Closing || getState() == State.Closed) {
                return null;
            }
            closeCompletion = completion;
            setState(State.Closing);
            cancelPartitionAutoUpdate();
            return FutureUtil.waitForAll(partitionPublications);
        }
    }

    private void cancelPartitionAutoUpdate() {
        synchronized (partitionPublications) {
            if (partitionsAutoUpdateTimeout != null) {
                partitionsAutoUpdateTimeout.cancel();
                partitionsAutoUpdateTimeout = null;
            }
        }
    }

    private void cleanupMultiConsumer() {
        clearIncomingMessages();
        if (unAckedMessageTracker != null) {
            unAckedMessageTracker.close();
        }
        cancelPartitionAutoUpdate();
        client.cleanupConsumer(this);
    }

    @Override
    public boolean isConnected() {
        return consumers.values().stream().allMatch(consumer -> consumer.isConnected());
    }

    @Override
    String getHandlerName() {
        return subscription;
    }

    private ConsumerConfigurationData<T> getInternalConsumerConfig() {
        return initInternalConsumerConfig(conf.clone());
    }

    /** The internal consumers' configuration for one (partitioned) topic, without the names of the other topics. */
    private ConsumerConfigurationData<T> getInternalConsumerConfig(String topicName) {
        return initInternalConsumerConfig(conf.cloneForTopic(topicName));
    }

    private ConsumerConfigurationData<T> initInternalConsumerConfig(
            ConsumerConfigurationData<T> internalConsumerConfig) {
        internalConsumerConfig.setSubscriptionName(subscription);
        internalConsumerConfig.setConsumerName(consumerName);
        internalConsumerConfig.setMessageListener(null);
        internalConsumerConfig.setDecryptFailListener(null);
        if (internalConsumerConfig.getCryptoFailureAction() == null) {
            internalConsumerConfig.setCryptoFailureAction(ConsumerCryptoFailureAction.FAIL);
        }
        return internalConsumerConfig;
    }

    @Override
    public void redeliverUnacknowledgedMessages() {
        // Bump the epoch before returning, so that a receive() right after this call skips the messages that are
        // still queued until the task below clears them.
        CONSUMER_EPOCH.incrementAndGet(this);
        internalPinnedExecutor.execute(() -> {
            incomingQueueLock.lock();
            try {
                consumers.values().stream().forEach(consumer -> {
                    consumer.redeliverUnacknowledgedMessages();
                    consumer.unAckedChunkedMessageIdSequenceMap.clear();
                });
                clearIncomingMessages();
                unAckedMessageTracker.clear();
                resumeReceivingFromPausedConsumersIfNeeded();
            } finally {
                incomingQueueLock.unlock();
            }
        });
    }

    @Override
    public void redeliverUnacknowledgedMessages(Set<MessageId> messageIds) {
        if (messageIds.isEmpty()) {
            return;
        }

        for (MessageId messageId : messageIds) {
            checkArgument(messageId instanceof TopicMessageId);
        }

        if (conf.getSubscriptionType() != SubscriptionType.Shared
                && conf.getSubscriptionType() != SubscriptionType.Key_Shared) {
            // We cannot redeliver single messages if subscription type is not Shared
            redeliverUnacknowledgedMessages();
            return;
        }
        removeExpiredMessagesFromQueue(messageIds);
        messageIds.stream()
                .collect(Collectors.groupingBy(
                        msgId -> ((TopicMessageIdImpl) msgId).getOwnerTopic(), Collectors.toSet()))
                .forEach((topicName, messageIds1) ->
                        consumers.get(topicName).redeliverUnacknowledgedMessages(messageIds1));
        resumeReceivingFromPausedConsumersIfNeeded();
    }

    @Override
    protected void updateAutoScaleReceiverQueueHint() {
        scaleReceiverQueueHint.set(incomingMessages.size() >= getCurrentReceiverQueueSize());
    }

    @Override
    protected void completeOpBatchReceive(OpBatchReceive<T> op) {
        notifyPendingBatchReceivedCallBack(op.future);
        resumeReceivingFromPausedConsumersIfNeeded();
    }

    @Override
    public void seek(MessageId messageId) throws PulsarClientException {
        try {
            seekAsync(messageId).get();
        } catch (Exception e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public void seek(long timestamp) throws PulsarClientException {
        try {
            seekAsync(timestamp).get();
        } catch (Exception e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public void seek(Function<String, Object> function) throws PulsarClientException {
        // Keep callback failures on the caller's stack so they propagate with their original type.
        try {
            seekPartitions(function).get();
        } catch (Exception e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public CompletableFuture<Void> seekAsync(Function<String, Object> function) {
        return FutureUtil.supplySafely(() -> seekPartitions(function));
    }

    private record SeekTarget<T>(ConsumerImpl<T> consumer, Object position) {
    }

    private CompletableFuture<Void> seekPartitions(Function<String, Object> positionForTopic) {
        if (positionForTopic == null) {
            return FutureUtil.failedFuture(new PulsarClientException("Function must be set"));
        }
        Map<String, SeekTarget<T>> targets = new HashMap<>();
        // Select one child per topic before a position callback can remove and reinsert a partition.
        Map<String, ConsumerImpl<T>> snapshot = new HashMap<>(consumers);
        snapshot.forEach((topic, consumer) -> {
            Object position = positionForTopic.apply(topic);
            if (position != null) {
                targets.put(topic, new SeekTarget<>(consumer, position));
            }
        });
        return executeSeek(targets);
    }

    @Override
    public CompletableFuture<Void> seekAsync(MessageId messageId) {
        if (messageId instanceof TopicMessageId topicMessageId) {
            String ownerTopic = topicMessageId.getOwnerTopic();
            if (ownerTopic == null) {
                return FutureUtil.failedFuture(new PulsarClientException.NotAllowedException(
                        "The owner topic is null"));
            }
            ConsumerImpl<T> consumer = consumers.get(ownerTopic);
            if (consumer == null) {
                return FutureUtil.failedFuture(new PulsarClientException.NotAllowedException(
                        "The owner topic " + ownerTopic + " is not subscribed"));
            }
            return executeSeek(Map.of(ownerTopic, new SeekTarget<>(consumer, messageId)));
        }
        if (isIllegalMultiTopicsMessageId(messageId)) {
            return FutureUtil.failedFuture(
                    new PulsarClientException("Illegal messageId, messageId can only be earliest/latest")
            );
        }

        return seekPartitions(topic -> messageId);
    }

    @Override
    public CompletableFuture<Void> seekAsync(long timestamp) {
        Long position = timestamp;
        return seekPartitions(topic -> position);
    }

    private CompletableFuture<Void> executeSeek(Map<String, SeekTarget<T>> targets) {
        if (targets.values().stream()
                .anyMatch(target -> !ConsumerImpl.isSupportedSeekPosition(target.position()))) {
            return FutureUtil.failedFuture(
                    new PulsarClientException("Only support seek by messageId or timestamp"));
        }
        beforeSeek(targets);
        List<CompletableFuture<Void>> seeks = new ArrayList<>(targets.size());
        targets.forEach((topic, target) -> {
            if (consumers.get(topic) == target.consumer()) {
                seeks.add(FutureUtil.supplySafely(() -> target.consumer().seekAsyncAtPosition(target.position())));
            } else {
                seeks.add(FutureUtil.failedFuture(new PulsarClientException(
                        "Consumer for topic " + topic + " was removed or replaced before seek")));
            }
        });
        // Cancellation by the caller must leave the receive-loop cleanup scheduled.
        return FutureUtil.waitForAll(seeks).whenComplete((__, e) -> afterSeek(targets)).copy();
    }

    private void beforeSeek(Map<String, SeekTarget<T>> targets) {
        targets.values().forEach(target -> seekingConsumers.add(target.consumer()));
        // Tracker IDs carry only the topic. A replacement can deliver only after it is in the map.
        removeTopicMessagesFromUnackedTracker(messageId -> {
            String topic = messageId.getOwnerTopic();
            SeekTarget<T> target = topic == null ? null : targets.get(topic);
            if (target == null) {
                return false;
            }
            ConsumerImpl<T> current = consumers.get(topic);
            return current == null || current == target.consumer();
        });
        List<Message<T>> discarded = new ArrayList<>();
        incomingMessages.removeIf(message -> {
            TopicMessageImpl<?> topicMessage = (TopicMessageImpl<?>) message;
            String topic = ((TopicMessageId) topicMessage.getMessageId()).getOwnerTopic();
            SeekTarget<T> target = topic == null ? null : targets.get(topic);
            if (target == null) {
                return false;
            }
            // Keep messages only from the current replacement. Earlier subscriptions may also have left messages.
            ConsumerImpl<T> current = consumers.get(topic);
            if (current != null && current != target.consumer() && current == topicMessage.receivedByconsumer) {
                return false;
            }
            discarded.add(message);
            return true;
        });
        discarded.forEach(this::discardIncomingMessage);
        // Dropping the messages may make room for the paused consumers. One that seeks stops again, until the seek
        // completes.
        resumeReceivingFromPausedConsumersIfNeeded();
    }

    private void afterSeek(Map<String, SeekTarget<T>> targets) {
        targets.values().forEach(target -> seekingConsumers.remove(target.consumer()));
        log.info().attr("topics", targets.keySet())
                .log("Resume receiving messages for since seek is done");
        targets.forEach((topic, target) -> {
            ConsumerImpl<T> consumer = target.consumer();
            boolean paused = consumersPausedForSeek.remove(consumer);
            // Leave alone a consumer that was replaced during the seek, by unsubscribing and subscribing its topic
            // again: the replacement has its own receive loop and permits.
            if (getState() != State.Ready || consumers.get(topic) != consumer) {
                return;
            }
            // Refill the consumers that sought, whose seek dropped their queued messages without giving back their
            // permits. A seek disconnects a consumer of a persistent topic, whose reconnection resets its permits,
            // but not one of a non-persistent topic.
            consumer.increaseAvailablePermits(consumer.getConnectionHandler().cnx(),
                    consumer.getCurrentReceiverQueueSize());
            // Restart only the receive loops that stopped for the seek. A loop that still waits for a receive goes on
            // when the receive completes, and a second loop on the same consumer could hand its messages over out of
            // order.
            if (paused) {
                internalPinnedExecutor.execute(() -> receiveMessageFromConsumer(consumer, true));
            }
        });
    }

    @Override
    public int getAvailablePermits() {
        return consumers.values().stream().mapToInt(ConsumerImpl::getAvailablePermits).sum();
    }

    @Override
    public boolean hasReachedEndOfTopic() {
        return consumers.values().stream().allMatch(Consumer::hasReachedEndOfTopic);
    }

    public boolean hasMessageAvailable() throws PulsarClientException {
        try {
            return hasMessageAvailableAsync().get();
        } catch (Exception e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    public CompletableFuture<Boolean> hasMessageAvailableAsync() {
        if (numMessagesInQueue() > 0) {
            return CompletableFuture.completedFuture(true);
        }
        List<CompletableFuture<Void>> futureList = new ArrayList<>();
        final AtomicBoolean hasMessageAvailable = new AtomicBoolean(false);
        for (ConsumerImpl<T> consumer : consumers.values()) {
            futureList.add(consumer.hasMessageAvailableAsync().thenAccept(isAvailable -> {
                if (isAvailable) {
                    hasMessageAvailable.compareAndSet(false, true);
                }
            }));
        }
        CompletableFuture<Boolean> completableFuture = new CompletableFuture<>();
        FutureUtil.waitForAll(futureList).whenComplete((result, exception) -> {
            if (exception != null) {
                completableFuture.completeExceptionally(exception);
            } else {
                completableFuture.complete(hasMessageAvailable.get() || numMessagesInQueue() > 0);
            }
        });
        return completableFuture;
    }

    @Override
    public int numMessagesInQueue() {
        return incomingMessages.size() + consumers.values().stream().mapToInt(ConsumerImpl::numMessagesInQueue).sum();
    }

    @Override
    @SuppressWarnings("deprecation")
    public synchronized ConsumerStats getStats() {
        if (stats == null) {
            return null;
        }
        stats.reset();

        consumers.forEach((partition, consumer) -> stats.updateCumulativeStats(partition, consumer.getStats()));
        return stats;
    }

    @Override
    public UnAckedMessageTracker getUnAckedMessageTracker() {
        return unAckedMessageTracker;
    }

    private void removeExpiredMessagesFromQueue(Set<MessageId> messageIds) {
        // The broker redelivers whole entries, so the other messages of an entry with an expired message come again
        // with it. A non-persistent topic gives all its messages the same position and never redelivers them.
        Set<EntryKey> redeliveredEntries = new HashSet<>();
        for (MessageId messageId : messageIds) {
            TopicMessageIdImpl topicMessageId = (TopicMessageIdImpl) messageId;
            if (TopicName.get(topicMessageId.getOwnerTopic()).isPersistent()) {
                redeliveredEntries.add(EntryKey.of(topicMessageId));
            }
        }
        // Only remove messages at the head of the queue, so that the messages behind them keep their order. Apart
        // from the expired messages, a message of a redelivered entry is removed if the tracker still holds its id.
        // The tracker normally holds an id from the time the application receives the message until it acknowledges
        // it, so the queued one is then a second copy. Any other message stays, because the application may not
        // have received it yet.
        Message<T> message;
        while ((message = incomingMessages.pollIf(msg -> messageIds.contains(msg.getMessageId())
                || (redeliveredEntries.contains(EntryKey.of((TopicMessageIdImpl) msg.getMessageId()))
                        && unAckedMessageTracker.contains(msg.getMessageId())))) != null) {
            checkState(message instanceof TopicMessageImpl);
            discardIncomingMessage(message);
        }
    }

    private record EntryKey(String ownerTopic, long ledgerId, long entryId) {
        static EntryKey of(TopicMessageIdImpl messageId) {
            return new EntryKey(messageId.getOwnerTopic(), messageId.getLedgerId(), messageId.getEntryId());
        }
    }

    private TopicName getTopicName(String topic) {
        try {
            return TopicName.get(topic);
        } catch (Exception ignored) {
            return null;
        }
    }

    private String getFullTopicName(String topic) {
        TopicName topicName = getTopicName(topic);
        return (topicName != null) ? topicName.toString() : null;
    }

    private void removeTopic(String topic) {
        String fullTopicName = getFullTopicName(topic);
        if (fullTopicName != null) {
        if (fullTopicName != null) {
            topicsForPartitionUpdate.remove(fullTopicName);
            partitionedTopics.remove(fullTopicName);
        }
            partitionedTopics.remove(fullTopicName);
        }
    }

    protected void removeTopicMessagesFromUnackedTracker(String topicName) {
        removeTopicMessagesFromUnackedTracker(messageId -> messageId.hasSameBasePartitionedTopic(topicName));
    }

    private void removeTopicMessagesFromUnackedTracker(Predicate<TopicMessageId> filter) {
        if (unAckedMessageTracker instanceof UnAckedTopicMessageTracker tracker) {
            tracker.removeTopicMessages(filter);
        } else if (unAckedMessageTracker instanceof UnAckedTopicMessageRedeliveryTracker tracker) {
            tracker.removeTopicMessages(filter);
        }
    }

    /***
     * Subscribe one more given topic.
     * @param topicName topic name without the partition suffix.
     */
    public CompletableFuture<Void> subscribeAsync(String topicName, boolean createTopicIfDoesNotExist) {
        TopicName topicNameInstance = getTopicName(topicName);
        if (topicNameInstance == null) {
            return FutureUtil.failedFuture(
                    new PulsarClientException.AlreadyClosedException("Topic name not valid"));
        }
        String fullTopicName = topicNameInstance.toString();
        if (consumers.containsKey(fullTopicName)
                || partitionedTopics.containsKey(topicNameInstance.getPartitionedTopicName())
                || unsubscribingTopics.contains(topicNameInstance.getPartitionedTopicName())) {
            return FutureUtil.failedFuture(
                    new PulsarClientException.AlreadyClosedException("Already subscribed to " + topicName));
        }

        if (getState() == State.Closing || getState() == State.Closed) {
            return FutureUtil.failedFuture(
                new PulsarClientException.AlreadyClosedException("Topics Consumer was already closed"));
        }

        CompletableFuture<Void> subscribeResult = new CompletableFuture<>();

        client.getPartitionedTopicMetadata(topicName, true, false)
                .thenAccept(metadata -> subscribeTopicPartitions(subscribeResult, fullTopicName, metadata.partitions,
                    createTopicIfDoesNotExist))
                .exceptionally(ex1 -> {
                    log.warn().attr("topic", fullTopicName)
                            .exceptionMessage(ex1)
                            .log("Failed to get partitioned topic metadata");
                    subscribeResult.completeExceptionally(ex1);
                    return null;
                });

        return subscribeResult;
    }

    // create consumer for a single topic with already known partitions.
    // first create a consumer with no topic, then do subscription for already know partitionedTopic.
    public static <T> MultiTopicsConsumerImpl<T> createPartitionedConsumer(
            PulsarClientImpl client,
            ConsumerConfigurationData<T> conf,
            ExecutorProvider executorProvider,
            CompletableFuture<Consumer<T>> subscribeFuture,
            int numPartitions,
            Schema<T> schema, ConsumerInterceptors<T> interceptors) {
        checkArgument(conf.getTopicNames().size() == 1,
                "Should have only 1 topic for partitioned consumer");

        // get topic name, then remove it from conf, so constructor will create a consumer with no topic.
        ConsumerConfigurationData<T> cloneConf = conf.clone();
        String topicName = cloneConf.getSingleTopic();
        cloneConf.getTopicNames().remove(topicName);

        CompletableFuture<Consumer<T>> future = new CompletableFuture<>();
        MultiTopicsConsumerImpl<T> consumer = new MultiTopicsConsumerImpl<T>(client, topicName, cloneConf,
                executorProvider, future, schema, interceptors, true /* createTopicIfDoesNotExist */);

        future.thenCompose(c -> ((MultiTopicsConsumerImpl<T>) c).subscribeAsync(topicName, numPartitions))
            .thenRun(()-> subscribeFuture.complete(consumer))
            .exceptionally(e -> {
                LOG.warn().attr("topic", topicName)
                        .attr("numPartitions", numPartitions)
                        .exceptionMessage(e)
                        .log("Failed subscription for createPartitionedConsumer");
                // Failed before it leaves the client, so that the client doesn't keep it if it registers it later
                consumer.setState(State.Failed);
                consumer.cleanupMultiConsumer();
                subscribeFuture.completeExceptionally(
                    PulsarClientException.wrap(((Throwable) e).getCause(),
                            String.format("Failed to subscribe %s with %d partitions", topicName, numPartitions)));
                return null;
            });
        return consumer;
    }

    // subscribe one more given topic, but already know the numberPartitions
    CompletableFuture<Void> subscribeAsync(String topicName, int numberPartitions) {
        TopicName topicNameInstance = getTopicName(topicName);
        if (topicNameInstance == null) {
            return FutureUtil.failedFuture(
                    new PulsarClientException.AlreadyClosedException("Topic name not valid"));
        }
        String fullTopicName = topicNameInstance.toString();
        if (consumers.containsKey(fullTopicName)) {
            return FutureUtil.failedFuture(
                    new PulsarClientException.AlreadyClosedException("Already subscribed to " + topicName));
        }
        if (!topicNameInstance.isPartitioned()
                && (partitionedTopics.containsKey(topicNameInstance.getPartitionedTopicName())
                || unsubscribingTopics.contains(topicNameInstance.getPartitionedTopicName()))) {
            return FutureUtil.failedFuture(
                    new PulsarClientException.AlreadyClosedException("Already subscribed to " + topicName));
        }

        if (getState() == State.Closing || getState() == State.Closed) {
            return FutureUtil.failedFuture(
                new PulsarClientException.AlreadyClosedException("Topics Consumer was already closed"));
        }

        CompletableFuture<Void> subscribeResult = new CompletableFuture<>();
        subscribeTopicPartitions(subscribeResult, fullTopicName, numberPartitions,
                true /* createTopicIfDoesNotExist */);

        return subscribeResult;
    }

    private void subscribeTopicPartitions(CompletableFuture<Void> subscribeResult, String topicName, int numPartitions,
            boolean createIfDoesNotExist) {
        client.preProcessSchemaBeforeSubscribe(client, schema, topicName)
                .thenAccept(schema -> {
                    doSubscribeTopicPartitions(schema, subscribeResult, topicName, numPartitions, createIfDoesNotExist);
                }).exceptionally(cause -> {
                    subscribeResult.completeExceptionally(cause);
                    return null;
                });
    }

    private void doSubscribeTopicPartitions(Schema<T> schema,
                                            CompletableFuture<Void> subscribeResult,
                                            String topicName,
                                            int numPartitions,
                                            boolean createIfDoesNotExist) {
            log.debug().attr("topic", topicName)
                    .attr("metadataPartitions", numPartitions)
                    .log("Subscribe to topic metadata.partitions");

        CompletableFuture<Boolean> subscribedToPartitions;
        if (numPartitions != PartitionedTopicMetadata.NON_PARTITIONED) {
            // Below condition is true if subscribeAsync() has been invoked second time with same
            // topicName before the first invocation had reached this point.
            boolean isTopicBeingSubscribedForInOtherThread =
                    partitionedTopics.putIfAbsent(topicName, numPartitions) != null;
            if (isTopicBeingSubscribedForInOtherThread) {
                String errorMessage = String.format("[%s] Failed to subscribe for topic [%s] in topics consumer. "
                    + "Topic is already being subscribed for in other thread.", topic, topicName);
                log.warn(errorMessage);
                subscribeResult.completeExceptionally(new PulsarClientException(errorMessage));
                return;
            }
            allTopicPartitionsNumber.addAndGet(numPartitions);

            int receiverQueueSize = Math.min(conf.getReceiverQueueSize(),
                conf.getMaxTotalReceiverQueueSizeAcrossPartitions() / numPartitions);
            ConsumerConfigurationData<T> configurationData = getInternalConsumerConfig(topicName);
            configurationData.setReceiverQueueSize(receiverQueueSize);

            CompletableFuture<List<Integer>> partitionsFuture;
            if (createIfDoesNotExist || !TopicName.get(topicName).isPersistent()) {
                partitionsFuture = CompletableFuture.completedFuture(IntStream.range(0, numPartitions)
                        .mapToObj(i -> Integer.valueOf(i))
                        .collect(Collectors.toList()));
            } else {
                partitionsFuture = getExistsPartitions(topicName.toString());
            }
            subscribedToPartitions = partitionsFuture.whenComplete((partitions, error) -> {
                if (error != null) {
                    // No children were created, so child cleanup cannot release this reservation.
                    allTopicPartitionsNumber.addAndGet(-numPartitions);
                }
            }).thenCompose(partitions -> {
                // Metadata can include partitions that have not been created yet. Only actual
                // children can release their reservations during failed-subscription cleanup.
                allTopicPartitionsNumber.addAndGet(partitions.size() - numPartitions);
                if (partitions.isEmpty()) {
                    partitionedTopics.remove(topicName, numPartitions);
                    return CompletableFuture.completedFuture(false);
                }
                List<CompletableFuture<Consumer<T>>> subscribeList = new ArrayList<>();
                for (int partitionIndex : partitions) {
                    String partitionName = TopicName.get(topicName).getPartition(partitionIndex).toString();
                    subscribeList.add(addNewConsumerIfNotExists(partitionName,
                            () -> createInternalConsumer(configurationData, partitionName, partitionIndex,
                                    new CompletableFuture<>(), createIfDoesNotExist, schema)));
                }
                return FutureUtil.waitForAll(subscribeList).thenApply(__ -> true);
            });
        } else {
            allTopicPartitionsNumber.incrementAndGet();

            CompletableFuture<Consumer<T>> subscribeFuture = new CompletableFuture<>();
            subscribedToPartitions = subscribeFuture.thenApply(__ -> false);

            ConsumerImpl<T> consumer = consumers.compute(topicName, (key, existingValue) -> {
                if (existingValue != null) {
                    String errorMessage =
                            String.format("[%s] Failed to subscribe for topic [%s] in topics consumer. "
                            + "Topic is already being subscribed for in other thread.", topic, topicName);
                    log.warn(errorMessage);
                    subscribeResult.completeExceptionally(new PulsarClientException(errorMessage));
                    return existingValue;
                } else {
                    ConsumerImpl<T> newConsumer = createInternalConsumer(internalConfig, topicName,
                            -1, subscribeFuture, createIfDoesNotExist, schema);
                    return newConsumer;
                }
            });
            synchronizeConsumerPauseState(consumer);
        }

        subscribedToPartitions.thenAccept(hasSubscribedPartitions -> {
                if (allTopicPartitionsNumber.get() > getCurrentReceiverQueueSize()) {
                    setCurrentReceiverQueueSize(allTopicPartitionsNumber.get());
                }

                // We have successfully created new consumers, so we can start receiving messages for them
                startReceivingMessages(consumers.values().stream()
                                .filter(consumer1 -> {
                                    String consumerTopicName = consumer1.getTopic();
                                    return TopicName.get(consumerTopicName).getPartitionedTopicName().equals(
                                            TopicName.get(topicName).getPartitionedTopicName());
                                })
                                .collect(Collectors.toList()));

                if (hasSubscribedPartitions && conf.isAutoUpdatePartitions()) {
                    topicsForPartitionUpdate.add(topicName);
                }
                subscribeResult.complete(null);
                log.info().attr("topic", topicName).attr("partitions", numPartitions)
                        .attr("allTopicPartitionsNumber", allTopicPartitionsNumber.get())
                        .log("Successfully subscribed to new topic in multi-topics consumer");
                return;
            })
            .exceptionally(ex -> {
                log.warn().attr("topic", topicName)
                        .exceptionMessage(ex)
                        .log("Failed to subscribe for topic in topics consumer");
                handleSubscribeOneTopicError(topicName, ex, subscribeResult);
                return null;
            });
    }

    private ConsumerImpl<T> createInternalConsumer(ConsumerConfigurationData<T> configurationData, String partitionName,
                                                   int partitionIndex, CompletableFuture<Consumer<T>> subFuture,
                                                   boolean createIfDoesNotExist, Schema<T> schema) {
        // only the consumer's own topic: a copy of every topic's name for each consumer would take memory and time
        // in the square of the number of topics
        configurationData = configurationData.cloneForTopic(partitionName);
        BatchReceivePolicy internalBatchReceivePolicy = BatchReceivePolicy.builder()
                .maxNumMessages(Math.max(configurationData.getReceiverQueueSize() / 2, 1))
                .maxNumBytes(-1)
                .timeout(1, TimeUnit.MILLISECONDS)
                .build();
        configurationData.setBatchReceivePolicy(internalBatchReceivePolicy);
        // A child can connect or reconnect before it is published in consumers. Keep it paused until
        // publication and reconciliation with the parent so it cannot send FLOW with a stale state.
        configurationData.setStartPaused(true);
        return ConsumerImpl.newConsumerImpl(client, partitionName,
                configurationData, client.externalExecutorProvider(),
                partitionIndex, true, listener != null, subFuture,
                startMessageId, schema, this.internalConsumerInterceptors,
                createIfDoesNotExist, startMessageRollbackDurationInSec, consumerInstanceId);
    }

    // The child must already be published. Sharing the parent transition lock ensures that either
    // a transition includes this child or reconciliation observes the transition's updated state.
    // Keep construction outside this lock because constructors can invoke synchronous callbacks.
    // See https://github.com/apache/pulsar/pull/14566 and https://github.com/apache/pulsar/pull/25009.
    private void synchronizeConsumerPauseState(ConsumerImpl<T> consumer) {
        synchronized (pauseMutex) {
            if (paused) {
                consumer.pause();
            } else {
                // resume() only flushes permits already owed; it does not grant the initial receive budget.
                // On first subscription, startReceivingMessages() grants it after all partitions subscribe.
                consumer.resume();
            }
        }
    }

    // handling failure during subscribe new topic, unsubscribe success created partitions
    @SuppressWarnings("unchecked")
    protected void handleSubscribeOneTopicError(String topicName,
                                              Throwable error,
                                              CompletableFuture<Void> subscribeFuture) {
        log.warn().attr("topic", topicName)
                .exceptionMessage(error)
                .log("Failed to subscribe for topic in topics consumer");
        client.externalExecutorProvider().getExecutor().execute(() -> {
            AtomicInteger toCloseNum = new AtomicInteger(0);
            List<ConsumerImpl> filterConsumers = consumers.values().stream().filter(consumer1 -> {
                String consumerTopicName = consumer1.getTopic();
                if (TopicName.get(consumerTopicName).getPartitionedTopicName()
                        .equals(TopicName.get(topicName).getPartitionedTopicName())) {
                    toCloseNum.incrementAndGet();
                    return true;
                } else {
                    return false;
                }
            }).collect(Collectors.toList());

            if (filterConsumers.isEmpty()) {
                subscribeFuture.completeExceptionally(error);
                return;
            }

            filterConsumers.forEach(consumer2 -> {
                consumer2.closeAsync().whenComplete((r, ex) -> {
                    consumer2.subscribeFuture().completeExceptionally(error);
                    allTopicPartitionsNumber.decrementAndGet();
                    consumers.remove(consumer2.getTopic());
                    if (toCloseNum.decrementAndGet() == 0) {
                        log.warn().attr("topic", topicName)
                                .exceptionMessage(error)
                                .log("Failed to subscribe for topic in topics consumer, subscribe error");
                        removeTopic(topicName);
                        subscribeFuture.completeExceptionally(error);
                    }
                    return;
                });
            });
        });
    }

    // un-subscribe a given topic
    public CompletableFuture<Void> unsubscribeAsync(String topicName) {
        if (!TopicName.isValid(topicName)) {
            return FutureUtil.failedFuture(new IllegalArgumentException("Invalid topic name:" + topicName));
        }

        if (getState() == State.Closing || getState() == State.Closed) {
            return FutureUtil.failedFuture(
                new PulsarClientException.AlreadyClosedException("Topics Consumer was already closed"));
        }

        cancelPartitionAutoUpdate();

        CompletableFuture<Void> unsubscribeFuture = new CompletableFuture<>();
        String topicPartName = TopicName.get(topicName).getPartitionedTopicName();

        // Mark the topic before taking the child snapshot: a re-subscribe or a partition
        // refresh that lands while the child RPCs are still in flight must not resurrect it.
        // The reservation is kept until cleanup finishes.
        unsubscribingTopics.add(topicPartName);

        List<ConsumerImpl<T>> consumersToUnsub = consumers.values().stream()
            .filter(consumer -> {
                String consumerTopicName = consumer.getTopic();
                return TopicName.get(consumerTopicName).getPartitionedTopicName().equals(topicPartName);
            }).collect(Collectors.toList());

        List<CompletableFuture<Void>> futureList = consumersToUnsub.stream()
            .map(ConsumerImpl::unsubscribeAsync).collect(Collectors.toList());

        FutureUtil.waitForAll(futureList)
            .whenComplete((r, ex) -> {
                if (ex == null) {
                    consumersToUnsub.forEach(consumer1 -> {
                        consumers.remove(consumer1.getTopic());
                        pausedConsumers.remove(consumer1);
                        allTopicPartitionsNumber.decrementAndGet();
                    });

                    removeTopic(topicName);
                    removeTopicMessagesFromUnackedTracker(topicName);
                    // Cleanup is finished: only now may the topic be subscribed again.
                    unsubscribingTopics.remove(topicPartName);

                    unsubscribeFuture.complete(null);
                    log.info().attr("topic", topicName)
                            .attr("allTopicPartitionsNumber", allTopicPartitionsNumber)
                            .log("Unsubscribed Topics Consumer");
                } else {
                    // The topic stays subscribed, so drop the marker; the failure already puts
                    // the consumer into Failed state.
                    unsubscribingTopics.remove(topicPartName);
                    unsubscribeFuture.completeExceptionally(ex);
                    setState(State.Failed);
                    log.error().attr("topic", topicName)
                            .exception(ex.getCause())
                            .log("Could not unsubscribe Topics Consumer");
                }
            });

        return unsubscribeFuture;
    }


    // get topics name
    public List<String> getPartitionedTopics() {
        return partitionedTopics.keySet().stream().collect(Collectors.toList());
    }

    // get partitioned topics name
    public List<String> getPartitions() {
        return consumers.keySet().stream().collect(Collectors.toList());
    }

    // get partitioned consumers
    public List<ConsumerImpl<T>> getConsumers() {
        return consumers.values().stream().collect(Collectors.toList());
    }

    // get all partitions that in the topics map
    int getPartitionsOfTheTopicMap() {
        return partitionedTopics.values().stream().mapToInt(Integer::intValue).sum();
    }

    @Override
    public void pause() {
        synchronized (pauseMutex) {
            paused = true;
            consumers.forEach((name, consumer) -> consumer.pause());
        }
    }

    @Override
    public void resume() {
        synchronized (pauseMutex) {
            paused = false;
            consumers.forEach((name, consumer) -> consumer.resume());
        }
    }

    @Override
    public long getLastDisconnectedTimestamp() {
        long lastDisconnectedTimestamp = 0;
        Optional<ConsumerImpl<T>> c = consumers.values().stream()
                .max(Comparator.comparingLong(ConsumerImpl::getLastDisconnectedTimestamp));
        if (c.isPresent()) {
            lastDisconnectedTimestamp = c.get().getLastDisconnectedTimestamp();
        }
        return lastDisconnectedTimestamp;
    }

    // This listener is triggered when topics partitions are updated.
    private class TopicsPartitionChangedListener implements PartitionsChangedListener {
        // Check partitions changes of passed in topics, and subscribe new added partitions.
        @Override
        public CompletableFuture<Void> onTopicsExtended(Collection<String> topicsExtended) {
            CompletableFuture<Void> future = new CompletableFuture<>();
            if (topicsExtended.isEmpty()) {
                future.complete(null);
                return future;
            }
                log.debug().attr("topicsExtended", topicsExtended)
                        .attr("count", topicsExtended.size())
                        .log("Running onTopicsExtended");

            List<CompletableFuture<Void>> futureList = Lists.newArrayListWithExpectedSize(topicsExtended.size());
            topicsExtended.forEach(topic -> futureList.add(subscribeIncreasedTopicPartitions(topic)));
            FutureUtil.waitForAll(futureList)
                .thenAccept(finalFuture -> future.complete(null))
                .exceptionally(ex -> {
                    log.warn().exceptionMessage(ex)
                            .log("Failed to subscribe increased topics partitions");
                    future.completeExceptionally(ex);
                    return null;
                });

            return future;
        }
    }

    // subscribe increased partitions for a given topic
    private CompletableFuture<Void> subscribeIncreasedTopicPartitions(String topicName) {
        Integer oldPartitionNumber = partitionedTopics.get(topicName);
        if (oldPartitionNumber == null || !topicsForPartitionUpdate.contains(topicName)) {
            return CompletableFuture.completedFuture(null);
        }
        // A topic whose unsubscribe is still in flight must not gain partitions: a refresh
        // that started before the unsubscribe may complete after it.
        if (unsubscribingTopics.contains(topicName)) {
            return CompletableFuture.completedFuture(null);
        }

        return client.getPartitionsForTopic(topicName, false).thenCompose(list -> {
            if (getState() != State.Ready || !topicsForPartitionUpdate.contains(topicName)) {
                return CompletableFuture.completedFuture(null);
            }
            int currentPartitionNumber = Long.valueOf(list.stream()
                    .filter(t -> TopicName.get(t).isPartitioned()).count()).intValue();
                log.debug().attr("topic", topicName)
                        .attr("old", oldPartitionNumber)
                        .attr("new", currentPartitionNumber)
                        .log("Topic partitions changed");

            if (oldPartitionNumber == currentPartitionNumber
                    && currentPartitionNumber == PartitionedTopicMetadata.NON_PARTITIONED) {
                return CompletableFuture.completedFuture(null);
            } else if (currentPartitionNumber == PartitionedTopicMetadata.NON_PARTITIONED) {
                // The topic was initially partitioned but then it was deleted. We keep it in the topics
                partitionedTopics.put(topicName, 0);

                allTopicPartitionsNumber.addAndGet(-oldPartitionNumber);
                List<CompletableFuture<Void>> futures = new ArrayList<>();
                for (Iterator<Map.Entry<String, ConsumerImpl<T>>> it = consumers.entrySet().iterator(); it.hasNext();) {
                    Map.Entry<String, ConsumerImpl<T>> e = it.next();
                    String partitionedTopicName = TopicName.get(e.getKey()).getPartitionedTopicName();

                    // Remove the consumers that belong to the deleted partitioned topic
                    if (partitionedTopicName.equals(topicName)) {
                        futures.add(e.getValue().closeAsync());
                        consumers.remove(e.getKey());
                    }
                }

                return FutureUtil.waitForAll(futures)
                        .thenRun(() -> removeTopicMessagesFromUnackedTracker(topicName));
            } else if (oldPartitionNumber <= currentPartitionNumber) {
                // Retry failed subscriptions as well as subscribing to newly discovered partitions.
                List<String> partitionsToSubscribe = list
                        .stream()
                        .filter(partitionName -> {
                            ConsumerImpl<T> existingConsumer = consumers.get(partitionName);
                            return TopicName.getPartitionIndex(partitionName) >= oldPartitionNumber
                                    || (existingConsumer != null
                                    && existingConsumer.subscribeFuture().isCompletedExceptionally());
                        })
                        .collect(Collectors.toList());
                if (partitionsToSubscribe.isEmpty()) {
                    return CompletableFuture.completedFuture(null);
                }
                // Pre-process the schema first, mirroring the initial subscription path, so that
                // new partitions get a SchemaInfoProvider for versioned schemas such as AUTO_CONSUME.
                // Otherwise the new partition consumers are created with the raw schema and decoding
                // their messages fails with "SchemaInfoProvider is not set yet".
                return client.preProcessSchemaBeforeSubscribe(client, schema, topicName)
                        .handle((processedSchema, ex) -> {
                            if (ex != null) {
                                // A schema lookup failure is not a partition-metadata failure:
                                // name the topic so a persistent failure is not mistaken for one.
                                log.warn().attr("topic", topicName).exception(ex)
                                        .log("Failed to get schema for topic to determine"
                                                + " if new partitions are added");
                                return null;
                            }
                            return processedSchema;
                        })
                        .thenCompose(processedSchema -> {
                            // A failed lookup leaves no schema to subscribe with; the counts stay
                            // put so the next refresh retries. (processedSchema is only null here
                            // when the lookup failed: the pre-processing never returns null for a
                            // non-null schema.)
                            if (processedSchema == null && schema != null) {
                                return CompletableFuture.completedFuture(null);
                            }
                            // The consumer may have been closed or unsubscribed while the lookup
                            // was in flight. Only subscribe new partitions while it is Ready;
                            // otherwise the new child would never be closed.
                            if (getState() != State.Ready) {
                                closeUnusedSchema(processedSchema);
                                log.debug().attr("topic", topicName)
                                        .log("Topics consumer is no longer ready, skipping new partitions");
                                return CompletableFuture.completedFuture(null);
                            }
                            // The topic may have been unsubscribed while the lookup was in
                            // flight. Only subscribe new partitions while it is not being
                            // unsubscribed; otherwise the new child would be removed by the
                            // pending cleanup right after creation.
                            if (unsubscribingTopics.contains(topicName)) {
                                closeUnusedSchema(processedSchema);
                                log.debug().attr("topic", topicName)
                                        .log("Topic is being unsubscribed, skipping new partitions");
                                return CompletableFuture.completedFuture(null);
                            }
                            // Only advance the partition counts once the schema is ready. If the
                            // lookup fails, the counts stay put so the next refresh sees the
                            // growth again and retries instead of skipping the new partition.
                            // The topic may have been unsubscribed while the lookup was in
                            // flight, so only proceed when the entry still holds the partition
                            // number this refresh started from. An unconditional put would
                            // resurrect a removed topic and subscribe its new partition.
                            if (!partitionedTopics.replace(topicName, oldPartitionNumber,
                                    currentPartitionNumber)) {
                                closeUnusedSchema(processedSchema);
                                log.debug().attr("topic", topicName)
                                        .log("Topic was removed while preparing the schema for its"
                                                + " new partitions, skipping");
                                return CompletableFuture.completedFuture(null);
                            }
                            if (oldPartitionNumber < currentPartitionNumber) {
                                allTopicPartitionsNumber.addAndGet(currentPartitionNumber - oldPartitionNumber);
                            }
                            // Publish all children before starting any receive loop.
                            CompletableFuture<Void> childrenPublished = new CompletableFuture<>();
                            try {
                                List<CompletableFuture<Consumer<T>>> futureList = partitionsToSubscribe
                                        .stream()
                                        .map(partitionName -> subscribePartitionDuringUpdate(
                                                topicName, partitionName, childrenPublished, processedSchema))
                                        .collect(Collectors.toList());
                                if (oldPartitionNumber < currentPartitionNumber) {
                                    onPartitionsChange(topicName, currentPartitionNumber);
                                }
                                return FutureUtil.waitForAll(futureList);
                            } finally {
                                childrenPublished.complete(null);
                            }
                        });
            } else {
                log.error().attr("topic", topicName)
                        .attr("old", oldPartitionNumber)
                        .attr("new", currentPartitionNumber)
                        .log("Shrinking topic partitions is not supported");
                return FutureUtil.failedFuture(new NotSupportedException("not support shrink topic partitions"));
            }
        }).exceptionally(throwable -> {
            log.warn().attr("topic", topicName).exception(throwable)
                    .log("Failed to get partitions for topic to determine"
                            + " if new partitions are added");
            return null;
        });
    }

    // A versioned schema lookup returns a clone that only the new child would own. If the new
    // partitions are skipped, close the clone so a custom resource-owning schema is not leaked.
    // Built-in schemas have a no-op closeAsync, and a non-versioned lookup returns the shared
    // schema itself, which must not be closed here.
    private void closeUnusedSchema(Schema<T> processedSchema) {
        if (processedSchema != null && processedSchema != schema) {
            processedSchema.closeAsync();
        }
    }

    private CompletableFuture<Consumer<T>> subscribePartitionDuringUpdate(
            String topicName, String partitionName, CompletableFuture<Void> childrenPublished,
            Schema<T> processedSchema) {
        CompletableFuture<Void> publication = new CompletableFuture<>();
        synchronized (partitionPublications) {
            if (getState() != State.Ready) {
                return CompletableFuture.completedFuture(null);
            }
            partitionPublications.add(publication);
        }
        try {
            int partitionIndex = TopicName.getPartitionIndex(partitionName);
            return addNewConsumerIfNotExists(partitionName,
                    () -> createInternalConsumer(getInternalConsumerConfig(topicName), partitionName,
                            partitionIndex, new CompletableFuture<>(), true, processedSchema), childrenPublished);
        } finally {
            synchronized (partitionPublications) {
                partitionPublications.remove(publication);
            }
            publication.complete(null);
        }
    }

    private CompletableFuture<Consumer<T>> addNewConsumerIfNotExists(String internalTopicName,
                                                                     Supplier<ConsumerImpl<T>> newConsumerSupplier) {
        return addNewConsumerIfNotExists(internalTopicName, newConsumerSupplier, null);
    }

    private CompletableFuture<Consumer<T>> addNewConsumerIfNotExists(String internalTopicName,
            Supplier<ConsumerImpl<T>> newConsumerSupplier, CompletableFuture<Void> childrenPublished) {
        AtomicBoolean created = new AtomicBoolean();
        AtomicReference<ConsumerImpl<T>> replacedConsumer = new AtomicReference<>();
        ConsumerImpl<T> consumer = consumers.compute(internalTopicName, (__, existingConsumer) -> {
            if (existingConsumer != null) {
                if (existingConsumer.subscribeFuture().isCompletedExceptionally()) {
                        log.debug().attr("internalTopicName", internalTopicName)
                                .log("Closing and replacing existing consumer"
                                        + " that wasn't completed successfully"
                                        + " for");
                    // Close after the map update, once the replacement is published:
                    // the failed child's prepared schema may still be held by a
                    // healthy sibling from the same refresh.
                    replacedConsumer.set(existingConsumer);
                } else {
                        log.debug().attr("internalTopicName", internalTopicName)
                                .log("Reusing existing consumer for");
                    return existingConsumer;
                }
            }
            // create the new consumer
                log.debug().attr("internalTopicName", internalTopicName)
                        .log("Creating consumer for");
            created.set(true);
            return newConsumerSupplier.get();
        });
        ConsumerImpl<T> replaced = replacedConsumer.get();
        if (replaced != null) {
            // A refresh hands the same prepared schema instance to every new child,
            // so a failed child's schema can still be in use by a healthy sibling.
            // Close it only once no other registered child holds the same instance.
            replaced.closeAsync(!sharesSchemaWithSibling(replaced));
        }
        // Reconcile after compute publishes the child, without holding a map lock together with pauseMutex.
        synchronizeConsumerPauseState(consumer);
        if (childrenPublished != null && created.get()) {
            return consumer.subscribeFuture().thenCombine(childrenPublished, (subscribedConsumer, ignored) -> {
                if (consumers.get(internalTopicName) == consumer) {
                    startReceivingMessages(Collections.singletonList(consumer));
                }
                return subscribedConsumer;
            });
        }
        return consumer.subscribeFuture();
    }

    // A refresh hands the same prepared schema instance to every new child, so a failed
    // child's schema may still be held by a healthy sibling; closing it would break
    // decoding on that sibling. The parent's own schema is never closed from a child,
    // and a schema owned by no other registered child is safe to close.
    private boolean sharesSchemaWithSibling(ConsumerImpl<T> consumer) {
        Schema<T> consumerSchema = consumer.schema;
        if (consumerSchema == null || consumerSchema == schema) {
            return true;
        }
        return consumers.values().stream()
                .anyMatch(sibling -> sibling != consumer && sibling.schema == consumerSchema);
    }

    private TimerTask partitionsAutoUpdateTimerTask = new TimerTask() {
        @Override
        public void run(Timeout timeout) throws Exception {
            try {
                if (timeout != partitionsAutoUpdateTimeout || timeout.isCancelled() || getState() != State.Ready) {
                    return;
                }
                    log.debug("run partitionsAutoUpdateTimerTask");

                // if last auto update not completed yet, do nothing.
                if (partitionsAutoUpdateFuture == null || partitionsAutoUpdateFuture.isDone()) {
                    if (consumers.values().stream()
                            .anyMatch(consumer -> consumer.subscribeFuture().isCompletedExceptionally())) {
                        // Spread retries across clients without delaying checks when all consumers are healthy.
                        long maxDelayMillis = Math.min(5_000,
                                TimeUnit.SECONDS.toMillis(conf.getAutoUpdatePartitionsIntervalSeconds()));
                        long delayMillis = ThreadLocalRandom.current().nextLong(Math.max(1, maxDelayMillis + 1));
                        CompletableFuture<Void> delay = new CompletableFuture<>();
                        client.timer().newTimeout(ignored -> delay.complete(null), delayMillis, TimeUnit.MILLISECONDS);
                        partitionsAutoUpdateFuture = delay.thenCompose(ignored -> getState() == State.Ready
                                ? topicsPartitionChangedListener.onTopicsExtended(topicsForPartitionUpdate)
                                : CompletableFuture.completedFuture(null));
                    } else {
                        partitionsAutoUpdateFuture =
                                topicsPartitionChangedListener.onTopicsExtended(topicsForPartitionUpdate);
                    }
                }
            } catch (Throwable th) {
                log.warn().exception(th)
                        .log("Encountered error in partition auto update"
                                + " timer task for multi-topic consumer."
                                + " Another task will be scheduled.");
            } finally {
                synchronized (partitionPublications) {
                    if (timeout == partitionsAutoUpdateTimeout && !timeout.isCancelled()) {
                        partitionsAutoUpdateTimeout = client.timer().newTimeout(partitionsAutoUpdateTimerTask,
                                conf.getAutoUpdatePartitionsIntervalSeconds(), TimeUnit.SECONDS);
                    }
                }
            }
        }
    };

    @VisibleForTesting
    public Timeout getPartitionsAutoUpdateTimeout() {
        return partitionsAutoUpdateTimeout;
    }

    @Deprecated
    @Override
    public CompletableFuture<MessageId> getLastMessageIdAsync() {
        CompletableFuture<MessageId> returnFuture = new CompletableFuture<>();

        Map<String, CompletableFuture<MessageId>> messageIdFutures = consumers.entrySet().stream()
            .map(entry -> Pair.of(entry.getKey(), entry.getValue().getLastMessageIdAsync()))
            .collect(Collectors.toMap(Pair::getKey, Pair::getValue));

        CompletableFuture
            .allOf(messageIdFutures.values().toArray(new CompletableFuture<?>[0]))
            .whenComplete((ignore, ex) -> {
                Builder<String, MessageId> builder = ImmutableMap.builder();
                messageIdFutures.forEach((key, future) -> {
                    MessageId messageId;
                    try {
                        messageId = future.get();
                    } catch (Exception e) {
                        log.warn().attr("key", key).exception(e).log("Exception during topic getLastMessageId");
                        messageId = MessageId.earliest;
                    }
                    builder.put(key, messageId);
                });
                returnFuture.complete(new MultiMessageIdImpl(builder.build()));
            });

        return returnFuture;
    }

    @Override
    public CompletableFuture<List<TopicMessageId>> getLastMessageIdsAsync() {
        final List<CompletableFuture<List<TopicMessageId>>> futures = consumers.values().stream()
                .map(ConsumerImpl::getLastMessageIdsAsync)
                .collect(Collectors.toList());
        return FutureUtil.waitForAll(futures).thenApply(__ -> {
            final List<TopicMessageId> messageIds = new ArrayList<>();
            futures.stream().map(CompletableFuture::join).forEach(messageIds::addAll);
            return messageIds;
        });
    }

    public static boolean isIllegalMultiTopicsMessageId(MessageId messageId) {
        //only support earliest/latest
        return !messageId.equals(MessageId.earliest) && !messageId.equals(MessageId.latest);
    }

    public void tryAcknowledgeMessage(Message<T> msg) {
        if (msg != null) {
            acknowledgeCumulativeAsync(msg)
                    .exceptionally(ex -> {
                        log.warn().attr("messageId", msg.getMessageId())
                                .exception(ex)
                                .log("acknowledge message cumulative fail");
                        return null;
                    });
        }
    }

    @Override
    protected void setCurrentReceiverQueueSize(int newSize) {
        checkArgument(newSize > 0, "receiver queue size should larger than 0");
            log.debug().attr("newSize", newSize)
                    .attr("previousSize", getCurrentReceiverQueueSize())
                    .log("Set max receiver queue size");
        CURRENT_RECEIVER_QUEUE_SIZE_UPDATER.set(this, newSize);
        resumeReceivingFromPausedConsumersIfNeeded();
    }

    /**
     * Get the exists partitions of a partitioned topic, the result does not contain the partitions which has not been
     * created yet(in other words, the partitions that do not exist in the response of "pulsar-admin topics list").
     * @return sorted partitions list if it is a partitioned topic; @return an empty list if it is a non-partitioned
     * topic.
     */
    private CompletableFuture<List<Integer>> getExistsPartitions(String topic) {
        TopicName topicName = TopicName.get(topic);
        if (!topicName.isPersistent()) {
            return FutureUtil.failedFuture(new IllegalArgumentException("The method getExistsPartitions"
                    + " does not support non-persistent topic yet."));
        }
        return client.getLookup().getTopicsUnderNamespace(topicName.getNamespaceObject(),
                CommandGetTopicsOfNamespace.Mode.PERSISTENT,
                TopicName.getPattern(topicName.getPartitionedTopicName()),
                null).thenApply(getTopicsResult -> {
            if (getTopicsResult.getNonPartitionedOrPartitionTopics() == null
                    || getTopicsResult.getNonPartitionedOrPartitionTopics().isEmpty()) {
                return Collections.emptyList();
            }
            // If broker version is less than "2.11.x", it does not support broker-side pattern check, so append
            // a client-side pattern check.
            // If lookup service is typed HttpLookupService, the HTTP API does not support broker-side pattern
            // check yet, so append a client-side pattern check.
            Predicate<String> clientSideFilter;
            if (getTopicsResult.isFiltered()) {
                clientSideFilter = __ -> true;
            } else {
                clientSideFilter =
                        tp -> Pattern.compile(TopicName.getPartitionPattern(topic)).matcher(tp).matches();
            }
            ArrayList<Integer> list = new ArrayList<>(getTopicsResult.getNonPartitionedOrPartitionTopics().size());
            for (String partition : getTopicsResult.getNonPartitionedOrPartitionTopics()) {
                int partitionIndex = TopicName.get(partition).getPartitionIndex();
                if (partitionIndex < 0) {
                    // It is not a partition.
                    continue;
                }
                if (clientSideFilter.test(partition)) {
                    list.add(partitionIndex);
                }
            }
            Collections.sort(list);
            return list;
        });
    }

    private ConsumerInterceptors<T> getInternalConsumerInterceptors(ConsumerInterceptors<T> multiTopicInterceptors) {
        return new ConsumerInterceptors<T>(new ArrayList<>()) {

            @Override
            public Message<T> onArrival(Consumer<T> consumer, Message<T> message) {
                return multiTopicInterceptors.onArrival(consumer, message);
            }

            @Override
            public Message<T> beforeConsume(Consumer<T> consumer, Message<T> message) {
                return message;
            }

            @Override
            public void onAcknowledge(Consumer<T> consumer, MessageId messageId, Throwable exception) {
                multiTopicInterceptors.onAcknowledge(consumer, messageId, exception);
            }

            @Override
            public void onAcknowledgeCumulative(Consumer<T> consumer,
                                                MessageId messageId, Throwable exception) {
                multiTopicInterceptors.onAcknowledgeCumulative(consumer, messageId, exception);
            }

            @Override
            public void onNegativeAcksSend(Consumer<T> consumer, Set<MessageId> set) {
                multiTopicInterceptors.onNegativeAcksSend(consumer, set);
            }

            @Override
            public void onAckTimeoutSend(Consumer<T> consumer, Set<MessageId> set) {
                multiTopicInterceptors.onAckTimeoutSend(consumer, set);
            }

            @Override
            public void onPartitionsChange(String topicName, int partitions) {
                multiTopicInterceptors.onPartitionsChange(topicName, partitions);
            }

            @Override
            public void close() {
            }
        };
    }
}
