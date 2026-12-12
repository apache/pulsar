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
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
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
import org.apache.pulsar.client.util.ExecutorProvider.CleanupTask;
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

    // The parent epoch as of the last redelivery fan-out that ran on internalPinnedExecutor.
    // Each fan-out advances this by exactly one, on the executor thread. redeliverUnacknowledgedMessages() bumps
    // CONSUMER_EPOCH on the caller thread and only then queues the fan-out, so copying the caller-side counter
    // here would read redeliveries whose fan-outs are still queued: a child created between two queued fan-outs
    // would seed from the later counter and be bumped again by the second fan-out, ending one epoch ahead of the
    // parent. Advancing once per fan-out keeps a child at the epoch the fan-out has actually applied: either the
    // child joins the fan-out and is bumped with the rest, or it reads the already-applied value. Read and written
    // only on internalPinnedExecutor; volatile so the initial value is visible to the executor thread.
    private volatile long appliedConsumerEpoch;

    // Map <topic, numPartitions>, store partition number for each topic
    protected final ConcurrentHashMap<String, Integer> partitionedTopics;
    // Only topics whose initial partition subscriptions succeeded are eligible for automatic updates.
    @VisibleForTesting
    final Set<String> topicsForPartitionUpdate = ConcurrentHashMap.newKeySet();

    // A close waits for child construction and publication, independently of the broker's subscribe reply.
    private final Set<CompletableFuture<Void>> partitionPublications = new HashSet<>();
    private volatile CompletableFuture<Void> closeCompletion = CompletableFuture.completedFuture(null);

    // Set once closeAsync() has snapshotted the children it will close. A child published after
    // this point escapes the close, so a creation task that publishes after the snapshot removes
    // and closes its child instead. Set before the snapshot is taken, so a child published while
    // closeAsync() is still waiting for in-flight publications stays and the close closes it.
    // Written on the thread running closeAsync()'s closing stage, read on internalPinnedExecutor.
    private volatile boolean closeChildrenSnapshotTaken;

    // Topics whose per-topic unsubscribe is in flight. While a topic is marked, a queued
    // creation task for it fails instead of publishing a child the unsubscribe already
    // snapshotted, and a partition refresh admission for it is refused: the marker is
    // read by the creation-task pre-checks and by the refresh admission, so neither path
    // can resurrect a topic whose unsubscribe already reported success. The entry is
    // cleared once cleanup finishes.
    private final Set<String> unsubscribingTopics = ConcurrentHashMap.newKeySet();

    // One settlement future per in-flight per-topic unsubscribe, keyed by the same
    // partitioned topic name as unsubscribingTopics. Parent close joins it, so a close
    // that snapshots a child whose unsubscribe RPC is still in flight does not report
    // success while the child is still registered at the broker. It settles only once
    // the unsubscribe handling is fully done: on success when the children are removed,
    // on a broker rejection while the parent is closing only after the fallback child
    // close finishes. It never carries a result, only completion.
    private final Map<String, CompletableFuture<Void>> unsubscribingFutures = new ConcurrentHashMap<>();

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

        publications.thenCompose(__ -> {
            // Mark the snapshot before taking it: a creation task publishing after this point
            // must remove its child instead of letting it escape the close.
            closeChildrenSnapshotTaken = true;
            List<CompletableFuture<Void>> closeFutures = new ArrayList<>();
            consumers.values().forEach(consumer -> {
                closeFutures.add(consumer.closeAsync().exceptionally(t -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(t);
                    if (!(cause instanceof PulsarClientException.AlreadyClosedException)) {
                        log.warn().attr("topic", consumer.getTopic())
                                .exception(cause)
                                .log("Error closing individual consumer");
                    }
                    return null;
                }));
                // A child whose per-topic unsubscribe is still in flight reports its own
                // close at once: its closeAsync() only cleans up locally while it is
                // Closing and never awaits the broker. Join the unsubscribe settlement
                // instead, so this close stays pending until the child is detached and
                // a replacement subscription cannot be rejected as busy.
                CompletableFuture<Void> pendingUnsubscribe = unsubscribingFutures.get(
                        TopicName.get(consumer.getTopic()).getPartitionedTopicName());
                if (pendingUnsubscribe != null) {
                    closeFutures.add(pendingUnsubscribe.exceptionally(t -> null));
                }
            });
            return FutureUtil.waitForAll(closeFutures);
        })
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
                // The fan-out has now bumped every published child once: advance the applied epoch by
                // exactly one, so a child created afterwards seeds from the epoch this fan-out applied
                // instead of the receive-side counter, which may already include a redelivery whose
                // fan-out is still queued behind this task.
                appliedConsumerEpoch++;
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
            topicsForPartitionUpdate.remove(fullTopicName);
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
                || partitionedTopics.containsKey(topicNameInstance.getPartitionedTopicName())) {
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
                && partitionedTopics.containsKey(topicNameInstance.getPartitionedTopicName())) {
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
                    subscribeList.add(subscribeInitialPartition(partitionName,
                            () -> createInternalConsumer(configurationData, partitionName, partitionIndex,
                                    new CompletableFuture<>(), createIfDoesNotExist, schema)));
                }
                return FutureUtil.waitForAll(subscribeList).thenApply(__ -> true);
            });
        } else {
            allTopicPartitionsNumber.incrementAndGet();

            CompletableFuture<Consumer<T>> subscribeFuture = new CompletableFuture<>();
            CompletableFuture<ConsumerImpl<T>> createdFuture = new CompletableFuture<>();
            // Register the in-flight creation as a publication, like a partition refresh:
            // a whole-consumer close or unsubscribe waits for it before snapshotting, so
            // the child is either in the snapshot or the creation fails. The publication
            // completes when the creation settles; the duplicate-subscription path below
            // leaves createdFuture uncompleted, so it completes the publication explicitly.
            final CompletableFuture<Void> initialPublication = new CompletableFuture<>();
            synchronized (partitionPublications) {
                // Register unless the parent is already closing or closed: the creation
                // task's pre-check only rejects those states, so a Failed parent can
                // still publish a child, and a whole-consumer close or unsubscribe must
                // wait for it before snapshotting.
                if (getState() != State.Closing && getState() != State.Closed) {
                    partitionPublications.add(initialPublication);
                }
            }
            createdFuture.whenComplete((r, ex) -> completePublication(initialPublication));
            // Chain on the creation task as well as the subscribe response: the start scan below must see the
            // published child, and the subscribe response can arrive before the queued creation task runs.
            subscribedToPartitions =
                    createdFuture.thenCompose(ConsumerImpl::subscribeFuture).thenApply(__ -> false);
            // Create and publish on the same executor the redelivery fan-out runs on, so a concurrent
            // redeliver cannot slip between the epoch read in createInternalConsumer and publication.
            // See addNewConsumerIfNotExists for the full reasoning.
            // Submitted as a CleanupTask: if this is still queued when the client shuts the
            // internal executor down, shutdownNow() runs it on the shutdown thread instead of
            // discarding it, so the pre-check below fails the futures instead of leaving the
            // subscribe caller hanging forever.
            try {
                internalPinnedExecutor.execute((CleanupTask) () -> {
                    try {
                        if (client.isClosed() || getState() == State.Closing || getState() == State.Closed) {
                            // The parent or the client started closing before this task ran: fail without
                            // creating a child that closeAsync() would never see, and release the reservation.
                            allTopicPartitionsNumber.decrementAndGet();
                            PulsarClientException.AlreadyClosedException ex =
                                    new PulsarClientException.AlreadyClosedException(
                                            "Topics Consumer was already closed");
                            subscribeFuture.completeExceptionally(ex);
                            createdFuture.completeExceptionally(ex);
                            return;
                        }
                        if (unsubscribingTopics.contains(topicName)) {
                            // The topic was unsubscribed after this creation was queued: the
                            // unsubscribe already took its snapshot, so a child published here
                            // would never be unsubscribed. Fail without creating it, and
                            // release the reservation no child will ever claim.
                            allTopicPartitionsNumber.decrementAndGet();
                            PulsarClientException ex = new PulsarClientException(
                                    "Topic " + topicName + " was unsubscribed");
                            subscribeFuture.completeExceptionally(ex);
                            createdFuture.completeExceptionally(ex);
                            return;
                        }
                        AtomicBoolean created = new AtomicBoolean();
                        ConsumerImpl<T> consumer = consumers.compute(topicName, (key, existingValue) -> {
                            if (existingValue != null) {
                                String errorMessage =
                                        String.format("[%s] Failed to subscribe for topic [%s] in topics consumer. "
                                        + "Topic is already being subscribed for in other thread.", topic, topicName);
                                log.warn(errorMessage);
                                subscribeResult.completeExceptionally(new PulsarClientException(errorMessage));
                                return existingValue;
                            } else {
                                created.set(true);
                                ConsumerImpl<T> newConsumer = createInternalConsumer(internalConfig, topicName,
                                        -1, subscribeFuture, createIfDoesNotExist, schema);
                                return newConsumer;
                            }
                        });
                        if (!created.get()) {
                            // Duplicate subscription: subscribeResult already failed above, and the
                            // existing child keeps its own subscribe future. Leave createdFuture
                            // uncompleted so the start scan below never runs for it.
                            completePublication(initialPublication);
                            return;
                        }
                        if (client.isClosed() || closeChildrenSnapshotTaken || getState() == State.Closed) {
                            // The parent started closing after the check above but before publication,
                            // and closeAsync() already snapshotted the children it will close, so this
                            // child would escape the close. Remove and close it here instead, and release
                            // the reservation. While closeAsync() is still waiting for in-flight
                            // publications the snapshot has not been taken yet, so the child stays and
                            // the close closes it. State.Closed stays as a check because a completed
                            // whole-consumer unsubscribe closes the parent without taking a close
                            // snapshot.
                            consumers.remove(topicName, consumer);
                            consumer.closeAsync();
                            allTopicPartitionsNumber.decrementAndGet();
                            PulsarClientException.AlreadyClosedException ex =
                                    new PulsarClientException.AlreadyClosedException(
                                            "Topics Consumer was already closed");
                            subscribeFuture.completeExceptionally(ex);
                            createdFuture.completeExceptionally(ex);
                            return;
                        }
                        synchronizeConsumerPauseState(consumer);
                        createdFuture.complete(consumer);
                    } catch (Throwable t) {
                        subscribeFuture.completeExceptionally(t);
                        createdFuture.completeExceptionally(t);
                    }
                });
            } catch (RejectedExecutionException e) {
                // The client shut the executor down: fail instead of leaving subscribeResult hanging,
                // and release the reservation no child will ever claim.
                allTopicPartitionsNumber.decrementAndGet();
                subscribeFuture.completeExceptionally(e);
                createdFuture.completeExceptionally(e);
            }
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
        // Seed from the epoch the last completed fan-out applied, not the receive-side counter: the counter may
        // already include a redelivery whose fan-out is still queued behind this creation task, and the fan-out
        // would then bump the child a second time. See appliedConsumerEpoch.
        return ConsumerImpl.newConsumerImpl(client, partitionName,
                configurationData, client.externalExecutorProvider(),
                partitionIndex, true, listener != null, subFuture,
                startMessageId, schema, this.internalConsumerInterceptors,
                createIfDoesNotExist, startMessageRollbackDurationInSec, appliedConsumerEpoch);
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
        // Submitted as a CleanupTask: if this is still queued when the client shuts the
        // external executor down, shutdownNow() runs it on the shutdown thread instead of
        // discarding it, so the outward subscribe future completes instead of hanging.
        // The rejection fallback below stays: it covers a dispatch that arrives after the
        // executor already stopped accepting tasks.
        CleanupTask cleanup = () -> {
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
        };
        try {
            client.externalExecutorProvider().getExecutor().execute(cleanup);
        } catch (RejectedExecutionException e) {
            // The client stopped the external executor before this cleanup could be dispatched:
            // shutdown stops it before draining the internal cleanup tasks, so a creation task
            // that failed on the shutdown thread lands here with nowhere to dispatch to. Run the
            // cleanup on this thread instead: it only initiates async closes and completes the
            // future from their callbacks, so it never blocks. Without this the outward
            // subscribe future would never complete.
            cleanup.run();
        }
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

        // Take the marker and the child snapshot on the same executor the creation tasks
        // run on, so the two are ordered against each other: a child is either published
        // before this task runs and lands in the snapshot, or its creation task runs after
        // this task and trips on the marker in its pre-check. Taking the snapshot on the
        // caller thread left a window where a child published just before the snapshot was
        // cleaned up twice: once by the creation task's post-publication recheck and once
        // by this unsubscribe, failing the whole unsubscribe or double-counting the child.
        // Submitted as a CleanupTask: if this is still queued when the client shuts the
        // internal executor down, shutdownNow() runs it on the shutdown thread instead of
        // discarding it, so the future below fails instead of hanging the caller.
        try {
            internalPinnedExecutor.execute((CleanupTask) () -> {
                if (getState() == State.Closing || getState() == State.Closed) {
                    // The parent started closing after this unsubscribe was queued: the close
                    // owns the children now, so fail without marking the topic. Complete off
                    // the pinned executor: a non-async callback on the future (for example a
                    // blocking close) would deadlock against the close finalizer queued on
                    // this same thread.
                    completeUnsubscribeFuture(unsubscribeFuture,
                            new PulsarClientException.AlreadyClosedException(
                                    "Topics Consumer was already closed"));
                    return;
                }

                // Mark the topic before taking the child snapshot: a re-subscribe or a partition
                // refresh that lands while the child RPCs are still in flight must not resurrect it.
                // The reservation is kept until cleanup finishes.
                if (!unsubscribingTopics.add(topicPartName)) {
                    // A second unsubscribe for the same topic queued behind the first: the first
                    // call's cleanup has not run yet, so its snapshot would still include children
                    // whose unsubscribe already succeeded and fail the whole parent. Reject the
                    // duplicate without touching parent state or the first call's marker.
                    // Complete off the pinned executor, like the RPC cleanup below: a blocking
                    // callback on the future must not run on the thread the close finalizer
                    // is queued on.
                    completeUnsubscribeFuture(unsubscribeFuture, new IllegalStateException(
                            "Topic " + topicName + " is already being unsubscribed"));
                    return;
                }

                // Register the settlement before starting the child RPCs: a parent close
                // snapshotting from here on finds it and waits for the unsubscribe to
                // settle instead of reporting success while a child is still registered.
                CompletableFuture<Void> unsubscribeSettlement = new CompletableFuture<>();
                unsubscribingFutures.put(topicPartName, unsubscribeSettlement);

                List<ConsumerImpl<T>> consumersToUnsub = consumers.values().stream()
                    .filter(consumer -> {
                        String consumerTopicName = consumer.getTopic();
                        return TopicName.get(consumerTopicName).getPartitionedTopicName().equals(topicPartName);
                    }).collect(Collectors.toList());

                List<CompletableFuture<Void>> futureList = consumersToUnsub.stream()
                    .map(ConsumerImpl::unsubscribeAsync).collect(Collectors.toList());

                // Run the membership cleanup on the pinned executor, not on the RPC
                // completion thread: the refresh admission re-check runs there, so the
                // removal and the marker clear are ordered against it. Doing the cleanup
                // on the RPC thread let a refresh read the membership checks before the
                // cleanup and the marker after it, then write the topic back and create
                // a child for a topic whose unsubscribe had already reported success.
                FutureUtil.waitForAll(futureList)
                    .whenComplete((r, ex) -> {
                        // Submitted as a CleanupTask: if this is still queued when the client
                        // shuts the internal executor down, shutdownNow() runs it on the
                        // shutdown thread instead of discarding it, so the future below settles
                        // instead of hanging the caller.
                        CleanupTask unsubscribeCleanup = () -> {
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

                                // Settle the internal unsubscribe before publishing the
                                // outward success, same as the failure path: with the external
                                // executor stopped, the completion runs the callback inline, and
                                // a blocking close in that callback joins this settlement.
                                // Publishing the success first would leave the close waiting
                                // for a settlement that only completes after the callback returns.
                                completeUnsubscribeSettlement(topicPartName);
                                completeUnsubscribeFuture(unsubscribeFuture, null);
                                log.info().attr("topic", topicName)
                                        .attr("allTopicPartitionsNumber", allTopicPartitionsNumber)
                                        .log("Unsubscribed Topics Consumer");
                            } else {
                                // The topic stays subscribed, so drop the marker.
                                unsubscribingTopics.remove(topicPartName);
                                // Decide atomically with respect to beginClosing(): the check
                                // and the Failed transition share the partitionPublications
                                // monitor the close takes when it enters Closing, so a
                                // concurrent close cannot slip in between the check and the
                                // write and leave the parent Failed while a close is in flight.
                                final boolean parentClosing;
                                synchronized (partitionPublications) {
                                    parentClosing = getState() == State.Closing || getState() == State.Closed;
                                    if (!parentClosing) {
                                        // The failure puts the consumer into Failed state.
                                        setState(State.Failed);
                                    }
                                }
                                if (parentClosing) {
                                    // The parent is closing while this unsubscribe was in flight:
                                    // do not overwrite its close with Failed. The broker
                                    // rejection put each child back to Ready, and the parent's
                                    // close snapshotted them while they were Closing, so close
                                    // the rejected children here, or one stays connected and
                                    // blocks a replacement Exclusive consumer from subscribing.
                                    // Join those closes to the unsubscribe settlement the
                                    // parent close waits on, so it stays pending until the
                                    // children are detached instead of reporting success early.
                                    // The outward future still fails at once: the caller is
                                    // told the parent already closed, only the parent's own
                                    // close waits for the broker-side cleanup.
                                    FutureUtil.waitForAll(consumersToUnsub.stream()
                                            .map(child -> child.closeAsync().exceptionally(t -> null))
                                            .toList())
                                            .whenComplete((r2, ex2) ->
                                                    completeUnsubscribeSettlement(topicPartName));
                                    completeUnsubscribeFuture(unsubscribeFuture,
                                            new PulsarClientException.AlreadyClosedException(
                                                    "Topics Consumer was already closed"));
                                } else {
                                    // Settle the internal unsubscribe before publishing the
                                    // outward failure: with the external executor stopped,
                                    // the completion runs the callback inline, and a blocking
                                    // close in that callback joins this settlement. Publishing
                                    // the failure first would leave the close waiting for a
                                    // settlement that only completes after the callback returns.
                                    completeUnsubscribeSettlement(topicPartName);
                                    completeUnsubscribeFuture(unsubscribeFuture, ex);
                                }
                                log.error().attr("topic", topicName)
                                        .exception(ex.getCause())
                                        .log("Could not unsubscribe Topics Consumer");
                            }
                        };
                        try {
                            internalPinnedExecutor.execute(unsubscribeCleanup);
                        } catch (RejectedExecutionException e) {
                            // The client stopped the internal executor before the cleanup could be
                            // dispatched: no refresh admission can run anymore either, so run the
                            // cleanup on this thread instead of leaving the caller hanging.
                            unsubscribeCleanup.run();
                        }
                    });
            });
        } catch (RejectedExecutionException e) {
            // The client shut the executor down: fail instead of leaving the caller hanging.
            unsubscribeFuture.completeExceptionally(e);
        }

        return unsubscribeFuture;
    }

    // Complete the outward per-topic unsubscribe future off the pinned executor: a
    // non-async callback attached to it (for example .thenRun(consumer::close)) can block
    // waiting for the close finalizer, which is queued on this same thread. Submitted as a
    // CleanupTask: if the completion is still queued when the client shuts the external
    // executor down, shutdownNow() runs it on the shutdown thread instead of discarding
    // it, so the future settles instead of hanging the caller.
    private void completeUnsubscribeFuture(CompletableFuture<Void> future, Throwable ex) {
        CleanupTask completion = ex == null ? () -> future.complete(null)
                : () -> future.completeExceptionally(ex);
        try {
            client.externalExecutorProvider().getExecutor().execute(completion);
        } catch (RejectedExecutionException e) {
            // The client stopped the external executor: complete inline instead of
            // leaving the caller hanging.
            completion.run();
        }
    }

    // Settle the per-topic unsubscribe a parent close may be waiting on. Complete
    // before removing the entry: a close snapshotting in between then finds an
    // already-completed future instead of missing the settlement while the child is
    // still in the snapshot. The remove is conditional so a newer unsubscribe for the
    // same topic, started after this one settled, is never dropped.
    private void completeUnsubscribeSettlement(String topicPartName) {
        CompletableFuture<Void> settlement = unsubscribingFutures.get(topicPartName);
        if (settlement != null) {
            settlement.complete(null);
            unsubscribingFutures.remove(topicPartName, settlement);
        }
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

        return client.getPartitionsForTopic(topicName, false).thenCompose(list -> {
            // The lookup callback runs on a lookup thread, so a per-topic unsubscribe
            // that lands between the eligibility check above and the map update below
            // could otherwise be undone when this callback recreates the topic entry
            // and queues creation. Admit the metadata result on the same serialized
            // path as the unsubscribe: re-check on internalPinnedExecutor, where the
            // unsubscribe takes its snapshot and clears its marker.
            CompletableFuture<Void> applied = new CompletableFuture<>();
            try {
                internalPinnedExecutor.execute((CleanupTask) () -> {
                    try {
                        if (getState() != State.Ready || !topicsForPartitionUpdate.contains(topicName)
                                || !partitionedTopics.containsKey(topicName)
                                || unsubscribingTopics.contains(topicName)) {
                            applied.complete(null);
                            return;
                        }
                        applyPartitionUpdate(topicName, list, oldPartitionNumber)
                                .whenComplete((r, ex) -> {
                                    if (ex != null) {
                                        applied.completeExceptionally(ex);
                                    } else {
                                        applied.complete(null);
                                    }
                                });
                    } catch (Throwable t) {
                        applied.completeExceptionally(t);
                    }
                });
            } catch (RejectedExecutionException e) {
                applied.completeExceptionally(e);
            }
            return applied;
        }).exceptionally(throwable -> {
            log.warn().exception(throwable)
                    .log("Failed to get partitions for topic to determine"
                            + " if new partitions are added");
            return null;
        });
    }

    private CompletableFuture<Void> applyPartitionUpdate(String topicName, List<String> list,
                                                         int oldPartitionNumber) {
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
            if (oldPartitionNumber < currentPartitionNumber) {
                allTopicPartitionsNumber.addAndGet(currentPartitionNumber - oldPartitionNumber);
                partitionedTopics.put(topicName, currentPartitionNumber);
            }
            // Publish all children before starting any receive loop.
            CompletableFuture<Void> childrenPublished = new CompletableFuture<>();
            try {
                // Retry failed subscriptions as well as subscribing to newly discovered partitions.
                List<CompletableFuture<Consumer<T>>> futureList = list
                    .stream()
                    .filter(partitionName -> {
                        ConsumerImpl<T> existingConsumer = consumers.get(partitionName);
                        return TopicName.getPartitionIndex(partitionName) >= oldPartitionNumber
                                || (existingConsumer != null
                                && existingConsumer.subscribeFuture().isCompletedExceptionally());
                    })
                    .map(partitionName -> subscribePartitionDuringUpdate(
                            topicName, partitionName, childrenPublished))
                    .collect(Collectors.toList());
                if (oldPartitionNumber < currentPartitionNumber) {
                    onPartitionsChange(topicName, currentPartitionNumber);
                }
                return FutureUtil.waitForAll(futureList);
            } finally {
                childrenPublished.complete(null);
            }
        } else {
            log.error().attr("topic", topicName)
                    .attr("old", oldPartitionNumber)
                    .attr("new", currentPartitionNumber)
                    .log("Shrinking topic partitions is not supported");
            return FutureUtil.failedFuture(new NotSupportedException("not support shrink topic partitions"));
        }
    }

    private CompletableFuture<Consumer<T>> subscribePartitionDuringUpdate(
            String topicName, String partitionName, CompletableFuture<Void> childrenPublished) {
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
                            partitionIndex, new CompletableFuture<>(), true, schema), childrenPublished,
                    publication);
        } catch (Throwable t) {
            // The creation task was never queued: release the close wait instead of leaving
            // closeAsync() hanging on a publication that will never complete.
            completePublication(publication);
            throw t;
        }
    }

    private void completePublication(CompletableFuture<Void> publication) {
        synchronized (partitionPublications) {
            partitionPublications.remove(publication);
        }
        publication.complete(null);
    }

    // Initial partition creation, registered as a publication like a partition refresh:
    // a whole-consumer close or unsubscribe waits for it before snapshotting, so the
    // child is either in the snapshot or the creation fails, and cannot escape.
    private CompletableFuture<Consumer<T>> subscribeInitialPartition(
            String partitionName, Supplier<ConsumerImpl<T>> newConsumerSupplier) {
        CompletableFuture<Void> publication = new CompletableFuture<>();
        synchronized (partitionPublications) {
            if (getState() == State.Closing || getState() == State.Closed) {
                // The parent is already closing or closed: the creation task's pre-check
                // fails it, so there is nothing for a close to wait for.
                return addNewConsumerIfNotExists(partitionName, newConsumerSupplier);
            }
            partitionPublications.add(publication);
        }
        try {
            return addNewConsumerIfNotExists(partitionName, newConsumerSupplier, null, publication);
        } catch (Throwable t) {
            // The creation task was never queued: release the close wait instead of leaving
            // closeAsync() hanging on a publication that will never complete.
            completePublication(publication);
            throw t;
        }
    }

    // True when the topic of a queued child creation is no longer subscribed: either its
    // unsubscribe is still in flight, or the unsubscribe already removed it from the
    // subscribed topics. A creation task rechecks this before publishing, so a child queued
    // before the unsubscribe cannot outlive it. Only valid for partitioned topics: a
    // non-partitioned topic is never in partitionedTopics, so callers for those check
    // unsubscribingTopics directly.
    private boolean isTopicUnsubscribed(String internalTopicName) {
        String baseTopicName = TopicName.get(internalTopicName).getPartitionedTopicName();
        return unsubscribingTopics.contains(baseTopicName) || !partitionedTopics.containsKey(baseTopicName);
    }

    private CompletableFuture<Consumer<T>> addNewConsumerIfNotExists(String internalTopicName,
                                                                     Supplier<ConsumerImpl<T>> newConsumerSupplier) {
        return addNewConsumerIfNotExists(internalTopicName, newConsumerSupplier, null);
    }

    private CompletableFuture<Consumer<T>> addNewConsumerIfNotExists(String internalTopicName,
            Supplier<ConsumerImpl<T>> newConsumerSupplier, CompletableFuture<Void> childrenPublished) {
        return addNewConsumerIfNotExists(internalTopicName, newConsumerSupplier, childrenPublished, null);
    }

    private CompletableFuture<Consumer<T>> addNewConsumerIfNotExists(String internalTopicName,
            Supplier<ConsumerImpl<T>> newConsumerSupplier, CompletableFuture<Void> childrenPublished,
            CompletableFuture<Void> publication) {
        // Create and publish the child on the same executor the redelivery fan-out runs on.
        // The supplier reads the parent epoch when it constructs the child, so creating it on any
        // other thread leaves a window where a redeliver bumps the parent epoch and fans out before
        // the child is published: the child then keeps the stale epoch and the parent drops its
        // messages as stale. On this executor the creation task is ordered against the fan-out task,
        // and the child seeds from the epoch the last completed fan-out applied, so it either joins
        // the fan-out and is bumped with the rest, or reads the already-applied epoch. The epoch
        // itself is still seeded in the constructor, before grabCnx() subscribes.
        // Submitted as a CleanupTask: if this is still queued when the client shuts the
        // internal executor down, shutdownNow() runs it on the shutdown thread instead of
        // discarding it, so the pre-check below fails the future instead of leaving the
        // subscribe caller hanging forever.
        AtomicBoolean created = new AtomicBoolean();
        CompletableFuture<ConsumerImpl<T>> createdFuture = new CompletableFuture<>();
        try {
            internalPinnedExecutor.execute((CleanupTask) () -> {
                try {
                    if (client.isClosed() || getState() == State.Closing || getState() == State.Closed) {
                        // The parent or the client started closing before this task ran: fail without
                        // creating a child that closeAsync() would never see, and release the reservation.
                        allTopicPartitionsNumber.decrementAndGet();
                        createdFuture.completeExceptionally(
                                new PulsarClientException.AlreadyClosedException(
                                        "Topics Consumer was already closed"));
                        return;
                    }
                    if (isTopicUnsubscribed(internalTopicName)) {
                        // The topic was unsubscribed after this creation was queued: the
                        // unsubscribe already took its snapshot and removed the topic, so a
                        // child published here would never be unsubscribed and would keep
                        // its reservation. Fail without creating it, and release the
                        // reservation no child will ever claim.
                        allTopicPartitionsNumber.decrementAndGet();
                        createdFuture.completeExceptionally(
                                new PulsarClientException(
                                        "Topic " + TopicName.get(internalTopicName).getPartitionedTopicName()
                                                + " was unsubscribed"));
                        return;
                    }
                    ConsumerImpl<T> consumer = consumers.compute(internalTopicName, (__, existingConsumer) -> {
                        if (existingConsumer != null) {
                            if (existingConsumer.subscribeFuture().isCompletedExceptionally()) {
                                    log.debug().attr("internalTopicName", internalTopicName)
                                            .log("Closing and replacing existing consumer"
                                                    + " that wasn't completed successfully"
                                                    + " for");
                                // Other partitions can still be using the parent's shared schema.
                                existingConsumer.closeAsync(existingConsumer.schema != schema);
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
                    if (created.get()
                            && (client.isClosed() || closeChildrenSnapshotTaken || getState() == State.Closed)) {
                        // The parent started closing after the check above but before publication,
                        // and closeAsync() already snapshotted the children it will close, so this
                        // child would escape the close. Remove and close it here instead, and release
                        // the reservation. While closeAsync() is still waiting for in-flight
                        // publications the snapshot has not been taken yet, so the child stays and
                        // the close closes it. State.Closed stays as a check because a completed
                        // whole-consumer unsubscribe closes the parent without taking a close
                        // snapshot.
                        // A reused child never escapes: it was published before this task ran, so
                        // any close snapshot taken since then includes it.
                        consumers.remove(internalTopicName, consumer);
                        consumer.closeAsync();
                        allTopicPartitionsNumber.decrementAndGet();
                        createdFuture.completeExceptionally(
                                new PulsarClientException.AlreadyClosedException(
                                        "Topics Consumer was already closed"));
                        return;
                    }
                    // Reconcile after compute publishes the child, without holding a map lock together with pauseMutex.
                    synchronizeConsumerPauseState(consumer);
                    createdFuture.complete(consumer);
                } catch (Throwable t) {
                    createdFuture.completeExceptionally(t);
                } finally {
                    // The child is published (or the task failed): the close wait ends here,
                    // independently of the broker's subscribe reply.
                    if (publication != null) {
                        completePublication(publication);
                    }
                }
            });
        } catch (RejectedExecutionException e) {
            // The client shut the executor down: fail instead of leaving the returned future
            // hanging, and release the reservation no child will ever claim.
            allTopicPartitionsNumber.decrementAndGet();
            createdFuture.completeExceptionally(e);
            if (publication != null) {
                completePublication(publication);
            }
        }
        // Only start receiving for a newly created child once the caller confirms all children
        // of this partition update are published; a reused child already receives.
        return createdFuture.thenCompose(consumer -> {
            CompletableFuture<Consumer<T>> subscribeFuture = consumer.subscribeFuture();
            if (childrenPublished != null && created.get()) {
                return subscribeFuture.thenCombine(childrenPublished, (subscribedConsumer, ignored) -> {
                    if (consumers.get(internalTopicName) == consumer) {
                        startReceivingMessages(Collections.singletonList(consumer));
                    }
                    return subscribedConsumer;
                });
            }
            return subscribeFuture;
        });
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
