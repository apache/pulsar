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
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.apache.pulsar.common.protocol.Commands.hasChecksum;
import static org.apache.pulsar.common.protocol.Commands.serializeWithSize;
import static org.apache.pulsar.common.util.Runnables.catchingAndLoggingThrowables;
import static org.apache.pulsar.common.util.SafeCollectionUtils.longArrayToList;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ComparisonChain;
import com.google.common.collect.Iterables;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import com.scurrilous.circe.checksum.Crc32cIntChecksum;
import io.github.merlimat.slog.Logger;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.Recycler;
import io.netty.util.Recycler.Handle;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.Timeout;
import io.netty.util.concurrent.FastThreadLocal;
import io.opentelemetry.api.common.Attributes;
import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.AccessLevel;
import lombok.Getter;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.DeadLetterProducerBuilderContext;
import org.apache.pulsar.client.api.DeadLetterProducerBuilderCustomizer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageCrypto;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.MessagePayload;
import org.apache.pulsar.client.api.MessagePayloadContext;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.PulsarClientException.TopicDoesNotExistException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.BatchMessageIdImpl.DiscardedBatchIndexes;
import org.apache.pulsar.client.impl.UnAckedMessageTracker.RedeliverySet;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.crypto.MessageCryptoBc;
import org.apache.pulsar.client.impl.metrics.Counter;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.metrics.Unit;
import org.apache.pulsar.client.impl.metrics.UpDownCounter;
import org.apache.pulsar.client.impl.schema.AutoConsumeSchema;
import org.apache.pulsar.client.impl.schema.AutoProduceBytesSchema;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.client.util.RetryMessageUtil;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.common.api.EncryptionContext.EncryptionKey;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.BrokerEntryMetadata;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.apache.pulsar.common.api.proto.CommandAck.ValidationError;
import org.apache.pulsar.common.api.proto.CommandMessage;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.CompressionType;
import org.apache.pulsar.common.api.proto.EncryptionKeys;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.compression.CompressionCodec;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.CompletableFutureCancellationHandler;
import org.apache.pulsar.common.util.DirectMemoryUtils;
import org.apache.pulsar.common.util.ExceptionHandler;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.LongArrayAckSets;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.apache.pulsar.common.util.collections.ConcurrentBitSet;
import org.apache.pulsar.common.util.collections.GrowableArrayBlockingQueue;

public class ConsumerImpl<T> extends ConsumerBase<T> implements ConnectionHandler.Connection {
    private static final Logger LOG = Logger.get(ConsumerImpl.class);
    protected final Logger log;

    private static final long[] EMPTY_ACK_SET = new long[0];
    private static final int MAX_REDELIVER_UNACKNOWLEDGED = 1000;
    private static final String COMPACTION_SUBSCRIPTION = "__compaction";

    final long consumerId;

    // Number of messages that have delivered to the application. Every once in a while, this number will be sent to the
    // broker to notify that we are ready to get (and store in the incoming messages queue) more messages
    @SuppressWarnings("rawtypes")
    private static final AtomicIntegerFieldUpdater<ConsumerImpl> AVAILABLE_PERMITS_UPDATER = AtomicIntegerFieldUpdater
            .newUpdater(ConsumerImpl.class, "availablePermits");
    @SuppressWarnings("unused")
    private volatile int availablePermits = 0;

    // Guarded by this. A redelivery during unsubscribe can discard zero messages and still need a broker command.
    private int pendingRedeliveryPermits = -1;

    private final AtomicBoolean parentReceiveLoopStarted = new AtomicBoolean();

    // Never acquire this or incomingQueueLock while holding receiverQueuePermitLock: memory-triggered resizes
    // can run while incomingQueueLock is held, whereas redelivery acquires this before incomingQueueLock.
    private final Object receiverQueuePermitLock = new Object();
    // Guarded by receiverQueuePermitLock.
    private ReceiverQueuePermitPhase receiverQueuePermitPhase = ReceiverQueuePermitPhase.SUBSCRIBING;

    private enum ReceiverQueuePermitPhase {
        SUBSCRIBING,
        AWAITING_INITIAL_PERMITS,
        INITIALIZED
    }

    protected volatile MessageId lastDequeuedMessageId = MessageId.earliest;
    private volatile MessageId lastMessageIdInBroker = MessageId.earliest;

    private final long lookupDeadline;
    private final long maxMessageUncompressedSize;

    @SuppressWarnings("rawtypes")
    private static final AtomicLongFieldUpdater<ConsumerImpl> SUBSCRIBE_DEADLINE_UPDATER = AtomicLongFieldUpdater
            .newUpdater(ConsumerImpl.class, "subscribeDeadline");
    @SuppressWarnings("unused")
    private volatile long subscribeDeadline = 0; // gets set on first successful connection

    private final int partitionIndex;
    private final boolean hasParentConsumer;
    private final boolean parentConsumerHasListener;

    private final AcknowledgmentsGroupingTracker acknowledgmentsGroupingTracker;
    private final NegativeAcksTracker negativeAcksTracker;

    protected final ConsumerStatsRecorder stats;
    @Getter(AccessLevel.PACKAGE)
    private final int priorityLevel;
    private final SubscriptionMode subscriptionMode;
    private volatile MessageIdAdv startMessageId;
    // Set when the subscription restarts at the first chunk of an unread message to receive all of its chunks again
    private volatile ChunkReplay chunkReplay;
    // A position for creating a cursor, with no corresponding client-side filter. Guarded by this.
    private MessageIdAdv reconnectPosition;

    private volatile MessageIdAdv seekMessageId;
    @VisibleForTesting
    final AtomicReference<SeekStatus> seekStatus;
    private volatile CompletableFuture<Void> seekFuture;
    // The number of seeks that the broker confirmed. Updated on the connection's thread, which receives the messages in
    // order with the seek response: each message records the count when it arrives, so a message that arrived before
    // a seek can be told apart from one that arrived after it, wherever it is when the seek completes.
    private final AtomicLong seekCount = new AtomicLong();
    private volatile long seekCountAtLastDelivery = -1;

    private final MessageIdAdv initialStartMessageId;

    private final long startMessageRollbackDurationInSec;

    private volatile boolean hasReachedEndOfTopic;

    private final MessageCrypto<?, ?> msgCrypto;

    private final Map<String, String> metadata;

    private final boolean readCompacted;
    private final boolean resetIncludeHead;

    private final SubscriptionInitialPosition subscriptionInitialPosition;
    private final ConnectionHandler connectionHandler;

    private final TopicName topicName;
    private final String topicNameWithoutPartition;

    private final Map<MessageIdAdv, List<MessageImpl<T>>> possibleSendToDeadLetterTopicMessages;
    private final Map<MessageIdAdv, CompletableFuture<Boolean>> deadLetterSendsInProgress = new ConcurrentHashMap<>();

    private final DeadLetterPolicy deadLetterPolicy;

    private volatile ProducerAttempt deadLetterProducer;
    private volatile int deadLetterProducerFailureCount;
    private volatile ProducerAttempt retryLetterProducer;
    private volatile int retryLetterProducerFailureCount;
    private volatile boolean producerCreationClosed;
    private final ReadWriteLock createProducerLock = new ReentrantReadWriteLock();

    protected volatile boolean paused;

    protected Map<String, ChunkedMessageCtx> chunkedMessagesMap = new ConcurrentHashMap<>();
    @VisibleForTesting
    int pendingChunkedMessageCount = 0;
    // Serializes all chunked-message bookkeeping. The receive/assembly path (processMessageChunk and
    // removeOldestPendingChunkedMessage, on the Netty IO thread) and the eviction/expiry path
    // (removeExpireIncompleteChunkedMessages, on the internalPinnedExecutor) both mutate the same ChunkedMessageCtx,
    // its buffer and pendingChunkedMessageCount; without this lock they can race (use-after-free / double-recycle).
    // No application code runs under it: acks decided inside are collected and issued after it is released (see
    // acknowledgeChunkedMessageIds), and decompression of a completed message happens outside it as well.
    private final Object chunkedMessageLock = new Object();
    protected long expireTimeOfIncompleteChunkedMessageMillis = 0;
    @VisibleForTesting
    final AtomicBoolean expireChunkMessageTaskScheduled = new AtomicBoolean(false);
    private final int maxPendingChunkedMessage;
    // if queue size is reasonable (most of the time equal to number of producers try to publish messages concurrently
    // on the topic) then it guards against broken chunked message which was not fully published
    private final boolean autoAckOldestChunkedMessageOnQueueFull;
    // it will be used to manage N outstanding chunked message buffers
    @VisibleForTesting
    final BlockingQueue<String> pendingChunkedMessageUuidQueue;

    @VisibleForTesting
    int getPendingChunkedMessageUuidQueueSizeForTest() {
        return pendingChunkedMessageUuidQueue.size();
    }

    private final boolean createTopicIfDoesNotExist;
    private final boolean poolMessages;

    private final Counter messagesReceivedCounter;
    private final Counter bytesReceivedCounter;
    private final UpDownCounter messagesPrefetchedGauge;
    private final UpDownCounter bytesPrefetchedGauge;
    private final Counter consumersOpenedCounter;
    private final Counter consumersClosedCounter;
    private final Counter consumerAcksCounter;
    private final Counter consumerNacksCounter;

    private final Counter consumerDlqMessagesCounter;

    // Guarded by this. Incomplete while an unsubscribe waits for the broker's answer. The state is Closing during that
    // time, but unlike in a close, the consumer goes back to Ready if the broker rejects the unsubscribe.
    private CompletableFuture<Void> unsubscribeAnswered = CompletableFuture.completedFuture(null);

    private final AtomicReference<ClientCnx> clientCnxUsedForConsumerRegistration = new AtomicReference<>();
    private final AtomicInteger previousExceptionCount = new AtomicInteger();
    private volatile boolean hasSoughtByTimestamp = false;
    // This field will be set after the state becomes Failed, then the following operations will fail immediately
    private volatile Throwable failReason = null;

    static <T> ConsumerImpl<T> newConsumerImpl(PulsarClientImpl client,
                                               String topic,
                                               ConsumerConfigurationData<T> conf,
                                               ExecutorProvider executorProvider,
                                               int partitionIndex,
                                               boolean hasParentConsumer,
                                               CompletableFuture<Consumer<T>> subscribeFuture,
                                               MessageId startMessageId,
                                               Schema<T> schema,
                                               ConsumerInterceptors<T> interceptors,
                                               boolean createTopicIfDoesNotExist) {
        return newConsumerImpl(client, topic, conf, executorProvider, partitionIndex, hasParentConsumer, false,
                subscribeFuture, startMessageId, schema, interceptors, createTopicIfDoesNotExist, 0);
    }

    static <T> ConsumerImpl<T> newConsumerImpl(PulsarClientImpl client,
                                               String topic,
                                               ConsumerConfigurationData<T> conf,
                                               ExecutorProvider executorProvider,
                                               int partitionIndex,
                                               boolean hasParentConsumer,
                                               boolean parentConsumerHasListener,
                                               CompletableFuture<Consumer<T>> subscribeFuture,
                                               MessageId startMessageId,
                                               Schema<T> schema,
                                               ConsumerInterceptors<T> interceptors,
                                               boolean createTopicIfDoesNotExist,
                                               long startMessageRollbackDurationInSec) {
        return newConsumerImpl(client, topic, conf, executorProvider, partitionIndex, hasParentConsumer,
                parentConsumerHasListener, subscribeFuture, startMessageId, schema, interceptors,
                createTopicIfDoesNotExist, startMessageRollbackDurationInSec, null);
    }

    static <T> ConsumerImpl<T> newConsumerImpl(PulsarClientImpl client,
                                               String topic,
                                               ConsumerConfigurationData<T> conf,
                                               ExecutorProvider executorProvider,
                                               int partitionIndex,
                                               boolean hasParentConsumer,
                                               boolean parentConsumerHasListener,
                                               CompletableFuture<Consumer<T>> subscribeFuture,
                                               MessageId startMessageId,
                                               Schema<T> schema,
                                               ConsumerInterceptors<T> interceptors,
                                               boolean createTopicIfDoesNotExist,
                                               long startMessageRollbackDurationInSec,
                                               String parentConsumerInstanceId) {
        if (conf.getReceiverQueueSize() == 0) {
            return new ZeroQueueConsumerImpl<>(client, topic, conf, executorProvider, partitionIndex, hasParentConsumer,
                    subscribeFuture,
                    startMessageId, schema, interceptors,
                    createTopicIfDoesNotExist, parentConsumerInstanceId);
        } else {
            return new ConsumerImpl<>(client, topic, conf, executorProvider, partitionIndex, hasParentConsumer,
                    parentConsumerHasListener,
                    subscribeFuture, startMessageId,
                    startMessageRollbackDurationInSec /* rollback time in sec to start msgId */,
                    schema, interceptors, createTopicIfDoesNotExist, parentConsumerInstanceId);
        }
    }

    protected ConsumerImpl(PulsarClientImpl client, String topic, ConsumerConfigurationData<T> conf,
                           ExecutorProvider executorProvider, int partitionIndex, boolean hasParentConsumer,
                           boolean parentConsumerHasListener, CompletableFuture<Consumer<T>> subscribeFuture,
                           MessageId startMessageId,
                           long startMessageRollbackDurationInSec, Schema<T> schema,
                           ConsumerInterceptors<T> interceptors,
                           boolean createTopicIfDoesNotExist) {
        this(client, topic, conf, executorProvider, partitionIndex, hasParentConsumer, parentConsumerHasListener,
                subscribeFuture, startMessageId, startMessageRollbackDurationInSec, schema, interceptors,
                createTopicIfDoesNotExist, null);
    }

    protected ConsumerImpl(PulsarClientImpl client, String topic, ConsumerConfigurationData<T> conf,
                           ExecutorProvider executorProvider, int partitionIndex, boolean hasParentConsumer,
                           boolean parentConsumerHasListener, CompletableFuture<Consumer<T>> subscribeFuture,
                           MessageId startMessageId,
                           long startMessageRollbackDurationInSec, Schema<T> schema,
                           ConsumerInterceptors<T> interceptors,
                           boolean createTopicIfDoesNotExist, String parentConsumerInstanceId) {
        super(client, topic, conf, conf.getReceiverQueueSize(), executorProvider, subscribeFuture, schema,
                interceptors, parentConsumerInstanceId);
        this.consumerId = client.newConsumerId();
        this.log = LOG.with()
                .attr("topic", topic)
                .attr("subscription", subscription)
                .attr("consumerName", consumerName)
                .attr("consumerId", () -> consumerId)
                .attr("channel", () -> {
                    ClientCnx c = cnx();
                    return c != null ? c.ctx().channel() : null;
                })
                .build();

        TopicName topicName = TopicName.get(topic);
        if (!topicName.isPersistent() && conf.getSubscriptionMode().equals(SubscriptionMode.Durable)) {
            conf.setSubscriptionMode(SubscriptionMode.NonDurable);
            log.warn("Cannot create a [Durable] subscription for a"
                            + " NonPersistentTopic, will use [NonDurable]"
                            + " to subscribe");
        }
        this.subscriptionMode = conf.getSubscriptionMode();
        if (startMessageId != null) {
            MessageIdAdv firstChunkMessageId = ((MessageIdAdv) startMessageId).getFirstChunkMessageId();
            if (conf.isResetIncludeHead() && firstChunkMessageId != null) {
                // The chunk message id's ledger id and entry id are the last chunk's ledger id and entry id, when
                // startMessageIdInclusive() is enabled, we need to start from the first chunk's message id
                this.startMessageId = firstChunkMessageId;
            } else {
                this.startMessageId = (MessageIdAdv) startMessageId;
            }
        }
        this.initialStartMessageId = this.startMessageId;
        this.startMessageRollbackDurationInSec = startMessageRollbackDurationInSec;
        AVAILABLE_PERMITS_UPDATER.set(this, 0);
        this.lookupDeadline = System.currentTimeMillis() + client.getConfiguration().getLookupTimeoutMs();
        this.maxMessageUncompressedSize = resolveMaxMessageUncompressedSize(client.getConfiguration(),
                DirectMemoryUtils.jvmMaxDirectMemory());
        this.partitionIndex = partitionIndex;
        this.hasParentConsumer = hasParentConsumer;
        this.parentConsumerHasListener = parentConsumerHasListener;
        this.priorityLevel = conf.getMatchingTopicConfiguration(topic).getPriorityLevel();
        this.readCompacted = conf.isReadCompacted();
        this.subscriptionInitialPosition = conf.getSubscriptionInitialPosition();
        this.negativeAcksTracker = new NegativeAcksTracker(this, conf);
        this.resetIncludeHead = conf.isResetIncludeHead();
        this.createTopicIfDoesNotExist = createTopicIfDoesNotExist;
        this.maxPendingChunkedMessage = conf.getMaxPendingChunkedMessage();
        this.pendingChunkedMessageUuidQueue = new GrowableArrayBlockingQueue<>();
        this.expireTimeOfIncompleteChunkedMessageMillis = conf.getExpireTimeOfIncompleteChunkedMessageMillis();
        this.autoAckOldestChunkedMessageOnQueueFull = conf.isAutoAckOldestChunkedMessageOnQueueFull();
        this.poolMessages = conf.isPoolMessages();
        this.paused = conf.isStartPaused();

        if (client.getConfiguration().getStatsIntervalSeconds() > 0) {
            stats = new ConsumerStatsRecorderImpl(client, conf, this);
        } else {
            stats = ConsumerStatsDisabled.INSTANCE;
        }

        seekStatus = new AtomicReference<>(SeekStatus.NOT_STARTED);

        // Create msgCrypto if not created already
        if (conf.getCryptoKeyReader() != null) {
            if (conf.getMessageCrypto() != null) {
                this.msgCrypto = conf.getMessageCrypto();
            } else {
                // default to use MessageCryptoBc;
                MessageCrypto<?, ?> msgCryptoBc;
                try {
                    msgCryptoBc = new MessageCryptoBc(
                            String.format("[%s] [%s]", topic, subscription),
                            false);
                } catch (Exception e) {
                    log.error().exception(e).log("MessageCryptoBc may not be included in the jar");
                    msgCryptoBc = null;
                }
                this.msgCrypto = msgCryptoBc;
            }
        } else {
            this.msgCrypto = null;
        }

        if (conf.getProperties().isEmpty()) {
            metadata = Collections.emptyMap();
        } else {
            metadata = Collections.unmodifiableMap(new HashMap<>(conf.getProperties()));
        }

        this.connectionHandler = new ConnectionHandler(this,
                Backoff.builder()
                        .initialDelay(Duration.ofNanos(client.getConfiguration()
                                .getInitialBackoffIntervalNanos()))
                        .maxBackoff(Duration.ofNanos(client.getConfiguration().getMaxBackoffIntervalNanos()))
                        .build(),
                this);

        this.topicName = TopicName.get(topic);
        if (this.topicName.isPersistent()) {
            this.acknowledgmentsGroupingTracker =
                    new PersistentAcknowledgmentsGroupingTracker(this, conf, client.eventLoopGroup());
        } else {
            this.acknowledgmentsGroupingTracker =
                    NonPersistentAcknowledgmentGroupingTracker.of();
            if (conf.getAckTimeoutMillis() > 0) {
                log.warn().attr("topic", topic).attr("ackTimeoutMillis", conf.getAckTimeoutMillis())
                        .log("Ignoring the configured ack timeout: a non-persistent topic keeps nothing to"
                                + " replay, so unacknowledged messages can never be redelivered");
            }
        }

        if (conf.getDeadLetterPolicy() != null) {
            possibleSendToDeadLetterTopicMessages = new ConcurrentHashMap<>();
            if (StringUtils.isNotBlank(conf.getDeadLetterPolicy().getDeadLetterTopic())) {
                this.deadLetterPolicy = DeadLetterPolicy.builder()
                        .maxRedeliverCount(conf.getDeadLetterPolicy().getMaxRedeliverCount())
                        .deadLetterTopic(conf.getDeadLetterPolicy().getDeadLetterTopic())
                        .build();
            } else {
                this.deadLetterPolicy = DeadLetterPolicy.builder()
                        .maxRedeliverCount(conf.getDeadLetterPolicy().getMaxRedeliverCount())
                        .deadLetterTopic(RetryMessageUtil.getDLQTopic(topic, subscription))
                        .build();
            }
            if (StringUtils.isNotBlank(conf.getDeadLetterPolicy().getRetryLetterTopic())) {
                this.deadLetterPolicy.setRetryLetterTopic(conf.getDeadLetterPolicy().getRetryLetterTopic());
            } else {
                this.deadLetterPolicy.setRetryLetterTopic(RetryMessageUtil.getRetryTopic(topic, subscription));
            }
            if (StringUtils.isNotBlank(conf.getDeadLetterPolicy().getInitialSubscriptionName())) {
                this.deadLetterPolicy.setInitialSubscriptionName(
                        conf.getDeadLetterPolicy().getInitialSubscriptionName());
            }
            this.deadLetterPolicy.setRetryLetterProducerBuilderCustomizer(
                    conf.getDeadLetterPolicy().getRetryLetterProducerBuilderCustomizer());
            this.deadLetterPolicy.setDeadLetterProducerBuilderCustomizer(
                    conf.getDeadLetterPolicy().getDeadLetterProducerBuilderCustomizer());
        } else {
            deadLetterPolicy = null;
            possibleSendToDeadLetterTopicMessages = null;
        }

        topicNameWithoutPartition = topicName.getPartitionedTopicName();

        InstrumentProvider ip = client.instrumentProvider();
        Attributes attrs = Attributes.builder().put("pulsar.subscription", subscription).build();
        consumersOpenedCounter = ip.newCounter("pulsar.client.consumer.opened", Unit.Sessions,
                "The number of consumer sessions opened", topic, attrs);
        consumersClosedCounter = ip.newCounter("pulsar.client.consumer.closed", Unit.Sessions,
                "The number of consumer sessions closed", topic, attrs);
        messagesReceivedCounter = ip.newCounter("pulsar.client.consumer.message.received.count", Unit.Messages,
                "The number of messages explicitly received by the consumer application", topic, attrs);
        bytesReceivedCounter = ip.newCounter("pulsar.client.consumer.message.received.size", Unit.Bytes,
                "The number of bytes explicitly received by the consumer application", topic, attrs);
        messagesPrefetchedGauge = ip.newUpDownCounter("pulsar.client.consumer.receive_queue.count", Unit.Messages,
                "The number of messages currently sitting in the consumer receive queue", topic, attrs);
        bytesPrefetchedGauge = ip.newUpDownCounter("pulsar.client.consumer.receive_queue.size", Unit.Bytes,
                "The total size in bytes of messages currently sitting in the consumer receive queue", topic, attrs);

        consumerAcksCounter = ip.newCounter("pulsar.client.consumer.message.ack", Unit.Messages,
                "The number of acknowledged messages", topic, attrs);
        consumerNacksCounter = ip.newCounter("pulsar.client.consumer.message.nack", Unit.Messages,
                "The number of negatively acknowledged messages", topic, attrs);
        consumerDlqMessagesCounter = ip.newCounter("pulsar.client.consumer.message.dlq", Unit.Messages,
                "The number of messages sent to DLQ", topic, attrs);
        grabCnx();

        consumersOpenedCounter.increment();
    }

    public ConnectionHandler getConnectionHandler() {
        return connectionHandler;
    }

    @Override
    public UnAckedMessageTracker getUnAckedMessageTracker() {
        return unAckedMessageTracker;
    }

    @VisibleForTesting
    NegativeAcksTracker getNegativeAcksTracker() {
        return negativeAcksTracker;
    }

    @VisibleForTesting
    AcknowledgmentsGroupingTracker getAcknowledgmentsGroupingTracker() {
        return acknowledgmentsGroupingTracker;
    }

    @Override
    public CompletableFuture<Void> unsubscribeAsync(boolean force) {
        final ClientCnx cnx;
        final long cnxEpoch;
        final CompletableFuture<Void> answered = new CompletableFuture<>();
        synchronized (this) {
            if (getState() == State.Closing || getState() == State.Closed) {
                return FutureUtil
                        .failedFuture(new PulsarClientException.AlreadyClosedException("Consumer was already closed"));
            }
            cnx = cnx();
            if (!isConnected(cnx)) {
                return FutureUtil.failedFuture(new PulsarClientException.NotConnectedException(
                        String.format("The client is not connected to the broker when unsubscribing the "
                                + "subscription %s of the topic %s", subscription, topicName.toString())));
            }
            setState(State.Closing);
            unsubscribeAnswered = answered;
            cnxEpoch = connectionHandler.getEpoch();
        }
        final CompletableFuture<Void> unsubscribeFuture = new CompletableFuture<>();
        long requestId = client.newRequestId();
        ByteBuf unsubscribe = Commands.newUnsubscribe(consumerId, requestId, force);
        cnx.sendRequestWithId(unsubscribe, requestId).thenRun(() -> {
            closeConsumerTasks();
            deregisterFromClientCnx();
            client.cleanupConsumer(this);
            log.info("Successfully unsubscribed from topic");
            setState(State.Closed);
            closeInterceptors();
            // Before the application's callbacks, because one of them may wait for a close
            answered.complete(null);
            // fail all pending-receive futures to notify application, as the close path does
            CompletableFuture.allOf(failPendingReceive(), closeDeadLetterAndRetryProducers())
                    .whenComplete((ignored, ex) -> unsubscribeFuture.complete(null));
        }).exceptionally(e -> {
            log.error().exceptionMessage(e.getCause())
                    .log("Failed to unsubscribe");
            synchronized (ConsumerImpl.this) {
                if (getState() == State.Closing) {
                    int discarded = pendingRedeliveryPermits;
                    pendingRedeliveryPermits = -1;
                    setState(State.Ready);
                    // A waiting close may have terminated the queue, or a new connection may have replaced this one.
                    if (!incomingMessages.isTerminated()
                            && !connectionHandler.isSupersededAttempt(cnx, cnxEpoch)) {
                        // No resubscribe will send the current epoch. Request redelivery before returning permits.
                        if (discarded >= 0) {
                            cnx.ctx().writeAndFlush(Commands.newRedeliverUnacknowledgedMessages(
                                    consumerId, CONSUMER_EPOCH.get(this)), cnx.ctx().voidPromise());
                            addAvailablePermits(discarded);
                        }
                        // Also return credits deferred by listener completion or resume().
                        flushAvailablePermitsToBroker(cnx);
                    }
                }
            }
            // Let a waiting close run before the application's callbacks, because one of them may unsubscribe again
            answered.complete(null);
            unsubscribeFuture.completeExceptionally(
                    PulsarClientException.wrap(e.getCause(),
                            String.format("Failed to unsubscribe the subscription %s of topic %s",
                                    subscription, topicName.toString())));
            return null;
        }).whenComplete((ignore, ex) -> answered.complete(null));
        return unsubscribeFuture;
    }

    @Override
    public int minReceiverQueueSize() {
        int size = INITIAL_RECEIVER_QUEUE_SIZE;
        if (batchReceivePolicy.getMaxNumMessages() > 0) {
            // consumerImpl may store (half-1) permits locally.
            size = Math.max(size, 2 * batchReceivePolicy.getMaxNumMessages() - 2);
        }
        return Math.min(size, maxReceiverQueueSize);
    }

    @Override
    protected Message<T> internalReceive() throws PulsarClientException {
        Message<T> message;
        try {
            if (incomingMessages.isEmpty()) {
                expectMoreIncomingMessages();
            }
            while (true) {
                message = incomingMessages.takeWithTerminationSignal();
                if (message == null) {
                    // The queue was terminated by close(), the thread was not interrupted: leave its interrupt flag
                    // alone.
                    stats.incrementNumReceiveFailed();
                    throw new PulsarClientException(new InterruptedException("Queue is terminated"));
                }
                if (!discardStaleQueuedMessage(message)) {
                    break;
                }
            }
            messageProcessed(message);
            return beforeConsume(message);
        } catch (InterruptedException e) {
            ExceptionHandler.handleInterruptedException(e);
            stats.incrementNumReceiveFailed();
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    protected CompletableFuture<Message<T>> internalReceiveAsync() {
        CompletableFutureCancellationHandler cancellationHandler = new CompletableFutureCancellationHandler();
        CompletableFuture<Message<T>> result = cancellationHandler.createFuture();
        internalPinnedExecutor.execute(() -> {
            Message<T> message;
            while ((message = incomingMessages.poll()) != null && discardStaleQueuedMessage(message)) {
                // Drop stale messages and keep looking for a valid one.
            }
            if (message == null) {
                expectMoreIncomingMessages();
                pendingReceives.add(result);
                cancellationHandler.setCancelAction(() -> pendingReceives.remove(result));
            } else {
                messageProcessed(message);
                result.complete(beforeConsume(message));
            }
        });

        return result;
    }

    @Override
    protected Message<T> internalReceive(long timeout, TimeUnit unit) throws PulsarClientException {
        Message<T> message;
        try {
            if (incomingMessages.isEmpty()) {
                expectMoreIncomingMessages();
            }
            long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
            while ((message = incomingMessages.poll(Math.max(0L, deadlineNanos - System.nanoTime()),
                    TimeUnit.NANOSECONDS)) != null) {
                if (!discardStaleQueuedMessage(message)) {
                    break;
                }
            }
            if (message == null) {
                return null;
            }
            messageProcessed(message);
            message = listener == null ? beforeConsume(message) : message;
            return message;
        } catch (InterruptedException e) {
            ExceptionHandler.handleInterruptedException(e);
            State state = getState();
            if (state != State.Closing && state != State.Closed) {
                stats.incrementNumReceiveFailed();
                throw PulsarClientException.unwrap(e);
            } else {
                return null;
            }
        }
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
                flushBatchReceivePermits();
                triggerBatchReceiveTimeoutTask();
                cancellationHandler.setCancelAction(() -> pendingBatchReceives.remove(opBatchReceive));
            }
        });
        return result;
    }

    @Override
    protected CompletableFuture<Void> doAcknowledge(MessageId messageId, AckType ackType,
                                                    Map<String, Long> properties,
                                                    TransactionImpl txn) {
        consumerAcksCounter.increment();

        if (getState() != State.Ready && getState() != State.Connecting) {
            stats.incrementNumAcksFailed();
            PulsarClientException exception = new PulsarClientException("Consumer not ready. State: " + getState());
            if (AckType.Individual.equals(ackType)) {
                onAcknowledge(messageId, exception);
            } else if (AckType.Cumulative.equals(ackType)) {
                onAcknowledgeCumulative(messageId, exception);
            }
            return FutureUtil.failedFuture(exception);
        }

        if (txn != null) {
            List<DeadLetterAcknowledgment> deadLetterAcknowledgments =
                    prepareDeadLetterAcknowledgments(Collections.singletonList(messageId), ackType);
            CompletableFuture<Void> ackFuture = doTransactionAcknowledgeForResponse(messageId, ackType, null,
                    properties, txn);
            return registerTransactionCommitCleanup(txn, ackFuture, ackType,
                    Collections.singletonList(messageId), deadLetterAcknowledgments);
        }
        return acknowledgmentsGroupingTracker.addAcknowledgment(messageId, ackType, properties);
    }

    @Override
    protected CompletableFuture<Void> doAcknowledge(List<MessageId> messageIdList, AckType ackType,
                                                    Map<String, Long> properties, TransactionImpl txn) {
        consumerAcksCounter.increment();

        if (getState() != State.Ready && getState() != State.Connecting) {
            stats.incrementNumAcksFailed();
            PulsarClientException exception = new PulsarClientException("Consumer not ready. State: " + getState());
            if (AckType.Individual.equals(ackType)) {
                onAcknowledge(messageIdList, exception);
            } else if (AckType.Cumulative.equals(ackType)) {
                onAcknowledgeCumulative(messageIdList, exception);
            }
            return FutureUtil.failedFuture(exception);
        }
        if (txn != null) {
            List<DeadLetterAcknowledgment> deadLetterAcknowledgments =
                    prepareDeadLetterAcknowledgments(messageIdList, ackType);
            CompletableFuture<Void> ackFuture = doTransactionAcknowledgeForResponse(messageIdList, ackType,
                    properties, txn);
            return registerTransactionCommitCleanup(txn, ackFuture, ackType, messageIdList, deadLetterAcknowledgments);
        } else {
            return this.acknowledgmentsGroupingTracker.addListAcknowledgment(messageIdList, ackType, properties);
        }
    }

    private record DeadLetterAcknowledgment(MessageIdAdv entryId, Set<MessageIdAdv> candidateIds) {
    }

    private List<DeadLetterAcknowledgment> prepareDeadLetterAcknowledgments(List<MessageId> messageIds,
                                                                           AckType ackType) {
        if (possibleSendToDeadLetterTopicMessages == null || possibleSendToDeadLetterTopicMessages.isEmpty()
                || ackType != AckType.Individual) {
            return Collections.emptyList();
        }
        Map<MessageIdAdv, Set<Integer>> acknowledgedIndexes = new HashMap<>();
        for (MessageId messageId : messageIds) {
            MessageIdAdv acknowledgedId = (MessageIdAdv) messageId;
            MessageIdAdv entryId = MessageIdAdvUtils.discardBatch(acknowledgedId);
            if (possibleSendToDeadLetterTopicMessages.containsKey(entryId)) {
                acknowledgedIndexes.computeIfAbsent(entryId, ignored -> new HashSet<>())
                        .add(MessageIdAdvUtils.isBatch(acknowledgedId) ? acknowledgedId.getBatchIndex() : -1);
            }
        }
        List<DeadLetterAcknowledgment> acknowledgments = new ArrayList<>(acknowledgedIndexes.size());
        for (Map.Entry<MessageIdAdv, Set<Integer>> acknowledgment : acknowledgedIndexes.entrySet()) {
            MessageIdAdv entryId = acknowledgment.getKey();
            List<MessageImpl<T>> candidates = possibleSendToDeadLetterTopicMessages.get(entryId);
            if (candidates == null) {
                continue;
            }
            // IDs identify this delivery without retaining its payloads. A later delivery creates different IDs.
            Set<MessageIdAdv> candidateIds = Collections.newSetFromMap(new IdentityHashMap<>());
            for (MessageImpl<T> candidate : candidates) {
                MessageIdAdv candidateId = (MessageIdAdv) candidate.getMessageId();
                if (acknowledgment.getValue().contains(-1)
                        || acknowledgment.getValue().contains(candidateId.getBatchIndex())) {
                    candidateIds.add(candidateId);
                }
            }
            if (!candidateIds.isEmpty()) {
                acknowledgments.add(new DeadLetterAcknowledgment(entryId, candidateIds));
            }
        }
        return acknowledgments;
    }

    private static List<MessageIdAdv> collectBatchIdsWithAckSet(List<MessageId> messageIds) {
        List<MessageIdAdv> batchIds = null;
        for (MessageId messageId : messageIds) {
            if (messageId instanceof MessageIdAdv messageIdAdv
                    && MessageIdAdvUtils.isBatch(messageIdAdv)
                    && messageIdAdv.getAckSet() != null) {
                if (batchIds == null) {
                    batchIds = new ArrayList<>(1);
                }
                batchIds.add(messageIdAdv);
            }
        }
        return batchIds != null ? batchIds : Collections.emptyList();
    }

    private CompletableFuture<Void> registerTransactionCommitCleanup(
            TransactionImpl txn, CompletableFuture<Void> ackFuture, AckType ackType,
            List<MessageId> messageIds, List<DeadLetterAcknowledgment> acknowledgments) {
        List<MessageIdAdv> batchIds = collectBatchIdsWithAckSet(messageIds);
        if (acknowledgments.isEmpty() && batchIds.isEmpty()) {
            return ackFuture;
        }
        boolean individual = ackType == AckType.Individual;
        // ConsumerBase registers this dependent future as the ACK operation: commit cannot overtake registration.
        return ackFuture.thenRun(() -> txn.registerCommitAction(() -> {
            for (MessageIdAdv batchId : batchIds) {
                completeCommittedBatchAck(batchId, individual);
            }
            for (DeadLetterAcknowledgment acknowledgment : acknowledgments) {
                for (MessageIdAdv candidateId : acknowledgment.candidateIds()) {
                    // A pending DLQ operation may already have captured the old candidate list.
                    MessageIdAdvUtils.acknowledge(candidateId, true);
                }
                possibleSendToDeadLetterTopicMessages.computeIfPresent(acknowledgment.entryId(), (key, candidates) -> {
                    List<MessageImpl<T>> remaining = new ArrayList<>(candidates.size());
                    for (MessageImpl<T> candidate : candidates) {
                        if (!acknowledgment.candidateIds().contains(candidate.getMessageId())) {
                            remaining.add(candidate);
                        }
                    }
                    if (remaining.size() == candidates.size()) {
                        return candidates;
                    }
                    return remaining.isEmpty() ? null : remaining;
                });
            }
        }));
    }

    private void completeCommittedBatchAck(MessageIdAdv batchId, boolean individual) {
        BitSet ackSet = batchId.getAckSet();
        if (ackSet == null) {
            return;
        }
        DiscardedBatchIndexes discardedIndexes = BatchMessageIdImpl.discardedIndexesOf(batchId);
        boolean sendDeferredOrdinaryAck = false;
        boolean sendDeferredDiscard = false;
        synchronized (ackSet) {
            boolean wasEmpty = ackSet.isEmpty();
            if (individual) {
                ackSet.clear(batchId.getBatchIndex());
            } else {
                ackSet.clear(0, batchId.getBatchIndex() + 1);
            }
            if (!wasEmpty && ackSet.isEmpty() && discardedIndexes != null) {
                if (discardedIndexes.hasDeferredOrdinaryAck()) {
                    discardedIndexes.markEntryAcknowledged();
                    sendDeferredOrdinaryAck = true;
                } else {
                    BitSet unclaimedDiscarded = discardedIndexes.claimPending();
                    if (unclaimedDiscarded != null && !unclaimedDiscarded.isEmpty()) {
                        discardedIndexes.markEntryAcknowledged();
                        sendDeferredDiscard = true;
                    }
                }
            }
        }
        if (sendDeferredOrdinaryAck) {
            try {
                if (acknowledgmentsGroupingTracker instanceof PersistentAcknowledgmentsGroupingTracker tracker) {
                    tracker.acknowledgeDeferredBatchEntry(MessageIdAdvUtils.discardBatch(batchId),
                            batchId.getBatchSize());
                }
            } catch (Throwable t) {
                log.warn().attr("ledgerId", batchId.getLedgerId()).attr("entryId", batchId.getEntryId())
                        .exception(t).log("Failed to send deferred ordinary ACK after transaction commit");
            }
        } else if (sendDeferredDiscard) {
            sendDeferredDiscardAck(MessageIdAdvUtils.discardBatch(batchId));
        }
    }

    private void sendDeferredDiscardAck(MessageIdAdv entryId) {
        try {
            unAckedMessageTracker.remove(entryId);
            sendDiscardAck(entryId.getLedgerId(), entryId.getEntryId(), null, cnx(),
                    ValidationError.BatchDeSerializeError);
        } catch (Throwable t) {
            log.warn().attr("ledgerId", entryId.getLedgerId()).attr("entryId", entryId.getEntryId())
                    .exception(t).log("Failed to send deferred discard ACK after transaction completion");
        }
    }

    private static void copyMessageKeysIfNeeded(Message<?> message, TypedMessageBuilder<?> typedMessageBuilderNew) {
        if (message.hasKey()) {
            if (message.hasBase64EncodedKey()) {
                typedMessageBuilderNew.keyBytes(message.getKeyBytes());
            } else {
                typedMessageBuilderNew.key(message.getKey());
            }
        }
        if (message.hasOrderingKey()) {
            typedMessageBuilderNew.orderingKey(message.getOrderingKey());
        }
    }

    @SuppressWarnings("unchecked")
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

        if (getState() != State.Ready && getState() != State.Connecting) {
            stats.incrementNumAcksFailed();
            PulsarClientException exception = new PulsarClientException("Consumer not ready. State: " + getState());
            if (AckType.Individual.equals(ackType)) {
                onAcknowledge(messageId, exception);
            } else if (AckType.Cumulative.equals(ackType)) {
                onAcknowledgeCumulative(messageId, exception);
            }
            return FutureUtil.failedFuture(exception);
        }

        CompletableFuture<Void> result = new CompletableFuture<>();
        if (initRetryLetterProducerIfNeeded() != null) {
            try {
                MessageImpl<T> retryMessage = (MessageImpl<T>) getMessageImpl(message);
                String originMessageIdStr = message.getMessageId().toString();
                String originTopicNameStr = getOriginTopicNameStr(message);
                SortedMap<String, String> propertiesMap =
                        getPropertiesMap(message, originMessageIdStr, originTopicNameStr);
                if (customProperties != null) {
                    propertiesMap.putAll(customProperties);
                }
                int reconsumeTimes = 1;
                if (propertiesMap.containsKey(RetryMessageUtil.SYSTEM_PROPERTY_RECONSUMETIMES)) {
                    reconsumeTimes = Integer.parseInt(
                            propertiesMap.get(RetryMessageUtil.SYSTEM_PROPERTY_RECONSUMETIMES));
                    reconsumeTimes = reconsumeTimes + 1;
                }
                propertiesMap.put(RetryMessageUtil.SYSTEM_PROPERTY_RECONSUMETIMES, String.valueOf(reconsumeTimes));
                propertiesMap.put(RetryMessageUtil.SYSTEM_PROPERTY_DELAY_TIME,
                        String.valueOf(unit.toMillis(delayTime < 0 ? 0 : delayTime)));

                MessageId finalMessageId = messageId;
                if (reconsumeTimes > this.deadLetterPolicy.getMaxRedeliverCount()
                        && StringUtils.isNotBlank(deadLetterPolicy.getDeadLetterTopic())) {
                    initDeadLetterProducerIfNeeded().thenAcceptAsync(dlqProducer -> {
                        try {
                            TypedMessageBuilder<byte[]> typedMessageBuilderNew =
                                    dlqProducer.newMessage(
                                                    Schema.AUTO_PRODUCE_BYTES(retryMessage.getReaderSchema().get()))
                                            .value(retryMessage.getData())
                                            .properties(propertiesMap);
                            copyMessageKeysIfNeeded(message, typedMessageBuilderNew);
                            copyMessageEventTime(message, typedMessageBuilderNew);
                            typedMessageBuilderNew.sendAsync().thenAccept(msgId -> {
                                consumerDlqMessagesCounter.increment();

                                doAcknowledge(finalMessageId, ackType, Collections.emptyMap(), null).thenAccept(v -> {
                                    result.complete(null);
                                }).exceptionally(ex -> {
                                    result.completeExceptionally(ex);
                                    return null;
                                });
                            }).exceptionally(ex -> {
                                result.completeExceptionally(ex);
                                return null;
                            });
                        } catch (Exception e) {
                            result.completeExceptionally(e);
                        }
                    }, internalPinnedExecutor).exceptionally(ex -> {
                        result.completeExceptionally(ex);
                        return null;
                    });
                } else {
                    assert retryMessage != null;
                    initRetryLetterProducerIfNeeded().thenAcceptAsync(rtlProducer -> {
                        try {
                            TypedMessageBuilder<byte[]> typedMessageBuilderNew = rtlProducer
                                    .newMessage(Schema.AUTO_PRODUCE_BYTES(message.getReaderSchema().get()))
                                    .value(retryMessage.getData())
                                    .properties(propertiesMap);
                            if (delayTime > 0) {
                                typedMessageBuilderNew.deliverAfter(delayTime, unit);
                            }
                            copyMessageKeysIfNeeded(message, typedMessageBuilderNew);
                            copyMessageEventTime(message, typedMessageBuilderNew);
                            typedMessageBuilderNew.sendAsync()
                                    .thenCompose(
                                            __ -> doAcknowledge(finalMessageId, ackType, Collections.emptyMap(), null))
                                    .thenAccept(v -> {
                                        result.complete(null);
                                    })
                                    .exceptionally(ex -> {
                                        result.completeExceptionally(ex);
                                        return null;
                                    });
                        } catch (Exception e) {
                            result.completeExceptionally(e);
                        }
                    }, internalPinnedExecutor).exceptionally(ex -> {
                        result.completeExceptionally(ex);
                        return null;
                    });
                }
            } catch (Exception e) {
                result.completeExceptionally(e);
            }
        } else {
            result.completeExceptionally(new PulsarClientException("Retry letter producer is null."));
        }
        MessageId finalMessageId = messageId;
        result.exceptionally(ex -> {
            if (producerCreationClosed || getState() == State.Closing || getState() == State.Closed) {
                return null;
            }
            log.error().attr("retryLetterTopic", this.deadLetterPolicy.getRetryLetterTopic())
                    .attr("messageid", finalMessageId)
                    .exception(ex)
                    .log("Send to retry letter topic exception");
            Set<MessageId> messageIds = Collections.singleton(finalMessageId);
            unAckedMessageTracker.remove(finalMessageId);
            redeliverUnacknowledgedMessages(messageIds);
            return null;
        });
        return result;
    }

    @SuppressWarnings("deprecation")
    private SortedMap<String, String> getPropertiesMap(Message<?> message,
                                                       String originMessageIdStr,
                                                       String originTopicNameStr) {
        SortedMap<String, String> propertiesMap = new TreeMap<>();
        if (message.getProperties() != null) {
            propertiesMap.putAll(message.getProperties());
        }
        propertiesMap.putIfAbsent(RetryMessageUtil.SYSTEM_PROPERTY_REAL_TOPIC, originTopicNameStr);
        //Compatible with the old version, will be deleted in the future
        propertiesMap.putIfAbsent(RetryMessageUtil.SYSTEM_PROPERTY_ORIGIN_MESSAGE_ID, originMessageIdStr);
        propertiesMap.putIfAbsent(RetryMessageUtil.PROPERTY_ORIGIN_MESSAGE_ID, originMessageIdStr);
        propertiesMap.putIfAbsent(RetryMessageUtil.SYSTEM_PROPERTY_REAL_SUBSCRIPTION, subscription);
        return propertiesMap;
    }

    private String getOriginTopicNameStr(Message<?> message) {
        MessageId messageId = message.getMessageId();
        if (messageId instanceof TopicMessageId) {
            String topic = ((TopicMessageId) messageId).getOwnerTopic();
            int index = topic.lastIndexOf(TopicName.PARTITIONED_TOPIC_SUFFIX);
            if (index < 0) {
                return topic;
            } else {
                return topic.substring(0, index);
            }
        } else {
            return message.getTopicName();
        }
    }

    private MessageImpl<?> getMessageImpl(Message<?> message) {
        if (message instanceof TopicMessageImpl) {
            return (MessageImpl<?>) ((TopicMessageImpl<?>) message).getMessage();
        } else if (message instanceof MessageImpl) {
            return (MessageImpl<?>) message;
        }
        return null;
    }

    private static void copyMessageEventTime(Message<?> message,
                                             TypedMessageBuilder<byte[]> typedMessageBuilderNew) {
        typedMessageBuilderNew.eventTime(message.getEventTime());
    }

    @Override
    public void negativeAcknowledge(MessageId messageId) {
        consumerNacksCounter.increment();
        negativeAcksTracker.add(messageId);

        // Ensure the message is not redelivered for ack-timeout, since we did receive an "ack"
        unAckedMessageTracker.remove(MessageIdAdvUtils.discardBatch(messageId));
    }

    @Override
    public void negativeAcknowledge(Message<?> message) {
        consumerNacksCounter.increment();
        negativeAcksTracker.add(message);

        // Ensure the message is not redelivered for ack-timeout, since we did receive an "ack"
        unAckedMessageTracker.remove(MessageIdAdvUtils.discardBatch(message.getMessageId()));
    }

    private boolean startsFromRollbackPosition(MessageIdAdv startMessageId) {
        // A rejected seek leaves seekMessageId set. Successful seeks increment seekCount before clearing the status.
        return startMessageRollbackDurationInSec > 0 && startMessageId != null
                && startMessageId.equals(initialStartMessageId)
                && (!readCompacted || (!isSeekSent() && seekCount.get() == 0));
    }

    @Override
    public CompletableFuture<Void> connectionOpened(final ClientCnx cnx) {
        previousExceptionCount.set(0);
        getConnectionHandler().setMaxMessageSize(cnx.getMaxMessageSize());

        final State state = getState();
        if (state == State.Closing || state == State.Closed) {
            setState(State.Closed);
            closeConsumerTasks();
            deregisterFromClientCnx();
            client.cleanupConsumer(this);
            clearReceiverQueue(false);
            client.getCnxPool().releaseConnection(cnx);
            return CompletableFuture.completedFuture(null);
        }

        log.info("Subscribing to topic");

        long requestId = client.newRequestId();
        if (isSeekSent()) {
            acknowledgmentsGroupingTracker.flushAndClean();
        }

        SUBSCRIBE_DEADLINE_UPDATER
                .compareAndSet(this, 0L, System.currentTimeMillis()
                        + client.getConfiguration().getOperationTimeoutMs());

        int currentSize;
        long cnxEpoch;
        final MessageIdAdv startMessageId;
        synchronized (this) {
            currentSize = incomingMessages.size();
            synchronized (receiverQueuePermitLock) {
                receiverQueuePermitPhase = ReceiverQueuePermitPhase.SUBSCRIBING;
            }
            setClientCnx(cnx);
            cnxEpoch = connectionHandler.getEpoch();
            clearReceiverQueue(true);
            ChunkReplay replay = chunkReplay;
            if (replay != null) {
                startMessageId = replay.restartMessageId();
            } else {
                startMessageId = this.startMessageId != null ? this.startMessageId : reconnectPosition;
            }
            if (possibleSendToDeadLetterTopicMessages != null) {
                possibleSendToDeadLetterTopicMessages.clear();
                deadLetterSendsInProgress.clear();
            }
        }

        boolean isDurable = subscriptionMode == SubscriptionMode.Durable;
        final MessageIdData startMessageIdData;

        // For regular durable subscriptions, the message id from where to restart will be determined by the broker.
        // For non-durable we are going to restart from the next entry.
        if (!isDurable && startMessageId != null) {
            startMessageIdData = new MessageIdData()
                    .setLedgerId(startMessageId.getLedgerId())
                    .setEntryId(startMessageId.getEntryId())
                    .setBatchIndex(startMessageId.getBatchIndex());
        } else {
            startMessageIdData = null;
        }

        SchemaInfo si = schema.getSchemaInfo();
        if (si != null && (SchemaType.BYTES == si.getType() || SchemaType.NONE == si.getType())) {
            // don't set schema for Schema.BYTES
            si = null;
        } else {
            if (schema instanceof AutoConsumeSchema
                    && Commands.peerSupportsCarryAutoConsumeSchemaToBroker(cnx.getRemoteEndpointProtocolVersion())) {
                si = AutoConsumeSchema.SCHEMA_INFO;
            }
        }
        long startMessageRollbackDuration = startsFromRollbackPosition(startMessageId)
                ? startMessageRollbackDurationInSec : 0;

        // synchronized this, because redeliverUnAckMessage eliminate the epoch inconsistency between them
        final CompletableFuture<Void> future = new CompletableFuture<>();
        synchronized (this) {
            // Use the current epoch to subscribe.
            long subscribeEpoch = CONSUMER_EPOCH.get(this);
            ByteBuf request = Commands.newSubscribe(topic, subscription, consumerId, requestId, getSubType(),
                    priorityLevel, consumerName, isDurable, startMessageIdData, metadata, readCompacted,
                    conf.getReplicateSubscriptionState(),
                    InitialPosition.valueOf(subscriptionInitialPosition.getValue()),
                    startMessageRollbackDuration, si, createTopicIfDoesNotExist, conf.getKeySharedPolicy(),
                    conf.getSubscriptionProperties(), subscribeEpoch, conf.isEntryBucketDispatch(), consumerInstanceId);

            // After a seek, acks from before it must not arrive after the subscribe
            sendAfterQueuedWrites(cnx, request, requestId).thenRun(() -> {
                synchronized (ConsumerImpl.this) {
                    if (connectionHandler.isSupersededAttempt(cnx, cnxEpoch)) {
                        log.debug().attr("connection", cnx.channel())
                                .log("Ignoring the response to a superseded subscribe attempt");
                        return;
                    }
                    if (changeToReadyState()) {
                        // Send the acks that waited for the subscription before any other command on the new
                        // connection, including the permits consumerIsReconnectedToBroker() sends for a zero-queue
                        // consumer, so the broker has them when it starts dispatching and does not redeliver the
                        // acknowledged messages.
                        acknowledgmentsGroupingTracker.flush();
                        synchronized (receiverQueuePermitLock) {
                            // A redeliver while the subscribe was in flight bumped the epoch without sending it, and
                            // the broker created the consumer with the subscribe's epoch: send the current one before
                            // any permits, or every message dispatched with the older epoch is discarded.
                            long consumerEpoch = CONSUMER_EPOCH.get(ConsumerImpl.this);
                            if (consumerEpoch != subscribeEpoch) {
                                cnx.ctx().writeAndFlush(Commands.newRedeliverUnacknowledgedMessages(
                                        consumerId, consumerEpoch), cnx.ctx().voidPromise());
                            }
                            consumerIsReconnectedToBroker(cnx, currentSize);
                            receiverQueuePermitPhase = ReceiverQueuePermitPhase.AWAITING_INITIAL_PERMITS;
                        }
                    } else {
                        // Consumer was closed while reconnecting, close the connection to make sure the broker
                        // drops the consumer on its side
                        setState(State.Closed);
                        deregisterFromClientCnx();
                        client.cleanupConsumer(this);
                        cnx.channel().close();
                        future.complete(null);
                        return;
                    }
                }

                resetBackoff();

                boolean firstTimeConnect = subscribeFuture.complete(this);
                // if the consumer is not partitioned or is re-connected and is partitioned, we send the flow
                // command to receive messages.
                if (!(firstTimeConnect && hasParentConsumer)) {
                    initializeReceiverQueuePermits(cnx, cnxEpoch);
                }
                future.complete(null);
            }).exceptionally((e) -> {
                // A timeout fails the attempt on another thread than the connection's. Holding the lock under which
                // a newer attempt registers on a connection, end this attempt and clean it up before a newer attempt
                // can register. Once ended, a disconnection no longer reconnects the consumer: completing this
                // attempt's future below does.
                synchronized (ConsumerImpl.this) {
                    if (!connectionHandler.endAttempt(cnx, cnxEpoch)) {
                        // The consumer was disconnected from cnx, or subscribed again, while this attempt was
                        // pending. Its failure must neither unregister the consumer from its current connection nor
                        // reconnect it, so the attempt's future is left incomplete.
                        log.debug().attr("connection", cnx.channel()).exceptionMessage(e.getCause())
                                .log("Ignoring the failure of a superseded subscribe attempt");
                        return null;
                    }
                    deregisterFromClientCnx();
                    if (getState() == State.Closing || getState() == State.Closed) {
                        // Consumer was closed while reconnecting, close the connection to make sure the broker
                        // drops the consumer on its side
                        cnx.channel().close();
                        future.complete(null);
                        return null;
                    }
                    log.warn("Failed to subscribe to topic");

                    if (e.getCause() instanceof PulsarClientException.TimeoutException) {
                        // Creating the consumer has timed out. We need to ensure the broker closes the consumer
                        // in case it was indeed created, otherwise it might prevent new create consumer operation,
                        // since we are not necessarily closing the connection.
                        long closeRequestId = client.newRequestId();
                        ByteBuf cmd = Commands.newCloseConsumer(consumerId, closeRequestId, null, null);
                        cnx.sendRequestWithId(cmd, closeRequestId);
                    }
                }

                final boolean retriable = PulsarClientException.isRetriableError(e.getCause());
                final boolean unrecoverable = isUnrecoverableError(e.getCause());
                if (e.getCause() instanceof PulsarClientException
                        && retriable
                        && !unrecoverable
                        && System.currentTimeMillis() < SUBSCRIBE_DEADLINE_UPDATER.get(ConsumerImpl.this)) {
                    future.completeExceptionally(e.getCause());
                } else if (!subscribeFuture.isDone() && !retriable) {
                    // unable to create new consumer, fail operation
                    setState(State.Failed);
                    final Throwable throwable = PulsarClientException.wrap(e, String.format("Failed to subscribe the "
                            + "topic %s with subscription name %s when connecting to the broker", topicName.toString(),
                            subscription));
                    fail(throwable);

                    closeConsumerTasks();
                    closeInterceptors();
                    subscribeFuture.completeExceptionally(throwable);
                    client.cleanupConsumer(this);
                } else if (unrecoverable) {
                    closeWhenReceivedUnrecoverableError(e.getCause(), cnx);
                } else {
                    // consumer was subscribed and connected but we got some error, keep trying
                    future.completeExceptionally(e.getCause());
                }

                if (!future.isDone()) {
                    future.complete(null);
                }
                return null;
            });
        }
        return future;
    }

    /***
     * Different consumer implementation can define its additional unrecoverable error.
     */
    protected boolean isUnrecoverableError(Throwable t) {
        // TopicDoesNotExistException: topic has been deleted.
        // NotFoundException: topic has been deleted.
        // IllegalStateException: consumer has been closed.
        return (t instanceof TopicDoesNotExistException) || (t instanceof IllegalStateException)
                || (t instanceof PulsarClientException.NotFoundException);
    }

    protected void closeWhenReceivedUnrecoverableError(Throwable t, ClientCnx cnx) {
        // The topic was deleted after the consumer was created, and we're
        // not allowed to recreate the topic. This can happen in few cases:
        //  * Regex consumer getting error after topic gets deleted
        //  * Regular consumer after topic is manually delete and with
        //    auto-topic-creation set to false
        // No more retries are needed in this case.
        log.warn().attr("errorType", t.getClass().getName())
                .exceptionMessage(t)
                .log("Closed consumer because of unrecoverable error");
        // If the unrecoverable error occurs before the initial subscribe completes, fail the subscribe
        // future as well; otherwise callers waiting on it (e.g. RawReader.create() / subscribeAsync())
        // would hang forever. This is a no-op when the subscribe future has already completed.
        subscribeFuture.completeExceptionally(t);
        closeAsync().whenComplete((__, ex) -> {
            if (ex == null) {
                fail(t);
                return;
            }
            log.error().attr("errorType", t.getClass().getName())
                    .exceptionMessage(t)
                    .log("Failed to close consumer after unrecoverable error");
        });
    }

    protected void consumerIsReconnectedToBroker(ClientCnx cnx, int currentQueueSize) {
        log.info("Subscribed to topic");

        AVAILABLE_PERMITS_UPDATER.set(this, 0);
    }

    /**
     * Whether the caller is the first to start the receive loop of a multi-topics consumer for this consumer. A second
     * loop could overtake the first one and change the order of the messages.
     */
    boolean markParentReceiveLoopStarted() {
        return parentReceiveLoopStarted.compareAndSet(false, true);
    }

    /**
     * Allows a later start of the receive loop, after it has ended because this consumer was closing. The consumer is
     * ready again when the broker has rejected its unsubscribe.
     */
    void markParentReceiveLoopEnded() {
        parentReceiveLoopStarted.set(false);
    }

    void initializeReceiverQueuePermits() {
        synchronized (receiverQueuePermitLock) {
            initializeReceiverQueuePermits(cnx(), connectionHandler.getEpoch());
        }
    }

    private void initializeReceiverQueuePermits(ClientCnx cnx, long cnxEpoch) {
        synchronized (receiverQueuePermitLock) {
            // A failed unsubscribe restores Ready from Closing without a new subscription or initial grant.
            if (cnx == null || connectionHandler.isSupersededAttempt(cnx, cnxEpoch)
                    || receiverQueuePermitPhase != ReceiverQueuePermitPhase.AWAITING_INITIAL_PERMITS) {
                return;
            }
            // A resize before initialization is included in this snapshot; later resizes grant only their delta.
            // Add the initial grant under the same lock as the subscription's available-permit reset.
            int permits = getCurrentReceiverQueueSize();
            receiverQueuePermitPhase = ReceiverQueuePermitPhase.INITIALIZED;
            increaseAvailablePermits(cnx, permits);
        }
    }

    /** Discard queued messages and, on reconnect, save the position to request on the next subscribe. */
    @VisibleForTesting
    void clearReceiverQueue(boolean updateStartMessageId) {
        List<Message<?>> currentMessageQueue = new ArrayList<>(incomingMessages.size());
        incomingMessages.drainTo(currentMessageQueue);
        MessageIdAdv nextMessageInQueue =
                currentMessageQueue.isEmpty() ? null : (MessageIdAdv) currentMessageQueue.get(0).getMessageId();
        MessageIdAdv firstUnreadEntry = findFirstUnreadEntry(currentMessageQueue, nextMessageInQueue);
        // release messages if they are pooled messages
        currentMessageQueue.forEach(this::discardIncomingMessage);

        CompletableFuture<Void> seekFuture = this.seekFuture;

        if (isSeekSent()) {
            if (updateStartMessageId) {
                startMessageId = seekMessageId;
                chunkReplay = null;
            }
            if (seekStatus.compareAndSet(SeekStatus.COMPLETED, SeekStatus.NOT_STARTED)) {
                internalPinnedExecutor.execute(() -> seekFuture.complete(null));
            }
            return;
        } else if (!updateStartMessageId) {
            return;
        } else if (subscriptionMode == SubscriptionMode.Durable) {
            // A cursor reset reconnects the consumer at the broker's position. A previous seek must not
            // filter that replay, but keep its boundary if we reconnected before the first delivery.
            if (seekCountAtLastDelivery == seekCount.get()) {
                startMessageId = null;
            }
            return;
        }

        MessageIdAdv position = nextMessageInQueue != null ? nextMessageInQueue : (MessageIdAdv) lastDequeuedMessageId;
        ChunkReplay replay = chunkReplay;
        if (nextMessageInQueue != null) {
            replay = firstUnreadEntry == nextMessageInQueue ? null
                    : new ChunkReplay(firstUnreadEntry, MessageIdAdvUtils.prevMessageId(nextMessageInQueue));
            chunkReplay = replay;
        } else if (replay != null) {
            // A shared cursor can have no local start filter. Keep replaying until a message past the
            // previous position has been dequeued, including when another reconnect interrupts the replay.
            MessageIdAdv previous = startMessageId != null
                    ? MessageIdAdvUtils.discardBatch(startMessageId) : replay.lastReadEntry();
            if (MessageIdAdvUtils.discardBatch(position).compareTo(previous) > 0) {
                chunkReplay = null;
                replay = null;
            }
        }
        // A peer can keep a non-exclusive subscription alive, so only an exclusive consumer is sure to
        // receive all these chunks again. This also applies to a retry with an empty queue.
        if (replay != null && getSubType() == SubType.Exclusive) {
            discardIncompleteChunkedMessagesFrom(replay.restartMessageId());
        }

        if (MessageId.earliest.equals(position)) {
            // No progress since the previous subscribe attempt. Keep its position for the retry.
            return;
        }
        if (topicName.isPersistent() && getSubType() != SubType.Exclusive && !resetIncludeHead
                && position.getBatchIndex() < 0 && position.getFirstChunkMessageId() == null) {
            // A new non-durable cursor reads the requested entry inclusively. Ask for the first unread entry
            // directly. If a peer kept the cursor alive, the broker ignores this position and can redeliver
            // the preceding entry, which this consumer may never have seen.
            reconnectPosition = nextMessageInQueue != null ? nextMessageInQueue : new MessageIdImpl(
                    position.getLedgerId(), position.getEntryId() + 1, position.getPartitionIndex());
            startMessageId = null;
            return;
        }

        if (nextMessageInQueue == null) {
            startMessageId = new BatchMessageIdImpl(position);
        } else if (MessageIdAdvUtils.isBatch(position)) {
            // Get on the previous message within the current batch
            startMessageId = new BatchMessageIdImpl(position.getLedgerId(), position.getEntryId(),
                    position.getPartitionIndex(), position.getBatchIndex() - 1);
        } else {
            startMessageId = MessageIdAdvUtils.prevMessageId(position);
        }
    }

    /**
     * Returns the first chunk of a queued message if it is before the next message in the queue, which is returned
     * otherwise. The message id of a chunked message is the one of its last chunk, and the chunks of several producers
     * can be interleaved, so any message in the queue can have the first one.
     */
    private static MessageIdAdv findFirstUnreadEntry(List<Message<?>> messageQueue, MessageIdAdv nextMessage) {
        MessageIdAdv firstUnreadEntry = nextMessage;
        for (Message<?> message : messageQueue) {
            MessageIdAdv messageId = (MessageIdAdv) message.getMessageId();
            MessageIdAdv firstChunk = messageId.getFirstChunkMessageId();
            // A message before the next one is an earlier message that was redelivered
            if (firstChunk != null && messageId.compareTo(nextMessage) >= 0
                    && firstChunk.compareTo(firstUnreadEntry) < 0) {
                firstUnreadEntry = firstChunk;
            }
        }
        return firstUnreadEntry;
    }

    /**
     * Discards the incomplete chunked messages that start at or after the position the subscription restarts from. All
     * their chunks are received again. Until then they would count towards {@code maxPendingChunkedMessage} together
     * with the messages that are replayed first, and an older incomplete message could be removed.
     */
    private void discardIncompleteChunkedMessagesFrom(MessageIdAdv restartMessageId) {
        synchronized (chunkedMessageLock) {
            chunkedMessagesMap.entrySet().removeIf(entry -> {
                ChunkedMessageCtx chunkedMsgCtx = entry.getValue();
                if (chunkedMsgCtx.chunkedMessageIds[0].compareTo(restartMessageId) < 0) {
                    return false;
                }
                pendingChunkedMessageUuidQueue.remove(entry.getKey());
                pendingChunkedMessageCount--;
                chunkedMsgCtx.chunkedMsgBuffer.release();
                chunkedMsgCtx.recycle();
                return true;
            });
        }
    }

    /**
     * A restart before the first message that was in the receiver queue, to receive all the chunks of the unread
     * messages again. The application has already read the other messages up to {@code lastReadEntry}. On an Exclusive
     * subscription they are skipped. On other subscription types, another consumer can keep the subscription alive, and
     * the broker then redelivers what was not acknowledged, so only acknowledged messages are filtered out.
     *
     * @param restartMessageId the position to subscribe from, which is the first chunk of an unread message
     * @param lastReadEntry the last entry before the first message that was in the queue
     */
    private record ChunkReplay(MessageIdAdv restartMessageId, MessageIdAdv lastReadEntry) {
    }

    /**
     * send the flow command to have the broker start pushing messages.
     */
    private void sendFlowPermitsToBroker(ClientCnx cnx, int numMessages) {
        if (cnx != null && numMessages > 0) {
            log.debug().attr("addingPermits", numMessages).log("Adding additional permits");
            cnx.ctx().writeAndFlush(Commands.newFlow(consumerId, numMessages), cnx.ctx().voidPromise());
        }
    }

    @Override
    public boolean connectionFailed(PulsarClientException exception) {
        boolean nonRetriableError = !PulsarClientException.isRetriableError(exception);
        boolean timeout = System.currentTimeMillis() > lookupDeadline;
        if (nonRetriableError || timeout) {
            exception.setPreviousExceptionCount(previousExceptionCount);
            if (subscribeFuture.completeExceptionally(exception)) {
                fail(exception);
                if (nonRetriableError) {
                    log.info().exceptionMessage(exception)
                            .log("Consumer creation failed for consumer with unretriableError");
                } else {
                    log.info("Consumer creation failed for consumer after timeout");
                }
                closeConsumerTasks();
                closeInterceptors();
                deregisterFromClientCnx();
                client.cleanupConsumer(this);
                return false;
            } else {
                Throwable actError = FutureUtil.unwrapCompletionException(exception);
                if (isUnrecoverableError(actError)) {
                    closeWhenReceivedUnrecoverableError(actError, null);
                    return false;
                }
            }
        } else {
            previousExceptionCount.incrementAndGet();
        }
        return true;
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        CompletableFuture<Void> closeFuture = closeAsync(true);
        // A seek that the broker confirmed while the consumer was disconnected waits for the reconnection, which a
        // closed consumer never makes. Complete it outside the consumer's lock, since this runs the application's
        // callbacks. Closing a child consumer directly does not need this: its seek never waits for a reconnection.
        CompletableFuture<Void> seekFuture = this.seekFuture;
        if (seekStatus.compareAndSet(SeekStatus.COMPLETED, SeekStatus.NOT_STARTED)) {
            seekFuture.complete(null);
        }
        return closeFuture;
    }

    // A parent retaining another child with this schema owns its eventual close.
    synchronized CompletableFuture<Void> closeAsync(boolean closeSchema) {
        CompletableFuture<Void> closeFuture = new CompletableFuture<>();

        ArrayList<CompletableFuture<Void>> closeFutures = new ArrayList<>(3);
        closeFutures.add(closeFuture);
        closeFutures.add(closeDeadLetterAndRetryProducers());
        if (closeSchema && schema != null) {
            closeFutures.add(schema.closeAsync().whenComplete((ignore, ex) -> {
                if (ex != null) {
                    log.warn().exception(ex).log("Exception ignored in closing schema of consumer");
                }
            }));
        }
        CompletableFuture<Void> compositeCloseFuture = FutureUtil.waitForAll(closeFutures);


        if (getState() == State.Closing || getState() == State.Closed) {
            closeConsumerTasks();
            CompletableFuture<Void> receivesFailed = failPendingReceive();
            if (unsubscribeAnswered.isDone()) {
                receivesFailed.whenComplete((r, t) -> closeFuture.complete(null));
            } else {
                // The consumer is still open if the broker rejects the unsubscribe, so close it after the answer
                FutureUtil.completeAfter(closeFuture, unsubscribeAnswered.thenCompose(ignore -> closeAsync(false)));
            }
            return compositeCloseFuture;
        }

        consumersClosedCounter.increment();

        if (!isConnected()) {
            log.info("Closed Consumer (not connected)");
            setState(State.Closed);
            closeConsumerTasks();
            deregisterFromClientCnx();
            client.cleanupConsumer(this);
            failPendingReceive().whenComplete((r, t) -> {
                closeInterceptors();
                closeFuture.complete(null);
            });
            return compositeCloseFuture;
        }

        stats.getStatTimeout().ifPresent(Timeout::cancel);

        setState(State.Closing);

        closeConsumerTasks();

        long requestId = client.newRequestId();

        ClientCnx cnx = cnx();
        if (null == cnx) {
            cleanupAtClose(closeFuture, null);
        } else {
            ByteBuf cmd = Commands.newCloseConsumer(consumerId, requestId, null, null);
            sendAfterQueuedWrites(cnx, cmd, requestId).handle((v, exception) -> {
                final ChannelHandlerContext ctx = cnx.ctx();
                boolean ignoreException = ctx == null || !ctx.channel().isActive();
                if (ignoreException && exception != null) {
                    log.debug().exception(exception).log("Exception ignored in closing consumer");
                }
                cleanupAtClose(closeFuture, ignoreException ? null : exception);
                return null;
            });
        }

        return compositeCloseFuture;
    }

    // Sends the request after the acks that other threads have written already. On the connection's event loop, a
    // request is written at once, but what other threads have written may still be in the event loop's queue.
    private CompletableFuture<ProducerResponse> sendAfterQueuedWrites(ClientCnx cnx, ByteBuf cmd, long requestId) {
        final ChannelHandlerContext ctx = cnx.ctx();
        if (ctx != null && ctx.executor() != null && ctx.executor().inEventLoop()) {
            CompletableFuture<ProducerResponse> response = new CompletableFuture<>();
            try {
                ctx.executor().execute(() ->
                        FutureUtil.completeAfter(response,
                                FutureUtil.supplySafely(() -> cnx.sendRequestWithId(cmd, requestId))));
                return response;
            } catch (RejectedExecutionException e) {
                log.debug().exception(e).log("The event loop has shut down, sending the request without its queue");
            }
        }
        return cnx.sendRequestWithId(cmd, requestId);
    }

    private void cleanupAtClose(CompletableFuture<Void> closeFuture, Throwable exception) {
        log.info("Closed consumer");
        setState(State.Closed);
        closeConsumerTasks();
        deregisterFromClientCnx();
        client.cleanupConsumer(this);

        // fail all pending-receive futures to notify application
        failPendingReceive().whenComplete((r, t) -> {
            closeInterceptors();
            if (exception != null) {
                closeFuture.completeExceptionally(exception);
            } else {
                closeFuture.complete(null);
            }
        });
    }

    private void closeConsumerTasks() {
        unAckedMessageTracker.close();
        synchronized (this) {
            if (possibleSendToDeadLetterTopicMessages != null) {
                possibleSendToDeadLetterTopicMessages.clear();
                deadLetterSendsInProgress.clear();
            }
        }
        acknowledgmentsGroupingTracker.close();
        if (batchReceiveTimeout != null) {
            batchReceiveTimeout.cancel();
        }
        negativeAcksTracker.close();
        stats.getStatTimeout().ifPresent(Timeout::cancel);
        //terminate incomingMessages queue, stop accept the new messages and waking up blocked thread.
        incomingMessages.terminate(this::discardIncomingMessage);
        clearIncomingMessages();
    }

    void activeConsumerChanged(boolean isActive) {
        if (consumerEventListener == null) {
            return;
        }

        externalPinnedExecutor.get().execute(() -> {
            if (isActive) {
                consumerEventListener.becameActive(this, partitionIndex);
            } else {
                consumerEventListener.becameInactive(this, partitionIndex);
            }
        });
    }

    protected boolean isBatch(MessageMetadata messageMetadata) {
        // if message is not decryptable then it can't be parsed as a batch-message. so, add EncyrptionCtx to message
        // and return undecrypted payload
        return !isMessageUndecryptable(messageMetadata)
                && (messageMetadata.hasNumMessagesInBatch() || messageMetadata.getNumMessagesInBatch() != 1);
    }

    protected <V> MessageImpl<V> newSingleMessage(final int index,
                                                  final int numMessages,
                                                  final BrokerEntryMetadata brokerEntryMetadata,
                                                  final MessageMetadata msgMetadata,
                                                  final SingleMessageMetadata singleMessageMetadata,
                                                  final ByteBuf payload,
                                                  final MessageIdImpl messageId,
                                                  final Schema<V> schema,
                                                  final boolean containMetadata,
                                                  final BitSetRecyclable ackBitSet,
                                                  final BitSet ackSetInMessageId,
                                                  final int redeliveryCount,
                                                  final long consumerEpoch,
                                                  final boolean isEncrypted) {
        return newSingleMessage(index, numMessages, brokerEntryMetadata, msgMetadata, singleMessageMetadata, payload,
                messageId, schema, containMetadata, ackBitSet, ackSetInMessageId, null, redeliveryCount,
                consumerEpoch, isEncrypted, cnx());
    }

    <V> MessageImpl<V> newSingleMessage(final int index,
                                        final int numMessages,
                                        final BrokerEntryMetadata brokerEntryMetadata,
                                        final MessageMetadata msgMetadata,
                                        final SingleMessageMetadata singleMessageMetadata,
                                        final ByteBuf payload,
                                        final MessageIdImpl messageId,
                                        final Schema<V> schema,
                                        final boolean containMetadata,
                                        final BitSetRecyclable ackBitSet,
                                        final BitSet ackSetInMessageId,
                                        final DiscardedBatchIndexes discardedBatchIndexes,
                                        final int redeliveryCount,
                                        final long consumerEpoch,
                                        final boolean isEncrypted,
                                        final ClientCnx deliveryCnx) {
        log.debug().attr("index", index)
                .log("processing message num - in batch");

        ByteBuf singleMessagePayload = null;
        try {
            if (containMetadata) {
                singleMessagePayload =
                        Commands.deSerializeSingleMessageInBatch(payload, singleMessageMetadata, index, numMessages);
            }

            // If the topic is non-persistent, we should not ignore any messages.
            MessageIdAdv start = startMessageId;
            if (topicName.isPersistent() && isSameEntry(messageId, start) && isPriorBatchIndex(index, start)) {
                // If we are receiving a batch message, we need to discard messages that were prior
                // to the startMessageId
                log.debug().attr("startMessageId", start)
                        .log("Ignoring message from before the startMessageId");
                if (!isSingleMessageAcked(ackBitSet, index)) {
                    acknowledgeSkippedEntry(messageId, deliveryCnx, null, ackSetInMessageId);
                }
                return null;
            }

            if (singleMessageMetadata != null && singleMessageMetadata.isCompactedOut()) {
                // message has been compacted out, so don't send to the user
                return null;
            }

            if (isSingleMessageAcked(ackBitSet, index)) {
                return null;
            }

            BatchMessageIdImpl batchMessageIdImpl = new BatchMessageIdImpl(messageId.getLedgerId(),
                    messageId.getEntryId(), getPartitionIndex(), index, numMessages, ackSetInMessageId,
                    discardedBatchIndexes);

            final ByteBuf payloadBuffer = (singleMessagePayload != null) ? singleMessagePayload : payload;
            final MessageImpl<V> message = MessageImpl.create(topicName.toString(), batchMessageIdImpl,
                    msgMetadata, singleMessageMetadata, payloadBuffer,
                    createEncryptionContext(msgMetadata, isEncrypted), cnx(), schema, redeliveryCount,
                    poolMessages, consumerEpoch);
            message.setBrokerEntryMetadata(brokerEntryMetadata);
            return message;
        } catch (IOException | IllegalStateException e) {
            throw new IllegalStateException(e);
        } finally {
            if (singleMessagePayload != null) {
                singleMessagePayload.release();
            }
        }
    }

    protected <V> MessageImpl<V> newMessage(final MessageIdImpl messageId,
                                            final BrokerEntryMetadata brokerEntryMetadata,
                                            final MessageMetadata messageMetadata,
                                            final ByteBuf payload,
                                            final Schema<V> schema,
                                            final int redeliveryCount,
                                            final long consumerEpoch) {
        return newMessage(messageId, brokerEntryMetadata, messageMetadata, payload, schema, redeliveryCount,
                consumerEpoch, false);
    }

    protected <V> MessageImpl<V> newMessage(final MessageIdImpl messageId,
                                            final BrokerEntryMetadata brokerEntryMetadata,
                                            final MessageMetadata messageMetadata,
                                            final ByteBuf payload,
                                            final Schema<V> schema,
                                            final int redeliveryCount,
                                            final long consumerEpoch,
                                            final boolean isEncrypted) {
        final MessageImpl<V> message = MessageImpl.create(topicName.toString(), messageId, messageMetadata, payload,
                createEncryptionContext(messageMetadata, isEncrypted), cnx(), schema, redeliveryCount,
                poolMessages, consumerEpoch);
        message.setBrokerEntryMetadata(brokerEntryMetadata);
        return message;
    }

    private void executeNotifyCallback(final MessageImpl<T> message) {
        messagesPrefetchedGauge.increment();
        bytesPrefetchedGauge.add(message.size());

        // Enqueue the message so that it can be retrieved when application calls receive()
        // if the conf.getReceiverQueueSize() is 0 then discard message if no one is waiting for it.
        // if asyncReceive is waiting then notify callback without adding to incomingMessages queue
        final long seekCountOnArrival = seekCount.get();
        internalPinnedExecutor.execute(() -> {
            MessageId messageId = message.getMessageId();
            if (!isValidConsumerEpoch(message)) {
                removeChunkMapping(messageId);
                increaseAvailablePermits(cnx());
                return;
            }
            Message<T> interceptMsg = onArrival(message);
            if (interceptMsg instanceof MessageImpl) {
                ((MessageImpl<T>) interceptMsg).setConsumerSeekCount(seekCountOnArrival);
            }
            boolean epochValid = isConsumerEpochValid(message);
            boolean seekStale = seekCount.get() != seekCountOnArrival;
            if (!epochValid || seekStale) {
                if (!epochValid) {
                    logInvalidConsumerEpoch(message);
                }
                ClientCnx currentCnx = cnx();
                removeChunkMapping(messageId);
                if (currentCnx != null && message.getCnx() == currentCnx) {
                    increaseAvailablePermits(currentCnx);
                }
                message.release();
                return;
            }
            if (hasNextPendingReceive()) {
                notifyPendingReceivedCallback(interceptMsg, null);
            } else if (enqueueMessageAndCheckBatchReceive(interceptMsg) && hasPendingBatchReceive()) {
                notifyPendingBatchReceivedCallBack();
            }
        });
    }

    @Override
    protected boolean discardStaleMessage(Message<T> message) {
        return discardStaleQueuedMessage(message);
    }

    @Override
    protected boolean hasEnoughMessagesForBatchReceive() {
        while (true) {
            Message<T> head = incomingMessages.peek();
            if (!(head instanceof MessageImpl) || !isStaleMessage((MessageImpl<T>) head)) {
                break;
            }
            Message<T> stale = incomingMessages.pollIf(message -> message == head);
            if (stale == null) {
                break;
            }
            discardKnownStaleQueuedMessage((MessageImpl<T>) stale);
        }
        return super.hasEnoughMessagesForBatchReceive();
    }

    private boolean isStaleMessage(MessageImpl<T> message) {
        if (!isConsumerEpochValid(message)) {
            logInvalidConsumerEpoch(message);
            return true;
        }
        return message.getConsumerSeekCount() != seekCount.get();
    }

    private void removeChunkMapping(MessageId messageId) {
        if (messageId != null) {
            unAckedChunkedMessageIdSequenceMap.remove(messageId);
        }
    }

    private boolean discardStaleQueuedMessage(Message<T> message) {
        if (!(message instanceof MessageImpl)) {
            return false;
        }
        MessageImpl<T> messageImpl = (MessageImpl<T>) message;
        if (!isStaleMessage(messageImpl)) {
            return false;
        }
        discardKnownStaleQueuedMessage(messageImpl);
        return true;
    }

    private void discardKnownStaleQueuedMessage(MessageImpl<T> message) {
        MessageId messageId = message.getMessageId();
        ClientCnx msgCnx = message.getCnx();
        removeChunkMapping(messageId);
        discardIncomingMessage(message);
        ClientCnx currentCnx = cnx();
        if (currentCnx != null && msgCnx == currentCnx) {
            increaseAvailablePermits(currentCnx);
        }
    }

    protected void processPayloadByProcessor(final BrokerEntryMetadata brokerEntryMetadata,
                                           final MessageMetadata messageMetadata,
                                           final ByteBuf byteBuf,
                                           final MessageIdImpl messageId,
                                           final Schema<T> schema,
                                           final int redeliveryCount,
                                           final List<Long> ackSet,
                                           long consumerEpoch) {
        final MessagePayloadImpl payload = MessagePayloadImpl.create(byteBuf);
        MessagePayloadContextImpl entryContext = null;
        final AtomicInteger skippedMessages = new AtomicInteger(0);
        final AtomicInteger deliveredMessages = new AtomicInteger(0);
        final BitSet deliveredIndexes = new BitSet();
        int chargedPermits = 0;
        int permitsToReturn = 0;
        try {
            entryContext = MessagePayloadContextImpl.get(
                    brokerEntryMetadata, messageMetadata, messageId, this, redeliveryCount, ackSet, consumerEpoch);
            chargedPermits = entryContext.getUnackedMessageCount();
            final BitSet sharedAckSet = entryContext.getAckSetInMessageId();
            invokePayloadProcessor(payload, entryContext, messageId, schema, message -> {
                if (message != null) {
                    MessageImpl<T> msgImpl = (MessageImpl<T>) message;
                    // Read before executeNotifyCallback because a pooled message can be released and recycled once
                    // handed off to the pinned executor.
                    MessageId deliveredMessageId = msgImpl.getMessageId();
                    if (deliveredMessageId instanceof BatchMessageIdImpl
                            && acknowledgmentsGroupingTracker.isDuplicate(deliveredMessageId)) {
                        msgImpl.release();
                        skippedMessages.incrementAndGet();
                        return;
                    }
                    executeNotifyCallback(msgImpl);
                    if (deliveredMessageId instanceof MessageIdAdv msgIdAdv
                            && MessageIdAdvUtils.isBatch(msgIdAdv)
                            && msgIdAdv.getAckSet() == sharedAckSet) {
                        deliveredIndexes.set(msgIdAdv.getBatchIndex());
                    }
                    deliveredMessages.incrementAndGet();
                } else {
                    skippedMessages.incrementAndGet();
                }
            });
            // The broker did not charge permits for batch indexes it already acknowledged.
            permitsToReturn = entryContext.isBatch()
                    ? Math.min(skippedMessages.get(), chargedPermits - deliveredMessages.get())
                    : skippedMessages.get();
        } catch (Throwable throwable) {
            log.warn().attr("messageId", messageId).exception(throwable)
                    .log("unable to obtain message in batch");
            int remainingPermits = Math.max(0, chargedPermits - deliveredMessages.get());
            ClientCnx currentCnx = cnx();
            if (entryContext != null && !deliveredIndexes.isEmpty()) {
                discardCorruptedBatch(messageId, currentCnx, entryContext.getAckSetInMessageId(),
                        entryContext.getDiscardedBatchIndexes(), deliveredIndexes,
                        ValidationError.BatchDeSerializeError, remainingPermits);
            } else if (deliveredMessages.get() == 0) {
                discardCorruptedMessage(messageId, currentCnx, ValidationError.BatchDeSerializeError, remainingPermits);
            } else {
                if (remainingPermits > 0) {
                    increaseAvailablePermits(currentCnx, remainingPermits);
                }
                stats.incrementNumReceiveFailed();
            }
        } finally {
            if (entryContext != null) {
                entryContext.recycle();
            }
            payload.release(); // byteBuf.release() is called in this method
        }

        if (permitsToReturn > 0) {
            increaseAvailablePermits(cnx(), permitsToReturn);
        }

        tryTriggerListener();
    }

    /**
     * Run the payload processor on an entry and pass the messages it emits to {@code messageConsumer}.
     */
    protected void invokePayloadProcessor(MessagePayload payload, MessagePayloadContext context,
                                          MessageIdImpl messageId, Schema<T> schema,
                                          java.util.function.Consumer<Message<T>> messageConsumer) throws Exception {
        conf.getPayloadProcessor().process(payload, context, schema, messageConsumer);
    }

    void messageReceived(CommandMessage cmdMessage, ByteBuf headersAndPayload, ClientCnx cnx) {
        if (subscriptionMode == SubscriptionMode.Durable && startMessageId != null) {
            long currentSeek = seekCount.get();
            if (seekCountAtLastDelivery != currentSeek && cnx == cnx()) {
                seekCountAtLastDelivery = currentSeek;
            }
        }
        long[] ackSet = EMPTY_ACK_SET;
        if (cmdMessage.getAckSetsCount() > 0) {
            ackSet = new long[cmdMessage.getAckSetsCount()];
            for (int i = 0; i < cmdMessage.getAckSetsCount(); i++) {
                ackSet[i] = cmdMessage.getAckSetAt(i);
            }
        }
        int redeliveryCount = cmdMessage.getRedeliveryCount();
        MessageIdData messageId = cmdMessage.getMessageId();
        long consumerEpoch = DEFAULT_CONSUMER_EPOCH;
        // if broker send messages to client with consumerEpoch, we should set consumerEpoch to message
        if (cmdMessage.hasConsumerEpoch()) {
            consumerEpoch = cmdMessage.getConsumerEpoch();
        }
        log.debug().attr("messageId", messageId)
                .log("Received message");

        if (!verifyChecksum(headersAndPayload, messageId)) {
            // discard message with checksum error
            discardCorruptedMessage(messageId, cnx, ValidationError.ChecksumMismatch);
            return;
        }

        BrokerEntryMetadata brokerEntryMetadata;
        MessageMetadata msgMetadata;
        try {
            brokerEntryMetadata = Commands.parseBrokerEntryMetadataIfExist(headersAndPayload);
            msgMetadata = Commands.parseMessageMetadata(headersAndPayload);
        } catch (Throwable t) {
            discardCorruptedMessage(messageId, cnx, ValidationError.ChecksumMismatch);
            return;
        }

        final int numMessages = msgMetadata.getNumMessagesInBatch();
        final int numChunks = msgMetadata.hasNumChunksFromMsg() ? msgMetadata.getNumChunksFromMsg() : 0;
        final boolean isChunkedMessage = numChunks > 1;
        MessageIdImpl msgId = new MessageIdImpl(messageId.getLedgerId(), messageId.getEntryId(), getPartitionIndex());
        ChunkReplay replay = chunkReplay;
        if (replay != null && msgId.compareTo(replay.restartMessageId()) < 0) {
            // The subscription didn't restart at the requested position, because the consumer moved to another cluster
            // or another consumer kept the subscription alive. The positions of the replay don't apply then.
            replay = null;
            chunkReplay = null;
        }
        final boolean isReplayed = replay != null && msgId.compareTo(replay.lastReadEntry()) <= 0;
        final boolean isReadBeforeReplay = isReplayed && getSubType() == SubType.Exclusive;
        // A chunk of an unread message is not a duplicate because a message between the chunks was acknowledged
        // cumulatively. Whether the message itself was read or acknowledged is checked when it is complete.
        final boolean isReplayedChunk = isReplayed && isChunkedMessage && (msgMetadata.getChunkId() == 0
                || chunkedMessagesMap.containsKey(msgMetadata.getUuid()));
        if (isReadBeforeReplay && !isReplayedChunk) {
            log.debug().attr("messageId", msgId).log("Ignoring message that was read before the reconnection");
            increaseAvailablePermits(cnx, ackSet.length > 0 ? BitSet.valueOf(ackSet).cardinality() : numMessages);
            return;
        }
        if (!isReplayedChunk && numMessages == 1 && !msgMetadata.hasNumMessagesInBatch()
                && acknowledgmentsGroupingTracker.isDuplicate(msgId)) {
            log.debug().attr("messageId", msgId)
                    .log("Ignoring message as it was already being acked earlier by same consumer");

            increaseAvailablePermits(cnx, numMessages);
            return;
        }

        DecryptResult decryptResult = decryptPayloadIfNeeded(messageId, redeliveryCount, msgMetadata, headersAndPayload,
                cnx, ackSet);

        if (decryptResult.shouldDiscard()) {
            // DISCARD already returns permits in discardMessage. FAIL leaves the message unacknowledged.
            if (conf.getCryptoFailureAction() == ConsumerCryptoFailureAction.FAIL) {
                increaseAvailablePermits(cnx, ackSet.length > 0 ? BitSet.valueOf(ackSet).cardinality() : numMessages);
            }
            return;
        }

        boolean isMessageUndecryptable = !decryptResult.success;

        ByteBuf decryptedPayload = decryptResult.payload;

        // uncompress decryptedPayload and release decryptedPayload-ByteBuf
        ByteBuf uncompressedPayload = (isMessageUndecryptable || isChunkedMessage) ? decryptedPayload.retain()
                : uncompressPayloadIfNeeded(messageId, msgMetadata, decryptedPayload, cnx, true, 1,
                        ackSet.length > 0 ? BitSet.valueOf(ackSet).cardinality() : numMessages,
                        redeliveryCount);
        decryptedPayload.release();
        if (uncompressedPayload == null) {
            // Message was discarded, or skipped and left unacknowledged when it could not be decompressed
            return;
        }

        if (conf.getPayloadProcessor() != null) {
            // uncompressedPayload is released in this method so we don't need to call release() again
            processPayloadByProcessor(brokerEntryMetadata, msgMetadata,
                    uncompressedPayload, msgId, schema, redeliveryCount, longArrayToList(ackSet), consumerEpoch);
            return;
        }

        // if message is not decryptable then it can't be parsed as a batch-message. so, add EncyrptionCtx to message
        // and return undecrypted payload
        if (isMessageUndecryptable || (numMessages == 1 && !msgMetadata.hasNumMessagesInBatch())) {

            MessageIdImpl[] chunkedMessageIds = null;
            if (isChunkedMessage) {
                ByteBuf compressedAssembledPayload;
                // Acks decided under the lock are issued only after it is released, see acknowledgeChunkedMessageIds.
                // They are issued in a finally: once a path has queued them it has already removed the ctx they belong
                // to, so if chunk processing then throws (a malformed chunk overflowing the buffer, say) nothing else
                // could ever ack those ids.
                List<MessageIdImpl> deferredAcks = new ArrayList<>();
                try {
                    // Critical section: append the final chunk, then atomically remove + recycle the ctx, capturing
                    // the assembled (still-compressed) buffer and the chunk ids into locals. Keeping assembly and
                    // finalize in one locked region closes the assemble->finalize race with the expiry/eviction path.
                    // Once the ctx is out of chunkedMessagesMap and recycled, the captured buffer is reachable only
                    // through this thread, so decompression and message building are done below, OUTSIDE the lock, to
                    // avoid serializing other completions and expiry behind codec work (and discardCorruptedMessage
                    // on failure).
                    synchronized (chunkedMessageLock) {
                        compressedAssembledPayload =
                                doProcessMessageChunk(uncompressedPayload, msgMetadata, msgId, messageId, cnx,
                                        deferredAcks);
                        if (compressedAssembledPayload != null) {
                            // last chunk received: so, stitch chunked-messages and clear up chunkedMsgBuffer
                            log.debug().attr("chunkid", msgMetadata.getChunkId())
                                    .attr("totalChunks", msgMetadata.getNumChunksFromMsg())
                                    .attr("msgid", msgId)
                                    .attr("sequenceid", msgMetadata.getSequenceId())
                                    .log("Chunked message completed chunkId, total-chunks, msgId sequenceId");

                            // remove the ctx from the map and recycle it, capturing the chunk ids before recycle lets
                            // it be reused. The returned buffer is this ctx's chunkedMsgBuffer; recycle only nulls the
                            // field, the buffer object stays alive and is now owned solely by
                            // compressedAssembledPayload.
                            ChunkedMessageCtx chunkedMsgCtx = chunkedMessagesMap.remove(msgMetadata.getUuid());
                            chunkedMessageIds = chunkedMsgCtx.chunkedMessageIds;
                            // Drop the completed uuid from the queue too, mirroring the map removal, so it doesn't
                            // linger as a ghost entry.
                            pendingChunkedMessageUuidQueue.remove(msgMetadata.getUuid());
                            pendingChunkedMessageCount--;
                            chunkedMsgCtx.recycle();
                        }
                    }
                } finally {
                    acknowledgeChunkedMessageIds(deferredAcks);
                }
                if (compressedAssembledPayload == null) {
                    return;
                }

                // Outside the lock: set the chunk message id and decompress the assembled payload. The chunk ids are
                // registered with the unack tracker below, only if the message also passes the startMessageId filter.
                if (chunkedMessageIds.length > 0) {
                    msgId = new ChunkMessageIdImpl(chunkedMessageIds[0],
                            chunkedMessageIds[chunkedMessageIds.length - 1]);
                }
                try {
                    uncompressedPayload = uncompressPayloadIfNeeded(messageId, msgMetadata, compressedAssembledPayload,
                            cnx, false, chunkedMessageIds.length, 1, redeliveryCount);
                } finally {
                    // The assembled buffer is detached from any ctx, so nothing else can release it: do so here even
                    // if decompression throws.
                    compressedAssembledPayload.release();
                }
                if (uncompressedPayload == null) {
                    // uncompressPayloadIfNeeded left all the chunks unacknowledged, so they stay in the subscription
                    return;
                }
            }

            final boolean isBeforeStart;
            if (isReplayed) {
                isBeforeStart = isReadBeforeReplay || acknowledgmentsGroupingTracker.isDuplicate(msgId);
                if (isBeforeStart) {
                    log.debug().attr("messageId", msgId)
                            .log("Ignoring message that was read or acknowledged before the reconnection");
                }
            } else {
                isBeforeStart = isEntryBeforeStart(msgId);
            }
            final int chargedPermits = ackSet.length > 0 ? BitSet.valueOf(ackSet).cardinality() : numMessages;
            if (isBeforeStart) {
                uncompressedPayload.release();
                // This message is dropped instead of being delivered to the application, so its
                // outstanding flow-control permit is never returned via messageProcessed(). Refund
                // exactly what the broker charged for this entry: one
                // permit per message, minus the batch indexes it reports as already acked via ackSet (set
                // bits are the still-unacked indexes). An undecryptable batch can also reach this block;
                // for the plain and chunked cases there is no ackSet and numMessages is 1.
                increaseAvailablePermits(cnx, chargedPermits);
                // A batch consumed without decryption can still have indexes after the seek target.
                acknowledgeSkippedEntry(msgId, cnx, chunkedMessageIds,
                        numMessages > 1 ? BatchMessageIdImpl.newAckSet(numMessages) : null);
                return;
            }

            if (chunkedMessageIds != null) {
                // Only register messages that pass filtering and can be acknowledged by the application.
                unAckedChunkedMessageIdSequenceMap.put(msgId, chunkedMessageIds);
            }

            final MessageImpl<T> message =
                    newMessage(msgId, brokerEntryMetadata, msgMetadata, uncompressedPayload,
                            schema, redeliveryCount, consumerEpoch, isMessageUndecryptable);
            uncompressedPayload.release();

            if (deadLetterPolicy != null && possibleSendToDeadLetterTopicMessages != null) {
                if (redeliveryCount >= deadLetterPolicy.getMaxRedeliverCount()) {
                    // The application may release a pooled message before it is sent to the DLQ
                    if (!cachePossibleDeadLetterMessages(msgId,
                            Collections.singletonList(message.unpooledCopy()), cnx)) {
                        message.release();
                        return;
                    }
                    if (redeliveryCount > deadLetterPolicy.getMaxRedeliverCount()) {
                        redeliverUnacknowledgedMessages(Collections.singleton(msgId));
                        // The message is not delivered to the application, which would otherwise release it
                        message.release();
                        // The message is skipped due to reaching the max redelivery count,
                        // so we need to increase the available permits
                        increaseAvailablePermits(cnx, chargedPermits);
                        return;
                    }
                }
            }
            if (chargedPermits > 1) {
                // An undecryptable batch is delivered as one message, so normal processing returns one permit.
                increaseAvailablePermits(cnx, chargedPermits - 1);
            }
            executeNotifyCallback(message);
        } else {
            // handle batch message enqueuing; uncompressed payload has all messages in batch
            try {
                receiveIndividualMessagesFromBatch(brokerEntryMetadata, msgMetadata, redeliveryCount, ackSet,
                        uncompressedPayload, messageId, cnx, consumerEpoch, isMessageUndecryptable);
            } finally {
                uncompressedPayload.release();
            }
        }
        tryTriggerListener();

    }

    /**
     * Processes one chunk under {@code chunkedMessageLock} and issues any acks it decided on after the lock is
     * released. {@code messageReceived} calls {@link #doProcessMessageChunk} directly instead, because it has to keep
     * the final-chunk assembly and the finalize in one locked region.
     */
    @VisibleForTesting
    ByteBuf processMessageChunk(ByteBuf compressedPayload, MessageMetadata msgMetadata, MessageIdImpl msgId,
            MessageIdData messageId, ClientCnx cnx) {
        List<MessageIdImpl> deferredAcks = new ArrayList<>();
        try {
            synchronized (chunkedMessageLock) {
                return doProcessMessageChunk(compressedPayload, msgMetadata, msgId, messageId, cnx, deferredAcks);
            }
        } finally {
            // Also on an exception: see the finally in messageReceived.
            acknowledgeChunkedMessageIds(deferredAcks);
        }
    }

    /**
     * Issues the individual acks that were decided while {@code chunkedMessageLock} was held. {@code doAcknowledge} is
     * not purely asynchronous: the persistent acknowledgments grouping tracker invokes the consumer's acknowledgment
     * interceptors inline, and application code must never run under the lock. Otherwise a slow interceptor on the
     * expiry thread stalls chunk reception on the IO thread, and one that waits for that IO thread deadlocks it.
     * Callers invoke this from a {@code finally}: the ids were queued by a path that already removed their ctx, so if
     * processing throws afterwards they would otherwise be lost as a permanent ack hole.
     */
    private void acknowledgeChunkedMessageIds(List<MessageIdImpl> messageIds) {
        for (MessageIdImpl messageId : messageIds) {
            doAcknowledge(messageId, AckType.Individual, Collections.emptyMap(), null);
        }
    }

    /**
     * Must be called with {@code chunkedMessageLock} held. Acks are never issued here: the caller collects them in
     * {@code deferredAcks} and issues them once the lock is released, see {@link #acknowledgeChunkedMessageIds}.
     */
    private ByteBuf doProcessMessageChunk(ByteBuf compressedPayload, MessageMetadata msgMetadata, MessageIdImpl msgId,
            MessageIdData messageId, ClientCnx cnx, List<MessageIdImpl> deferredAcks) {
        if (msgMetadata.getChunkId() != (msgMetadata.getNumChunksFromMsg() - 1)) {
            increaseAvailablePermits(cnx);
        }
        // Lazy task scheduling to expire incomplete chunk message
        if (expireTimeOfIncompleteChunkedMessageMillis > 0 && expireChunkMessageTaskScheduled.compareAndSet(false,
                true)) {
            ((ScheduledExecutorService) client.getScheduledExecutorProvider().getExecutor()).scheduleAtFixedRate(
                    () -> internalPinnedExecutor
                            .execute(catchingAndLoggingThrowables(this::removeExpireIncompleteChunkedMessages)),
                    expireTimeOfIncompleteChunkedMessageMillis, expireTimeOfIncompleteChunkedMessageMillis,
                    TimeUnit.MILLISECONDS
            );
        }

        ChunkedMessageCtx chunkedMsgCtx = chunkedMessagesMap.get(msgMetadata.getUuid());

        if (msgMetadata.getChunkId() == 0) {
            if (chunkedMsgCtx != null) {
                // Handle ack hole case when receive duplicated chunks.
                // There are two situation that receives chunks with the same sequence ID and chunk ID.
                // Situation 1 - Message redeliver:
                // For example:
                //     Chunk-1 sequence ID: 0, chunk ID: 0, msgID: 1:1
                //     Chunk-2 sequence ID: 0, chunk ID: 1, msgID: 1:2
                //     Chunk-3 sequence ID: 0, chunk ID: 0, msgID: 1:1
                //     Chunk-4 sequence ID: 0, chunk ID: 1, msgID: 1:2
                //     Chunk-5 sequence ID: 0, chunk ID: 2, msgID: 1:3
                // In this case, chunk-3 and chunk-4 have the same msgID with chunk-1 and chunk-2.
                // This may be caused by message redeliver, we can't ack any chunk in this case here.
                // Situation 2 - Corrupted chunk message
                // For example:
                //     Chunk-1 sequence ID: 0, chunk ID: 0, msgID: 1:1
                //     Chunk-2 sequence ID: 0, chunk ID: 1, msgID: 1:2
                //     Chunk-3 sequence ID: 0, chunk ID: 0, msgID: 1:3
                //     Chunk-4 sequence ID: 0, chunk ID: 1, msgID: 1:4
                //     Chunk-5 sequence ID: 0, chunk ID: 2, msgID: 1:5
                // In this case, all the chunks with different msgIDs and are persistent in the topic.
                // But Chunk-1 and Chunk-2 belong to a corrupted chunk message that must be skipped since
                // they will not be delivered to end users. So we should ack them here to avoid ack hole.
                boolean isCorruptedChunkMessageDetected = Arrays.stream(chunkedMsgCtx.chunkedMessageIds)
                        .noneMatch(messageId1 -> messageId1 != null && messageId1.ledgerId == messageId.getLedgerId()
                                && messageId1.entryId == messageId.getEntryId());
                if (isCorruptedChunkMessageDetected) {
                    for (MessageIdImpl messageId1 : chunkedMsgCtx.chunkedMessageIds) {
                        if (messageId1 != null) {
                            deferredAcks.add(messageId1);
                        }
                    }
                }
                // The first chunk of a new chunked-message received before receiving other chunks of previous
                // chunked-message
                // so, remove previous chunked-message from map and release buffer
                if (chunkedMsgCtx.chunkedMsgBuffer != null) {
                    ReferenceCountUtil.safeRelease(chunkedMsgCtx.chunkedMsgBuffer);
                }
                chunkedMsgCtx.recycle();
                chunkedMessagesMap.remove(msgMetadata.getUuid());
                // Drop the stale queue entry; it is re-added at the tail below, keeping the queue ordered by
                // receivedTime with exactly one entry per in-progress uuid. The replaced ctx was already counted,
                // so this '--' balances the unconditional '++' below.
                pendingChunkedMessageUuidQueue.remove(msgMetadata.getUuid());
                pendingChunkedMessageCount--;
            }
            pendingChunkedMessageCount++;
            if (maxPendingChunkedMessage > 0 && pendingChunkedMessageCount > maxPendingChunkedMessage) {
                removeOldestPendingChunkedMessage(deferredAcks);
            }
            int totalChunks = msgMetadata.getNumChunksFromMsg();
            ByteBuf chunkedMsgBuffer = PulsarByteBufAllocator.DEFAULT.buffer(msgMetadata.getTotalChunkMsgSize(),
                    msgMetadata.getTotalChunkMsgSize());
            chunkedMsgCtx = chunkedMessagesMap.computeIfAbsent(msgMetadata.getUuid(),
                    (key) -> ChunkedMessageCtx.get(totalChunks, chunkedMsgBuffer));
            // Enqueue at the tail so the queue stays ordered oldest-first by receivedTime. For a redelivered first
            // chunk the stale entry was removed above, so this keeps exactly one entry per in-progress uuid.
            pendingChunkedMessageUuidQueue.add(msgMetadata.getUuid());
        }

        // discard message if chunk is out-of-order
        if (chunkedMsgCtx == null || chunkedMsgCtx.chunkedMsgBuffer == null
                || msgMetadata.getChunkId() != (chunkedMsgCtx.lastChunkedMessageId + 1)) {
            // Filter and ack duplicated chunks instead of discard ctx.
            // For example:
            //     Chunk-1 sequence ID: 0, chunk ID: 0, msgID: 1:1
            //     Chunk-2 sequence ID: 0, chunk ID: 1, msgID: 1:2
            //     Chunk-3 sequence ID: 0, chunk ID: 2, msgID: 1:3
            //     Chunk-4 sequence ID: 0, chunk ID: 1, msgID: 1:4
            //     Chunk-5 sequence ID: 0, chunk ID: 2, msgID: 1:5
            //     Chunk-6 sequence ID: 0, chunk ID: 3, msgID: 1:6
            // We should filter and ack chunk-4 and chunk-5.
            if (chunkedMsgCtx != null && msgMetadata.getChunkId() <= chunkedMsgCtx.lastChunkedMessageId) {
                log.warn().attr("producerName", msgMetadata.getProducerName())
                        .attr("msgId", msgId)
                        .attr("lastChunkedMessageId", chunkedMsgCtx.lastChunkedMessageId)
                        .attr("chunkId", msgMetadata.getChunkId())
                        .attr("sequenceId", msgMetadata.getSequenceId())
                        .log("Receive a duplicated chunk message with"
                                + " messageId, last-chunk-Id,"
                                + " chunkId, sequenceId");
                compressedPayload.release();
                // Just like the above logic of receiving the first chunk again. We only ack this chunk in the message
                // duplication case.
                boolean isDuplicatedChunk = Arrays.stream(chunkedMsgCtx.chunkedMessageIds)
                        .noneMatch(messageId1 -> messageId1 != null && messageId1.ledgerId == messageId.getLedgerId()
                                && messageId1.entryId == messageId.getEntryId());
                if (isDuplicatedChunk) {
                    deferredAcks.add(msgId);
                }
                return null;
            }
            // means we lost the first chunk: should never happen
            log.info().attr("messageId", msgId)
                    .attr("lastChunkId", (chunkedMsgCtx != null ? chunkedMsgCtx.lastChunkedMessageId : null))
                    .attr("chunkId", msgMetadata.getChunkId())
                    .attr("uuid", msgMetadata.getUuid())
                    .log("Received unexpected chunk messageId");
            if (chunkedMsgCtx != null) {
                if (chunkedMsgCtx.chunkedMsgBuffer != null) {
                    ReferenceCountUtil.safeRelease(chunkedMsgCtx.chunkedMsgBuffer);
                }
                chunkedMsgCtx.recycle();
                // The ctx was counted and enqueued when its first chunk created it, so keep the rest of the
                // bookkeeping in sync with the map removal: drop the queue entry (no ghost) and decrement the count
                // (otherwise it drifts upward and prematurely triggers removeOldestPendingChunkedMessage).
                pendingChunkedMessageUuidQueue.remove(msgMetadata.getUuid());
                pendingChunkedMessageCount--;
            }
            chunkedMessagesMap.remove(msgMetadata.getUuid());
            compressedPayload.release();
            // This discarded chunk consumed a broker flow-control permit. Non-last chunks already
            // had their permit returned at the top of this method (increaseAvailablePermits when
            // chunkId != last); the last chunk did not. Return it here so that tearing a chunked
            // message apart (expiry/eviction/orphaned last chunk) does not leak permits, which would
            // otherwise drain the consumer's available permits to zero and stall dispatch.
            if (msgMetadata.getChunkId() == (msgMetadata.getNumChunksFromMsg() - 1)) {
                increaseAvailablePermits(cnx);
            }
            if (expireTimeOfIncompleteChunkedMessageMillis > 0
                    && System.currentTimeMillis() > (msgMetadata.getPublishTime()
                            + expireTimeOfIncompleteChunkedMessageMillis)) {
                deferredAcks.add(msgId);
            } else {
                trackMessage(msgId);
            }
            return null;
        }

        chunkedMsgCtx.chunkedMessageIds[msgMetadata.getChunkId()] = msgId;
        // append the chunked payload and update lastChunkedMessage-id
        try {
            chunkedMsgCtx.chunkedMsgBuffer.writeBytes(compressedPayload);
        } catch (RuntimeException e) {
            // A malformed chunk that overflows the advertised total size: the incoming chunk is still owned here.
            compressedPayload.release();
            throw e;
        }
        chunkedMsgCtx.lastChunkedMessageId = msgMetadata.getChunkId();

        // if final chunk is not received yet then release payload and return
        if (msgMetadata.getChunkId() != (msgMetadata.getNumChunksFromMsg() - 1)) {
            compressedPayload.release();
            return null;
        }

        // Last chunk assembled. Release the incoming chunk and hand the assembled (still-compressed) buffer back to the
        // caller. Decompression is intentionally left to the caller, outside chunkedMessageLock, so the codec work (and
        // any discardCorruptedMessage on failure) does not serialize other chunked-message completions or expiry.
        compressedPayload.release();
        return chunkedMsgCtx.chunkedMsgBuffer;
    }

    /**
     * Notify waiting asyncReceive request with the received message.
     *
     * @param message
     */
    void notifyPendingReceivedCallback(final Message<T> message, Exception exception) {
        if (message instanceof MessageImpl) {
            MessageImpl<T> messageImpl = (MessageImpl<T>) message;
            if (isStaleMessage(messageImpl)) {
                MessageId messageId = messageImpl.getMessageId();
                ClientCnx currentCnx = cnx();
                removeChunkMapping(messageId);
                if (currentCnx != null && messageImpl.getCnx() == currentCnx) {
                    increaseAvailablePermits(currentCnx);
                }
                messageImpl.release();
                return;
            }
        }
        if (pendingReceives.isEmpty()) {
            if (getState() != State.Closing && getState() != State.Closed) {
                log.error().attr("message", message)
                    .attr("pendingReceives-size", pendingReceives.size())
                    .log("If you received this log, it means that you encountered a bug: a message was"
                        + " dropped internally, the client-side will encounter a crucial issue: this message will"
                        + " never be consumed until the consumer is restarted or the topic is unloaded.");
            }
            return;
        }

        // fetch receivedCallback from queue
        final CompletableFuture<Message<T>> receivedFuture = nextPendingReceive();
        if (receivedFuture == null) {
            if (getState() != State.Closing && getState() != State.Closed) {
                log.error().attr("message", message)
                    .log("The pendingReceives pulled out a null conpletableFuture object. If you received this log,"
                        + " it means that you encountered a bug: a message was"
                        + " dropped internally, the client-side will encounter a crucial issue: this message will never"
                        + " be consumed until the consumer is restarted or the topic is unloaded.");
            }
            return;
        }

        if (exception != null) {
            internalPinnedExecutor.execute(() -> receivedFuture.completeExceptionally(exception));
            return;
        }

        if (message == null) {
            IllegalStateException e = new IllegalStateException("received message can't be null");
            internalPinnedExecutor.execute(() -> receivedFuture.completeExceptionally(e));
            return;
        }

        if (getCurrentReceiverQueueSize() == 0) {
            // call interceptor and complete received callback
            trackMessage(message);
            interceptAndComplete(message, receivedFuture);
            return;
        }

        // increase incomingMessageSize here because the size would be decreased in messageProcessed() next step
        increaseIncomingMessageSize(message);
        // increase permits for available message-queue
        messageProcessed(message);
        // call interceptor and complete received callback
        interceptAndComplete(message, receivedFuture);
    }

    private void interceptAndComplete(final Message<T> message, final CompletableFuture<Message<T>> receivedFuture) {
        // call proper interceptor
        final Message<T> interceptMessage = beforeConsume(message);
        // return message to receivedCallback
        completePendingReceive(receivedFuture, interceptMessage);
    }

    void receiveIndividualMessagesFromBatch(BrokerEntryMetadata brokerEntryMetadata, MessageMetadata msgMetadata,
                                            int redeliveryCount, long[] ackSet, ByteBuf uncompressedPayload,
                                            MessageIdData messageId, ClientCnx cnx, long consumerEpoch,
                                            boolean isEncrypted) {
        int batchSize = msgMetadata.getNumMessagesInBatch();
        if (batchSize <= 0) {
            log.warn().attr("messageId", messageId).attr("batchSize", batchSize)
                    .log("unable to obtain message in batch");
            discardCorruptedMessage(messageId, cnx, ValidationError.BatchDeSerializeError, 0);
            return;
        }

        // create ack tracker for entry aka batch
        MessageIdImpl batchMessage = new MessageIdImpl(messageId.getLedgerId(), messageId.getEntryId(),
                getPartitionIndex());
        List<MessageImpl<T>> possibleToDeadLetter = null;
        if (deadLetterPolicy != null && redeliveryCount >= deadLetterPolicy.getMaxRedeliverCount()) {
            possibleToDeadLetter = new ArrayList<>();
        }
        Deque<MessageImpl<T>> pendingDeadLetterDeliveries = possibleToDeadLetter != null
                && redeliveryCount == deadLetterPolicy.getMaxRedeliverCount() ? new ArrayDeque<>() : null;

        BitSet ackSetInMessageId = BatchMessageIdImpl.newAckSet(batchSize);
        DiscardedBatchIndexes discardedBatchIndexes =
                conf.isBatchIndexAckEnabled() ? null : new DiscardedBatchIndexes();
        BitSetRecyclable ackBitSet = null;
        if (ackSet != null && ackSet.length > 0) {
            ackBitSet = BitSetRecyclable.valueOf(ackSet);
            ackSetInMessageId.and(BitSet.valueOf(ackSet));
        }
        // Capture before any delivered message can concurrently clear bits in ackSetInMessageId.
        final int chargedPermits = ackSetInMessageId.cardinality();

        SingleMessageMetadata singleMessageMetadata = new SingleMessageMetadata();
        int skippedMessages = 0;
        int deliveredMessages = 0;
        BitSet skippedPrefixIndexes = null;
        BitSet duplicatePrefixIndexes = null;
        boolean failed = false;
        try {
            for (int i = 0; i < batchSize; ++i) {
                final MessageImpl<T> message;
                try {
                    message = newSingleMessage(i, batchSize, brokerEntryMetadata, msgMetadata,
                            singleMessageMetadata, uncompressedPayload, batchMessage, schema, true,
                            ackBitSet, ackSetInMessageId, discardedBatchIndexes, redeliveryCount, consumerEpoch,
                            isEncrypted, cnx);
                } catch (IllegalStateException e) {
                    failed = true;
                    log.warn().attr("messageId", batchMessage).attr("failedIndex", i)
                            .attr("batchSize", batchSize).exception(e)
                            .log("unable to obtain message in batch");
                    int remainingPermits = Math.max(0, chargedPermits - deliveredMessages);
                    discardCorruptedBatchTail(batchMessage, cnx, ackSetInMessageId, discardedBatchIndexes, i, batchSize,
                            skippedPrefixIndexes, duplicatePrefixIndexes, deliveredMessages > 0,
                            ValidationError.BatchDeSerializeError, remainingPermits);
                    break;
                }
                if (message == null) {
                    // If it is not in ackBitSet, it means Broker does not want to deliver it to the client, and
                    // did not decrease the permits in the broker-side.
                    // So do not acquire more permits for this message.
                    // Why not skip this single message in the first line of for-loop block? We need call
                    // "newSingleMessage" to move "payload.readerIndex" to a correct value to get the correct data.
                    if (!isSingleMessageAcked(ackBitSet, i)) {
                        skippedMessages++;
                        if (skippedPrefixIndexes == null) {
                            skippedPrefixIndexes = new BitSet();
                        }
                        skippedPrefixIndexes.set(i);
                    }
                    continue;
                }
                if (acknowledgmentsGroupingTracker.isDuplicate(message.getMessageId())) {
                    message.release();
                    skippedMessages++;
                    if (duplicatePrefixIndexes == null) {
                        duplicatePrefixIndexes = new BitSet();
                    }
                    duplicatePrefixIndexes.set(i);
                    continue;
                }
                if (possibleToDeadLetter != null) {
                    try {
                        possibleToDeadLetter.add(message.unpooledCopy());
                    } catch (Throwable t) {
                        message.release();
                        throw t;
                    }
                    // Skip the message which reaches the max redelivery count.
                    if (redeliveryCount > deadLetterPolicy.getMaxRedeliverCount()) {
                        message.release();
                        skippedMessages++;
                        continue;
                    }
                }
                if (pendingDeadLetterDeliveries != null) {
                    pendingDeadLetterDeliveries.add(message);
                } else {
                    executeNotifyCallback(message);
                    deliveredMessages++;
                }
            }
            if (!failed && possibleToDeadLetter != null) {
                // Publish the complete batch before an application callback can acknowledge it or close the consumer.
                boolean cached = cachePossibleDeadLetterMessages(batchMessage, possibleToDeadLetter, cnx);
                if (redeliveryCount > deadLetterPolicy.getMaxRedeliverCount()) {
                    if (cached) {
                        redeliverUnacknowledgedMessages(Collections.singleton(batchMessage));
                    }
                } else if (cached) {
                    while (!pendingDeadLetterDeliveries.isEmpty()) {
                        if (cnx != cnx() || getState() == State.Closing || getState() == State.Closed) {
                            break;
                        }
                        executeNotifyCallback(pendingDeadLetterDeliveries.peekFirst());
                        pendingDeadLetterDeliveries.removeFirst();
                    }
                }
            }
        } finally {
            if (pendingDeadLetterDeliveries != null) {
                pendingDeadLetterDeliveries.forEach(MessageImpl::release);
            }
            if (ackBitSet != null) {
                ackBitSet.recycle();
            }
        }

        log.debug().attr("size", incomingMessages.size())
                .attr("remainingCapacity", incomingMessages.remainingCapacity())
                .log("enqueued messages in batch. queue size -, available queue size");

        if (!failed && skippedMessages > 0) {
            increaseAvailablePermits(cnx, skippedMessages);
        }
    }

    /**
     * Whether an entry that is delivered as a single message has to be discarded because it is prior to
     * {@link #startMessageId}.
     */
    boolean isEntryBeforeStart(MessageIdImpl messageId) {
        // If the topic is non-persistent, we should not ignore any messages.
        MessageIdAdv start = startMessageId;
        if (topicName.isPersistent() && !resetIncludeHead && isSameEntry(messageId, start)) {
            log.debug().attr("startMessageId", start)
                    .log("Ignoring message from before the startMessageId");
            return true;
        }
        return false;
    }

    private boolean isPriorBatchIndex(long idx, MessageIdAdv start) {
        return resetIncludeHead ? idx < start.getBatchIndex() : idx <= start.getBatchIndex();
    }

    private static boolean isSameEntry(MessageIdImpl messageId, MessageIdAdv start) {
        return start != null && messageId.getLedgerId() == start.getLedgerId()
                && messageId.getEntryId() == start.getEntryId();
    }

    /**
     * Record the event that one message has been processed by the application.
     *
     * Periodically, it sends a Flow command to notify the broker that it can push more messages
     */
    @Override
    protected synchronized void messageProcessed(Message<?> msg) {
        ClientCnx currentCnx = cnx();
        ClientCnx msgCnx = ((MessageImpl<?>) msg).getCnx();
        int encryptedBatchSize = msg.getEncryptionCtx().filter(EncryptionContext::isEncrypted)
                .flatMap(EncryptionContext::getBatchSize).orElse(0);
        if (encryptedBatchSize > 1) {
            // An undecryptable batch is delivered as one message, covering the last index reported by the broker.
            MessageIdAdv id = (MessageIdAdv) msg.getMessageId();
            lastDequeuedMessageId = new BatchMessageIdImpl(id.getLedgerId(), id.getEntryId(),
                    id.getPartitionIndex(), encryptedBatchSize - 1);
        } else {
            lastDequeuedMessageId = msg.getMessageId();
        }

        messagesPrefetchedGauge.decrement();
        messagesReceivedCounter.increment();

        bytesPrefetchedGauge.subtract(msg.size());
        bytesReceivedCounter.add(msg.size());

        if (msgCnx != currentCnx) {
            // The processed message did belong to the old queue that was cleared after reconnection.
        } else {
            if (listener == null && !parentConsumerHasListener) {
                increaseAvailablePermits(currentCnx);
            }
            stats.updateNumMsgsReceived(msg);

            trackMessage(msg);
        }
        decreaseIncomingMessageSize(msg);
    }

    protected void trackMessage(Message<?> msg) {
        if (msg != null) {
            trackMessage(msg.getMessageId(), msg.getRedeliveryCount());
        }
    }

    protected void trackMessage(MessageId messageId) {
            trackMessage(messageId, 0);
    }

    /**
     * Never track on a non-persistent topic. The broker stores nothing to replay there, so an ack timeout can
     * never produce a redelivery, and an ack does not clear the tracker either: the consumer installs
     * {@link NonPersistentAcknowledgmentGroupingTracker}, whose {@code addAcknowledgment} is a no-op, while the
     * tracker is only cleared from the persistent one. Tracking would therefore fill up even for an application
     * that acks everything, and the resulting timeout clears the receive queue, destroying messages for good.
     */
    @Override
    protected boolean isAckTimeoutTrackingEnabled() {
        return super.isAckTimeoutTrackingEnabled() && topicName.isPersistent();
    }

    protected void trackMessage(MessageId messageId, int redeliveryCount) {
        if (isAckTimeoutTrackingEnabled() && messageId instanceof MessageIdImpl) {
            MessageId id = MessageIdAdvUtils.discardBatch(messageId);
            if (hasParentConsumer) {
                //TODO: check parent consumer here
                // we should no longer track this message, TopicsConsumer will take care from now onwards
                unAckedMessageTracker.remove(id);
            } else {
                trackUnAckedMsgIfNoListener(id, redeliveryCount);
            }
        }
    }

    void increaseAvailablePermits(MessageImpl<?> msg) {
        ClientCnx currentCnx = cnx();
        ClientCnx msgCnx = msg.getCnx();
        if (msgCnx == currentCnx) {
            increaseAvailablePermits(currentCnx);
        }
    }

    void increaseAvailablePermits(ClientCnx currentCnx) {
        increaseAvailablePermits(currentCnx, 1);
    }

    /**
     * Accumulate permit credit without sending FLOW; return the updated balance.
     */
    int addAvailablePermits(int delta) {
        return AVAILABLE_PERMITS_UPDATER.addAndGet(this, delta);
    }

    @Override
    protected void completePendingBatchReceive(CompletableFuture<Messages<T>> future, Messages<T> messages) {
        flushBatchReceivePermits();
        super.completePendingBatchReceive(future, messages);
    }

    private void flushBatchReceivePermits() {
        if (batchReceiveNeedsPermits(getAvailablePermits())) {
            synchronized (this) {
                if (isConnected()) {
                    flushAvailablePermitsToBroker(cnx());
                }
            }
        }
    }

    private boolean batchReceiveNeedsPermits(int available) {
        // A capped queue may not fit a full batch while we hold back permits below the usual threshold.
        return available > 0 && conf.isAutoScaledReceiverQueueSizeEnabled()
                && batchReceivePolicy.getMaxNumMessages() > maxReceiverQueueSize - available
                && !drainingBatch && hasPendingBatchReceive();
    }

    protected void increaseAvailablePermits(ClientCnx currentCnx, int delta) {
        int available = addAvailablePermits(delta);
        while (!paused && (available >= getCurrentReceiverQueueSize() / 2 || batchReceiveNeedsPermits(available))) {
            if (AVAILABLE_PERMITS_UPDATER.compareAndSet(this, available, 0)) {
                log.debug().attr("available", available)
                        .log("Sending permit-cmd to broker with available permits =");
                sendFlowPermitsToBroker(currentCnx, available);
                break;
            } else {
                available = AVAILABLE_PERMITS_UPDATER.get(this);
            }
        }
    }

    public void increaseAvailablePermits(int delta) {
        increaseAvailablePermits(cnx(), delta);
    }

    @Override
    protected void setCurrentReceiverQueueSize(int newSize) {
        checkArgument(newSize > 0, "receiver queue size should larger than 0");
        synchronized (receiverQueuePermitLock) {
            int oldSize = CURRENT_RECEIVER_QUEUE_SIZE_UPDATER.getAndSet(this, newSize);
            int delta = newSize - oldSize;
            log.debug().attr("oldSize", oldSize)
                    .attr("newSize", newSize)
                    .attr("delta", delta)
                    .log("update currentReceiverQueueSize from to, increaseAvailablePermits by");
            ClientCnx currentCnx = cnx();
            // Keep resize deltas while an unsubscribe is pending, since failure restores this subscription.
            if (receiverQueuePermitPhase == ReceiverQueuePermitPhase.INITIALIZED
                    && currentCnx != null) {
                increaseAvailablePermits(currentCnx, delta);
            }
        }
    }

    @Override
    public void pause() {
        paused = true;
    }

    /**
     * Flushes all available permits to the broker without the half-queue threshold.
     * Used by {@link #resume()} to eagerly top up the broker's permit window.
     * The method sends exactly what is owed; it never over-grants.
     *
     * @param currentCnx the connection to send permits on
     */
    private void flushAvailablePermitsToBroker(ClientCnx currentCnx) {
        int available = AVAILABLE_PERMITS_UPDATER.get(this);
        while (available > 0 && !paused) {
            if (AVAILABLE_PERMITS_UPDATER.compareAndSet(this, available, 0)) {
                log.debug().attr("available", available)
                        .log("Flushing all available permits to broker");
                sendFlowPermitsToBroker(currentCnx, available);
                break;
            } else {
                available = AVAILABLE_PERMITS_UPDATER.get(this);
            }
        }
    }

    @Override
    public synchronized void resume() {
        if (paused) {
            paused = false;
            // A new connection can be installed before SUBSCRIBE completes. Its initial permit grant
            // replaces the old available permits after flushing pending ACKs under this same lock.
            if (isConnected()) {
                flushAvailablePermitsToBroker(cnx());
            }
        }
    }

    @Override
    public long getLastDisconnectedTimestamp() {
        return connectionHandler.lastConnectionClosedTimestamp;
    }

    /**
     * Represents the outcome of a message decryption attempt for the consumer.
     */
    private static class DecryptResult {
        private final boolean success;
        private final ByteBuf payload;

        private DecryptResult(boolean success, ByteBuf decryptedPayload) {
            this.success = success;
            this.payload = decryptedPayload;
        }

        /**
         * Returns true if the message should be discarded and not delivered to the consumer user.
         */
        public boolean shouldDiscard() {
            return this.payload == null;
        }

        /**
         * Creates a result indicating decryption succeeded and the payload is ready for use.
         */
        public static DecryptResult success(ByteBuf decryptedPayload) {
            return new DecryptResult(true, decryptedPayload);
        }

        /**
         * Creates a result indicating decryption failed, but the message should still be delivered.
         */
        public static DecryptResult failure(ByteBuf decryptedPayload) {
            return new DecryptResult(false, decryptedPayload);
        }

        /**
         * Creates a result indicating the message should be discarded.
         */
        public static DecryptResult discard() {
            return new DecryptResult(false, null);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private DecryptResult decryptPayloadIfNeeded(MessageIdData messageId, int redeliveryCount,
                                                 MessageMetadata msgMetadata,
                                                 ByteBuf payload, ClientCnx currentCnx, long[] ackSet) {

        if (msgMetadata.getEncryptionKeysCount() == 0) {
            return DecryptResult.success(payload.retain());
        }
        int batchSize = msgMetadata.getNumMessagesInBatch();
        // If KeyReader is not configured throw exception based on config param
        if (conf.getCryptoKeyReader() == null) {
            return handleCryptoFailure(payload, messageId, currentCnx, redeliveryCount, batchSize, ackSet, true);
        }

        int maxDecryptedSize = msgCrypto.getMaxOutputSize(payload.readableBytes());
        ByteBuf decryptedData = PulsarByteBufAllocator.DEFAULT.buffer(maxDecryptedSize);
        ByteBuffer nioDecryptedData = decryptedData.nioBuffer(0, maxDecryptedSize);
        if (((MessageCrypto) msgCrypto).decrypt(() -> msgMetadata, payload.nioBuffer(),
                nioDecryptedData, conf.getCryptoKeyReader())) {
            decryptedData.writerIndex(nioDecryptedData.limit());
            return DecryptResult.success(decryptedData);
        }

        decryptedData.release();

        return handleCryptoFailure(payload, messageId, currentCnx, redeliveryCount, batchSize, ackSet, false);
    }

    private DecryptResult handleCryptoFailure(ByteBuf payload, MessageIdData messageId, ClientCnx currentCnx,
            int redeliveryCount, int batchSize, long[] ackSet, boolean cryptoReaderNotExist) {

        if (conf.getDecryptFailListener() != null) {
            return DecryptResult.failure(payload.retain());
        }
        switch (conf.getCryptoFailureAction()) {
        case CONSUME:
            if (cryptoReaderNotExist) {
                log.warn("CryptoKeyReader interface is not implemented. Consuming encrypted message.");
            } else {
                // Note, batch message will fail to consume even if config is set to consume
                log.warn().attr("messageId", messageId)
                        .log("Decryption failed. Consuming encrypted message since config is set to consume.");
            }
            return DecryptResult.failure(payload.retain());
        case DISCARD:
            if (cryptoReaderNotExist) {
                log.warn().attr("size", batchSize)
                        .log("Skipping decryption since CryptoKeyReader"
                                + " interface is not implemented and config"
                                + " is set to discard message with batch"
                                + " size");
            } else {
                log.warn().attr("ledgerId", messageId.getLedgerId())
                        .attr("entryId", messageId.getEntryId())
                        .attr("batchIndex", messageId.getBatchIndex())
                        .log("[--] Discarding message since decryption failed " + "and config is set to discard");
            }
            int chargedPermits = ackSet.length > 0 ? LongArrayAckSets.cardinality(ackSet) : batchSize;
            discardMessage(messageId, currentCnx, ValidationError.DecryptionError, chargedPermits);
            return DecryptResult.discard();
        case FAIL:
            if (cryptoReaderNotExist) {
                log.error().attr("messageId", messageId)
                        .log("Message delivery failed since"
                                + " CryptoKeyReader interface is not"
                                + " implemented to consume encrypted"
                                + " message");
            } else {
                log.error().attr("messageId", messageId)
                        .log("Message delivery failed since unable to decrypt incoming message");
            }
            MessageId m = new MessageIdImpl(messageId.getLedgerId(), messageId.getEntryId(), partitionIndex);
            if (isAckTimeoutTrackingEnabled()) {
                unAckedMessageTracker.add(m, redeliveryCount);
            }
            return DecryptResult.discard();
        default:
            log.warn("Invalid crypto failure state found, continue message consumption.");
            return DecryptResult.failure(payload.retain());
        }
    }

    /**
     * Returns the max uncompressed size of a message payload: the configured value when it is set, otherwise the
     * lower of the default limit and 50% of the max direct memory. A value less than or equal to 0 means no limit.
     */
    @VisibleForTesting
    static long resolveMaxMessageUncompressedSize(ClientConfigurationData conf, long maxDirectMemory) {
        if (conf.getMaxMessageUncompressedSize() != null) {
            return conf.getMaxMessageUncompressedSize();
        }
        return Math.min(Commands.DEFAULT_MAX_MESSAGE_UNCOMPRESSED_SIZE, maxDirectMemory / 2);
    }

    /**
     * Returns the max uncompressed size of a payload assembled from the given number of chunks. Each chunk may be up
     * to the larger of maxMessageUncompressedSize and the broker's maxMessageSize: a message the broker accepts is not
     * rejected because the limit is configured below maxMessageSize. A value less than or equal to 0 means no limit.
     *
     * @param maxMessageUncompressedSize the resolved limit, see {@link #resolveMaxMessageUncompressedSize}
     * @param maxMessageSize the max message size the broker sent when the connection was opened
     * @param numChunks the number of chunks, 1 for a message that isn't chunked
     */
    @VisibleForTesting
    static long effectiveMaxMessageUncompressedSize(long maxMessageUncompressedSize, int maxMessageSize,
                                                    int numChunks) {
        if (maxMessageUncompressedSize <= 0) {
            return maxMessageUncompressedSize;
        }
        long maxChunkUncompressedSize = Math.max(maxMessageUncompressedSize, maxMessageSize);
        return maxChunkUncompressedSize > Long.MAX_VALUE / numChunks
                ? Long.MAX_VALUE : maxChunkUncompressedSize * numChunks;
    }

    /**
     * @param numChunks the number of chunks the payload was assembled from, 1 for a message that isn't chunked; the
     *                  max uncompressed size applies to each chunk, see {@link #effectiveMaxMessageUncompressedSize}
     * @param chargedPermits the permits the broker charged for the message, returned when it is discarded or
     *                       cannot be decompressed
     * @param redeliveryCount the redelivery count of the message, logged when it cannot be decompressed
     */
    private ByteBuf uncompressPayloadIfNeeded(MessageIdData messageId, MessageMetadata msgMetadata, ByteBuf payload,
            ClientCnx currentCnx, boolean checkMaxMessageSize, int numChunks, int chargedPermits,
            int redeliveryCount) {
        CompressionType compressionType = msgMetadata.getCompression();
        CompressionCodec codec = CompressionCodecProvider.getCompressionCodec(compressionType);
        int uncompressedSize = msgMetadata.getUncompressedSize();
        int payloadSize = payload.readableBytes();
        if (checkMaxMessageSize && payloadSize > getConnectionHandler().getMaxMessageSize()) {
            // payload size is itself corrupted since it cannot be bigger than the MaxMessageSize
            log.error().attr("size", payloadSize)
                    .attr("messageId", messageId)
                    .log("Got corrupted payload message size at");
            discardCorruptedMessage(messageId, currentCnx, ValidationError.UncompressedSizeCorruption);
            return null;
        }
        long maxUncompressedSize = effectiveMaxMessageUncompressedSize(this.maxMessageUncompressedSize,
                getConnectionHandler().getMaxMessageSize(), numChunks);
        try {
            ByteBuf uncompressedPayload = codec.decode(payload, uncompressedSize, maxUncompressedSize);
            return uncompressedPayload;
        } catch (IOException | RuntimeException e) {
            // A codec reports a payload it cannot decode, or an uncompressed size above the limit, as an
            // IOException, and a payload that the Airlift decompressors reject as an unchecked exception. Either
            // way the message is not delivered to the application and doesn't escape the IO thread. It is neither
            // acknowledged nor negatively acknowledged: it stays unacknowledged in the subscription, so it isn't
            // lost, and it isn't redelivered in a loop. It is delivered again when the consumer reconnects or the
            // unacknowledged messages are redelivered, so it can be received by a consumer with a higher
            // maxMessageUncompressedSize, or skipped by an operator.
            var logEvent = log.error().attr("compressionType", compressionType)
                    .attr("messageId", messageId)
                    .attr("uncompressedSize", uncompressedSize)
                    .attr("maxMessageUncompressedSize", maxUncompressedSize)
                    .attr("redeliveryCount", redeliveryCount)
                    .exceptionMessage(e);
            if (e instanceof RuntimeException) {
                logEvent = logEvent.exception(e);
            }
            logEvent.log("Failed to decompress message, skipping it and leaving it unacknowledged");
            increaseAvailablePermits(currentCnx, chargedPermits);
            stats.incrementNumReceiveFailed();
            return null;
        }
    }

    private boolean verifyChecksum(ByteBuf headersAndPayload, MessageIdData messageId) {

        if (hasChecksum(headersAndPayload)) {
            int checksum = Commands.readChecksum(headersAndPayload);
            int computedChecksum = Crc32cIntChecksum.computeChecksum(headersAndPayload);
            if (checksum != computedChecksum) {
                log.error().attr("messageId", messageId)
                        .attr("receivedChecksum", "0x" + Long.toHexString(checksum))
                        .attr("computedChecksum", "0x" + Integer.toHexString(computedChecksum))
                        .log("Checksum mismatch for message");
                return false;
            }
        }

        return true;
    }

    private void discardCorruptedBatch(MessageIdImpl messageId, ClientCnx currentCnx,
                                       BitSet ackSetInMessageId, DiscardedBatchIndexes discardedBatchIndexes,
                                       BitSet retainedIndexes, ValidationError validationError, int permits) {
        BitSetRecyclable pendingAckSet = null;
        boolean emptyAfterClear;
        synchronized (ackSetInMessageId) {
            if (!ackSetInMessageId.intersects(retainedIndexes)) {
                ackSetInMessageId.clear();
                if (discardedBatchIndexes != null) {
                    discardedBatchIndexes.markEntryAcknowledged();
                }
                emptyAfterClear = true;
            } else {
                if (discardedBatchIndexes != null && !conf.isBatchIndexAckEnabled()) {
                    BitSet discarded = BitSet.valueOf(ackSetInMessageId.toLongArray());
                    discarded.andNot(retainedIndexes);
                    if (!discarded.isEmpty()) {
                        discardedBatchIndexes.record(discarded);
                    }
                }
                ackSetInMessageId.and(retainedIndexes);
                emptyAfterClear = false;
                if (conf.isBatchIndexAckEnabled()) {
                    pendingAckSet = BitSetRecyclable.valueOf(ackSetInMessageId.toLongArray());
                }
            }
        }
        sendCorruptedBatchDiscardAck(messageId, currentCnx, emptyAfterClear, pendingAckSet, validationError, permits);
    }

    private void discardCorruptedBatchTail(MessageIdImpl messageId, ClientCnx currentCnx,
                                           BitSet ackSetInMessageId, DiscardedBatchIndexes discardedBatchIndexes,
                                           int failedIndex, int batchSize, BitSet skippedPrefixIndexes,
                                           BitSet duplicatePrefixIndexes, boolean anyDelivered,
                                           ValidationError validationError, int permits) {
        BitSetRecyclable pendingAckSet = null;
        boolean emptyAfterClear;
        synchronized (ackSetInMessageId) {
            if (!anyDelivered || !hasRemainingPrefixBit(ackSetInMessageId, failedIndex,
                    skippedPrefixIndexes, duplicatePrefixIndexes)) {
                ackSetInMessageId.clear();
                if (discardedBatchIndexes != null) {
                    discardedBatchIndexes.markEntryAcknowledged();
                }
                emptyAfterClear = true;
            } else {
                if (discardedBatchIndexes != null && !conf.isBatchIndexAckEnabled()) {
                    BitSet discarded = collectDiscardedIndexes(ackSetInMessageId, failedIndex, batchSize,
                            skippedPrefixIndexes);
                    if (discarded != null) {
                        discardedBatchIndexes.record(discarded);
                    }
                }
                ackSetInMessageId.clear(failedIndex, batchSize);
                if (skippedPrefixIndexes != null) {
                    ackSetInMessageId.andNot(skippedPrefixIndexes);
                }
                if (duplicatePrefixIndexes != null) {
                    ackSetInMessageId.andNot(duplicatePrefixIndexes);
                }
                emptyAfterClear = false;
                if (conf.isBatchIndexAckEnabled()) {
                    pendingAckSet = BitSetRecyclable.valueOf(ackSetInMessageId.toLongArray());
                }
            }
        }
        sendCorruptedBatchDiscardAck(messageId, currentCnx, emptyAfterClear, pendingAckSet, validationError, permits);
    }

    private static boolean hasRemainingPrefixBit(BitSet ackSetInMessageId, int failedIndex,
                                                 BitSet skippedPrefixIndexes, BitSet duplicatePrefixIndexes) {
        for (int i = ackSetInMessageId.nextSetBit(0); i >= 0 && i < failedIndex;
                i = ackSetInMessageId.nextSetBit(i + 1)) {
            if ((skippedPrefixIndexes == null || !skippedPrefixIndexes.get(i))
                    && (duplicatePrefixIndexes == null || !duplicatePrefixIndexes.get(i))) {
                return true;
            }
        }
        return false;
    }

    private static BitSet collectDiscardedIndexes(BitSet ackSetInMessageId, int failedIndex, int batchSize,
                                                  BitSet skippedPrefixIndexes) {
        BitSet discarded = null;
        for (int i = ackSetInMessageId.nextSetBit(failedIndex); i >= 0 && i < batchSize;
                i = ackSetInMessageId.nextSetBit(i + 1)) {
            if (discarded == null) {
                discarded = new BitSet();
            }
            discarded.set(i);
        }
        if (skippedPrefixIndexes != null) {
            for (int i = skippedPrefixIndexes.nextSetBit(0); i >= 0;
                    i = skippedPrefixIndexes.nextSetBit(i + 1)) {
                if (ackSetInMessageId.get(i)) {
                    if (discarded == null) {
                        discarded = new BitSet();
                    }
                    discarded.set(i);
                }
            }
        }
        return discarded;
    }

    private void sendCorruptedBatchDiscardAck(MessageIdImpl messageId, ClientCnx currentCnx,
                                              boolean emptyAfterClear, BitSetRecyclable pendingAckSet,
                                              ValidationError validationError, int permits) {
        try {
            log.error().attr("messageId", messageId)
                    .log("Discarding corrupted message");
            if (emptyAfterClear) {
                unAckedMessageTracker.remove(messageId);
                sendDiscardAck(messageId.getLedgerId(), messageId.getEntryId(), null, currentCnx, validationError);
            } else if (pendingAckSet != null) {
                sendDiscardAck(messageId.getLedgerId(), messageId.getEntryId(), pendingAckSet,
                        currentCnx, validationError);
            }
        } finally {
            if (pendingAckSet != null) {
                pendingAckSet.recycle();
            }
        }
        if (permits > 0) {
            increaseAvailablePermits(currentCnx, permits);
        }
        stats.incrementNumReceiveFailed();
    }

    private void discardCorruptedMessage(MessageIdImpl messageId, ClientCnx currentCnx,
                                         ValidationError validationError, int permits) {
        log.error().attr("messageId", messageId)
                .log("Discarding corrupted message");
        sendDiscardAck(messageId.getLedgerId(), messageId.getEntryId(), null, currentCnx, validationError);
        if (permits > 0) {
            increaseAvailablePermits(currentCnx, permits);
        }
        stats.incrementNumReceiveFailed();
    }

    private void discardCorruptedMessage(MessageIdData messageId, ClientCnx currentCnx,
            ValidationError validationError) {
        discardCorruptedMessage(messageId, currentCnx, validationError, 1);
    }

    private void discardCorruptedMessage(MessageIdData messageId, ClientCnx currentCnx,
            ValidationError validationError, int permits) {
        log.error().attr("messageId", messageId)
                .log("Discarding corrupted message");
        discardMessage(messageId, currentCnx, validationError, permits);
    }

    private void discardMessage(MessageIdData messageId, ClientCnx currentCnx, ValidationError validationError,
            int batchMessages) {
        sendDiscardAck(messageId.getLedgerId(), messageId.getEntryId(), null, currentCnx, validationError);
        if (batchMessages > 0) {
            increaseAvailablePermits(currentCnx, batchMessages);
        }
        stats.incrementNumReceiveFailed();
    }

    /**
     * Only acknowledge a durable seek target when this consumer actually skips it. A Shared subscription
     * can dispatch it to another consumer. Send the individual ack on the delivery connection so it cannot
     * be flushed on a later subscription.
     */
    void acknowledgeSkippedEntry(MessageIdImpl messageId, ClientCnx deliveryCnx, MessageIdImpl[] chunks,
                                 BitSet batchAckSet) {
        // The compaction subscription only accepts a cumulative ack with the new compacted ledger ID.
        if (subscriptionMode != SubscriptionMode.Durable || COMPACTION_SUBSCRIPTION.equals(subscription)
                || deliveryCnx != cnx()) {
            return;
        }
        if (chunks != null) {
            // Leave the mapping of an earlier delivery still held by the application alone.
            for (MessageIdImpl chunk : chunks) {
                sendDiscardAck(chunk.getLedgerId(), chunk.getEntryId(), null, deliveryCnx, null);
            }
            return;
        }
        BitSetRecyclable remaining = null;
        if (batchAckSet != null) {
            MessageIdAdv start = startMessageId;
            if (start == null || start.getLedgerId() != messageId.getLedgerId()
                    || start.getEntryId() != messageId.getEntryId()) {
                return;
            }
            synchronized (batchAckSet) {
                // Clear the skipped prefix once in the bitmap shared by the rest of the batch. Even without
                // batch index acks, the last application ack must be able to complete the entry.
                int end = batchAckSet.length();
                if (start.getBatchIndex() >= 0 && start.getBatchIndex() < end) {
                    end = start.getBatchIndex() + (resetIncludeHead ? 0 : 1);
                }
                int firstUnacked = batchAckSet.nextSetBit(0);
                if (firstUnacked < 0 || firstUnacked >= end) {
                    return;
                }
                batchAckSet.clear(0, end);
                if (!batchAckSet.isEmpty()) {
                    if (!conf.isBatchIndexAckEnabled()) {
                        return;
                    }
                    remaining = BitSetRecyclable.valueOf(batchAckSet.toLongArray());
                }
            }
        }
        try {
            sendDiscardAck(messageId.getLedgerId(), messageId.getEntryId(), remaining, deliveryCnx, null);
        } finally {
            if (remaining != null) {
                remaining.recycle();
            }
        }
    }

    private void sendDiscardAck(long ledgerId, long entryId, BitSetRecyclable ackSet,
                                ClientCnx currentCnx, ValidationError validationError) {
        if (currentCnx != null && currentCnx.ctx() != null) {
            ByteBuf cmd = Commands.newAck(consumerId, ledgerId, entryId, ackSet,
                    AckType.Individual, validationError, Collections.emptyMap(), -1);
            currentCnx.ctx().writeAndFlush(cmd, currentCnx.ctx().voidPromise());
        }
    }

    @Override
    String getHandlerName() {
        return subscription;
    }

    @Override
    public boolean isConnected() {
        return getClientCnx() != null && (getState() == State.Ready);
    }

    public boolean isConnected(ClientCnx cnx) {
        return cnx != null && (getState() == State.Ready);
    }

    int getPartitionIndex() {
        return partitionIndex;
    }

    @Override
    public int getAvailablePermits() {
        return AVAILABLE_PERMITS_UPDATER.get(this);
    }

    @Override
    public int numMessagesInQueue() {
        return incomingMessages.size();
    }

    @Override
    public void redeliverUnacknowledgedMessages() {
        // First : synchronized in order to handle consumer reconnect produce race condition, when broker receive
        // redeliverUnacknowledgedMessages and consumer have not be created and
        // then receive reconnect epoch change the broker is smaller than the client epoch, this will cause client epoch
        // smaller than broker epoch forever. client will not receive message anymore.
        // Second : we should synchronized `ClientCnx cnx = cnx()` to
        // prevent use old cnx to send redeliverUnacknowledgedMessages to a old broker
        synchronized (ConsumerImpl.this) {
            ClientCnx cnx = cnx();
            // V1 don't support redeliverUnacknowledgedMessages
            if (cnx != null && cnx.getRemoteEndpointProtocolVersion() < ProtocolVersion.v2.getValue()) {
                if ((getState() == State.Connecting)) {
                    log.warn("Client Connection needs to be established"
                                    + " for redelivery of unacknowledged"
                                    + " messages");
                } else {
                    log.warn("Reconnecting the client to redeliver the messages.");
                    cnx.ctx().close();
                }

                return;
            }

            // clear local message
            int currentSize;
            incomingQueueLock.lock();
            try {
                // we should increase epoch every time, because MultiTopicsConsumerImpl also increase it,
                // we need to keep both epochs the same
                if (conf.getSubscriptionType() == SubscriptionType.Failover
                        || conf.getSubscriptionType() == SubscriptionType.Exclusive) {
                    CONSUMER_EPOCH.incrementAndGet(this);
                }

                // clear local message
                currentSize = clearIncomingMessages();
                unAckedMessageTracker.clear();
            } finally {
                incomingQueueLock.unlock();
            }

            // A reconnect sends the new epoch once it has subscribed.
            if (cnx != null && isConnected(cnx)) {
                cnx.ctx().writeAndFlush(Commands.newRedeliverUnacknowledgedMessages(
                        consumerId, CONSUMER_EPOCH.get(this)), cnx.ctx().voidPromise());
                if (currentSize > 0) {
                    increaseAvailablePermits(cnx, currentSize);
                }
                log.debug().attr("send", currentSize)
                        .log("Redeliver unacked messages and send permits");
            } else if (getState() == State.Closing) {
                // Only a rejected unsubscribe can restore this subscription. Shared consumers also need
                // redelivery even though their epoch does not change.
                pendingRedeliveryPermits = Math.max(0, pendingRedeliveryPermits) + currentSize;
            } else {
                log.warn("Send redeliver messages command but the"
                                + " client is reconnect or close, so don't"
                                + " need to send redeliver command to"
                                + " broker");
            }
        }
    }

    PersistentAcknowledgmentsGroupingTracker chunkRedeliveryTracker() {
        // A multi-topic consumer coordinates redelivery and chunk expansion in the parent.
        return !hasParentConsumer && deadLetterPolicy != null
                && (conf.getSubscriptionType() == SubscriptionType.Shared
                    || conf.getSubscriptionType() == SubscriptionType.Key_Shared)
                && acknowledgmentsGroupingTracker instanceof PersistentAcknowledgmentsGroupingTracker tracker
                ? tracker : null;
    }

    @Override
    public void redeliverUnacknowledgedMessages(Set<MessageId> messageIds) {
        if (messageIds.isEmpty()) {
            return;
        }

        if (conf.getSubscriptionType() != SubscriptionType.Shared
                && conf.getSubscriptionType() != SubscriptionType.Key_Shared) {
            // We cannot redeliver single messages if subscription type is not Shared
            redeliverUnacknowledgedMessages();
            return;
        }
        var tracker = chunkRedeliveryTracker();
        var deferred = tracker != null && messageIds instanceof RedeliverySet batch ? batch.takeDeferredChunks() : null;
        ClientCnx cnx = cnx();
        if (isConnected() && cnx.getRemoteEndpointProtocolVersion() >= ProtocolVersion.v2.getValue()) {
            // A queued copy of an assembled message can be a different delivery after a reconnect.
            int messagesFromQueue = removeExpiredMessagesFromQueue(deferred == null || deferred.isEmpty()
                    ? messageIds : Sets.difference(messageIds, deferred.keySet()));
            Iterables.partition(messageIds, MAX_REDELIVER_UNACKNOWLEDGED).forEach(ids -> {
                getRedeliveryMessageIdData(ids, deferred).thenAccept(messageIdData -> {
                    // A single message can expand into many chunk IDs after a failed DLQ send.
                    for (List<MessageIdData> batch : Lists.partition(messageIdData, MAX_REDELIVER_UNACKNOWLEDGED)) {
                        ByteBuf cmd = Commands.newRedeliverUnacknowledgedMessages(consumerId, batch);
                        cnx.ctx().writeAndFlush(cmd, cnx.ctx().voidPromise());
                    }
                });
            });
            if (messagesFromQueue > 0) {
                increaseAvailablePermits(cnx, messagesFromQueue);
            }
            log.debug().attr("increase", messagesFromQueue)
                    .log("Redeliver unacked messages and increase permits");
            return;
        }
        if (deferred != null) {
            deferred.forEach(tracker::removeChunkSequenceIfNotPending);
        }
        if (cnx == null || (getState() == State.Connecting)) {
            log.warn("Client Connection needs to be established for redelivery of unacknowledged messages");
        } else {
            log.warn("Reconnecting the client to redeliver the messages.");
            cnx.ctx().close();
        }
    }

    @Override
    protected void updateAutoScaleReceiverQueueHint() {
        // Called from the enqueue path right after offer(): the message we just added may
        // already have been drained by a concurrent take() (which doesn't hold
        // incomingQueueLock), so clamp incomingMessages.size() to at least 1 to reflect the
        // post-enqueue state and avoid spuriously clearing the hint in that race.
        boolean prev = scaleReceiverQueueHint.getAndSet(
                getAvailablePermits() + Math.max(1, incomingMessages.size())
                        >= getCurrentReceiverQueueSize());
        log.debug().attr("updateautoscalereceiverqueuehint", prev)
                .attr("get", scaleReceiverQueueHint.get())
                .log("updateAutoScaleReceiverQueueHint ->");
    }

    @Override
    protected void completeOpBatchReceive(OpBatchReceive<T> op) {
        notifyPendingBatchReceivedCallBack(op.future);
    }

    private CompletableFuture<List<MessageIdData>> getRedeliveryMessageIdData(
            List<MessageId> messageIds, Map<MessageIdAdv, MessageIdImpl[]> deferred) {
        if (messageIds == null || messageIds.isEmpty()) {
            return CompletableFuture.completedFuture(Collections.emptyList());
        }
        List<CompletableFuture<List<MessageIdData>>> futures = messageIds.stream().map(originalMessageId -> {
            final MessageIdAdv messageId = (MessageIdAdv) originalMessageId;
            // A chunked message id carries the position of its last chunk only. Read the sequence of all chunks
            // before processPossibleToDLQ, because acknowledging the message removes it from the map even when the
            // acknowledgement fails. The id may be wrapped (TopicMessageIdImpl), which shares the hash and equality
            // of the id it wraps.
            var tracker = messageId instanceof ChunkMessageIdImpl ? chunkRedeliveryTracker() : null;
            final MessageIdImpl[] chunkMessageIds = deferred != null
                    ? deferred.get(messageId) : unAckedChunkedMessageIdSequenceMap.get(messageId);
            if (tracker != null && !tracker.beginChunkRedelivery(messageId, chunkMessageIds)) {
                return CompletableFuture.completedFuture(Collections.<MessageIdData>emptyList());
            }
            CompletableFuture<Boolean> future = processPossibleToDLQ(messageId);
            if (tracker != null) {
                // Direct redelivery can be retried by the application. Only release tracker-owned sequences.
                future = future.whenComplete((sent, error) -> tracker.endChunkRedelivery(messageId, chunkMessageIds,
                        deferred != null && !Boolean.TRUE.equals(sent)));
            }
            return future.thenApply(sendToDLQ -> {
                if (sendToDLQ) {
                    return Collections.<MessageIdData>emptyList();
                }
                if (chunkMessageIds == null || chunkMessageIds.length == 0) {
                    return Collections.singletonList(toRedeliveryMessageIdData(messageId));
                }
                return Arrays.stream(chunkMessageIds)
                        .map(ConsumerImpl::toRedeliveryMessageIdData)
                        .collect(Collectors.toList());
            });
        }).collect(Collectors.toList());
        return FutureUtil.waitForAll(futures).thenApply(v ->
                futures.stream().flatMap(f -> f.join().stream()).collect(Collectors.toList()));
    }

    private static MessageIdData toRedeliveryMessageIdData(MessageIdAdv messageId) {
        return new MessageIdData()
                .setPartition(messageId.getPartitionIndex())
                .setLedgerId(messageId.getLedgerId())
                .setEntryId(messageId.getEntryId());
    }

    private CompletableFuture<Boolean> processPossibleToDLQ(MessageIdAdv messageId) {
        if (possibleSendToDeadLetterTopicMessages == null) {
            return CompletableFuture.completedFuture(false);
        }
        MessageIdAdv deadLetterKey = MessageIdAdvUtils.discardBatch(messageId);
        List<MessageImpl<T>> cachedMessages = possibleSendToDeadLetterTopicMessages.get(deadLetterKey);
        if (cachedMessages == null) {
            return CompletableFuture.completedFuture(false);
        }

        CompletableFuture<Boolean> future = deadLetterSendsInProgress.computeIfAbsent(deadLetterKey,
                ignored -> sendToDeadLetterTopic(messageId, deadLetterKey, cachedMessages));
        future.whenComplete((ignored, ex) -> deadLetterSendsInProgress.remove(deadLetterKey, future));
        return future;
    }

    @SuppressWarnings("unchecked")
    private CompletableFuture<Boolean> sendToDeadLetterTopic(MessageIdAdv messageId, MessageIdAdv deadLetterKey,
                                                              List<MessageImpl<T>> cachedMessages) {
        // Producer customizers can throw before returning a future; handle them as send failures.
        CompletableFuture<Producer<byte[]>> producerFuture =
                FutureUtil.supplySafely(this::initDeadLetterProducerIfNeeded);
        CompletableFuture<Void> sendFuture = producerFuture.thenComposeAsync(producerDLQ -> {
            List<CompletableFuture<MessageId>> sendFutures = new ArrayList<>(cachedMessages.size());
            try {
                for (MessageImpl<T> message : cachedMessages) {
                    MessageIdAdv candidateId = (MessageIdAdv) message.getMessageId();
                    BitSet ackSet = candidateId.getAckSet();
                    if (MessageIdAdvUtils.isBatch(candidateId) && ackSet != null) {
                        synchronized (ackSet) {
                            if (!ackSet.get(candidateId.getBatchIndex())) {
                                continue;
                            }
                        }
                    }
                    String originMessageIdStr = message.getMessageId().toString();
                    String originTopicNameStr = getOriginTopicNameStr(message);
                    AutoProduceBytesSchema<byte[]> deadLetterMessageSchema =
                            (AutoProduceBytesSchema<byte[]>) Schema.AUTO_PRODUCE_BYTES(message.getReaderSchema().get());
                    deadLetterMessageSchema.setRequireSchemaValidation(false);
                    TypedMessageBuilder<byte[]> builder = producerDLQ.newMessage(deadLetterMessageSchema)
                            .value(message.getData())
                            .properties(getPropertiesMap(message, originMessageIdStr, originTopicNameStr));
                    copyMessageKeysIfNeeded(message, builder);
                    copyMessageEventTime(message, builder);
                    sendFutures.add(builder.sendAsync());
                }
            } catch (Throwable t) {
                // Wait for previously submitted sends even if a later submission fails.
                sendFutures.add(FutureUtil.failedFuture(t));
            }
            return FutureUtil.waitForAll(sendFutures);
        }, internalPinnedExecutor);

        return sendFuture.thenCompose(ignored -> {
            possibleSendToDeadLetterTopicMessages.remove(deadLetterKey, cachedMessages);
            return acknowledgeAsync(deadLetterKey).handle((v, ex) -> {
                if (ex != null) {
                    log.warn().attr("messageId", messageId).exception(ex)
                            .log("Failed to acknowledge the message of the original topic"
                                    + " but send to the DLQ successfully.");
                    return false;
                }
                return true;
            });
        }).exceptionally(ex -> {
            log.warn().attr("deadLetterTopic", deadLetterPolicy.getDeadLetterTopic())
                    .attr("messageId", messageId).exception(FutureUtil.unwrapCompletionException(ex))
                    .log("Failed to send DLQ message for message id");
            return false;
        });
    }

    // Use the same monitor as reconnect/close cleanup so an old delivery cannot repopulate the cache.
    private synchronized boolean cachePossibleDeadLetterMessages(MessageIdAdv messageId,
                                                                 List<MessageImpl<T>> messages,
                                                                 ClientCnx sourceConnection) {
        if (sourceConnection != cnx() || getState() == State.Closing || getState() == State.Closed
                || messages.isEmpty()) {
            return false;
        }
        possibleSendToDeadLetterTopicMessages.put(messageId, messages);
        return true;
    }

    private void customizeDeadLetterProducerBuilder(DeadLetterProducerBuilderCustomizer customizer,
                                                    String deadLetterOrRetryLetterTopic,
                                                    ProducerBuilder<byte[]> builder) {
        if (customizer != null) {
            DeadLetterProducerBuilderContext context = new DeadLetterProducerBuilderContextImpl(
                    deadLetterOrRetryLetterTopic, topic, subscription, consumerName);
            customizer.customize(context, builder);
        }
    }

    private CompletableFuture<Void> closeDeadLetterAndRetryProducers() {
        ProducerAttempt rltAttempt;
        ProducerAttempt dlqAttempt;
        createProducerLock.writeLock().lock();
        try {
            producerCreationClosed = true;
            rltAttempt = retryLetterProducer;
            dlqAttempt = deadLetterProducer;
        } finally {
            createProducerLock.writeLock().unlock();
        }
        ArrayList<CompletableFuture<Void>> closeFutures = new ArrayList<>(2);
        if (rltAttempt != null) {
            closeFutures.add(closeProducerAttempt(rltAttempt, "Exception ignored in closing retryLetterProducer"));
        }
        if (dlqAttempt != null) {
            closeFutures.add(closeProducerAttempt(
                    dlqAttempt, "Exception ignored in closing deadLetterProducer of consumer"));
        }
        return FutureUtil.waitForAll(closeFutures);
    }

    private CompletableFuture<Void> closeProducerAttempt(ProducerAttempt attempt, String errorLogMessage) {
        attempt.cancelIfQueued();
        return attempt.future.thenCompose(p -> p.closeAsync()).handle((ignore, ex) -> {
            if (ex != null) {
                log.warn().exception(ex).log(errorLogMessage);
            }
            return null;
        });
    }

    private static final class ProducerAttempt {
        private static final int QUEUED = 0;
        private static final int STARTED = 1;
        private static final int CANCELLED = 2;

        private final CompletableFuture<Producer<byte[]>> rawFuture;
        private final CompletableFuture<Producer<byte[]>> future;
        private final AtomicInteger state;
        private volatile ScheduledFuture<?> scheduledFuture;

        private ProducerAttempt(CompletableFuture<Producer<byte[]>> rawFuture,
                                BiConsumer<Producer<byte[]>, Throwable> completionAction,
                                boolean queued) {
            this.rawFuture = rawFuture;
            this.state = new AtomicInteger(queued ? QUEUED : STARTED);
            // The completion action must observe the exposed future: a builder customizer that
            // throws synchronously fails before createAsync, so an action registered inside the supplier
            // would never run, the failure count would stay at zero and every retry would run without
            // backoff. Returning the derived future also guarantees the action has run (the failure count
            // has been updated) before the failure becomes observable to the next retry.
            this.future = rawFuture.whenComplete((producer, ex) -> {
                if (state.get() != CANCELLED) {
                    completionAction.accept(producer, ex);
                }
            });
        }

        private void setScheduledFuture(ScheduledFuture<?> scheduledFuture) {
            this.scheduledFuture = scheduledFuture;
            if (state.get() == CANCELLED && scheduledFuture != null) {
                scheduledFuture.cancel(false);
            }
        }

        private boolean tryStart() {
            return state.compareAndSet(QUEUED, STARTED);
        }

        private void cancelIfQueued() {
            if (state.compareAndSet(QUEUED, CANCELLED)) {
                ScheduledFuture<?> sf = scheduledFuture;
                if (sf != null) {
                    sf.cancel(false);
                }
                rawFuture.completeExceptionally(
                        new PulsarClientException.AlreadyClosedException("Consumer already closed"));
            }
        }
    }

    @SuppressWarnings("unchecked")
    private CompletableFuture<Producer<byte[]>> initDeadLetterProducerIfNeeded() {
        return initProducerWithBackOff(() -> {
            AutoProduceBytesSchema<byte[]> deadLetterProducerSchema =
                    (AutoProduceBytesSchema<byte[]>) Schema.AUTO_PRODUCE_BYTES(schema);
            deadLetterProducerSchema.setRequireSchemaValidation(false);
            ProducerBuilder<byte[]> builder =
                    ((ProducerBuilderImpl<byte[]>) client.newProducer(deadLetterProducerSchema))
                            .initialSubscriptionName(this.deadLetterPolicy.getInitialSubscriptionName())
                            .topic(this.deadLetterPolicy.getDeadLetterTopic())
                            .producerName(
                                    String.format("%s-%s-%s-%s-DLQ", this.topicName, this.subscription,
                                            this.consumerName,
                                            RandomStringUtils.insecure().nextAlphanumeric(5)))
                            .blockIfQueueFull(false)
                            .enableBatching(false)
                            .enableChunking(true);
            customizeDeadLetterProducerBuilder(deadLetterPolicy.getDeadLetterProducerBuilderCustomizer(),
                    deadLetterPolicy.getDeadLetterTopic(), builder);
            return builder.createAsync();
        }, true, (producer, ex) -> {
            if (ex != null) {
                log.error().attr("deadLetterTopic", deadLetterPolicy.getDeadLetterTopic())
                        .exception(ex)
                        .log("Failed to create dead letter producer");
                deadLetterProducerFailureCount++;
            } else {
                deadLetterProducerFailureCount = 0;
                stats.setDeadLetterProducerStats(producer.getStats());
            }
        }, () -> "dead letter producer (topic: " + deadLetterPolicy.getDeadLetterTopic() + ")");
    }

    private CompletableFuture<Producer<byte[]>> initProducerWithBackOff(
            Supplier<CompletableFuture<Producer<byte[]>>> producerSupplier,
            boolean isDeadLetter, BiConsumer<Producer<byte[]>, Throwable> completionAction,
            Supplier<String> logDescription) {
        ProducerAttempt attempt = isDeadLetter ? deadLetterProducer : retryLetterProducer;
        if (attempt != null && !attempt.future.isCompletedExceptionally()) {
            return attempt.future;
        }
        CompletableFuture<Producer<byte[]>> newProducer = new CompletableFuture<>();
        int failureCount;
        boolean queued;
        createProducerLock.writeLock().lock();
        try {
            if (producerCreationClosed || getState() == State.Closing || getState() == State.Closed) {
                return FutureUtil.failedFuture(
                        new PulsarClientException.AlreadyClosedException("Consumer already closed"));
            }
            attempt = isDeadLetter ? deadLetterProducer : retryLetterProducer;
            if (attempt != null && !attempt.future.isCompletedExceptionally()) {
                return attempt.future;
            }
            failureCount = isDeadLetter ? deadLetterProducerFailureCount : retryLetterProducerFailureCount;
            queued = failureCount > 0;
            attempt = new ProducerAttempt(newProducer, completionAction, queued);
            if (isDeadLetter) {
                deadLetterProducer = attempt;
            } else {
                retryLetterProducer = attempt;
            }
        } finally {
            createProducerLock.writeLock().unlock();
        }
        if (!queued) {
            FutureUtil.completeAfter(newProducer, FutureUtil.supplySafely(producerSupplier));
        } else {
            // calculate backoff time for given failure count
            Backoff backoff = Backoff.builder()
                    .mandatoryStop(Duration.ofMillis(client.getConfiguration().getOperationTimeoutMs() * 2))
                    .build();
            long backoffTimeMillis = 0;
            for (int i = 0; i < failureCount; i++) {
                backoffTimeMillis = backoff.next().toMillis();
            }
            ScheduledExecutorService executor =
                    (ScheduledExecutorService) client.getScheduledExecutorProvider().getExecutor(this);
            log.info().attr("creating", logDescription.get())
                    .attr("backoffTimeMillis", backoffTimeMillis)
                    .log("Creating with backoff time of ms");
            ProducerAttempt scheduledAttempt = attempt;
            try {
                ScheduledFuture<?> retryTask = executor.schedule(() -> {
                    if (producerCreationClosed || getState() == State.Closing || getState() == State.Closed) {
                        scheduledAttempt.cancelIfQueued();
                        return;
                    }
                    if (!scheduledAttempt.tryStart()) {
                        return;
                    }
                    FutureUtil.completeAfter(newProducer, FutureUtil.supplySafely(producerSupplier));
                }, backoffTimeMillis, TimeUnit.MILLISECONDS);
                scheduledAttempt.setScheduledFuture(retryTask);
            } catch (Throwable t) {
                newProducer.completeExceptionally(t);
            }
        }
        return attempt.future;
    }

    private CompletableFuture<Producer<byte[]>> initRetryLetterProducerIfNeeded() {
        return initProducerWithBackOff(() -> {
            ProducerBuilder<byte[]> builder = client
                    .newProducer(Schema.AUTO_PRODUCE_BYTES(schema))
                    .topic(this.deadLetterPolicy.getRetryLetterTopic())
                    .enableBatching(false)
                    .enableChunking(true)
                    .blockIfQueueFull(false);
            customizeDeadLetterProducerBuilder(deadLetterPolicy.getRetryLetterProducerBuilderCustomizer(),
                    deadLetterPolicy.getRetryLetterTopic(), builder);
            return builder.createAsync();
        }, false, (producer, ex) -> {
            if (ex != null) {
                log.error().attr("retryLetterTopic", deadLetterPolicy.getRetryLetterTopic())
                        .exception(ex)
                        .log("Failed to create retry letter producer");
                retryLetterProducerFailureCount++;
            } else {
                retryLetterProducerFailureCount = 0;
                stats.setRetryLetterProducerStats(producer.getStats());
            }
        }, () -> "retry letter producer (topic: " + deadLetterPolicy.getRetryLetterTopic() + ")");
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
        try {
            seekByFunction(function).get();
        } catch (Exception e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    @Override
    public CompletableFuture<Void> seekAsync(Function<String, Object> function) {
        return FutureUtil.supplySafely(() -> seekByFunction(function));
    }

    private CompletableFuture<Void> seekByFunction(Function<String, Object> function) {
        if (function == null) {
            return FutureUtil.failedFuture(new PulsarClientException("Function must be set"));
        }
        return seekAsyncAtPosition(function.apply(topic));
    }

    CompletableFuture<Void> seekAsyncAtPosition(Object seekPosition) {
        if (seekPosition == null) {
            return CompletableFuture.completedFuture(null);
        }
        if (!isSupportedSeekPosition(seekPosition)) {
            return FutureUtil.failedFuture(
                    new PulsarClientException("Only support seek by messageId or timestamp"));
        }
        if (seekPosition instanceof MessageIdAdv messageId) {
            return seekAsync(messageId);
        }
        return seekAsync(((Long) seekPosition).longValue());
    }

    static boolean isSupportedSeekPosition(Object position) {
        return position instanceof MessageIdAdv || position instanceof Long;
    }

    private CompletableFuture<Void> startSeek(MessageIdAdv seekId, boolean byTimestamp, String seekBy,
                                              LongFunction<ByteBuf> encodeCommand) {
        long opTimeoutMs = client.getConfiguration().getOperationTimeoutMs();
        Backoff backoff = Backoff.builder()
                .maxBackoff(Duration.ofMillis(opTimeoutMs * 2))
                .build();

        if (!seekStatus.compareAndSet(SeekStatus.NOT_STARTED, SeekStatus.PENDING)) {
            final String message = String.format(
                    "[%s][%s] attempting to seek operation that is already in progress (seek by %s)",
                    topic, subscription, seekBy);
            log.warn().attr("cancelling", seekBy)
                    .log("Attempting to seek operation that is already in progress, cancelling");
            return FutureUtil.failedFuture(new IllegalStateException(message));
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        seekFuture = future;
        attemptSeek(seekId, byTimestamp, seekBy, encodeCommand, backoff, opTimeoutMs);
        return future;
    }

    private void attemptSeek(MessageIdAdv seekId, boolean byTimestamp, String seekBy,
                             LongFunction<ByteBuf> encodeCommand, Backoff backoff, long remainingTime) {
        ClientCnx cnx = cnx();
        State state = getState();
        // Disconnect clears the connection before changing the state to Connecting.
        if (cnx != null && state == State.Ready && cnx == cnx()) {
            // The retry task holds only the seek position. Allocate the buffer at the point of sending it.
            final long requestId;
            final ByteBuf seek;
            try {
                requestId = client.newRequestId();
                seek = encodeCommand.apply(requestId);
            } catch (Throwable t) {
                failSeek(t);
                return;
            }
            // Encoding can overlap a disconnect. Retry only while the command is still ours to release.
            state = getState();
            if (state == State.Ready && cnx == cnx()) {
                sendSeek(cnx, requestId, seek, seekId, byTimestamp, seekBy);
                return;
            }
            seek.release();
        }
        if (state == State.Closing || state == State.Closed) {
            failSeek(new PulsarClientException.AlreadyClosedException("Consumer was already closed"));
            return;
        }

        long nextDelay = Math.min(backoff.next().toMillis(), remainingTime);
        if (nextDelay <= 0) {
            failSeek(new PulsarClientException.TimeoutException(
                    String.format("The subscription %s of the topic %s could not seek "
                            + "withing configured timeout", subscription, topicName.toString())));
            return;
        }
        try {
            ((ScheduledExecutorService) client.getScheduledExecutorProvider().getExecutor()).schedule(() -> {
                log.warn().attr("handler", getHandlerName())
                        .attr("nextDelay", nextDelay)
                        .log("Could not get connection while seek -- Will try again in ms");
                attemptSeek(seekId, byTimestamp, seekBy, encodeCommand, backoff, remainingTime - nextDelay);
            }, nextDelay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            failSeek(new PulsarClientException(
                    String.format("Seek retry for subscription %s of topic %s was rejected",
                            subscription, topicName.toString()), e));
        }
    }

    private void sendSeek(ClientCnx cnx, long requestId, ByteBuf seek, MessageIdAdv seekId,
                          boolean byTimestamp, String seekBy) {
        // Set the position before the status: a reconnection that sees the seek as sent subscribes at this position.
        seekMessageId = seekId;
        seekStatus.set(SeekStatus.IN_PROGRESS);
        log.info().attr("seekBy", seekBy)
                .log("Seeking subscription to");

        final boolean originalHasSoughtByTimestamp = hasSoughtByTimestamp;
        hasSoughtByTimestamp = byTimestamp;
        cnx.sendRequestWithId(seek, requestId).thenRun(() -> {
            log.info().attr("seekBy", seekBy)
                    .log("Successfully reset subscription to");
            acknowledgmentsGroupingTracker.flushAndClean();

            lastDequeuedMessageId = MessageId.earliest;

            seekCount.incrementAndGet();
            clearIncomingMessagesOnSeek();
            CompletableFuture<Void> future = null;
            synchronized (this) {
                if (!hasParentConsumer && cnx() == null && !isTerminalState()) {
                    // It's during reconnection, complete the seek future after connection is established
                    seekStatus.set(SeekStatus.COMPLETED);
                } else {
                    future = seekFuture;
                    startMessageId = seekMessageId;
                    chunkReplay = null;
                    seekStatus.set(SeekStatus.NOT_STARTED);
                }
            }
            if (future != null) {
                future.complete(null);
            }
        }).exceptionally(e -> {
            hasSoughtByTimestamp = originalHasSoughtByTimestamp;
            log.error().exceptionMessage(e.getCause())
                    .log("Failed to reset subscription");

            failSeek(
                    PulsarClientException.wrap(e.getCause(),
                            String.format("Failed to seek the subscription %s of the topic %s to %s",
                                    subscription, topicName.toString(), seekBy)));
            return null;
        });
    }

    void clearIncomingMessagesOnSeek() {
        // Messages already delivered to the application can still be acknowledged after the seek and keep their
        // chunk mappings. The queued ones are discarded here and can never be acknowledged, so drop theirs.
        Message<T> queued;
        while ((queued = incomingMessages.poll()) != null) {
            unAckedChunkedMessageIdSequenceMap.remove(queued.getMessageId());
            discardIncomingMessage(queued);
        }
    }

    private void failSeek(Throwable throwable) {
        CompletableFuture<Void> seekFuture = this.seekFuture;
        if (seekStatus.compareAndSet(SeekStatus.PENDING, SeekStatus.NOT_STARTED)
                || seekStatus.compareAndSet(SeekStatus.IN_PROGRESS, SeekStatus.NOT_STARTED)) {
            seekFuture.completeExceptionally(throwable);
        }
    }

    /**
     * Whether the broker may have moved the subscription to {@link #seekMessageId}. Until the seek is sent, the
     * consumer is still at its previous position.
     */
    private boolean isSeekSent() {
        SeekStatus status = seekStatus.get();
        return status == SeekStatus.IN_PROGRESS || status == SeekStatus.COMPLETED;
    }

    long getSeekCount() {
        return seekCount.get();
    }

    @Override
    public CompletableFuture<Void> seekAsync(long timestamp) {
        String seekBy = String.format("the timestamp %d", timestamp);
        return startSeek((MessageIdAdv) MessageId.earliest, true, seekBy,
                requestId -> Commands.newSeek(consumerId, requestId, timestamp));
    }

    @Override
    public CompletableFuture<Void> seekAsync(MessageId messageId) {
        String seekBy = String.format("the message %s", messageId.toString());
        MessageIdAdv seekId = (MessageIdAdv) messageId;
        MessageIdAdv firstChunkMsgId = seekId.getFirstChunkMessageId();
        MessageIdAdv commandMessageId = firstChunkMsgId != null ? firstChunkMsgId : seekId;
        long ledgerId = commandMessageId.getLedgerId();
        long entryId = commandMessageId.getEntryId();
        final long[] ackSetArr;
        if (firstChunkMsgId == null && MessageIdAdvUtils.isBatch(seekId)) {
            BitSetRecyclable ackSet = BitSetRecyclable.create();
            try {
                ackSet.set(0, seekId.getBatchSize());
                ackSet.clear(0, Math.max(seekId.getBatchIndex(), 0));
                ackSetArr = ackSet.toLongArray();
            } finally {
                ackSet.recycle();
            }
        } else {
            ackSetArr = EMPTY_ACK_SET;
        }
        // An inclusive seek that restarts the subscription needs all the chunks of the message, see the constructor
        return startSeek(resetIncludeHead ? commandMessageId : seekId, false, seekBy,
                requestId -> Commands.newSeek(consumerId, requestId, ledgerId, entryId, ackSetArr));
    }

    public boolean hasMessageAvailable() throws PulsarClientException {
        try {
            return hasMessageAvailableAsync().get();
        } catch (Exception e) {
            throw PulsarClientException.unwrap(e);
        }
    }

    public CompletableFuture<Boolean> hasMessageAvailableAsync() {
        final CompletableFuture<Boolean> booleanFuture = new CompletableFuture<>();

        if (incomingMessages != null && !incomingMessages.isEmpty()) {
            return CompletableFuture.completedFuture(true);
        }

        // we haven't read yet. use startMessageId for comparison
        if (lastDequeuedMessageId == MessageId.earliest) {
            final MessageIdAdv startMessageId = this.startMessageId;
            // For a compacted rollback, earliest is a placeholder for the broker's time-based cursor.
            if (startMessageId == null || (readCompacted && startsFromRollbackPosition(startMessageId))) {
                internalGetLastMessageIdAsync().thenAccept(response -> {
                    lastMessageIdInBroker = response.lastMessageId;
                    completehasMessageAvailableWithValue(booleanFuture,
                            hasMoreMessagesThanMarkDeletePosition(response, false, false));
                }).exceptionally(e -> {
                    log.error().exception(e)
                            .log("Failed getLastMessageId command");
                    booleanFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
                    return null;
                });
                return booleanFuture;
            }

            // If the last seek is called with timestamp, startMessageId cannot represent the position to start, so we
            // have to get the mark-delete position from the GetLastMessageId response to compare as well.
            // if we are starting from latest, we should seek to the actual last message first.
            // allow the last one to be read when read head inclusively.
            final boolean hasSoughtByTimestamp = this.hasSoughtByTimestamp;
            if (MessageId.latest.equals(startMessageId) || hasSoughtByTimestamp) {
                CompletableFuture<GetLastMessageIdResponse> future = internalGetLastMessageIdAsync();
                // if the consumer is configured to read inclusive then we need to seek to the last message
                if (resetIncludeHead && !hasSoughtByTimestamp) {
                    future = future.thenCompose((lastMessageIdResponse) ->
                            seekAsync(lastMessageIdResponse.lastMessageId)
                                    .thenApply((ignore) -> lastMessageIdResponse));
                }

                future.thenAccept(response -> {
                    completehasMessageAvailableWithValue(booleanFuture,
                            hasMoreMessagesThanMarkDeletePosition(response,
                                    !hasSoughtByTimestamp && resetIncludeHead, resetIncludeHead));
                }).exceptionally(ex -> {
                    log.error().exception(ex)
                            .log("Failed getLastMessageId command");
                    booleanFuture.completeExceptionally(FutureUtil.unwrapCompletionException(ex));
                    return null;
                });

                return booleanFuture;
            }

            if (hasMoreMessages(lastMessageIdInBroker, startMessageId, resetIncludeHead)) {
                completehasMessageAvailableWithValue(booleanFuture, true);
                return booleanFuture;
            }

            getLastMessageIdAsync().thenAccept(messageId -> {
                lastMessageIdInBroker = messageId;
                completehasMessageAvailableWithValue(booleanFuture,
                        hasMoreMessages(lastMessageIdInBroker, startMessageId, resetIncludeHead));
            }).exceptionally(e -> {
                log.error().exception(e)
                        .log("Failed getLastMessageId command");
                booleanFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
                return null;
            });

        } else {
            // read before, use lastDequeueMessage for comparison
            if (hasMoreMessages(lastMessageIdInBroker, lastDequeuedMessageId, false)) {
                completehasMessageAvailableWithValue(booleanFuture, true);
                return booleanFuture;
            }

            getLastMessageIdAsync().thenAccept(messageId -> {
                lastMessageIdInBroker = messageId;
                completehasMessageAvailableWithValue(booleanFuture,
                        hasMoreMessages(lastMessageIdInBroker, lastDequeuedMessageId, false));
            }).exceptionally(e -> {
                log.error().exception(e)
                        .log("Failed getLastMessageId command");
                booleanFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
                return null;
            });
        }

        return booleanFuture;
    }

    private void completehasMessageAvailableWithValue(CompletableFuture<Boolean> future, boolean value) {
        internalPinnedExecutor.execute(() -> {
            future.complete(value);
        });
    }

    private boolean hasMoreMessages(MessageId lastMessageIdInBroker, MessageId messageId, boolean inclusive) {
        if (inclusive && lastMessageIdInBroker.compareTo(messageId) >= 0
                && ((MessageIdImpl) lastMessageIdInBroker).getEntryId() != -1) {
            return true;
        }

        return !inclusive && lastMessageIdInBroker.compareTo(messageId) > 0
                && ((MessageIdImpl) lastMessageIdInBroker).getEntryId() != -1;
    }

    private boolean hasMoreMessagesThanMarkDeletePosition(GetLastMessageIdResponse response, boolean inclusive,
                                                          boolean includeHeadWhenMarkDeleteIsAfterLastMessage) {
        MessageIdAdv lastMessageId = (MessageIdAdv) response.lastMessageId;
        if (lastMessageId == null || lastMessageId.getEntryId() < 0) {
            return false;
        }

        MessageIdAdv markDeletePosition = (MessageIdAdv) response.markDeletePosition;
        if (markDeletePosition == null || (markDeletePosition.getEntryId() < 0
                && markDeletePosition.getLedgerId() > lastMessageId.getLedgerId())) {
            return includeHeadWhenMarkDeleteIsAfterLastMessage;
        }

        // We only care about comparing ledger ids and entry ids as mark delete position doesn't have
        // other ids such as batch index.
        int result = ComparisonChain.start()
                .compare(markDeletePosition.getLedgerId(), lastMessageId.getLedgerId())
                .compare(markDeletePosition.getEntryId(), lastMessageId.getEntryId())
                .result();
        return inclusive ? result <= 0 : result < 0;
    }

    private static final class GetLastMessageIdResponse {
        final MessageId lastMessageId;
        final MessageId markDeletePosition;

        GetLastMessageIdResponse(MessageId lastMessageId, MessageId markDeletePosition) {
            this.lastMessageId = lastMessageId;
            this.markDeletePosition = markDeletePosition;
        }
    }

    @Deprecated
    @Override
    public CompletableFuture<MessageId> getLastMessageIdAsync() {
        return internalGetLastMessageIdAsync().thenApply(r -> r.lastMessageId);
    }

    @Override
    public CompletableFuture<List<TopicMessageId>> getLastMessageIdsAsync() {
        return getLastMessageIdAsync()
                .thenApply(msgId -> Collections.singletonList(new TopicMessageIdImpl(topic, (MessageIdAdv) msgId)));
    }

    public CompletableFuture<GetLastMessageIdResponse> internalGetLastMessageIdAsync() {
        if (getState() == State.Closing || getState() == State.Closed) {
            return FutureUtil
                .failedFuture(new PulsarClientException.AlreadyClosedException(
                    String.format("The consumer %s was already closed when the subscription %s of the topic %s "
                            + "getting the last message id", consumerName, subscription, topicName.toString())));
                }

        AtomicLong opTimeoutMs = new AtomicLong(client.getConfiguration().getOperationTimeoutMs());
        Backoff backoff = Backoff.builder()
                .maxBackoff(Duration.ofMillis(opTimeoutMs.get() * 2))
                .build();

        CompletableFuture<GetLastMessageIdResponse> getLastMessageIdFuture = new CompletableFuture<>();

        internalGetLastMessageIdAsync(backoff, opTimeoutMs, getLastMessageIdFuture);
        return getLastMessageIdFuture;
    }

    private void internalGetLastMessageIdAsync(final Backoff backoff,
                                               final AtomicLong remainingTime,
                                               CompletableFuture<GetLastMessageIdResponse> future) {
        ClientCnx cnx = cnx();
        if (isConnected() && cnx != null) {
            if (!Commands.peerSupportsGetLastMessageId(cnx.getRemoteEndpointProtocolVersion())) {
                future.completeExceptionally(
                    new PulsarClientException.NotSupportedException(
                        String.format("The command `GetLastMessageId` is not supported for the protocol version %d. "
                                        + "The consumer is %s, topic %s, subscription %s",
                                cnx.getRemoteEndpointProtocolVersion(),
                                consumerName, topicName.toString(), subscription)));
                return;
            }

            long requestId = client.newRequestId();
            ByteBuf getLastIdCmd = Commands.newGetLastMessageId(consumerId, requestId);
            log.debug().log("Get topic last message Id");

            cnx.sendGetLastMessageId(getLastIdCmd, requestId).thenAccept(cmd -> {
                MessageIdData lastMessageId = cmd.getLastMessageId();
                MessageIdImpl markDeletePosition = null;
                if (cmd.hasConsumerMarkDeletePosition()) {
                    markDeletePosition = new MessageIdImpl(cmd.getConsumerMarkDeletePosition().getLedgerId(),
                            cmd.getConsumerMarkDeletePosition().getEntryId(), -1);
                }
                log.debug().attr("lastMessageId", lastMessageId)
                        .log("Successfully getLastMessageId");

                MessageId lastMsgId = lastMessageId.getBatchIndex() <= 0
                        ? new MessageIdImpl(lastMessageId.getLedgerId(),
                                lastMessageId.getEntryId(), lastMessageId.getPartition())
                        : new BatchMessageIdImpl(lastMessageId.getLedgerId(), lastMessageId.getEntryId(),
                                lastMessageId.getPartition(), lastMessageId.getBatchIndex());

                future.complete(new GetLastMessageIdResponse(lastMsgId, markDeletePosition));
            }).exceptionally(e -> {
                log.error("Failed getLastMessageId command");
                future.completeExceptionally(
                    PulsarClientException.wrap(e.getCause(),
                        String.format("The subscription %s of the topic %s gets the last message id was failed",
                            subscription, topicName.toString())));
                return null;
            });
        } else {
            if (failReason != null) {
                future.completeExceptionally(failReason);
                return;
            }
            long nextDelay = Math.min(backoff.next().toMillis(), remainingTime.get());
            if (nextDelay <= 0) {
                future.completeExceptionally(
                    new PulsarClientException.TimeoutException(
                        String.format("The subscription %s of the topic %s could not get the last message id "
                                + "withing configured timeout", subscription, topicName.toString())));
                return;
            }

            log.warn().attr("nextDelayMs", nextDelay)
                    .log("Could not get connection while getLastMessageId -- Will try again after delay");
            ((ScheduledExecutorService) client.getScheduledExecutorProvider().getExecutor()).schedule(() -> {
                remainingTime.addAndGet(-nextDelay);
                internalGetLastMessageIdAsync(backoff, remainingTime, future);
            }, nextDelay, TimeUnit.MILLISECONDS);
        }
    }

    private boolean isMessageUndecryptable(MessageMetadata msgMetadata) {
        return (msgMetadata.getEncryptionKeysCount() > 0 && conf.getCryptoKeyReader() == null
                && (conf.getCryptoFailureAction() == ConsumerCryptoFailureAction.CONSUME
                || conf.getDecryptFailListener() != null));
    }

    /**
     * Create EncryptionContext if message payload is encrypted.
     *
     * @param msgMetadata
     * @param isEncrypted
     * @return {@link Optional}<{@link EncryptionContext}>
     */
    private Optional<EncryptionContext> createEncryptionContext(MessageMetadata msgMetadata,
                                                                boolean isEncrypted) {

        EncryptionContext encryptionCtx = null;
        if (msgMetadata.getEncryptionKeysCount() > 0) {
            encryptionCtx = new EncryptionContext();
            Map<String, EncryptionKey> keys = msgMetadata.getEncryptionKeysList().stream()
                    .collect(
                            Collectors.toMap(EncryptionKeys::getKey,
                                    e -> new EncryptionKey(e.getValue(),
                                            e.getMetadatasList().stream().collect(
                                                    Collectors.toMap(KeyValue::getKey, KeyValue::getValue)))));
            byte[] encParam = msgMetadata.getEncryptionParam();
            Optional<Integer> batchSize = Optional
                    .ofNullable(msgMetadata.hasNumMessagesInBatch() ? msgMetadata.getNumMessagesInBatch() : null);
            encryptionCtx.setKeys(keys);
            encryptionCtx.setParam(encParam);
            if (msgMetadata.hasEncryptionAlgo()) {
                encryptionCtx.setAlgorithm(msgMetadata.getEncryptionAlgo());
            }
            encryptionCtx
                    .setCompressionType(CompressionCodecProvider.convertFromWireProtocol(msgMetadata.getCompression()));
            encryptionCtx.setUncompressedMessageSize(msgMetadata.getUncompressedSize());
            encryptionCtx.setBatchSize(batchSize);
            encryptionCtx.setEncrypted(isEncrypted);
        }
        return Optional.ofNullable(encryptionCtx);
    }

    private int removeExpiredMessagesFromQueue(Set<MessageId> messageIds) {
        if (!topicName.isPersistent() || incomingMessages.isEmpty()) {
            return 0;
        }
        Set<EntryKey> redeliveredEntries = Sets.newHashSetWithExpectedSize(messageIds.size());
        for (MessageId messageId : messageIds) {
            redeliveredEntries.add(EntryKey.of(messageId));
        }
        int messagesFromQueue = 0;
        Message<T> message;
        while (true) {
            message = incomingMessages.pollIf(msg -> redeliveredEntries.contains(EntryKey.of(msg.getMessageId())));
            if (message == null) {
                break;
            }
            discardIncomingMessage(message);
            messagesFromQueue++;
        }
        return messagesFromQueue;
    }

    private record EntryKey(long ledgerId, long entryId) {
        static EntryKey of(MessageId messageId) {
            MessageIdAdv id = (MessageIdAdv) messageId;
            return new EntryKey(id.getLedgerId(), id.getEntryId());
        }
    }

    @Override
    public ConsumerStatsRecorder getStats() {
        return stats;
    }

    void setTerminated() {
        log.info("Consumer has reached the end of topic");
        hasReachedEndOfTopic = true;
        if (listener != null) {
            // Propagate notification to listener
            listener.reachedEndOfTopic(this);
        }
    }

    @Override
    public boolean hasReachedEndOfTopic() {
        return hasReachedEndOfTopic;
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, subscription, consumerName);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ConsumerImpl)) {
            return false;
        }
        ConsumerImpl<?> consumer = (ConsumerImpl<?>) o;
        return consumerId == consumer.consumerId;
    }

    // wrapper for connection methods
    ClientCnx cnx() {
        return this.connectionHandler.cnx();
    }

    void resetBackoff() {
        this.connectionHandler.resetBackoff();
    }

    void connectionClosed(ClientCnx cnx, Optional<Long> initialConnectionDelayMs, Optional<URI> hostUrl) {
        this.connectionHandler.connectionClosed(cnx, initialConnectionDelayMs, hostUrl);
    }

    public ClientCnx getClientCnx() {
        return this.connectionHandler.cnx();
    }

    void setClientCnx(ClientCnx clientCnx) {
        if (clientCnx != null) {
            // Starts a new connection attempt, see ConnectionHandler#isSupersededAttempt
            this.connectionHandler.switchClientCnx(clientCnx);
            clientCnx.registerConsumer(consumerId, this);
            if (conf.isAckReceiptEnabled()
                    && !Commands.peerSupportsAckReceipt(clientCnx.getRemoteEndpointProtocolVersion())) {
                log.warn().attr("nowversion", clientCnx.getRemoteEndpointProtocolVersion())
                        .log("Server don't support ack for receipt! " + "ProtoVersion >=17 support! nowVersion");
            }
        }
        ClientCnx previousClientCnx = clientCnxUsedForConsumerRegistration.getAndSet(clientCnx);
        if (previousClientCnx != null && previousClientCnx != clientCnx) {
            previousClientCnx.removeConsumer(consumerId);
        }
    }

    void deregisterFromClientCnx() {
        setClientCnx(null);
    }

    void grabCnx() {
        this.connectionHandler.grabCnx();
    }

    @Deprecated
    public String getTopicNameWithoutPartition() {
        return topicNameWithoutPartition;
    }

    static class ChunkedMessageCtx {

        protected int totalChunks = -1;
        protected ByteBuf chunkedMsgBuffer;
        protected int lastChunkedMessageId = -1;
        protected MessageIdImpl[] chunkedMessageIds;
        protected long receivedTime = 0;

        static ChunkedMessageCtx get(int numChunksFromMsg, ByteBuf chunkedMsgBuffer) {
            ChunkedMessageCtx ctx = RECYCLER.get();
            ctx.totalChunks = numChunksFromMsg;
            ctx.chunkedMsgBuffer = chunkedMsgBuffer;
            ctx.chunkedMessageIds = new MessageIdImpl[numChunksFromMsg];
            ctx.receivedTime = System.currentTimeMillis();
            return ctx;
        }

        private final Handle<ChunkedMessageCtx> recyclerHandle;

        private ChunkedMessageCtx(Handle<ChunkedMessageCtx> recyclerHandle) {
            this.recyclerHandle = recyclerHandle;
        }

        private static final Recycler<ChunkedMessageCtx> RECYCLER = new Recycler<ChunkedMessageCtx>() {
            protected ChunkedMessageCtx newObject(Recycler.Handle<ChunkedMessageCtx> handle) {
                return new ChunkedMessageCtx(handle);
            }
        };

        public void recycle() {
            this.totalChunks = -1;
            this.chunkedMsgBuffer = null;
            this.lastChunkedMessageId = -1;
            recyclerHandle.recycle(this);
        }
    }

    /**
     * Must be called with {@code chunkedMessageLock} held; acks go to {@code deferredAcks}.
     */
    private void removeOldestPendingChunkedMessage(List<MessageIdImpl> deferredAcks) {
        ChunkedMessageCtx chunkedMsgCtx = null;
        String firstPendingMsgUuid = null;
        while (chunkedMsgCtx == null && !pendingChunkedMessageUuidQueue.isEmpty()) {
            // remove oldest pending chunked-message group and free memory
            firstPendingMsgUuid = pendingChunkedMessageUuidQueue.poll();
            chunkedMsgCtx = StringUtils.isNotBlank(firstPendingMsgUuid) ? chunkedMessagesMap.get(firstPendingMsgUuid)
                    : null;
        }
        removeChunkMessage(firstPendingMsgUuid, chunkedMsgCtx, this.autoAckOldestChunkedMessageOnQueueFull,
                deferredAcks);
    }

    protected void removeExpireIncompleteChunkedMessages() {
        if (expireTimeOfIncompleteChunkedMessageMillis <= 0) {
            return;
        }
        // Acks decided under the lock are issued only after it is released, see acknowledgeChunkedMessageIds.
        List<MessageIdImpl> deferredAcks = new ArrayList<>();
        try {
            synchronized (chunkedMessageLock) {
                doRemoveExpireIncompleteChunkedMessages(deferredAcks);
            }
        } finally {
            // Also on an exception: see the finally in messageReceived.
            acknowledgeChunkedMessageIds(deferredAcks);
        }
    }

    /**
     * Must be called with {@code chunkedMessageLock} held; acks go to {@code deferredAcks}.
     */
    private void doRemoveExpireIncompleteChunkedMessages(List<MessageIdImpl> deferredAcks) {
        String messageUUID;
        while ((messageUUID = pendingChunkedMessageUuidQueue.peek()) != null) {
            ChunkedMessageCtx chunkedMsgCtx =
                    StringUtils.isNotBlank(messageUUID) ? chunkedMessagesMap.get(messageUUID) : null;
            if (chunkedMsgCtx == null) {
                // Ghost head: the chunked message already completed/was removed from chunkedMessagesMap but its uuid
                // lingers in the queue. Drop it and keep scanning (mirroring removeOldestPendingChunkedMessage) so
                // genuinely-expired incomplete chunks queued behind it are still cleaned.
                pendingChunkedMessageUuidQueue.remove(messageUUID);
                continue;
            }
            if (System.currentTimeMillis()
                    > (chunkedMsgCtx.receivedTime + expireTimeOfIncompleteChunkedMessageMillis)) {
                pendingChunkedMessageUuidQueue.remove(messageUUID);
                removeChunkMessage(messageUUID, chunkedMsgCtx, true, deferredAcks);
            } else {
                // The queue is ordered oldest-first, so the first live not-yet-expired head means nothing behind it
                // is expired either.
                return;
            }
        }
    }

    /**
     * Must be called with {@code chunkedMessageLock} held. With {@code autoAck} the chunk ids are appended to
     * {@code deferredAcks} for the caller to ack after releasing the lock, see {@link #acknowledgeChunkedMessageIds}.
     */
    private void removeChunkMessage(String msgUUID, ChunkedMessageCtx chunkedMsgCtx, boolean autoAck,
            List<MessageIdImpl> deferredAcks) {
        if (chunkedMsgCtx == null) {
            return;
        }
        // clean up pending chuncked-Message
        chunkedMessagesMap.remove(msgUUID);
        if (chunkedMsgCtx.chunkedMessageIds != null) {
            for (MessageIdImpl msgId : chunkedMsgCtx.chunkedMessageIds) {
                if (msgId == null) {
                    continue;
                }
                if (autoAck) {
                    log.info().attr("messageId", msgId).log("Removing chunk message-id");
                    deferredAcks.add(msgId);
                } else {
                    trackMessage(msgId);
                }
            }
        }
        if (chunkedMsgCtx.chunkedMsgBuffer != null) {
            chunkedMsgCtx.chunkedMsgBuffer.release();
        }
        chunkedMsgCtx.recycle();
        pendingChunkedMessageCount--;
    }

    private record ClaimedDiscardedBatchIndexes(MessageIdAdv entryId, BitSet sharedAckSet,
                                                DiscardedBatchIndexes discardedIndexes) {
    }

    private static ClaimedDiscardedBatchIndexes claimIndividualDiscardedBatchIndexes(MessageIdAdv messageId,
                                                                                     BitSetRecyclable ackSet) {
        DiscardedBatchIndexes discardedIndexes = BatchMessageIdImpl.discardedIndexesOf(messageId);
        BitSet sharedAckSet = messageId.getAckSet();
        if (discardedIndexes == null || sharedAckSet == null) {
            return null;
        }
        synchronized (sharedAckSet) {
            BitSet claimed = discardedIndexes.claimPending();
            if (claimed == null || claimed.isEmpty()) {
                return null;
            }
            clearBits(ackSet, claimed);
            return new ClaimedDiscardedBatchIndexes(MessageIdAdvUtils.discardBatch(messageId), sharedAckSet,
                    discardedIndexes);
        }
    }

    private static ClaimedDiscardedBatchIndexes claimCumulativeDiscardedBatchIndexes(MessageIdAdv messageId,
                                                                                     BitSetRecyclable ackSet) {
        DiscardedBatchIndexes discardedIndexes = BatchMessageIdImpl.discardedIndexesOf(messageId);
        BitSet sharedAckSet = messageId.getAckSet();
        if (discardedIndexes == null || sharedAckSet == null) {
            return null;
        }
        synchronized (sharedAckSet) {
            BitSet discarded = discardedIndexes.getAll();
            if (discarded == null || discarded.isEmpty()) {
                return null;
            }
            if (sharedAckSet.nextSetBit(messageId.getBatchIndex() + 1) < 0) {
                clearBits(ackSet, discarded);
                if (discardedIndexes.claimPending() != null) {
                    return new ClaimedDiscardedBatchIndexes(MessageIdAdvUtils.discardBatch(messageId), sharedAckSet,
                            discardedIndexes);
                }
            }
            return null;
        }
    }

    private static void clearBits(BitSetRecyclable target, BitSet bitsToClear) {
        for (int i = bitsToClear.nextSetBit(0); i >= 0; i = bitsToClear.nextSetBit(i + 1)) {
            target.clear(i);
        }
    }

    private void releaseClaimedDiscarded(ClaimedDiscardedBatchIndexes claimed, boolean discardIfEmpty) {
        boolean sendDeferredDiscard = false;
        synchronized (claimed.sharedAckSet()) {
            claimed.discardedIndexes().releasePending();
            if (discardIfEmpty && claimed.sharedAckSet().isEmpty()) {
                BitSet unclaimedDiscarded = claimed.discardedIndexes().claimPending();
                if (unclaimedDiscarded != null && !unclaimedDiscarded.isEmpty()) {
                    claimed.discardedIndexes().markEntryAcknowledged();
                    sendDeferredDiscard = true;
                }
            }
        }
        if (sendDeferredDiscard) {
            sendDeferredDiscardAck(claimed.entryId());
        }
    }

    private void releaseAll(List<ClaimedDiscardedBatchIndexes> claimedList, boolean discardIfEmpty) {
        if (claimedList == null) {
            return;
        }
        for (ClaimedDiscardedBatchIndexes claimed : claimedList) {
            releaseClaimedDiscarded(claimed, discardIfEmpty);
        }
    }

    private void registerDiscardedBatchRollback(TransactionImpl txn,
                                                List<ClaimedDiscardedBatchIndexes> claimedList) {
        if (claimedList == null || claimedList.isEmpty()) {
            return;
        }
        // Keep the claim until transaction termination rather than releasing on ACK receipt failure:
        // PendingAckHandleImpl still retains the ACK as pending when appending to the pending-ACK log fails,
        // so an early release would let another transaction re-claim the tail and hit TransactionConflictException.
        txn.registerAbortAction(() -> releaseAll(claimedList, true));
    }

    private CompletableFuture<Void> doTransactionAcknowledgeForResponse(MessageId messageId, AckType ackType,
                                                                        ValidationError validationError,
                                                                        Map<String, Long> properties,
                                                                        TransactionImpl txn) {
        TxnID txnID = new TxnID(txn.getTxnIdMostBits(), txn.getTxnIdLeastBits());
        long requestId = client.newRequestId();
        final MessageIdAdv messageIdAdv = (MessageIdAdv) messageId;
        final long ledgerId = messageIdAdv.getLedgerId();
        final long entryId = messageIdAdv.getEntryId();
        final List<ByteBuf> cmdList;
        ClaimedDiscardedBatchIndexes claimedDiscarded = null;
        if (MessageIdAdvUtils.isBatch(messageIdAdv)) {
            BitSetRecyclable bitSetRecyclable = BitSetRecyclable.create();
            bitSetRecyclable.set(0, messageIdAdv.getBatchSize());
            if (ackType == AckType.Cumulative) {
                bitSetRecyclable.clear(0, messageIdAdv.getBatchIndex() + 1);
                claimedDiscarded = claimCumulativeDiscardedBatchIndexes(messageIdAdv, bitSetRecyclable);
            } else {
                bitSetRecyclable.clear(messageIdAdv.getBatchIndex());
                claimedDiscarded = claimIndividualDiscardedBatchIndexes(messageIdAdv, bitSetRecyclable);
            }
            cmdList = Collections.singletonList(Commands.newAck(consumerId, ledgerId, entryId, bitSetRecyclable,
                    ackType, validationError, properties, txnID.getLeastSigBits(), txnID.getMostSigBits(), requestId,
                    messageIdAdv.getBatchSize()));
            bitSetRecyclable.recycle();
        } else {
            MessageIdImpl[] chunkMsgIds = this.unAckedChunkedMessageIdSequenceMap.remove(messageIdAdv);
            // cumulative ack chunk by the last messageId
            if (chunkMsgIds == null || ackType == AckType.Cumulative) {
                cmdList = Collections.singletonList(Commands.newAck(consumerId, ledgerId, entryId, null, ackType,
                        validationError, properties, txnID.getLeastSigBits(), txnID.getMostSigBits(), requestId));
            } else {
                if (Commands.peerSupportsMultiMessageAcknowledgment(
                        getClientCnx().getRemoteEndpointProtocolVersion())) {
                    List<Triple<Long, Long, ConcurrentBitSet>> entriesToAck =
                            new ArrayList<>(chunkMsgIds.length);
                    for (MessageIdImpl cMsgId : chunkMsgIds) {
                        if (cMsgId != null && chunkMsgIds.length > 1) {
                            entriesToAck.add(Triple.of(cMsgId.getLedgerId(), cMsgId.getEntryId(), null));
                        }
                    }
                    cmdList = Collections.singletonList(
                            newMultiTransactionMessageAck(consumerId, txnID, entriesToAck, requestId));
                } else {
                    cmdList = new ArrayList<>();
                    for (MessageIdImpl cMsgId : chunkMsgIds) {
                        cmdList.add(Commands.newAck(consumerId, cMsgId.ledgerId, cMsgId.entryId, null, ackType,
                                validationError, properties,
                                txnID.getLeastSigBits(), txnID.getMostSigBits(), requestId));
                    }
                }
            }
        }

        if (ackType == AckType.Cumulative) {
            unAckedMessageTracker.removeMessagesTill(messageId);
        } else {
            unAckedMessageTracker.remove(messageId);
        }
        ClientCnx cnx = cnx();
        if (cnx == null) {
            if (claimedDiscarded != null) {
                releaseClaimedDiscarded(claimedDiscarded, false);
            }
            cmdList.forEach(ByteBuf::release);
            return FutureUtil.failedFuture(new PulsarClientException
                    .ConnectException("Failed to ack message [" + messageId + "] "
                    + "for transaction [" + txnID + "] due to consumer connect fail, consumer state: " + getState()));
        } else {
            List<CompletableFuture<Void>> completableFutures = new LinkedList<>();
            try {
                cmdList.forEach(cmd -> completableFutures.add(cnx.newAckForReceipt(cmd, requestId)));
            } catch (Throwable t) {
                if (claimedDiscarded != null) {
                    releaseClaimedDiscarded(claimedDiscarded, false);
                }
                throw t;
            }
            registerDiscardedBatchRollback(txn,
                    claimedDiscarded == null ? null : Collections.singletonList(claimedDiscarded));
            return FutureUtil.waitForAll(completableFutures);
        }
    }

    private ByteBuf newMultiTransactionMessageAck(long consumerId, TxnID txnID,
                                                  List<Triple<Long, Long, ConcurrentBitSet>> entries,
                                                  long requestID) {
        BaseCommand cmd = newMultiMessageAckCommon(entries);
        cmd.getAck()
                .setConsumerId(consumerId)
                .setAckType(AckType.Individual)
                .setTxnidLeastBits(txnID.getLeastSigBits())
                .setTxnidMostBits(txnID.getMostSigBits())
                .setRequestId(requestID);
        return serializeWithSize(cmd);
    }

    private static final FastThreadLocal<BaseCommand> LOCAL_BASE_COMMAND = new FastThreadLocal<BaseCommand>() {
        @Override
        protected BaseCommand initialValue() throws Exception {
            return new BaseCommand();
        }
    };

    private static BaseCommand newMultiMessageAckCommon(List<Triple<Long, Long, ConcurrentBitSet>> entries) {
        BaseCommand cmd = LOCAL_BASE_COMMAND.get()
                .clear()
                .setType(BaseCommand.Type.ACK);
        CommandAck ack = cmd.setAck();
        int entriesCount = entries.size();
        for (int i = 0; i < entriesCount; i++) {
            long ledgerId = entries.get(i).getLeft();
            long entryId = entries.get(i).getMiddle();
            ConcurrentBitSet bitSet = entries.get(i).getRight();
            MessageIdData msgId = ack.addMessageId()
                    .setLedgerId(ledgerId)
                    .setEntryId(entryId);
            if (bitSet != null) {
                long[] ackSet = bitSet.toLongArray();
                for (int j = 0; j < ackSet.length; j++) {
                    msgId.addAckSet(ackSet[j]);
                }
            }
        }

        return cmd;
    }

    private CompletableFuture<Void> doTransactionAcknowledgeForResponse(List<MessageId> messageIds, AckType ackType,
                                                                        Map<String, Long> properties,
                                                                        TransactionImpl txn) {
        TxnID txnID = new TxnID(txn.getTxnIdMostBits(), txn.getTxnIdLeastBits());
        long requestId = client.newRequestId();
        List<MessageIdData> messageIdDataList = new LinkedList<>();
        List<ClaimedDiscardedBatchIndexes> claimedDiscardedList = null;
        for (MessageId messageId : messageIds) {
            final MessageIdAdv messageIdAdv = (MessageIdAdv) messageId;
            final MessageIdData messageIdData = new MessageIdData();
            messageIdData.setLedgerId(messageIdAdv.getLedgerId());
            messageIdData.setEntryId(messageIdAdv.getEntryId());
            if (MessageIdAdvUtils.isBatch(messageIdAdv)) {
                final BitSetRecyclable bitSetRecyclable = BitSetRecyclable.create();
                bitSetRecyclable.set(0, messageIdAdv.getBatchSize());
                messageIdData.setBatchSize(messageIdAdv.getBatchSize());
                final ClaimedDiscardedBatchIndexes claimed;
                if (ackType == AckType.Cumulative) {
                    bitSetRecyclable.clear(0, messageIdAdv.getBatchIndex() + 1);
                    claimed = claimCumulativeDiscardedBatchIndexes(messageIdAdv, bitSetRecyclable);
                } else {
                    bitSetRecyclable.clear(messageIdAdv.getBatchIndex());
                    claimed = claimIndividualDiscardedBatchIndexes(messageIdAdv, bitSetRecyclable);
                }
                if (claimed != null) {
                    if (claimedDiscardedList == null) {
                        claimedDiscardedList = new ArrayList<>(1);
                    }
                    claimedDiscardedList.add(claimed);
                }
                for (long x : bitSetRecyclable.toLongArray()) {
                    messageIdData.addAckSet(x);
                }
                bitSetRecyclable.recycle();
                messageIdDataList.add(messageIdData);
            } else {
                final MessageIdImpl[] chunkMsgIds = this.unAckedChunkedMessageIdSequenceMap.remove(messageIdAdv);
                // cumulative ack chunk by the last messageId
                if (chunkMsgIds == null || ackType == AckType.Cumulative) {
                    messageIdDataList.add(messageIdData);
                } else {
                    for (MessageIdImpl chunkMsgId : chunkMsgIds) {
                        if (chunkMsgId != null) {
                            messageIdDataList.add(new MessageIdData()
                                    .setLedgerId(chunkMsgId.getLedgerId())
                                    .setEntryId(chunkMsgId.getEntryId()));
                        }
                    }
                }
            }

            if (ackType == AckType.Cumulative) {
                unAckedMessageTracker.removeMessagesTill(messageId);
            } else {
                unAckedMessageTracker.remove(messageId);
            }
        }
        ClientCnx cnx = cnx();
        if (cnx == null) {
            releaseAll(claimedDiscardedList, false);
            return FutureUtil.failedFuture(new PulsarClientException
                    .ConnectException("Failed to ack messages " + messageIds
                    + " for transaction [" + txnID + "] due to consumer connect fail, consumer state: " + getState()));
        }
        final ByteBuf cmd = Commands.newAck(consumerId, messageIdDataList, ackType, null, properties,
                txnID.getLeastSigBits(), txnID.getMostSigBits(), requestId);
        CompletableFuture<Void> ackFuture;
        try {
            ackFuture = cnx.newAckForReceipt(cmd, requestId);
        } catch (Throwable t) {
            releaseAll(claimedDiscardedList, false);
            throw t;
        }
        registerDiscardedBatchRollback(txn, claimedDiscardedList);
        return ackFuture;
    }

    public Map<MessageIdAdv, List<MessageImpl<T>>> getPossibleSendToDeadLetterTopicMessages() {
        return possibleSendToDeadLetterTopicMessages;
    }

    boolean isAckReceiptEnabled() {
        ClientCnx cnx = getClientCnx();
        return conf.isAckReceiptEnabled() && cnx != null
                && Commands.peerSupportsAckReceipt(cnx.getRemoteEndpointProtocolVersion());
    }

    @Override
    protected void setRedirectedClusterURI(String serviceUrl, String serviceUrlTls) throws URISyntaxException {
        super.setRedirectedClusterURI(serviceUrl, serviceUrlTls);
        acknowledgmentsGroupingTracker.flushAndClean();
    }

    @VisibleForTesting
    enum SeekStatus {
        NOT_STARTED,
        // Waiting for a connection, the seek command has not been sent
        PENDING,
        // The seek command has been sent
        IN_PROGRESS,
        // The seek succeeded while the consumer was disconnected
        COMPLETED
    }

    @VisibleForTesting
    public Producer<byte[]> getRetryLetterProducer() {
        ProducerAttempt attempt = retryLetterProducer;
        return (attempt == null || !attempt.future.isDone()) ? null : attempt.future.join();
    }

    @VisibleForTesting
    public Producer<byte[]> getDeadLetterProducer() throws ExecutionException, InterruptedException {
        ProducerAttempt attempt = deadLetterProducer;
        return (attempt == null || !attempt.future.isDone()) ? null : attempt.future.get();
    }

    private void fail(Throwable throwable) {
        setState(State.Failed);
        failReason = throwable;
    }
}
