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
package org.apache.pulsar.client.impl.v5;

import io.github.merlimat.slog.Logger;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException;
import org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.async.AsyncQueueConsumer;
import org.apache.pulsar.client.api.v5.config.BatchingPolicy;
import org.apache.pulsar.client.api.v5.config.DeadLetterPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.client.util.RetryMessageUtil;
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.ScalableTopicConstants;
import org.apache.pulsar.common.util.Backoff;

/**
 * V5 QueueConsumer implementation for scalable topics.
 *
 * <p>Maintains per-segment v4 Consumers with Shared subscription type.
 * Messages from all segments are multiplexed into a single receive queue.
 * Individual acknowledgments and negative acknowledgments are routed to
 * the correct segment consumer via the segment ID in {@link MessageIdV5}.
 */
final class ScalableQueueConsumer<T> implements QueueConsumerImpl<T>, DagWatchClient.LayoutChangeListener {

    private static final Logger LOG = Logger.get(ScalableQueueConsumer.class);
    private final Logger log;

    private final PulsarClientV5 client;
    private final Schema<T> v5Schema;
    private final org.apache.pulsar.client.api.Schema<T> v4Schema;
    private final ConsumerConfigurationData<T> consumerConf;
    private final DagWatchClient dagWatch;
    private final String topicName;
    private final String subscriptionName;

    /**
     * Per-segment v4 consumers. Stores futures (not consumers) so concurrent
     * operations (ack, close) can chain on in-flight subscribes without
     * racing against subscribe completion.
     */
    private final ConcurrentHashMap<Long, CompletableFuture<org.apache.pulsar.client.api.Consumer<T>>>
            segmentConsumers = new ConcurrentHashMap<>();
    private final V5ReceiveQueue<T> receiveQueue;
    /**
     * Where each per-segment receive loop deposits a freshly-arrived message. Defaults
     * to enqueueing on {@link #receiveQueue} for the user's {@link #receive()} to pull;
     * the multi-topic wrapper overrides this to forward directly into its shared
     * multiplexed queue, so no per-topic pump thread is needed.
     */
    private final MessageSink<T> messageSink;

    /**
     * V5-layer DLQ. Owned at the V5 consumer (not per-segment) so a single producer
     * can target a scalable DLQ topic — v4's per-segment DLQ producer rejects
     * {@code topic://} (scalable) names. {@code null} when DLQ is not configured.
     */
    private final DeadLetterPolicy dlqPolicy;
    /** Resolved DLQ topic name (defaulted if the policy didn't provide one). */
    private final String dlqTopic;
    /** Lazily created on first send-to-DLQ, and again after a failed creation; shared by all segments. */
    private volatile CompletableFuture<Producer<byte[]>> dlqProducerFuture;
    private final Object dlqProducerLock = new Object();

    private volatile boolean closed = false;
    private final AsyncQueueConsumerV5<T> asyncView;

    /** Most recent layout target. Reconciles always converge toward this value. */
    private volatile ClientSegmentLayout latestLayout;
    /** Set when the segment consumers must be converged onto {@link #latestLayout} again. */
    private final AtomicBoolean reconcileRequested = new AtomicBoolean(false);
    /** Held while a layout is applied, so only one is applied at a time. */
    private final AtomicBoolean reconcileInProgress = new AtomicBoolean(false);
    /** Whether a retry of the segments that failed to subscribe is scheduled. Guarded by {@code this}. */
    private boolean retryScheduled = false;
    /** Whether the backoff was reset after the pending retry was scheduled. Guarded by {@code this}. */
    private boolean backoffResetSinceRetry = false;
    /** Identifies the latest retry: a retry it replaced does nothing. Guarded by {@code this}. */
    private long retryGeneration = 0;
    /** Paces the retries. Guarded by {@code this}. */
    private final Backoff reconcileBackoff = Backoff.builder()
            .initialDelay(Duration.ofMillis(100))
            .maxBackoff(Duration.ofSeconds(30))
            .build();

    private ScalableQueueConsumer(PulsarClientV5 client,
                                  Schema<T> v5Schema,
                                  ConsumerConfigurationData<T> consumerConf,
                                  DagWatchClient dagWatch,
                                  MessageSink<T> messageSink,
                                  DeadLetterPolicy dlqPolicy) {
        this.client = client;
        this.v5Schema = v5Schema;
        this.v4Schema = SchemaAdapter.toV4(v5Schema);
        this.consumerConf = consumerConf;
        this.dagWatch = dagWatch;
        this.topicName = dagWatch.topicName().toString();
        this.subscriptionName = consumerConf.getSubscriptionName();
        this.dlqPolicy = dlqPolicy;
        this.dlqTopic = dlqPolicy == null ? null : resolveDlqTopic(dlqPolicy);
        // Default sink enqueues on the local receiveQueue for receive()/receive(timeout).
        // Multi-topic mode passes a sink that forwards into the shared mux instead — no
        // per-topic pump thread needed.
        this.receiveQueue = new V5ReceiveQueue<>(
                client.v4Client().externalExecutorProvider().getExecutor(), client.v4Client().timer(),
                consumerConf.getReceiverQueueSize());
        this.messageSink = messageSink != null ? messageSink : receiveQueue::offer;
        this.log = LOG.with().attr("topic", topicName).attr("subscription", subscriptionName).build();
        this.asyncView = new AsyncQueueConsumerV5<>(this);
    }

    /**
     * Default DLQ topic name when {@code policy.deadLetterTopic()} is null:
     * {@code topic://{tenant}/{ns}/{source-local}-DLQ}. The {@code topic://}
     * domain makes it a scalable topic; the user is expected to pre-create it via
     * the admin API (the V5 client itself doesn't auto-create scalable topics).
     */
    private String resolveDlqTopic(DeadLetterPolicy policy) {
        if (policy.deadLetterTopic() != null) {
            return policy.deadLetterTopic();
        }
        TopicName source = TopicName.get(topicName);
        return "topic://" + source.getTenant() + "/" + source.getNamespacePortion() + "/"
                + source.getLocalName() + RetryMessageUtil.DLQ_GROUP_TOPIC_SUFFIX;
    }

    /**
     * Create a fully initialized consumer asynchronously. The returned future completes
     * only after every initial segment has been successfully subscribed. If any segment
     * fails to subscribe, all already-subscribed segments are closed and the future
     * completes exceptionally.
     */
    static <T> CompletableFuture<QueueConsumer<T>> createAsync(PulsarClientV5 client,
                                                               Schema<T> v5Schema,
                                                               ConsumerConfigurationData<T> consumerConf,
                                                               DagWatchClient dagWatch,
                                                               ClientSegmentLayout initialLayout,
                                                               DeadLetterPolicy dlqPolicy) {
        return createAsyncImpl(client, v5Schema, consumerConf, dagWatch, initialLayout, null, dlqPolicy)
                .thenApply(c -> c);
    }

    /**
     * Like {@link #createAsync} but resolves to the concrete impl type and accepts an
     * optional external message sink. Used by {@link MultiTopicQueueConsumer}: it
     * passes a sink that forwards into the shared multiplexed queue, so per-segment
     * v4 receive loops deliver messages to the wrapper without any pump thread.
     */
    static <T> CompletableFuture<ScalableQueueConsumer<T>> createAsyncImpl(
            PulsarClientV5 client,
            Schema<T> v5Schema,
            ConsumerConfigurationData<T> consumerConf,
            DagWatchClient dagWatch,
            ClientSegmentLayout initialLayout,
            MessageSink<T> messageSink,
            DeadLetterPolicy dlqPolicy) {
        return createAsyncImpl(client, v5Schema, consumerConf, dagWatch, initialLayout, messageSink, dlqPolicy,
                __ -> { });
    }

    /**
     * Like the other {@code createAsyncImpl}. {@code beforeDelivery} gets the consumer before it subscribes: the
     * first message can be delivered, and acknowledged, while other segments are still being subscribed. The consumer
     * is closed if one of them fails.
     */
    static <T> CompletableFuture<ScalableQueueConsumer<T>> createAsyncImpl(
            PulsarClientV5 client,
            Schema<T> v5Schema,
            ConsumerConfigurationData<T> consumerConf,
            DagWatchClient dagWatch,
            ClientSegmentLayout initialLayout,
            MessageSink<T> messageSink,
            DeadLetterPolicy dlqPolicy,
            java.util.function.Consumer<ScalableQueueConsumer<T>> beforeDelivery) {
        ScalableQueueConsumer<T> consumer = new ScalableQueueConsumer<>(
                client, v5Schema, consumerConf, dagWatch, messageSink, dlqPolicy);
        beforeDelivery.accept(consumer);
        return consumer.subscribeSegments(initialLayout)
                .thenApply(__ -> {
                    dagWatch.setListener(consumer);
                    return consumer;
                })
                .exceptionallyCompose(ex -> consumer.closeAsync().handle((__, ___) -> {
                    throw ex instanceof CompletionException ce ? ce : new CompletionException(ex);
                }));
    }

    @Override
    public String topic() {
        return topicName;
    }

    @Override
    public String subscription() {
        return subscriptionName;
    }

    @Override
    public String consumerName() {
        return consumerConf.getConsumerName();
    }

    @Override
    public Message<T> receive() throws PulsarClientException {
        return receiveQueue.take();
    }

    @Override
    public Message<T> receive(Duration timeout) throws PulsarClientException {
        return receiveQueue.poll(timeout);
    }

    @Override
    public void acknowledge(MessageId messageId) {
        if (!(messageId instanceof MessageIdV5 id)) {
            throw new IllegalArgumentException("Expected MessageIdV5, got: " + messageId.getClass());
        }
        var future = segmentConsumers.get(id.segmentId());
        if (future != null) {
            future.thenAccept(c -> c.acknowledgeAsync(id.v4MessageId()));
        }
    }

    @Override
    public void acknowledge(MessageId messageId, Transaction txn) {
        if (!(messageId instanceof MessageIdV5 id)) {
            throw new IllegalArgumentException("Expected MessageIdV5, got: " + messageId.getClass());
        }
        var future = segmentConsumers.get(id.segmentId());
        if (future != null) {
            future.thenAccept(c -> c.acknowledgeAsync(id.v4MessageId(), TransactionV5.unwrap(txn)));
        }
    }

    /** Whether the segment of this message is subscribed, so that an ack is passed on by the calling thread. */
    boolean isSubscribed(MessageId messageId) {
        var future = segmentConsumers.get(((MessageIdV5) messageId).segmentId());
        return future != null && future.isDone() && !future.isCompletedExceptionally();
    }

    @Override
    public void negativeAcknowledge(MessageId messageId) {
        if (!(messageId instanceof MessageIdV5 id)) {
            throw new IllegalArgumentException("Expected MessageIdV5, got: " + messageId.getClass());
        }
        var future = segmentConsumers.get(id.segmentId());
        if (future != null) {
            future.thenAccept(c -> {
                // A negative ack given to a closing segment consumer can close its connection, which other producers
                // and consumers share. Closing makes the broker redeliver the message anyway.
                if (!closed) {
                    c.negativeAcknowledge(id.v4MessageId());
                }
            });
        }
    }

    @Override
    public AsyncQueueConsumer<T> async() {
        return asyncView;
    }

    @Override
    public void close() throws PulsarClientException {
        try {
            closeAsync().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulsarClientException("Close interrupted", e);
        } catch (ExecutionException e) {
            throw V5ExceptionMappings.toV5Exception(e);
        }
    }

    // --- Async internals ---

    @Override
    public CompletableFuture<Message<T>> receiveAsync() {
        return receiveQueue.receiveAsync();
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        closed = true;
        receiveQueue.close();
        dagWatch.close();

        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (var future : segmentConsumers.values()) {
            futures.add(future
                    .handle((consumer, ex) -> consumer)
                    .thenCompose(consumer -> consumer != null ? consumer.closeAsync()
                            : CompletableFuture.completedFuture(null)));
        }
        // Read under dlqProducerLock: a forward that is creating the DLQ producer holds the lock
        // until it has assigned the field, and any later forward sees closed == true and does
        // not create one, so no DLQ producer can appear after this read.
        CompletableFuture<Producer<byte[]>> dlqFuture;
        synchronized (dlqProducerLock) {
            dlqFuture = dlqProducerFuture;
        }
        if (dlqFuture != null) {
            futures.add(dlqFuture
                    .handle((p, ex) -> p)
                    .thenCompose(p -> p != null ? p.async().close()
                            : CompletableFuture.completedFuture(null)));
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .whenComplete((__, ___) -> segmentConsumers.clear())
                .exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
    }

    // --- Layout change handling ---

    @Override
    public void onLayoutChange(ClientSegmentLayout newLayout, ClientSegmentLayout oldLayout) {
        // Fully async: safe to run on the netty IO thread that delivered the update.
        latestLayout = newLayout;
        reconcile();
    }

    /**
     * Converge the per-segment consumers onto {@link #latestLayout}. A layout is applied as soon as
     * it arrives, not after the consumers of the previous one have subscribed: a subscribe that keeps
     * reconnecting must not delay subscribing the segments a split creates. A consumer that fails to
     * subscribe is evicted and retried with backoff.
     */
    private void reconcile() {
        reconcileRequested.set(true);
        // One thread applies at a time, and applies again if asked to meanwhile.
        while (!closed && reconcileRequested.get() && reconcileInProgress.compareAndSet(false, true)) {
            try {
                reconcileRequested.set(false);
                evictFailedSegmentConsumers();
                subscribeSegments(latestLayout).whenComplete((__, ex) -> {
                    if (ex == null) {
                        synchronized (this) {
                            reconcileBackoff.reset();
                            backoffResetSinceRetry = retryScheduled;
                        }
                    } else if (!closed) {
                        scheduleRetry(ex);
                    }
                });
            } finally {
                reconcileInProgress.set(false);
            }
        }
    }

    /**
     * Retry the segments that failed to subscribe after a backoff, with at most one retry scheduled.
     * A retry scheduled before the backoff was last reset is replaced, so a new failure doesn't wait
     * out the longer delay of earlier ones.
     */
    private void scheduleRetry(Throwable ex) {
        Duration delay;
        long generation;
        synchronized (this) {
            if (retryScheduled && !backoffResetSinceRetry) {
                return;
            }
            retryScheduled = true;
            backoffResetSinceRetry = false;
            generation = ++retryGeneration;
            delay = reconcileBackoff.next();
        }
        log.warn().attr("delayMs", delay.toMillis()).exceptionMessage(ex)
                .log("Failed to apply layout update, retrying after backoff");
        scheduler().schedule(() -> {
            synchronized (this) {
                if (generation != retryGeneration) {
                    // Replaced by a later retry.
                    return;
                }
                retryScheduled = false;
            }
            reconcile();
        }, delay.toMillis(), TimeUnit.MILLISECONDS);
    }

    private void evictFailedSegmentConsumers() {
        for (var entry : segmentConsumers.entrySet()) {
            var future = entry.getValue();
            if (future.isCompletedExceptionally()) {
                segmentConsumers.remove(entry.getKey(), future);
            }
        }
    }

    private ScheduledExecutorService scheduler() {
        return (ScheduledExecutorService) client.v4Client().getScheduledExecutorProvider().getExecutor();
    }

    private CompletableFuture<Void> subscribeSegments(ClientSegmentLayout layout) {
        // We subscribe to every segment present in the DAG — both ACTIVE (current write
        // targets) and SEALED (historical, may still hold unconsumed data for this
        // subscription). The receive loop drains a sealed segment naturally and closes
        // it on TopicTerminated; until then, the v4 consumer must remain alive so user
        // acks for messages received before the seal can still be forwarded.
        var wantedIds = ConcurrentHashMap.<Long>newKeySet();
        List<ActiveSegment> wantedSegments = new ArrayList<>(layout.activeSegments().size()
                + layout.sealedSegments().size());
        for (var seg : layout.activeSegments()) {
            wantedIds.add(seg.segmentId());
            wantedSegments.add(seg);
        }
        for (var seg : layout.sealedSegments()) {
            wantedIds.add(seg.segmentId());
            wantedSegments.add(seg);
        }

        // Close consumers for segments that have dropped out of the DAG entirely (post
        // garbage collection). Sealed-but-still-present segments stay subscribed.
        for (var entry : segmentConsumers.entrySet()) {
            if (!wantedIds.contains(entry.getKey())) {
                log.info().attr("segmentId", entry.getKey())
                        .log("Closing consumer for segment no longer in DAG");
                entry.getValue().thenAccept(c -> c.closeAsync());
                segmentConsumers.remove(entry.getKey());
            }
        }

        // Subscribe to new segments. The returned future completes when all subscribes
        // finish (successfully or with error).
        List<CompletableFuture<?>> futures = new ArrayList<>();
        for (var seg : wantedSegments) {
            futures.add(subscribeSegment(seg));
        }

        log.info().attr("epoch", layout.epoch())
                .attr("active", layout.activeSegments().size())
                .attr("sealed", layout.sealedSegments().size())
                .log("Queue consumer layout applied");
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new));
    }

    /**
     * Register the segment's consumer future in {@link #segmentConsumers} (creating the consumer if
     * absent). {@link #closeAsync()} sets {@code closed} before it iterates the map, so a future put
     * after that iteration is not closed by it; re-checking {@code closed} after the put closes such
     * a consumer here instead. A put that races with the iteration may be seen by both, and closing
     * twice is harmless.
     */
    private CompletableFuture<org.apache.pulsar.client.api.Consumer<T>> subscribeSegment(ActiveSegment segment) {
        var future = segmentConsumers.computeIfAbsent(segment.segmentId(),
                id -> createSegmentConsumerAsync(segment));
        if (closed) {
            future.thenAccept(consumer -> consumer.closeAsync());
        }
        return future;
    }

    private CompletableFuture<org.apache.pulsar.client.api.Consumer<T>> createSegmentConsumerAsync(
            ActiveSegment segment) {
        PulsarClientImpl v4Client = client.v4Client();
        // Clone the user-facing consumer config so per-segment consumers inherit every
        // builder knob (receiverQueueSize / ackTimeout / nack backoff / DLQ / ...) and not
        // just the few fields we explicitly carry over.
        var segConf = consumerConf.clone();
        segConf.getTopicNames().clear();
        segConf.setTopicsPattern(null);
        // Legacy segments wrap an externally managed persistent:// topic; regular ones use the
        // computed segment:// URI. attachTopicName() collapses both into the right URI.
        segConf.getTopicNames().add(segment.attachTopicName());
        segConf.setSubscriptionType(SubscriptionType.Shared);
        // Only legacy segments wrap a persistent:// topic that the regular-to-scalable
        // migration pre-check inspects, so mark just those connections as V5-managed —
        // connections to real segment:// topics are never examined.
        if (segment.isLegacy()) {
            segConf.getProperties().put(
                    ScalableTopicConstants.V5_MANAGED_METADATA_KEY,
                    ScalableTopicConstants.V5_MANAGED_METADATA_VALUE);
        }
        if (consumerConf.getConsumerName() != null) {
            segConf.setConsumerName(consumerConf.getConsumerName() + "-seg-" + segment.segmentId());
        }
        return v4Client.subscribeSegmentAsync(segConf, v4Schema)
                .thenApply(consumer -> {
                    startReceiveLoop(consumer, segment.segmentId());
                    return consumer;
                });
    }

    private void startReceiveLoop(Consumer<T> v4Consumer, long segmentId) {
        // One completion stage avoids an extra future and callback per received message.
        v4Consumer.receiveAsync().handle((v4Msg, ex) -> {
            if (ex != null) {
                handleReceiveFailure(v4Consumer, segmentId, ex);
                return null;
            }
            try {
                CompletableFuture<Void> ready;
                if (shouldGoToDlq(v4Msg)) {
                    forwardToDlq(v4Msg, v4Consumer);
                    // DLQ-forwarded messages never enter the receive buffer — nothing to wait on.
                    ready = CompletableFuture.completedFuture(null);
                } else {
                    ready = messageSink.accept(new MessageV5<>(v4Msg, segmentId));
                }
                // Re-arm only once the sink has room, so a slow consumer pauses this segment's
                // receive loop (and the v4 flow-control permits) instead of buffering unboundedly.
                ready.thenRun(() -> {
                    if (!closed) {
                        startReceiveLoop(v4Consumer, segmentId);
                    }
                });
            } catch (Throwable error) {
                // Preserve the previous completion chain's handling of failures thrown by the sink.
                handleReceiveFailure(v4Consumer, segmentId, error);
            }
            return null;
        });
    }

    private void handleReceiveFailure(Consumer<T> v4Consumer, long segmentId, Throwable ex) {
        Throwable cause = ex instanceof CompletionException ce && ce.getCause() != null ? ce.getCause() : ex;
        if (closed
                || cause instanceof AlreadyClosedException) {
            // The whole consumer is shutting down or the v4 consumer was closed
            // externally; stop the receive loop without touching the map.
            return;
        }
        if (cause instanceof TopicTerminatedException) {
            // Segment is sealed and fully drained server-side. Close the v4
            // consumer and drop it from the map — any further ack on a message
            // already pulled from this segment is a no-op (the cursor is at the
            // end and the entry is gone).
            log.info().attr("segmentId", segmentId)
                    .log("Sealed segment drained, closing v4 consumer");
            segmentConsumers.remove(segmentId);
            v4Consumer.closeAsync();
            return;
        }
        log.warn().attr("segmentId", segmentId)
                .exception(ex).log("Error receiving from segment, retrying");
        // Hop to the v4 client's internal executor so repeated synchronous failures
        // don't grow the stack unboundedly.
        client.v4Client().getInternalExecutorService()
                .execute(() -> startReceiveLoop(v4Consumer, segmentId));
    }

    // --- DLQ ---

    /**
     * V5 DLQ handling lives at the consumer level (not per-segment) so a single
     * producer can target a scalable DLQ topic. v4 DLQ semantics: a message is
     * forwarded to DLQ when {@code redeliveryCount > maxRedeliverCount} (strictly
     * greater) — i.e. after maxRedeliverCount+1 deliveries, the next delivery is
     * intercepted.
     */
    private boolean shouldGoToDlq(org.apache.pulsar.client.api.Message<T> v4Msg) {
        return dlqPolicy != null && v4Msg.getRedeliveryCount() > dlqPolicy.maxRedeliverCount();
    }

    private void forwardToDlq(org.apache.pulsar.client.api.Message<T> v4Msg,
                              org.apache.pulsar.client.api.Consumer<T> v4Consumer) {
        getOrCreateDlqProducer().thenCompose(dlq -> {
            var msgBuilder = dlq.async().newMessage()
                    .value(v4Msg.getData());
            if (v4Msg.hasKey()) {
                msgBuilder.key(v4Msg.getKey());
            }
            if (v4Msg.getEventTime() > 0) {
                msgBuilder.eventTime(Instant.ofEpochMilli(v4Msg.getEventTime()));
            }
            // Preserve original properties + attach origin metadata so consumers of the
            // DLQ topic can correlate back to the source.
            Map<String, String> props = new HashMap<>();
            if (v4Msg.getProperties() != null) {
                props.putAll(v4Msg.getProperties());
            }
            props.put(RetryMessageUtil.SYSTEM_PROPERTY_REAL_TOPIC, topicName);
            props.put(RetryMessageUtil.SYSTEM_PROPERTY_REAL_SUBSCRIPTION, subscriptionName);
            props.put(RetryMessageUtil.PROPERTY_ORIGIN_MESSAGE_ID, v4Msg.getMessageId().toString());
            msgBuilder.properties(props);
            // A successfully decrypted message also has a context, but its payload is already plaintext.
            var encrypted = v4Msg.getEncryptionCtx().filter(EncryptionContext::isEncrypted);
            if (encrypted.isPresent()) {
                return ((AsyncMessageBuilderV5<byte[]>) msgBuilder).sendEncrypted(encrypted.get());
            }
            return msgBuilder.send();
        }).whenComplete((msgId, ex) -> {
            if (ex != null) {
                if (!closed) {
                    v4Consumer.negativeAcknowledge(v4Msg);
                }
                log.warn().attr("messageId", v4Msg.getMessageId()).exception(ex)
                        .log("Failed to forward message to DLQ; will retry on redelivery");
            } else {
                v4Consumer.acknowledgeAsync(v4Msg.getMessageId());
            }
        });
    }

    private CompletableFuture<Producer<byte[]>> getOrCreateDlqProducer() {
        var existing = dlqProducerFuture;
        if (existing != null && !existing.isCompletedExceptionally()) {
            return existing;
        }
        synchronized (dlqProducerLock) {
            if (dlqProducerFuture == null || dlqProducerFuture.isCompletedExceptionally()) {
                if (closed) {
                    // closeAsync() has already read the field; a producer created now would never be closed.
                    return CompletableFuture.failedFuture(new AlreadyClosedException("Consumer is closed"));
                }
                // A failed creation is not cached: the next forward (the redelivery of the message
                // whose forward failed) creates the producer again.
                var builder = client.newProducer(Schema.bytes())
                        .topic(dlqTopic)
                        // Forwarding runs on the client's own threads, which must not block on the
                        // memory limit: a rejected send is retried on the next redelivery instead.
                        .blockIfQueueFull(false);
                if (consumerConf.getCryptoFailureAction() == ConsumerCryptoFailureAction.CONSUME) {
                    // Ciphertext must occupy a whole entry, even if the first DLQ message was plaintext.
                    builder.batchingPolicy(BatchingPolicy.ofDisabled());
                }
                dlqProducerFuture = builder.createAsync();
            }
            return dlqProducerFuture;
        }
    }
}
