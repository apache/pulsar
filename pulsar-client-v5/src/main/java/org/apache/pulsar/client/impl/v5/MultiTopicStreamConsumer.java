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

import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import io.netty.util.Timeout;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Messages;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.async.AsyncStreamConsumer;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.common.api.proto.ScalableConsumerType;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;

/**
 * Multi-topic {@link StreamConsumer} over the union of scalable topics in a
 * namespace matching a (possibly empty) set of property filters.
 *
 * <p>Cumulative ack across topics works via a per-message position-vector
 * snapshot: each message that enters the multiplexed queue carries
 * {@code Map<TopicName, Map<SegmentId, MessageId>>} captured at enqueue time.
 * On {@code acknowledgeCumulative(msg)}, the wrapper fans out to every
 * per-topic consumer with the right segment vector — same semantics as the
 * single-topic case, just lifted one level.
 *
 * <p>Acknowledgment is always explicit: neither {@code close()} nor a topic
 * leaving the matching set acks anything on the application's behalf. A removed
 * topic's per-topic consumer is simply detached; anything delivered-but-unacked
 * is redelivered if the topic is later re-added (at-least-once).
 */
final class MultiTopicStreamConsumer<T> implements StreamConsumer<T> {

    private static final Logger LOG = Logger.get(MultiTopicStreamConsumer.class);
    /**
     * Cap for per-topic subscribe retries. Matches v4 consumer reconnect semantics.
     */
    private static final Duration RETRY_MAX = Duration.ofMinutes(30);

    private final Logger log;

    private final PulsarClientV5 client;
    private final Schema<T> v5Schema;
    private final ConsumerConfigurationData<T> consumerConf;
    private final NamespaceName namespace;
    private final Map<String, String> propertyFilters;
    private final String subscriptionName;

    private final ScalableTopicsWatcher watcher;
    /**
     * Every topic of the matching set, from when the consumer starts attaching it until it leaves the set:
     * while it is being attached, once attached, and while a failed attach waits to be retried.
     */
    private final ConcurrentHashMap<String, PerTopic<T>> perTopic = new ConcurrentHashMap<>();
    private final V5ReceiveQueue<T> mux;

    /**
     * Latest-delivered position per parent topic, each an <em>immutable</em> per-segment slice
     * (the message's own position vector). Snapshotted — shallowly, sharing those immutable
     * slices — at enqueue time for each delivered message so cumulative ack covers everything
     * visible up to that message. Updated, snapshotted and followed by the enqueue while holding
     * {@link #deliveryLock}.
     */
    private final ConcurrentHashMap<String, Map<Long, org.apache.pulsar.client.api.MessageId>>
            latestDeliveredPerTopicSegment = new ConcurrentHashMap<>();

    /**
     * Makes publishing a topic's positions, snapshotting the cross-topic vector and enqueueing the message on
     * {@link #mux} one step, so that a message's vector covers only messages enqueued before it. Always taken
     * inside the per-topic consumer's own delivery lock. No future may be completed while holding it.
     */
    private final Object deliveryLock = new Object();

    /** Test seam: runs under the delivery lock, once a message's position is published and before it is enqueued. */
    @VisibleForTesting
    volatile Consumer<MessageV5<T>> beforeEnqueueHook;

    private volatile boolean closed = false;
    private final AsyncStreamConsumerV5Multi asyncView;

    private MultiTopicStreamConsumer(PulsarClientV5 client,
                                     Schema<T> v5Schema,
                                     ConsumerConfigurationData<T> consumerConf,
                                     NamespaceName namespace,
                                     Map<String, String> propertyFilters,
                                     ScalableTopicsWatcher watcher) {
        this.client = client;
        this.v5Schema = v5Schema;
        this.consumerConf = consumerConf;
        this.namespace = namespace;
        this.propertyFilters = propertyFilters;
        this.subscriptionName = consumerConf.getSubscriptionName();
        this.watcher = watcher;
        this.mux = new V5ReceiveQueue<>(
                client.v4Client().externalExecutorProvider().getExecutor(), client.v4Client().timer(),
                consumerConf.getReceiverQueueSize());
        this.log = LOG.with()
                .attr("namespace", namespace)
                .attr("subscription", subscriptionName)
                .attr("filters", propertyFilters)
                .build();
        this.asyncView = new AsyncStreamConsumerV5Multi();
    }

    static <T> CompletableFuture<StreamConsumer<T>> createAsync(PulsarClientV5 client,
                                                                Schema<T> v5Schema,
                                                                ConsumerConfigurationData<T> consumerConf,
                                                                NamespaceName namespace,
                                                                Map<String, String> propertyFilters) {
        ScalableTopicsWatcher watcher = new ScalableTopicsWatcher(
                client.v4Client(), namespace, propertyFilters);
        MultiTopicStreamConsumer<T> consumer = new MultiTopicStreamConsumer<>(
                client, v5Schema, consumerConf, namespace, propertyFilters, watcher);
        return watcher.start()
                .thenCompose(initial -> consumer.openInitial(initial))
                .thenApply(__ -> {
                    watcher.setListener(consumer.new WatcherListener());
                    return (StreamConsumer<T>) consumer;
                })
                .exceptionallyCompose(ex -> consumer.closeAsync().handle((__, ___) -> {
                    throw ex instanceof CompletionException ce ? ce : new CompletionException(ex);
                }));
    }

    /**
     * Open one per-topic consumer per topic in the initial snapshot, waiting for the first attempt on
     * every topic. A topic whose first attempt failed is retried in the background, like a topic that
     * joins the matching set later.
     */
    private CompletableFuture<Void> openInitial(List<String> topics) {
        if (topics.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        List<CompletableFuture<?>> opens = new ArrayList<>(topics.size());
        for (String t : topics) {
            opens.add(openTopic(t));
        }
        return CompletableFuture.allOf(opens.toArray(CompletableFuture[]::new));
    }

    /**
     * Subscribe to one topic, retrying failures in the background until an attempt succeeds or the
     * topic leaves the matching set. The returned future completes once the first attempt finishes.
     */
    private CompletableFuture<Void> openTopic(String topicName) {
        if (closed) {
            return CompletableFuture.completedFuture(null);
        }
        PerTopic<T> state = new PerTopic<>();
        if (perTopic.putIfAbsent(topicName, state) != null) {
            // Already attached, being attached, or waiting to retry.
            return CompletableFuture.completedFuture(null);
        }
        return attachTopic(topicName, state);
    }

    /** One attempt at subscribing to a topic; a failure schedules the next one. */
    private CompletableFuture<Void> attachTopic(String topicName, PerTopic<T> state) {
        TopicName topic = V5Utils.parseScalableTopicInput(topicName);
        // One ScalableConsumerClient session per topic, same as the single-topic builder. A namespace
        // consumer only attaches to topics the watcher reports as existing; it must never auto-create one
        // (so a deleted topic can't be resurrected by an attach or a reconnect that looks it up).
        ScalableConsumerClient session = new ScalableConsumerClient(
                client.v4Client(), topic,
                consumerConf.getSubscriptionName(),
                perTopicConsumerName(topicName),
                ScalableConsumerType.STREAM,
                /* createIfMissing= */ false);

        // Per-topic message sink: each delivered message arrives with its
        // single-topic positionVector (computed by ScalableStreamConsumer). Update
        // our cross-topic latestDelivered map, snapshot the full cross-topic vector,
        // and forward to the shared mux. No pump thread.
        StreamMessageSink<T> sink = new StreamMessageSink<>() {
            @Override
            public boolean enqueueToBuffer(Message<T> msg) {
                return onPerTopicMessage(topicName, (MessageV5<T>) msg);
            }

            @Override
            public CompletableFuture<Void> afterEnqueue() {
                return mux.afterEnqueue();
            }
        };

        return session.start()
                .thenCompose(initialAssignment -> ScalableStreamConsumer.createAsyncImpl(
                        client, v5Schema, perTopicConf(topicName), session,
                        topicName, initialAssignment, sink,
                        sc -> !closed && state.consumer.complete(sc)))
                .whenComplete((consumer, ex) -> {
                    if (ex != null) {
                        // The broker may still register a timed-out subscribe. Unsubscribe even if
                        // the namespace consumer has closed or the topic has left the matching set.
                        session.close();
                    }
                })
                .thenAccept(sc -> {
                    if (state.attachedConsumer() == sc) {
                        log.info().attr("topic", topicName).log("Per-topic stream consumer attached");
                    }
                })
                .exceptionally(ex -> {
                    Throwable cause = ex instanceof CompletionException ce && ce.getCause() != null
                            ? ce.getCause() : ex;
                    // Starting delivery can fail after publication. Give the retry a fresh future, but
                    // only if this attempt still owns the topic (it may have left and rejoined).
                    PerTopic<T> retry = new PerTopic<>();
                    if (!closed && perTopic.replace(topicName, state, retry)) {
                        scheduleRetry(topicName, retry);
                    }
                    log.warn().attr("topic", topicName).exceptionMessage(cause)
                            .log("Per-topic stream subscribe failed");
                    return null;
                });
    }

    private void scheduleRetry(String topicName, PerTopic<T> state) {
        long delayMs = nextBackoff(topicName);
        log.info().attr("topic", topicName).attr("delayMs", delayMs)
                .log("Retrying per-topic stream subscribe");
        state.retry = client.v4Client().timer().newTimeout(t -> {
            if (!closed && !state.consumer.isDone()) {
                attachTopic(topicName, state);
            }
        }, delayMs, TimeUnit.MILLISECONDS);
    }

    private final ConcurrentHashMap<String, AtomicLong> retryDelays = new ConcurrentHashMap<>();

    private long nextBackoff(String topicName) {
        AtomicLong al = retryDelays.computeIfAbsent(topicName, t -> new AtomicLong(100));
        long current = al.get();
        long next = Math.min(current * 2, RETRY_MAX.toMillis());
        al.set(next);
        return current;
    }

    private void resetBackoff(String topicName) {
        retryDelays.remove(topicName);
    }

    /**
     * Per-topic consumer name. Each topic gets a distinct name so the broker's per-topic
     * coordinator can register them as separate consumers (same Exclusive-per-segment
     * semantics, no cross-topic identity coupling).
     */
    private String perTopicConsumerName(String topicName) {
        String localName = TopicName.get(topicName).getLocalName();
        if (consumerConf.getConsumerName() != null) {
            return consumerConf.getConsumerName() + "-" + localName;
        }
        return "v5-stream-" + V5RandomIds.randomAlphanumeric(8) + "-" + localName;
    }

    private ConsumerConfigurationData<T> perTopicConf(String topicName) {
        var conf = consumerConf.clone();
        conf.setConsumerName(perTopicConsumerName(topicName));
        return conf;
    }

    /**
     * Detach the per-topic consumer and drop our delivery tracking for it. Runs both on
     * {@link #closeAsync()} and when a topic leaves the matching set. We deliberately do
     * <em>not</em> acknowledge anything here: acks on a stream consumer are cumulative and
     * always explicit, so closing (or a topic removal) must never advance a cursor past
     * what the application itself acked. Whatever was delivered-but-unacked is redelivered
     * on the next attach (at-least-once). If the topic later re-appears, a fresh consumer
     * subscribes and resumes from the broker-side cursor.
     */
    private CompletableFuture<Void> closeTopic(String topicName) {
        retryDelays.remove(topicName);
        PerTopic<T> state = perTopic.remove(topicName);
        if (state == null) {
            return CompletableFuture.completedFuture(null);
        }
        // If it isn't attached yet, stop attaching it: an attempt in flight closes the consumer
        // it opens, and a pending backoff retry must not re-subscribe a topic that just left
        // the match set.
        boolean attaching = state.consumer.cancel(false);
        Timeout retry = state.retry;
        if (retry != null) {
            retry.cancel();
        }
        // Stop tracking this topic's delivery positions. No ack flush — see javadoc.
        latestDeliveredPerTopicSegment.remove(topicName);
        if (attaching) {
            return CompletableFuture.completedFuture(null);
        }
        return state.consumer.thenCompose(ScalableStreamConsumer::closeAsync)
                .thenRun(() -> log.info().attr("topic", topicName)
                        .log("Per-topic stream consumer detached"));
    }

    // --- StreamConsumer ---

    @Override
    public String topic() {
        return "namespace://" + namespace;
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
        return mux.take();
    }

    @Override
    public Message<T> receive(Duration timeout) throws PulsarClientException {
        return mux.poll(timeout);
    }

    @Override
    public Messages<T> receiveMulti(int maxNumMessages, Duration timeout) throws PulsarClientException {
        return new MessagesV5<>(mux.receiveMulti(maxNumMessages, timeout));
    }

    @Override
    public void acknowledgeCumulative(MessageId messageId) {
        fanOutCumulativeAck(messageId, false, (sc, vector) -> sc.ackUpToVector(vector));
    }

    @Override
    public void acknowledgeCumulative(MessageId messageId, Transaction txn) {
        // Every per-topic slice is acked inside the same transaction, so no slice takes effect
        // unless the transaction commits. The fan-out itself is not atomic across topics. A
        // slice for a topic still in the matching set but not yet attached fails the call (see
        // fanOutCumulativeAck), so the application can abort rather than silently commit a
        // partial ack; a slice for a topic that has left the matching set is skipped, and its
        // unacked messages redeliver if the topic re-attaches (at-least-once).
        fanOutCumulativeAck(messageId, true, (sc, vector) -> sc.ackUpToVector(vector, txn));
    }

    /**
     * For a cumulative ack on a multi-topic message, look up its multi-topic vector
     * and invoke the per-topic ack on every parent topic.
     */
    private void fanOutCumulativeAck(MessageId messageId, boolean transactional,
                                     java.util.function.BiConsumer<ScalableStreamConsumer<T>,
                                             Map<Long, org.apache.pulsar.client.api.MessageId>> action) {
        if (!(messageId instanceof MessageIdV5 id)) {
            throw new IllegalArgumentException("Expected MessageIdV5, got: " + messageId.getClass());
        }
        Map<String, Map<Long, org.apache.pulsar.client.api.MessageId>> vector = id.multiTopicVector();
        if (vector == null) {
            throw new IllegalStateException("MessageIdV5 missing multi-topic vector — was the"
                    + " message delivered through a multi-topic stream consumer?");
        }
        for (var entry : vector.entrySet()) {
            PerTopic<T> state = perTopic.get(entry.getKey());
            ScalableStreamConsumer<T> consumer = state != null ? state.attachedConsumer() : null;
            if (consumer == null) {
                if (transactional && state != null) {
                    // The topic is still in the matching set but its consumer has not
                    // attached yet. Silently dropping this slice would let the
                    // transaction commit a partial ack, so fail the call instead and
                    // let the application abort; slices already fanned out in this
                    // call roll back with the transaction.
                    throw new IllegalStateException("Topic " + entry.getKey()
                            + " is not attached, so its slice of the transactional cumulative ack"
                            + " cannot be issued; abort the transaction instead of committing a"
                            + " partial ack");
                }
                // Topic left the matching set since this message was enqueued
                // (state == null): we've detached it and no longer ack removed
                // topics, so skip its slice, as the plain ack does. Throwing here
                // would make every message received before the topic left
                // un-ackable in a transaction; if the topic is re-attached its
                // unacked messages come back, which is the at-least-once
                // behaviour this class already documents.
                continue;
            }
            action.accept(consumer, entry.getValue());
        }
    }

    @Override
    public AsyncStreamConsumer<T> async() {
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

    CompletableFuture<Void> closeAsync() {
        if (closed) {
            return CompletableFuture.completedFuture(null);
        }
        closed = true;
        watcher.close();
        mux.close();
        List<CompletableFuture<Void>> closes = new ArrayList<>();
        for (var topic : new HashSet<>(perTopic.keySet())) {
            closes.add(closeTopic(topic));
        }
        return CompletableFuture.allOf(closes.toArray(CompletableFuture[]::new));
    }

    // --- Watcher listener ---

    private final class WatcherListener implements ScalableTopicsWatcher.Listener {
        @Override
        public void onSnapshot(List<String> topics) {
            Set<String> target = new HashSet<>(topics);
            Set<String> current = new HashSet<>(perTopic.keySet());
            for (String t : current) {
                if (!target.contains(t)) {
                    closeTopic(t);
                }
            }
            for (String t : target) {
                if (!current.contains(t)) {
                    openTopic(t);
                    resetBackoff(t);
                }
            }
        }

        @Override
        public void onDiff(List<String> added, List<String> removed) {
            for (String t : removed) {
                closeTopic(t);
            }
            for (String t : added) {
                openTopic(t);
                resetBackoff(t);
            }
        }
    }

    /**
     * Per-topic message handler installed as the sink on each per-topic
     * {@link ScalableStreamConsumer}. The single-topic consumer has already
     * computed its per-segment position vector and stored it on the inbound
     * message id; we adopt that as the per-topic slice of our cross-topic
     * vector, snapshot the full map, and forward into the shared mux.
     *
     * <p>Runs on the v4 client executor thread that delivered the per-segment message, with the
     * per-topic consumer's delivery lock held, so a topic's messages arrive here in the order of
     * their vectors. The message's own {@code positionVector} is already an immutable, complete
     * snapshot of this topic's live segments, so we adopt it as the topic's slice and take a
     * <em>shallow</em> copy of the cross-topic map: O(topics) instead of O(topics×segments).
     * {@link #deliveryLock} keeps another topic's message from being enqueued between the update
     * of the slice and the enqueue: its vector would cover this message ahead of its delivery.
     *
     * @return whether the message was enqueued
     */
    private boolean onPerTopicMessage(String parentTopic, MessageV5<T> msg) {
        if (closed) {
            return false;
        }
        MessageIdV5 origId = (MessageIdV5) msg.id();

        synchronized (deliveryLock) {
            // Adopt the message's own (immutable) position vector as this topic's latest-delivered
            // slice. It already covers every live segment of the topic up to this message; segments
            // that sealed or rebalanced away are gone from segmentConsumers, so acking them is a
            // no-op — dropping them here is observationally identical to the old accumulate-forever.
            latestDeliveredPerTopicSegment.put(parentTopic, origId.positionVector());

            // Shallow snapshot: O(topics), values are the shared immutable slices above.
            Map<String, Map<Long, org.apache.pulsar.client.api.MessageId>> snapshot =
                    new HashMap<>(latestDeliveredPerTopicSegment);

            MessageIdV5 newId = new MessageIdV5(
                    origId.v4MessageId(), origId.segmentId(),
                    origId.positionVector(), parentTopic, snapshot);
            MessageV5<T> message = new MessageV5<>(msg.v4Message(), newId, parentTopic);
            var hook = beforeEnqueueHook;
            if (hook != null) {
                hook.accept(message);
            }
            return mux.enqueueToBuffer(message);
        }
    }

    // --- Per-topic state ---

    /**
     * Per-topic bookkeeping for one attach attempt, including any backoff before it starts.
     * Messages flow into the shared mux directly via the sink installed on the per-topic
     * consumer at create-time, so there's no pump thread to manage — this is just a holder
     * for ack routing and clean shutdown, and for the pending retry while attaching fails.
     */
    private static final class PerTopic<T> {
        /**
         * Completes with the per-topic consumer before it starts delivery. Cancelled by
         * {@code closeTopic} if the topic leaves the matching set or the namespace consumer closes first.
         */
        private final CompletableFuture<ScalableStreamConsumer<T>> consumer = new CompletableFuture<>();
        private volatile Timeout retry;

        /** The per-topic consumer, or null while the topic isn't attached. */
        ScalableStreamConsumer<T> attachedConsumer() {
            return consumer.isDone() && !consumer.isCompletedExceptionally() ? consumer.getNow(null) : null;
        }
    }

    // --- Async view ---

    private final class AsyncStreamConsumerV5Multi implements AsyncStreamConsumer<T> {
        @Override
        public CompletableFuture<Message<T>> receive() {
            return mux.receiveAsync();
        }

        @Override
        public CompletableFuture<Message<T>> receive(Duration timeout) {
            return mux.receiveAsync(timeout);
        }

        @Override
        public CompletableFuture<List<Message<T>>> receiveMulti(int maxNumMessages, Duration timeout) {
            return mux.receiveMultiAsync(maxNumMessages, timeout);
        }

        @Override
        public void acknowledgeCumulative(MessageId messageId) {
            MultiTopicStreamConsumer.this.acknowledgeCumulative(messageId);
        }

        @Override
        public void acknowledgeCumulative(MessageId messageId, Transaction txn) {
            MultiTopicStreamConsumer.this.acknowledgeCumulative(messageId, txn);
        }

        @Override
        public CompletableFuture<Void> close() {
            return MultiTopicStreamConsumer.this.closeAsync();
        }
    }
}
