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
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import org.apache.pulsar.client.api.KeySharedPolicy;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Messages;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.async.AsyncStreamConsumer;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ConsumerConfigurationData;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.ScalableTopicConstants;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * V5 StreamConsumer implementation for scalable topics.
 *
 * <p>Maintains a v4 Consumer per assigned segment. A segment this consumer owns whole is subscribed
 * {@code Exclusive} (single-active dispatch); a segment shared by entry-bucket (PIP-486, when the
 * controller fans it out across several consumers) is subscribed {@code Key_Shared} STICKY declaring
 * exactly the owned bucket ranges. Messages from all segments are multiplexed into a single receive
 * queue.
 *
 * <p>Each delivered message carries a <em>position vector</em>: a snapshot of the
 * latest delivered message ID per segment at the moment that message enters the
 * queue. When the application calls {@link #acknowledgeCumulative(MessageId)},
 * every segment is acknowledged up to the position recorded in that vector —
 * cumulatively for whole segments, and as individual acks of the delivered ids for
 * bucket-shared segments (Key_Shared forbids cumulative acks). This ensures that
 * acknowledging a single message correctly advances all segments, not just the one
 * it came from.
 */
final class ScalableStreamConsumer<T>
        implements StreamConsumer<T>, ScalableConsumerClient.AssignmentChangeListener {

    private static final Logger LOG = Logger.get(ScalableStreamConsumer.class);
    private final Logger log;

    private final PulsarClientV5 client;
    private final Schema<T> v5Schema;
    private final org.apache.pulsar.client.api.Schema<T> v4Schema;
    private final ConsumerConfigurationData<T> consumerConf;
    private final ScalableConsumerClient session;
    private final String topicName;
    private final String subscriptionName;

    /**
     * Per-segment v4 consumers. Stores futures so concurrent operations (ack, close)
     * can chain on in-flight subscribes without racing against subscribe completion.
     */
    private final ConcurrentHashMap<Long, CompletableFuture<org.apache.pulsar.client.api.Consumer<T>>>
            segmentConsumers = new ConcurrentHashMap<>();
    // PIP-486: the entry-bucket ranges each segment consumer was last subscribed with, so a change in
    // ownership (a consumer joined/left) re-subscribes the segment with the new ranges.
    private final ConcurrentHashMap<Long, List<HashRange>> segmentBucketRanges = new ConcurrentHashMap<>();

    // The receive loops of the segments subscribed before the initial subscribe completed, which start once it
    // has; both fields are guarded by deferredReceiveLoops
    private final List<Runnable> deferredReceiveLoops = new ArrayList<>();
    private boolean deliveryStarted;

    /**
     * Tracks the latest message ID delivered from each segment. {@link #startReceiveLoop} updates it, snapshots
     * it into the message's {@link MessageIdV5} so cumulative acks cover all segments, and enqueues the message,
     * all while holding {@link #deliveryLock}.
     */
    private final ConcurrentHashMap<Long, org.apache.pulsar.client.api.MessageId> latestDelivered =
            new ConcurrentHashMap<>();

    /**
     * Makes publishing a message's position, snapshotting the position vector and enqueueing the message one step.
     * The segments' receive loops run on different threads: if another segment's message could be enqueued between
     * these, its vector would cover a message that the application receives only later, and acking it would lose
     * that message if the application stopped there. No future may be completed while holding it.
     */
    private final Object deliveryLock = new Object();

    /**
     * PIP-486: for bucket-shared segments — Key_Shared under the hood, where cumulative acks are not
     * permitted — the ids delivered to this consumer and not yet acked, in delivery order. A cumulative
     * ack up to a segment's vector position is translated into individually acking every tracked id up
     * to that position. Whole-segment (Exclusive) consumers have no entry here and ack cumulatively.
     */
    private final ConcurrentHashMap<Long, ConcurrentLinkedQueue<org.apache.pulsar.client.api.MessageId>>
            sharedSegmentUnacked = new ConcurrentHashMap<>();
    /**
     * What each segment has delivered while it was shared. The positions given out for the segment refer to it, so that
     * {@link #ackSegmentUpTo} can still tell what they stand for once the segment is owned whole. It is kept when the
     * segment is released, owned whole or subscribed again: a position also stands for the messages of the earlier
     * subscribes.
     */
    private final ConcurrentHashMap<Long, SharedSegmentPosition.Deliveries> sharedSegmentDeliveries =
            new ConcurrentHashMap<>();

    /**
     * PIP-486: per whole-segment (Exclusive) consumer, the highest position the application has
     * cumulatively acked — the release drain barrier for segments without individual-ack tracking.
     */
    private final ConcurrentHashMap<Long, org.apache.pulsar.client.api.MessageId> lastCumulativeAcked =
            new ConcurrentHashMap<>();

    /**
     * Per segment, the highest position known to be cumulatively acked at the broker — a plain
     * ack that completed at the v4 consumer, or a transactional ack whose transaction has
     * committed — tagged with the delivery generation it belongs to. Only this decides whether a
     * later ack is redundant: a transactional ack may still abort and a failed ack never reached
     * the broker, so neither advances it until the commit is confirmed, and retrying the same
     * position afterwards still goes through. A backwards delivery (the broker redelivering after
     * a reconnect, seek or nack) bumps the generation, and a completion that captured an older one
     * is rejected rather than resurrecting a position the broker may never have received.
     * {@link #lastCumulativeAcked} keeps recording every attempt, which is what the PIP-486
     * release drain compares against.
     */
    private final ConcurrentHashMap<Long, AckWatermark> cumulativeAckWatermark = new ConcurrentHashMap<>();

    private record AckWatermark(long generation, org.apache.pulsar.client.api.MessageId position) {
    }

    /**
     * Per segment, the highest position each not-yet-terminal transaction has cumulatively acked.
     * The broker rejects a transactional cumulative ack at or below the subscription's
     * mark-delete position (and a repeat of a position the same transaction already acked), and
     * the failed operation then aborts the whole transaction at commit — so a transactional ack
     * must only be issued for a position that advances past both {@link #cumulativeAckWatermark}
     * and this transaction's own entry here. On commit the position is promoted into the
     * watermark; on abort it never is, and the entry is pruned lazily by the next transactional
     * ack on the segment once the transaction is terminal.
     */
    private final ConcurrentHashMap<Long, ConcurrentHashMap<TxnID, PendingTransactionalAck>>
            pendingTransactionalAcks = new ConcurrentHashMap<>();

    private record PendingTransactionalAck(org.apache.pulsar.client.api.transaction.Transaction txn,
                                           org.apache.pulsar.client.api.MessageId position) {
    }

    /**
     * Serializes transactional-ack dedup decisions against watermark advances (plain-ack
     * completions and transaction-commit promotions), so an ack is never issued for a position
     * a just-completed ack or just-committed transaction already covered.
     */
    private final Object cumulativeAckLock = new Object();

    /** Test seam: runs after a plain ack has been issued and before its completion is observed. */
    @VisibleForTesting
    volatile Runnable beforeAckWatermarkUpdateHook;

    /** Test seam: runs under the delivery lock, once a message's position is published and before it is enqueued. */
    @VisibleForTesting
    volatile Consumer<MessageV5<T>> beforeEnqueueHook;

    /**
     * PIP-486: segments paused for a release — their receive loops stop re-arming so what was
     * already handed to the application can drain before the segment consumer is closed.
     */
    private final Set<Long> pausedSegments = ConcurrentHashMap.newKeySet();

    /**
     * PIP-486: segment consumers currently draining for a release. A drain completes only when the
     * application acks what it was handed, so the ack path must keep reaching the old consumer after
     * its {@link #segmentConsumers} slot is vacated (or repopulated with the re-subscribe chain on a
     * mode flip) — {@link #ackSegmentUpTo} consults this map first.
     */
    private final ConcurrentHashMap<Long, CompletableFuture<org.apache.pulsar.client.api.Consumer<T>>>
            drainingConsumers = new ConcurrentHashMap<>();

    /**
     * PIP-486: the broker acks issued for a segment while it is draining. The release barrier
     * waits for these to settle, so the old consumer is not closed while its acks are still in
     * flight (a close racing an unapplied ack would redeliver messages the application already
     * processed). Settling, not succeeding: a failed ack resolves to redelivery, which is the
     * correct at-least-once outcome and must not wedge the release.
     */
    private final ConcurrentHashMap<Long, ConcurrentLinkedQueue<CompletableFuture<?>>>
            pendingDrainAcks = new ConcurrentHashMap<>();

    /**
     * PIP-486: per-segment receive epoch, bumped when a release drain starts. Each receive-loop
     * arm captures the epoch, and a completion whose epoch is stale is discarded without touching
     * the tracking maps or the application — the message stays unacked and redelivers, in order,
     * to the segment's next owner. This fences the receive that was already in flight when the
     * drain paused the segment.
     */
    private final ConcurrentHashMap<Long, Long> segmentReceiveEpoch = new ConcurrentHashMap<>();

    /** Latest controller assignment; {@link #reconcile()} converges the segment consumers onto it. */
    private volatile List<ActiveSegment> latestAssignment;
    /** Coalesces concurrent reconcile attempts; only one runs at a time. */
    private final AtomicBoolean reconcileInProgress = new AtomicBoolean(false);
    /** Whether a reconcile retry is scheduled. Guarded by {@code this}. */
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

    private final V5ReceiveQueue<T> receiveQueue;
    /**
     * Where each per-segment receive loop deposits a freshly-arrived message. Defaults
     * to {@link #receiveQueue} for the user's {@link #receive()} to pull;
     * the multi-topic wrapper overrides this to forward into its shared multiplexed
     * queue, applying its own multi-topic position-vector capture in the process.
     */
    private final StreamMessageSink<T> messageSink;

    private volatile boolean closed = false;
    private final AsyncStreamConsumerV5<T> asyncView;

    private ScalableStreamConsumer(PulsarClientV5 client,
                                   Schema<T> v5Schema,
                                   ConsumerConfigurationData<T> consumerConf,
                                   ScalableConsumerClient session,
                                   String topicName,
                                   StreamMessageSink<T> messageSink) {
        this.client = client;
        this.v5Schema = v5Schema;
        this.v4Schema = SchemaAdapter.toV4(v5Schema);
        this.consumerConf = consumerConf;
        this.session = session;
        this.topicName = topicName;
        this.subscriptionName = consumerConf.getSubscriptionName();
        this.receiveQueue = new V5ReceiveQueue<>(
                client.v4Client().externalExecutorProvider().getExecutor(), client.v4Client().timer(),
                consumerConf.getReceiverQueueSize());
        this.messageSink = messageSink != null ? messageSink : receiveQueue;
        this.log = LOG.with().attr("topic", topicName).attr("subscription", subscriptionName).build();
        this.asyncView = new AsyncStreamConsumerV5<>(this);
    }

    /**
     * Create a fully initialized consumer asynchronously. The session has already
     * registered with the controller and the {@code initialAssignment} list contains
     * the segments this consumer should attach to. The returned future completes only
     * after every assigned segment has been successfully subscribed.
     */
    static <T> CompletableFuture<StreamConsumer<T>> createAsync(PulsarClientV5 client,
                                                                Schema<T> v5Schema,
                                                                ConsumerConfigurationData<T> consumerConf,
                                                                ScalableConsumerClient session,
                                                                String topicName,
                                                                List<ActiveSegment> initialAssignment) {
        return createAsyncImpl(client, v5Schema, consumerConf, session, topicName, initialAssignment, null)
                .thenApply(c -> c);
    }

    /**
     * Like {@link #createAsync} but resolves to the concrete impl type and accepts an
     * optional external message sink. Used by {@link MultiTopicStreamConsumer}: it
     * passes a sink that forwards into the shared multiplexed queue, replacing the
     * per-topic pump thread with direct delivery.
     */
    static <T> CompletableFuture<ScalableStreamConsumer<T>> createAsyncImpl(
            PulsarClientV5 client,
            Schema<T> v5Schema,
            ConsumerConfigurationData<T> consumerConf,
            ScalableConsumerClient session,
            String topicName,
            List<ActiveSegment> initialAssignment,
            StreamMessageSink<T> messageSink) {
        return createAsyncImpl(client, v5Schema, consumerConf, session, topicName, initialAssignment,
                messageSink, __ -> true);
    }

    /**
     * Publish the consumer for ack routing once every initial subscribe has succeeded, before any receive
     * loop can deliver a message. If the topic left the matching set or the namespace consumer is closing,
     * close the per-topic consumer without starting delivery.
     */
    static <T> CompletableFuture<ScalableStreamConsumer<T>> createAsyncImpl(
            PulsarClientV5 client,
            Schema<T> v5Schema,
            ConsumerConfigurationData<T> consumerConf,
            ScalableConsumerClient session,
            String topicName,
            List<ActiveSegment> initialAssignment,
            StreamMessageSink<T> messageSink,
            Predicate<ScalableStreamConsumer<T>> publish) {
        ScalableStreamConsumer<T> consumer = new ScalableStreamConsumer<>(
                client, v5Schema, consumerConf, session, topicName, messageSink);
        consumer.latestAssignment = initialAssignment;
        return consumer.subscribeInitialWithRetry(initialAssignment)
                .thenApply(__ -> {
                    if (!publish.test(consumer)) {
                        consumer.closeAsync();
                        return consumer;
                    }
                    consumer.startDelivery();
                    session.setListener(consumer);
                    return consumer;
                })
                .exceptionallyCompose(ex -> consumer.closeAsync().handle((__, ___) -> {
                    throw ex instanceof CompletionException ce ? ce : new CompletionException(ex);
                }));
    }

    /**
     * Multi-topic ack hook. Synthesises a {@link MessageIdV5} carrying the supplied
     * vector and routes it through the regular cumulative-ack path so segments are
     * acked up to the recorded positions. Used by {@link MultiTopicStreamConsumer}
     * to fan out a cumulative ack across every per-topic consumer.
     */
    void ackUpToVector(java.util.Map<Long, org.apache.pulsar.client.api.MessageId> vector) {
        ackUpToVector(vector, null);
    }

    void ackUpToVector(java.util.Map<Long, org.apache.pulsar.client.api.MessageId> vector, Transaction txn) {
        if (vector == null || vector.isEmpty()) {
            return;
        }
        // The constructed id only needs the positionVector; v4MessageId / segmentId are
        // unused on the cumulative-ack path. Pick any value for the non-vector slots —
        // earliest is convenient and won't accidentally satisfy a peer's check.
        var synthetic = new MessageIdV5(org.apache.pulsar.client.api.MessageId.earliest,
                MessageIdV5.NO_SEGMENT, vector);
        if (txn == null) {
            acknowledgeCumulative(synthetic);
        } else {
            acknowledgeCumulative(synthetic, txn);
        }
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
    public Messages<T> receiveMulti(int maxNumMessages, Duration timeout) throws PulsarClientException {
        return new MessagesV5<>(receiveQueue.receiveMulti(maxNumMessages, timeout));
    }

    @Override
    public void acknowledgeCumulative(MessageId messageId) {
        if (!(messageId instanceof MessageIdV5 id)) {
            throw new IllegalArgumentException("Expected MessageIdV5, got: " + messageId.getClass());
        }

        // Ack each segment up to the position recorded in the vector
        for (var entry : id.positionVector().entrySet()) {
            ackSegmentUpTo(entry.getKey(), entry.getValue(), null);
        }
    }

    @Override
    public void acknowledgeCumulative(MessageId messageId, Transaction txn) {
        if (!(messageId instanceof MessageIdV5 id)) {
            throw new IllegalArgumentException("Expected MessageIdV5, got: " + messageId.getClass());
        }
        var v4Txn = TransactionV5.unwrap(txn);
        for (var entry : id.positionVector().entrySet()) {
            ackSegmentUpTo(entry.getKey(), entry.getValue(), v4Txn);
        }
    }

    /**
     * Ack one segment up to the given position. Whole-segment (Exclusive) consumers ack
     * cumulatively. PIP-486 bucket-shared segments are Key_Shared underneath, where cumulative acks
     * are not permitted — the ack is translated into individually acking every delivered-but-unacked
     * id up to the position (exactly the messages this consumer received: its buckets' share).
     *
     * <p>A position from when the segment was shared is skipped on a segment that is now owned whole if the messages
     * that this consumer received up to it while it shared the segment are acked already. A cumulative ack would add
     * only the messages of a consumer that has left without acking them. If one of them has no successful ack, or was
     * acked in a transaction, which may not take effect, the position is acked cumulatively all the same.
     */
    private void ackSegmentUpTo(long segmentId, org.apache.pulsar.client.api.MessageId vectorPosition,
                                org.apache.pulsar.client.api.transaction.Transaction v4Txn) {
        // A draining consumer takes precedence: during a release the segment's slot in
        // segmentConsumers is vacated (or already holds the re-subscribe chain), but the acks that
        // complete the drain must still reach the consumer being drained.
        var draining = drainingConsumers.get(segmentId);
        var future = draining != null ? draining : segmentConsumers.get(segmentId);
        if (future == null) {
            return;
        }
        var unacked = sharedSegmentUnacked.get(segmentId);
        if (unacked == null) {
            var position = SharedSegmentPosition.unwrap(vectorPosition);
            if (vectorPosition instanceof SharedSegmentPosition shared && shared.isAcked()) {
                return;
            }
            if (v4Txn != null) {
                ackSegmentUpToInTransaction(segmentId, position, v4Txn, future);
                return;
            }
            // The vector names every segment on every message, so all but the message's own
            // segment usually repeat a position an earlier ack already covered. Skip those
            // rather than issuing one v4 cumulative ack per segment per message.
            long generation = 0;
            var watermark = cumulativeAckWatermark.get(segmentId);
            if (watermark != null) {
                if (watermark.position() != null && watermark.position().compareTo(position) >= 0) {
                    return;
                }
                generation = watermark.generation();
            }
            lastCumulativeAcked.merge(segmentId, position,
                    (a, b) -> a.compareTo(b) >= 0 ? a : b);
            CompletableFuture<Void> ack = future.thenCompose(c -> c.acknowledgeCumulativeAsync(position));
            long issuedIn = generation;
            Runnable hook = beforeAckWatermarkUpdateHook;
            if (hook != null) {
                hook.run();
            }
            ack.thenRun(() -> advanceAckWatermark(segmentId, issuedIn, position));
            trackDrainAck(segmentId, ack);
            return;
        }
        var toAck = removeSharedSegmentPrefix(unacked, vectorPosition);
        if (toAck.isEmpty()) {
            return;
        }
        var deliveries = sharedSegmentDeliveries.get(segmentId);
        if (v4Txn != null && deliveries != null) {
            deliveries.ackedInTransaction(toAck);
        }
        CompletableFuture<Void> ack = future.thenCompose(c -> {
            if (v4Txn == null) {
                return c.acknowledgeAsync(toAck);
            }
            List<CompletableFuture<Void>> acks = new ArrayList<>(toAck.size());
            for (var msgId : toAck) {
                acks.add(c.acknowledgeAsync(msgId, v4Txn));
            }
            return FutureUtil.waitForAll(acks);
        });
        // The drain of a release waits for the tracked future, so the acks are recorded when the segment changes hands.
        trackDrainAck(segmentId, v4Txn != null || deliveries == null ? ack
                : ack.thenRun(() -> deliveries.acked(toAck)));
    }

    /**
     * A redelivery can follow a higher ledger position. Only the queue prefix ending at this delivery is covered.
     * Find it before removing anything, since another ack may already have covered it. Serialize removals per
     * segment while the receive loop remains free to append.
     */
    private static List<org.apache.pulsar.client.api.MessageId> removeSharedSegmentPrefix(
            ConcurrentLinkedQueue<org.apache.pulsar.client.api.MessageId> unacked,
            org.apache.pulsar.client.api.MessageId position) {
        synchronized (unacked) {
            int count = 0;
            for (var delivery : unacked) {
                count++;
                // Each delivery has its own wrapper, even when the same id is redelivered. A deserialized
                // vector has only the plain id, so use its first occurrence.
                if (position instanceof SharedSegmentPosition ? delivery == position : delivery.equals(position)) {
                    List<org.apache.pulsar.client.api.MessageId> ids = new ArrayList<>(count);
                    for (int i = 0; i < count; i++) {
                        ids.add(SharedSegmentPosition.unwrap(unacked.remove()));
                    }
                    return ids;
                }
            }
            return List.of();
        }
    }

    /**
     * Transactional cumulative ack of one whole segment. Unlike a plain ack, issuing one for a
     * position the subscription has already acked — the idle segments/topics a position vector
     * repeats on every message — is not a harmless no-op: the broker rejects the pending ack and
     * the transaction aborts at commit. So issue only when the position advances past the
     * committed watermark and past what this same transaction has already acked, record it as
     * pending for the transaction, and promote it into the watermark only once the coordinator
     * confirms the commit. An abort (or timeout) never promotes it, so the position stays
     * ackable by a later transaction.
     */
    private void ackSegmentUpToInTransaction(long segmentId, org.apache.pulsar.client.api.MessageId position,
                                             org.apache.pulsar.client.api.transaction.Transaction v4Txn,
                                             CompletableFuture<org.apache.pulsar.client.api.Consumer<T>> future) {
        synchronized (cumulativeAckLock) {
            var watermark = cumulativeAckWatermark.get(segmentId);
            if (watermark != null && watermark.position() != null
                    && watermark.position().compareTo(position) >= 0) {
                return;
            }
            long generation = watermark == null ? 0 : watermark.generation();
            var perTxn = pendingTransactionalAcks.computeIfAbsent(segmentId,
                    __ -> new ConcurrentHashMap<>());
            // Entries of terminal transactions are dead weight: a committed one's position was
            // promoted into the watermark by its commit action, an aborted one's must not dedup
            // anything. Prune them here so the map only ever holds open transactions.
            perTxn.entrySet().removeIf(entry -> isTerminal(entry.getValue().txn().getState()));
            var pending = perTxn.get(v4Txn.getTxnID());
            if (pending != null && pending.position().compareTo(position) >= 0) {
                return;
            }
            perTxn.put(v4Txn.getTxnID(), new PendingTransactionalAck(v4Txn, position));
            lastCumulativeAcked.merge(segmentId, position,
                    (a, b) -> a.compareTo(b) >= 0 ? a : b);
            // Register the commit promotion before issuing the ack, so commit cannot overtake
            // the registration. The promotion additionally requires the ack itself to have
            // completed successfully: if the segment consumer never became ready the ack was
            // never registered as a transaction operation, commit can still succeed, and the
            // position must not be recorded as acked.
            var ackFutureRef = new AtomicReference<CompletableFuture<Void>>();
            if (v4Txn instanceof TransactionImpl txnImpl) {
                txnImpl.registerCommitAction(() -> {
                    synchronized (cumulativeAckLock) {
                        var current = pendingTransactionalAcks.get(segmentId);
                        if (current != null) {
                            current.remove(v4Txn.getTxnID());
                            if (current.isEmpty()) {
                                pendingTransactionalAcks.remove(segmentId, current);
                            }
                        }
                    }
                    var ackFuture = ackFutureRef.get();
                    if (ackFuture != null && ackFuture.isDone()
                            && !ackFuture.isCompletedExceptionally() && !ackFuture.isCancelled()) {
                        advanceAckWatermark(segmentId, generation, position);
                    }
                });
            }
            CompletableFuture<Void> ack = future.thenCompose(c ->
                    c.acknowledgeCumulativeAsync(position, v4Txn));
            ackFutureRef.set(ack);
            trackDrainAck(segmentId, ack);
        }
    }

    private static boolean isTerminal(org.apache.pulsar.client.api.transaction.Transaction.State state) {
        return state == org.apache.pulsar.client.api.transaction.Transaction.State.COMMITTED
                || state == org.apache.pulsar.client.api.transaction.Transaction.State.ABORTED
                || state == org.apache.pulsar.client.api.transaction.Transaction.State.ERROR
                || state == org.apache.pulsar.client.api.transaction.Transaction.State.TIME_OUT;
    }

    /**
     * A cumulative ack is now durable at the broker (a plain ack completed, or a transactional
     * ack's transaction committed): record its position for the deduplication, unless the
     * segment's delivery restarted since the ack was issued — the broker may never have received
     * it, so the application's re-ack must go through. Atomic per segment.
     */
    private void advanceAckWatermark(long segmentId, long issuedIn,
                                     org.apache.pulsar.client.api.MessageId position) {
        synchronized (cumulativeAckLock) {
            cumulativeAckWatermark.compute(segmentId, (id, current) -> {
                long generation = current == null ? 0 : current.generation();
                if (generation != issuedIn
                        || (current != null && current.position() != null
                                && current.position().compareTo(position) >= 0)) {
                    return current;
                }
                return new AckWatermark(generation, position);
            });
        }
    }

    /**
     * Forget what a segment's plain acks have covered and start a new delivery generation, so
     * completions of acks issued before this point can no longer count.
     */
    private void resetAckWatermark(long segmentId) {
        cumulativeAckWatermark.compute(segmentId, (id, current) ->
                new AckWatermark((current == null ? 0 : current.generation()) + 1, null));
    }

    private void trackDrainAck(long segmentId, CompletableFuture<?> ackFuture) {
        if (!drainingConsumers.containsKey(segmentId)) {
            return;
        }
        pendingDrainAcks.computeIfAbsent(segmentId, __ -> new ConcurrentLinkedQueue<>())
                .add(ackFuture.exceptionally(ex -> null));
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

    // --- Async internals ---

    CompletableFuture<Message<T>> receiveAsync() {
        return receiveQueue.receiveAsync();
    }

    CompletableFuture<Message<T>> receiveAsync(Duration timeout) {
        return receiveQueue.receiveAsync(timeout);
    }

    CompletableFuture<List<Message<T>>> receiveMultiAsync(int maxNumMessages, Duration timeout) {
        return receiveQueue.receiveMultiAsync(maxNumMessages, timeout);
    }

    CompletableFuture<Void> closeAsync() {
        closed = true;
        receiveQueue.close();
        session.close();

        // Draining consumers live outside segmentConsumers; their drain loops observe the closed
        // flag and finish on their own, but they are closed here too (idempotent) so this future
        // does not complete before they are gone. Two ordered snapshots, segmentConsumers first:
        // a release migrates a consumer by registering it in drainingConsumers BEFORE vacating its
        // segmentConsumers slot, so this order guarantees a concurrently-migrating consumer shows
        // up in at least one snapshot (a single concatenated traversal binds both spliterators up
        // front and could miss it in both).
        Set<CompletableFuture<org.apache.pulsar.client.api.Consumer<T>>> toClose =
                new LinkedHashSet<>(segmentConsumers.values());
        toClose.addAll(drainingConsumers.values());
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (var future : toClose) {
            futures.add(future
                    .handle((consumer, ex) -> consumer)
                    .thenCompose(consumer -> consumer != null ? consumer.closeAsync()
                            : CompletableFuture.completedFuture(null)));
        }
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .whenComplete((__, ___) -> {
                    segmentConsumers.clear();
                    drainingConsumers.clear();
                    pendingDrainAcks.clear();
                    sharedSegmentUnacked.clear();
                    sharedSegmentDeliveries.clear();
                    lastCumulativeAcked.clear();
                    cumulativeAckWatermark.clear();
                    pendingTransactionalAcks.clear();
                })
                .exceptionallyCompose(V5ExceptionMappings::failWithV5Exception);
    }

    // --- Assignment change handling ---

    @Override
    public void onAssignmentChange(List<ActiveSegment> newSegments, List<ActiveSegment> oldSegments) {
        // Store the target and kick off a reconcile; a reconcile already in flight re-reads
        // latestAssignment when it finishes. Fully async: safe on the netty IO thread that
        // delivered the update.
        latestAssignment = newSegments;
        reconcile();
    }

    /**
     * Initial subscribe with retries for the transient rebalance rejections. Joining a group
     * rebalances it: until a previous owner has released a segment (or shrunk its declared bucket
     * ranges), our subscribe is rejected — {@code ConsumerBusy} while it still holds the segment,
     * {@code ConsumerAssignError} while its STICKY ranges still overlap ours — and neither is
     * retried at the v4 layer. Bounded by the client operation timeout; any other failure fails
     * the subscribe immediately, preserving fail-fast for real errors.
     */
    private CompletableFuture<Void> subscribeInitialWithRetry(List<ActiveSegment> assigned) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(
                client.v4Client().getConfiguration().getOperationTimeoutMs());
        attemptInitialSubscribe(assigned, deadlineNanos, result);
        return result;
    }

    private void attemptInitialSubscribe(List<ActiveSegment> assigned, long deadlineNanos,
                                         CompletableFuture<Void> result) {
        subscribeAssigned(assigned).whenComplete((__, ex) -> {
            if (ex == null) {
                synchronized (this) {
                    reconcileBackoff.reset();
                }
                result.complete(null);
                return;
            }
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            boolean transientRebalance = cause instanceof org.apache.pulsar.client.api
                    .PulsarClientException.ConsumerBusyException
                    || cause instanceof org.apache.pulsar.client.api
                            .PulsarClientException.ConsumerAssignException;
            if (closed || !transientRebalance || System.nanoTime() >= deadlineNanos) {
                result.completeExceptionally(ex);
                return;
            }
            evictFailedSegmentConsumers();
            Duration delay;
            synchronized (this) {
                delay = reconcileBackoff.next();
            }
            log.info().attr("delayMs", delay.toMillis()).exceptionMessage(ex)
                    .log("Initial subscribe rejected during rebalance, retrying after backoff");
            // Retry with the session's current assignment, not the one this attempt started with: the
            // rebalance that rejected us usually also moved segments away from this consumer, and
            // retrying the stale assignment would keep asking for a segment another member now owns.
            // The assignment listener is only registered once the initial subscribe succeeds, so the
            // session, not latestAssignment, holds the updates that arrived in the meantime.
            scheduler().schedule(() -> {
                List<ActiveSegment> current = session.currentAssignment();
                latestAssignment = current;
                attemptInitialSubscribe(current, deadlineNanos, result);
            }, delay.toMillis(), TimeUnit.MILLISECONDS);
        });
    }

    /**
     * Converge the per-segment consumers onto {@link #latestAssignment}, retrying with backoff.
     * Retrying here is what makes rebalances converge: during a fan-out or a bucket move another
     * consumer may not have released a segment or bucket range yet, so our subscribe is rejected
     * ({@code ConsumerBusy} on Exclusive, {@code ConsumerAssignError} on overlapping STICKY
     * ranges) — and neither is retried at the v4 layer.
     *
     * <p>The next reconcile starts only once this one's releases have drained and its subscribes
     * have settled. A segment's release state (drain bookkeeping, receive epoch, acked positions)
     * is keyed by segment id, so applying a newer assignment meanwhile could re-subscribe, or
     * release again, a segment that is still draining.
     */
    private void reconcile() {
        if (closed || !reconcileInProgress.compareAndSet(false, true)) {
            return;
        }
        // Evict failed subscribe futures so this attempt re-tries them.
        evictFailedSegmentConsumers();
        List<ActiveSegment> target = latestAssignment;
        subscribeAssigned(target).whenComplete((__, ex) -> {
            reconcileInProgress.set(false);
            if (closed) {
                return;
            }
            if (ex == null) {
                synchronized (this) {
                    reconcileBackoff.reset();
                    backoffResetSinceRetry = retryScheduled;
                }
            }
            // If a newer assignment arrived during this reconcile, run again to converge: that run also
            // re-tries what failed in this one.
            if (latestAssignment != target) {
                reconcile();
            } else if (ex != null) {
                scheduleRetry(ex);
            }
        });
    }

    /**
     * Retry the reconcile after a backoff, with at most one retry scheduled. A retry scheduled before
     * the backoff was last reset is replaced, so a new failure doesn't wait out the longer delay of
     * earlier ones.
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
                .log("Failed to apply assignment update, retrying after backoff");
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

    private CompletableFuture<Void> subscribeAssigned(List<ActiveSegment> assigned) {
        // Controller-driven assignment: the broker's SubscriptionCoordinator decides
        // which segments this consumer owns at any moment. We subscribe to exactly
        // those, regardless of whether the controller picked them from the active or
        // sealed set — to the v4 layer they're just per-segment Exclusive subscriptions.
        var assignedIds = ConcurrentHashMap.<Long>newKeySet();
        for (var seg : assigned) {
            assignedIds.add(seg.segmentId());
        }

        // Segments that fell out of our assignment (rebalanced away to another
        // consumer): close our v4 consumer so the Exclusive lock is released and
        // the new owner can attach. Sealed-and-drained segments take a different
        // path: the receive loop closes them on TopicTerminated.
        List<CompletableFuture<?>> futures = new ArrayList<>();
        for (var entry : segmentConsumers.entrySet()) {
            if (!assignedIds.contains(entry.getKey())) {
                long segmentId = entry.getKey();
                var existing = entry.getValue();
                log.info().attr("segmentId", segmentId)
                        .log("Releasing segment removed from assignment");
                segmentBucketRanges.remove(segmentId);
                futures.add(drainAndClose(segmentId, existing)
                        .whenComplete((__, ___) -> {
                            sharedSegmentUnacked.remove(segmentId);
                            lastCumulativeAcked.remove(segmentId);
                            resetAckWatermark(segmentId);
                            latestDelivered.remove(segmentId);
                            segmentReceiveEpoch.remove(segmentId);
                            pendingTransactionalAcks.remove(segmentId);
                        }));
            }
        }

        // Subscribe to newly-assigned segments.
        for (var seg : assigned) {
            // PIP-486: if the controller changed which entry-buckets we own on a segment we are
            // already subscribed to (a consumer joined or left), re-subscribe with the new ranges so
            // the broker's exclusive bucket selector sees a consistent, non-overlapping assignment.
            var existing = segmentConsumers.get(seg.segmentId());
            if (existing != null
                    && !seg.ownedBucketRanges().equals(segmentBucketRanges.get(seg.segmentId()))) {
                log.info().attr("segmentId", seg.segmentId())
                        .log("Re-subscribing segment for changed entry-bucket ownership");
                // Drain what the application already holds, then await our own close before
                // re-subscribing with the new mode: the subscription type cannot change while the
                // old consumer is still attached. The drain must start outside computeIfAbsent —
                // it vacates this segment's slot itself, and ConcurrentHashMap forbids mutating
                // the map from within the mapping function.
                var drained = drainAndClose(seg.segmentId(), existing)
                        .whenComplete((__, ___) -> {
                            // A completed drain proves everything delivered was acked: reset the
                            // release state (as the drop path does) so a watermark from this
                            // consumer generation cannot leak into the next one — a stale
                            // delivered-vs-acked pair from an earlier mode would wedge a later
                            // drain that has nothing left to ack.
                            sharedSegmentUnacked.remove(seg.segmentId());
                            lastCumulativeAcked.remove(seg.segmentId());
                            resetAckWatermark(seg.segmentId());
                            latestDelivered.remove(seg.segmentId());
                            pendingTransactionalAcks.remove(seg.segmentId());
                        });
                futures.add(registerSegmentConsumer(seg.segmentId(), id ->
                        drained.thenCompose(__ -> createSegmentConsumerAsync(seg))));
            } else {
                futures.add(registerSegmentConsumer(seg.segmentId(),
                        id -> createSegmentConsumerAsync(seg)));
            }
        }

        log.info().attr("segments", assignedIds).log("Stream consumer assignment applied");
        return CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new));
    }

    /**
     * PIP-486 release: pause the segment's receive loop (stop handing its messages to the
     * application), wait until every message already handed out is acked, then close the v4
     * consumer — anything still prefetched goes back to the broker unread for in-order
     * redelivery to the next owner. Deliberately unbounded: ownership must not move while the
     * application still holds unacked messages, so a stalled application stalls the release,
     * visibly, rather than silently breaking per-key order. Terminates early only when this
     * consumer closes.
     */
    private CompletableFuture<Void> drainAndClose(
            long segmentId, CompletableFuture<org.apache.pulsar.client.api.Consumer<T>> existing) {
        // Fence the receive that may already be in flight: any completion armed under the old
        // epoch is discarded, so nothing new can reach the application or the tracking maps
        // once the drain is underway.
        segmentReceiveEpoch.merge(segmentId, 1L, Long::sum);
        // Register as draining before vacating the segmentConsumers slot, so at every instant the
        // ack path resolves to the consumer being drained — the drain only completes through those
        // acks. The slot removal lives here (not at the call sites) to keep that ordering.
        drainingConsumers.put(segmentId, existing);
        segmentConsumers.remove(segmentId, existing);
        pausedSegments.add(segmentId);
        return awaitReleaseDrained(segmentId, 0, false)
                .thenCompose(__ -> existing.handle((c, ex) -> c))
                .thenCompose(c -> c != null ? c.closeAsync() : CompletableFuture.completedFuture(null))
                .whenComplete((__, ___) -> {
                    drainingConsumers.remove(segmentId, existing);
                    pendingDrainAcks.remove(segmentId);
                    pausedSegments.remove(segmentId);
                });
    }

    /**
     * Poll until the segment's delivered messages are all acked (or this consumer closes). The
     * barrier must hold on two consecutive polls: a receive that raced the drain's start can
     * publish one more message to the tracking maps microseconds after a first check read them,
     * and the 50ms-later confirmation is far past that window.
     */
    private CompletableFuture<Void> awaitReleaseDrained(long segmentId, int pollCount,
                                                        boolean drainedOnPreviousPoll) {
        if (closed) {
            return CompletableFuture.completedFuture(null);
        }
        boolean drained = isReleaseDrained(segmentId);
        if (drained && drainedOnPreviousPoll) {
            return CompletableFuture.completedFuture(null);
        }
        if (pollCount > 0 && pollCount % 200 == 0) {
            // ~every 10s at the 50ms poll interval: make a stalled release observable.
            log.warn().attr("segmentId", segmentId)
                    .log("Still waiting for the application to ack the segment's messages "
                            + "before releasing it");
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        scheduler().schedule(() -> awaitReleaseDrained(segmentId, pollCount + 1, drained)
                        .whenComplete((__, ex) -> {
                            if (ex != null) {
                                result.completeExceptionally(ex);
                            } else {
                                result.complete(null);
                            }
                        }),
                50, TimeUnit.MILLISECONDS);
        return result;
    }

    /**
     * Whether everything this consumer handed to the application for the segment has been acked:
     * bucket-shared segments track individual ids; whole (Exclusive) segments compare the
     * cumulative-ack high-water mark against the latest delivered position. Additionally, every
     * broker ack issued during the drain must have settled, so the close cannot overtake an ack
     * still in flight.
     */
    private boolean isReleaseDrained(long segmentId) {
        var drainAcks = pendingDrainAcks.get(segmentId);
        if (drainAcks != null) {
            for (var ack : drainAcks) {
                if (!ack.isDone()) {
                    return false;
                }
            }
        }
        var unacked = sharedSegmentUnacked.get(segmentId);
        if (unacked != null) {
            return unacked.isEmpty();
        }
        org.apache.pulsar.client.api.MessageId delivered = latestDelivered.get(segmentId);
        if (delivered == null) {
            return true; // nothing was ever handed to the application
        }
        org.apache.pulsar.client.api.MessageId acked = lastCumulativeAcked.get(segmentId);
        return acked != null && acked.compareTo(delivered) >= 0;
    }

    /**
     * Register the segment's consumer future in {@link #segmentConsumers} (creating it if absent).
     * {@link #closeAsync()} sets {@code closed} before it snapshots the map, so a future put after
     * that snapshot is never closed by it; re-checking {@code closed} after the put closes such a
     * consumer here instead. Closing twice is harmless.
     */
    private CompletableFuture<org.apache.pulsar.client.api.Consumer<T>> registerSegmentConsumer(
            long segmentId,
            Function<Long, CompletableFuture<org.apache.pulsar.client.api.Consumer<T>>> creator) {
        var future = segmentConsumers.computeIfAbsent(segmentId, creator);
        if (closed) {
            future.thenAccept(consumer -> consumer.closeAsync());
        }
        return future;
    }

    private CompletableFuture<org.apache.pulsar.client.api.Consumer<T>> createSegmentConsumerAsync(
            ActiveSegment segment) {
        PulsarClientImpl v4Client = client.v4Client();
        // Clone so per-segment consumers inherit every builder knob the user set
        // (ackTimeout, readCompacted, encryption, ...).
        var segConf = consumerConf.clone();
        segConf.getTopicNames().clear();
        segConf.setTopicsPattern(null);
        // Legacy segments wrap an externally managed persistent:// topic; regular ones use the
        // computed segment:// URI. attachTopicName() collapses both into the right URI.
        segConf.getTopicNames().add(segment.attachTopicName());
        List<HashRange> ownedBucketRanges = segment.ownedBucketRanges();
        if (ownedBucketRanges.isEmpty()) {
            // Single-bucket segment: this consumer owns the whole segment exclusively (pre-PIP-486).
            segConf.setSubscriptionType(SubscriptionType.Exclusive);
        } else {
            // PIP-486: this consumer owns a subset of the segment's entry-buckets. Subscribe Key_Shared
            // STICKY declaring exactly those bucket hash-ranges, so the broker dispatches each entry to
            // the consumer owning its bucket; other owners of the same segment share the subscription
            // with disjoint ranges.
            List<Range> ranges = new ArrayList<>(ownedBucketRanges.size());
            for (HashRange r : ownedBucketRanges) {
                ranges.add(Range.of(r.start(), r.end()));
            }
            segConf.setSubscriptionType(SubscriptionType.Key_Shared);
            segConf.setKeySharedPolicy(KeySharedPolicy.stickyHashRange().ranges(ranges));
            // Route whole entries by their producer-stamped entry-bucket range on this subscription
            // (the gate that keeps plain Key_Shared subscriptions dispatching by key).
            segConf.setEntryBucketDispatch(true);
        }
        segmentBucketRanges.put(segment.segmentId(), ownedBucketRanges);
        if (ownedBucketRanges.isEmpty()) {
            sharedSegmentUnacked.remove(segment.segmentId());
        } else {
            // Key_Shared consumers cannot ack cumulatively: track delivered ids so a cumulative ack
            // can be translated into individual acks (see sharedSegmentUnacked).
            sharedSegmentDeliveries.computeIfAbsent(segment.segmentId(),
                    __ -> new SharedSegmentPosition.Deliveries());
            sharedSegmentUnacked.put(segment.segmentId(), new ConcurrentLinkedQueue<>());
        }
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
                    startReceiveLoopWhenDelivering(consumer, segment.segmentId(),
                            segmentReceiveEpoch.getOrDefault(segment.segmentId(), 0L));
                    return consumer;
                });
    }

    /**
     * Starts the segment's receive loop, or defers it until the initial subscribe completes. Until then the
     * application has no consumer to ack with, so a message handed out early could never be acked: an
     * initial-subscribe retry that releases the segment would wait forever for its drain.
     */
    private void startReceiveLoopWhenDelivering(org.apache.pulsar.client.api.Consumer<T> v4Consumer,
                                                long segmentId, long armedEpoch) {
        synchronized (deferredReceiveLoops) {
            if (!deliveryStarted) {
                deferredReceiveLoops.add(() -> startReceiveLoop(v4Consumer, segmentId, armedEpoch));
                return;
            }
        }
        startReceiveLoop(v4Consumer, segmentId, armedEpoch);
    }

    /**
     * Starts the receive loops deferred during the initial subscribe. A loop whose segment was released in the
     * meantime finds its consumer closed or its epoch stale, and stops.
     */
    private void startDelivery() {
        List<Runnable> loops;
        synchronized (deferredReceiveLoops) {
            deliveryStarted = true;
            loops = new ArrayList<>(deferredReceiveLoops);
            deferredReceiveLoops.clear();
        }
        loops.forEach(Runnable::run);
    }

    /**
     * Async receive loop for a single segment consumer. Each received message:
     * 1. Updates {@link #latestDelivered} for this segment
     * 2. Snapshots the current position vector across all segments
     * 3. Wraps the message with a {@link MessageIdV5} carrying that vector
     * 4. Enqueues the wrapped message for the application to receive
     *
     * <p>These steps run under {@link #deliveryLock}, so that a message's vector covers only the messages enqueued
     * before it, and itself. Waking receivers and re-arming the loop happen after releasing it.
     *
     * <p>{@code armedEpoch} is the segment's {@link #segmentReceiveEpoch} at arm time: a release
     * drain bumps the epoch, so a completion carrying a stale epoch belongs to a consumer being
     * (or already) released and is discarded — the message stays unacked and redelivers, in
     * order, to the segment's next owner.
     */
    private void startReceiveLoop(org.apache.pulsar.client.api.Consumer<T> v4Consumer, long segmentId,
                                  long armedEpoch) {
        v4Consumer.receiveAsync().thenAccept(v4Msg -> {
            org.apache.pulsar.client.api.MessageId v4MsgId = v4Msg.getMessageId();
            boolean enqueued;
            synchronized (deliveryLock) {
                if (segmentReceiveEpoch.getOrDefault(segmentId, 0L) != armedEpoch) {
                    return;
                }
                var unacked = sharedSegmentUnacked.get(segmentId);
                var deliveries = unacked != null ? sharedSegmentDeliveries.get(segmentId) : null;
                if (deliveries != null) {
                    deliveries.delivered(v4MsgId);
                }
                // Update the latest delivered position for this segment
                var position = deliveries != null ? new SharedSegmentPosition(v4MsgId, deliveries) : v4MsgId;
                var previous = latestDelivered.put(segmentId, position);
                if (previous != null && previous.compareTo(v4MsgId) >= 0) {
                    // Delivery went backwards: the broker is redelivering (reconnect, seek, nack).
                    // Acks issued before it may never have reached the broker, so forget what this
                    // segment has covered and let the application's re-acks through.
                    resetAckWatermark(segmentId);
                }

                // PIP-486 bucket-shared segment: remember the id so a cumulative ack can be translated
                // into individual acks (Key_Shared consumers cannot ack cumulatively).
                if (unacked != null) {
                    unacked.add(position);
                }

                // Snapshot the position vector (all segments, including this one). Already immutable,
                // so MessageIdV5's own defensive Map.copyOf() returns it as is instead of copying again.
                Map<Long, org.apache.pulsar.client.api.MessageId> positionVector = Map.copyOf(latestDelivered);

                // Create the V5 message with the position vector embedded in the ID
                var message = new MessageV5<>(v4Msg, new MessageIdV5(v4MsgId, segmentId, positionVector));
                var hook = beforeEnqueueHook;
                if (hook != null) {
                    hook.accept(message);
                }
                enqueued = messageSink.enqueueToBuffer(message);
            }
            // A sink that is closed drops the message: the loop then stops when it finds this consumer closed.
            CompletableFuture<Void> ready = enqueued ? messageSink.afterEnqueue()
                    : CompletableFuture.completedFuture(null);
            // Re-arm only once the sink has room, so a slow consumer pauses this segment's
            // receive loop (and the v4 flow-control permits) instead of buffering unboundedly.
            ready.thenRun(() -> {
                // A paused segment is being released (PIP-486): stop pulling so the messages
                // already handed to the application can drain before the close.
                if (!closed && !pausedSegments.contains(segmentId)) {
                    startReceiveLoop(v4Consumer, segmentId, armedEpoch);
                }
            });
        }).exceptionally(ex -> {
            Throwable cause = ex instanceof java.util.concurrent.CompletionException ce
                    && ce.getCause() != null ? ce.getCause() : ex;
            if (closed
                    || cause instanceof org.apache.pulsar.client.api.PulsarClientException
                            .AlreadyClosedException) {
                // The whole consumer is shutting down or the v4 consumer was closed
                // externally; stop the receive loop without touching the map.
                return null;
            }
            if (cause instanceof org.apache.pulsar.client.api.PulsarClientException
                    .TopicTerminatedException) {
                // Segment fully drained server-side. Drop it from the map and close the
                // v4 consumer; pending acks from this point on are no-ops (cursor is at
                // the end and the entry is gone).
                log.info().attr("segmentId", segmentId)
                        .log("Sealed segment drained, closing v4 consumer");
                segmentConsumers.remove(segmentId);
                sharedSegmentUnacked.remove(segmentId);
                sharedSegmentDeliveries.remove(segmentId);
                lastCumulativeAcked.remove(segmentId);
                            resetAckWatermark(segmentId);
                latestDelivered.remove(segmentId);
                segmentReceiveEpoch.remove(segmentId);
                pendingTransactionalAcks.remove(segmentId);
                v4Consumer.closeAsync();
                return null;
            }
            log.warn().attr("segmentId", segmentId)
                    .exception(ex).log("Error receiving from segment, retrying");
            startReceiveLoop(v4Consumer, segmentId, armedEpoch);
            return null;
        });
    }
}
