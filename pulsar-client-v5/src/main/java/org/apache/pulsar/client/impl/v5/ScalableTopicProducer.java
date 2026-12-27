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
import io.netty.channel.EventLoopGroup;
import io.netty.util.Timeout;
import io.netty.util.concurrent.EventExecutor;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongFunction;
import org.apache.pulsar.client.api.EncodeData;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.client.api.v5.MessageBuilder;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.async.AsyncProducer;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.EntryBucketBatcherBuilder;
import org.apache.pulsar.client.impl.MemoryLimitController;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TypedMessageBuilderImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.schema.AutoProduceBytesSchema;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.ScalableTopicConstants;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * V5 Producer implementation for scalable topics.
 *
 * <p>Maintains a per-segment v4 ProducerImpl and routes messages by hashing
 * the message key to find the target segment. When the layout changes (split/merge),
 * segment producers are created/closed accordingly.
 *
 * <p>Backpressure: the client memory limit is the only bound on what a V5 producer holds, and it is
 * applied here, on the caller's thread, before a message is queued anywhere. Each send is charged its
 * payload plus {@link #PER_MESSAGE_OVERHEAD_BYTES} up front ({@link #admit}), blocking or failing
 * fast per {@code blockIfQueueFull}; a send from one of the client's IO threads, which is where the
 * send futures complete, never blocks and fails fast at the limit instead. The per-segment v4
 * producers only account for the payload once a message reaches them and never block on the limit
 * themselves ({@link ProducerConfigurationData#isMemoryLimitAdmittedUpstream()}), so nothing on the
 * dispatch chain, whose links may run on an IO thread, ever waits for memory.
 *
 * <p>Per-key order across layout changes: sends of a key are stored in call order across a
 * split or merge (see {@link #dispatchSend}). While a segment retires, new sends whose key it
 * owned are held until the sends that were pending on it have been re-sent, which takes until the new
 * layout reaches the client; sends of other keys, and sends without a key, are not held. Synchronous
 * and asynchronous sends share the same dispatch and recovery state.
 *
 * <p>Sequence IDs set by the application: a segment with deduplication drops a message whose ID isn't
 * above the highest one it has stored from this producer, and reports it as sent. So a segment must
 * not get a lower ID after a higher one because an earlier segment refused the lower one. Once a
 * producer has used an ID of its own, new sends are held while any segment retires if they can meet
 * one of its sends in a segment: those whose hash is in the range of the retiring segment, or of a
 * segment that has overlapped it since (see {@link #heldHashes}). When all have retired, the sends to
 * be re-sent and the held ones leave together, in call order. The other sends go on, so that a segment
 * which doesn't answer doesn't stop those to unrelated segments. A send without a key is routed by the
 * hash of its ID, so that it is only ever re-sent to a successor of its segment; on a synthetic layout
 * it stays round robin. When a send fails, all others that no segment producer has yet fail with it
 * (see {@link #failWithWaitingSends}). That makes it less likely that a later message is stored before
 * the failed one is sent again, but can't rule it out.
 */
final class ScalableTopicProducer<T> implements Producer<T>, DagWatchClient.LayoutChangeListener {

    private static final Logger LOG = Logger.get(ScalableTopicProducer.class);

    /** Total attempts for a logical send whose target segments are gone. */
    private static final int SEND_RETRY_MAX_ATTEMPTS = 10;
    /** Cap on the per-attempt backoff while waiting for the new layout. */
    private static final long SEND_RETRY_MAX_BACKOFF_MS = 500L;
    /** Failure of a send routed on a layout that changed before its segment producer was created. */
    private static final String SEGMENT_NOT_ACTIVE = "not found in active segments";

    // Per-key ordering states of a send (PendingSend.state).
    /** Not tracked: a send that is done or being re-routed. */
    private static final int SEND_UNTRACKED = 0;
    /** Routed to a segment and not resolved yet. */
    private static final int SEND_IN_FLIGHT = 1;
    /** Its segment is gone: waits to be re-sent, in call order, once the segment has retired. */
    private static final int SEND_PARKED = 2;
    /** A new send held back while a segment retires. */
    private static final int SEND_HELD = 3;

    /** The order of the calls, for sends that are re-sent, or fail, together. */
    private static final Comparator<PendingSend<?>> CALL_ORDER = Comparator.comparingLong(send -> send.order);

    /** {@link #dispatchSend} argument for a send from the caller, rather than released. */
    private static final long NOT_RELEASED = -1;

    /**
     * Memory charged for each pending message on top of its payload, covering the per-message
     * bookkeeping the client retains until the send completes: message metadata, the v4 send op and
     * its callbacks, the dispatch-chain link and the futures carrying the result. An estimate, whose
     * job is to make the client memory limit bound the number of pending messages as well as their
     * bytes, so that a flood of small messages cannot exhaust the heap while staying under the limit.
     */
    static final int PER_MESSAGE_OVERHEAD_BYTES = 1024;

    private final Logger log;

    private final PulsarClientV5 client;
    private final Schema<T> v5Schema;
    private final org.apache.pulsar.client.api.Schema<T> v4Schema;
    private final ProducerConfigurationData producerConf;
    private final DagWatchClient dagWatch;
    private final SegmentRouter router;
    private final String topicName;
    private final MemoryLimitController memoryLimit;
    /** The whole logical send, including time held for a layout; zero disables expiry. */
    private final long sendTimeoutNanos;

    /**
     * Runs the dispatch-chain heads, so that the burst of links queued while a segment producer was
     * being created does not run on the IO thread that completes the creation.
     */
    private final ExecutorService dispatchExecutor;

    /**
     * The client's IO threads. They deliver the acknowledgements that free memory, so a send issued
     * on one of them must never wait for memory (see {@link #admit}).
     */
    private final EventLoopGroup eventLoopGroup;

    /**
     * Where the caller's future is completed when its result did not arrive on an IO thread: on
     * the dispatch thread or the timer. Code chained on the future may block, and a send from it may
     * wait for memory, which neither thread can afford to do (see {@link #finish}). Results that
     * arrive on an IO thread complete in place, and so do all results once closing, when a send
     * from the chained code fails fast.
     */
    private final ExecutorService completionExecutor;

    /**
     * Test hook, run in the dispatch link right after the v4 enqueue and before the result callback
     * is registered: lets a test have the acknowledgement arrive in between.
     */
    @VisibleForTesting
    volatile Consumer<CompletableFuture<?>> afterV4EnqueueHook;

    /** Test hook: the reference a queued dispatch retains, cleared on dispatch or completion. */
    @VisibleForTesting
    volatile Consumer<AtomicReference<?>> queuedDispatchHook;

    /** Runs a check of {@link #scheduleRetirementCheck} after a delay in milliseconds. Replaced by tests. */
    @VisibleForTesting
    volatile LongFunction<Executor> retirementCheckExecutor =
            delayMs -> CompletableFuture.delayedExecutor(delayMs, TimeUnit.MILLISECONDS);

    /** Test hook: how many per-segment v4 producers have been created so far. */
    @VisibleForTesting
    final AtomicInteger segmentProducersCreated = new AtomicInteger();

    /** Test hook: how many times an async send was parked or held behind a retiring segment. */
    @VisibleForTesting
    final AtomicLong sendsParkedOrHeld = new AtomicLong();

    /**
     * Per-segment v4 producers. Stored as futures so concurrent send-on-cold-segment
     * calls share a single creation attempt without blocking, and so callers running
     * on a netty IO thread can chain on the future asynchronously instead of forcing
     * a blocking {@code .get()} (which would deadlock against the segment producer's
     * own lookup response, processed on the same IO thread).
     */
    private final ConcurrentHashMap<Long, SegmentProducerFuture<T>> segmentProducers = new ConcurrentHashMap<>();

    /**
     * Per-segment dispatch chain. Each head drains a removable ordered queue whose sole job
     * is to call {@code v4Producer.sendAsync(...)} (normally a fast, synchronous queue insert).
     * This serializes the v4-side dispatch in
     * user-call order, side-stepping JDK CompletableFuture's undefined dependent
     * fire-order — which would otherwise let send N enter the v4 queue before
     * send N-1 when both are dependents of the same not-yet-ready producer
     * future. Sends remain removable while creation or an earlier physical handoff is pending, so
     * expired sends do not leave uncharged links behind a blocked head. The chain
     * head completes after its queue is dispatched and every {@code sendAsync} call has returned (they
     * do not wait for broker ack — that's the user-visible future).
     */
    private final ConcurrentHashMap<Long, CompletableFuture<org.apache.pulsar.client.api.Producer<T>>>
            dispatchChains = new ConcurrentHashMap<>();
    private final Object dispatchLock = new Object();
    /** One removable waiter queue per segment whose dispatch head is still pending or running. */
    private final Map<Long, PendingDispatch<T>> pendingDispatches = new HashMap<>();

    /**
     * Tails of the dispatch chains of the segments a layout dropped, until they complete.
     * {@link #closeAsync} waits for them along with the current chains.
     */
    private final Set<CompletableFuture<?>> droppedChainTails = ConcurrentHashMap.newKeySet();

    /**
     * The heads of the dispatch chains, until they complete. {@link #closeAsync} fails the ones still
     * pending, and with them the sends behind them: a head waits for the segment producer to be
     * created, which under {@code WAIT_FOR_EXCLUSIVE} can take forever, and then for a hop to the
     * dispatch executor, which the client drops if it shuts down first.
     */
    private final Set<PendingDispatch<T>> pendingChainHeads = ConcurrentHashMap.newKeySet();

    /**
     * Currently in-flight sends. {@link #flushAsync()} snapshots and
     * awaits these (each user-visible send future completes on broker ack —
     * exactly the flush guarantee).
     *
     * <p>These are the very futures handed back to the caller by
     * {@code AsyncMessageBuilder.send()}, not upstream stages of them. Tracking an
     * upstream stage instead would break the flush contract: {@code allOf} and the
     * caller-facing stage would both be dependents of that upstream future, and the JDK
     * fires dependents of a completing future in unspecified order — so flush() could
     * complete while a send future the caller holds is still not {@code isDone()}.
     *
     * <p>A send with a sequence ID is sent even if the caller completes its future, so a second future
     * is tracked for it, which only this layer completes.
     */
    private final Set<CompletableFuture<MessageId>> inFlightSends =
            ConcurrentHashMap.newKeySet();

    /**
     * Terminal results awaiting caller-visible completion. An executor can accept a task and then
     * discard it on client shutdown, so close also delivers these results. Retain only the result,
     * never the finished send and its released payload, until the future has been completed.
     */
    private final Set<SendCompletion> pendingCompletions = ConcurrentHashMap.newKeySet();

    /**
     * Guards the per-key ordering state of async sends: the segment each one is routed to, the
     * segments being retired, and the sends held back while they are (see {@link #dispatchSend}).
     * Held only for this bookkeeping and never while calling into a segment producer, so that a v4
     * callback taking it cannot deadlock against a dispatch holding a v4 lock. Parking a send also
     * charges the client memory limit under it, which may run the limit's trigger inline; that
     * trigger does not call back into this producer.
     */
    private final Object orderLock = new Object();

    /**
     * The async sends routed to each segment and not yet resolved. The entry of an active segment
     * stays while the segment does, so that it is not allocated and dropped as its in-flight count
     * goes 0 and back; that of a segment the layout dropped goes once it is idle or retired. Guarded
     * by {@link #orderLock}.
     */
    private final Map<Long, SegmentSends<T>> segmentSends = new HashMap<>();

    /** New async sends held, in call order, while a segment retires. Guarded by {@link #orderLock}. */
    private final ArrayDeque<PendingSend<T>> heldSends = new ArrayDeque<>();

    /**
     * Whether new async sends are held: set when a segment starts retiring, cleared once the held
     * sends have all been dispatched. Only the sends of a key that one of {@link #holdScopes} owns
     * are held, or those of {@link #heldHashes} if the application sets sequence IDs. Guarded by {@link #orderLock}.
     */
    private boolean holdingSends;

    /**
     * The segments that started retiring since {@link #holdingSends} was last set, each with the
     * layout it was active in: a new send is held when its key routes to one of them in that layout,
     * which are the keys whose earlier sends may still be re-sent. Kept until the hold clears, so
     * that a key's new sends keep queueing behind its held ones. Guarded by {@link #orderLock}.
     */
    private final List<HoldScope> holdScopes = new ArrayList<>();

    /**
     * The routing hashes whose new sends are held if the application sets sequence IDs: those of the
     * segments that started retiring since {@link #holdingSends} was last set, and of every active segment
     * of a layout since then that overlaps these. An earlier send that is still to be re-sent can reach any
     * of these segments, and a later one must not get there before it. So the set only grows until the hold
     * clears: a segment of a merge can split again before the earlier send leaves. Guarded by
     * {@link #orderLock}.
     */
    private BitSet heldHashes = new BitSet();

    /**
     * Whether a send had a sequence ID set by the application. From then on the order of all sends that can
     * meet in a segment is kept across layout changes, not only that of the sends of a key. Set under
     * {@link #orderLock}.
     */
    private volatile boolean sequenceIdsSet;

    /**
     * The sends up to this position in {@link PendingSend#order call order} are not handed to a segment
     * producer any more, because one of them, or an earlier one, failed with {@link #failedUpToCause}:
     * see {@link #failWithWaitingSends}. Guarded by {@link #orderLock}.
     */
    private long failedUpTo = -1;
    private Throwable failedUpToCause;

    /** How many sends were parked and held since the hold was set, for logging. Guarded by {@link #orderLock}. */
    private int parkedInHold;
    private int heldInHold;

    /**
     * How many layouts were applied. {@link #releaseSends} stops dispatching a batch when it changes:
     * the sends left in the batch would be routed by the new layout, possibly to the successors of a
     * segment that earlier sends of the batch went to, and overtake them there. Guarded by
     * {@link #orderLock}.
     */
    private long layoutChanges;

    /** Call order of the async sends, by which the sends of a retired segment are re-sent. */
    private final AtomicLong sendOrder = new AtomicLong();

    /** Serializes {@link #releaseSends}, so that released sends are dispatched in order. */
    private final Object releaseLock = new Object();
    private final AtomicBoolean releaseScheduled = new AtomicBoolean();

    // Current active segments (volatile for visibility across threads)
    private volatile List<ActiveSegment> activeSegments = List.of();

    private volatile boolean closed = false;
    /** Completes once {@link #closeAsync} is done; set by its first call. */
    private final AtomicReference<CompletableFuture<Void>> closeFuture = new AtomicReference<>();
    private final AsyncProducerV5<T> asyncView;

    ScalableTopicProducer(PulsarClientV5 client,
                          Schema<T> v5Schema,
                          ProducerConfigurationData producerConf,
                          DagWatchClient dagWatch,
                          ClientSegmentLayout initialLayout) {
        this.client = client;
        this.v5Schema = v5Schema;
        this.v4Schema = SchemaAdapter.toV4(v5Schema);
        this.producerConf = producerConf;
        this.sendTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(producerConf.getSendTimeoutMs());
        this.dagWatch = dagWatch;
        // ProducerBuilderV5 sets Murmur3_32Hash unless the application opted in to JavaStringHash,
        // which is the default of a plain ProducerConfigurationData
        this.router = new SegmentRouter(producerConf.getHashingScheme());
        this.topicName = dagWatch.topicName().toString();
        this.log = LOG.with().attr("topic", topicName).build();
        this.memoryLimit = client.v4Client().getMemoryLimitController();
        this.dispatchExecutor = client.v4Client().getInternalExecutorService();
        this.eventLoopGroup = client.v4Client().eventLoopGroup();
        this.completionExecutor = client.v4Client().externalExecutorProvider().getExecutor();
        this.asyncView = new AsyncProducerV5<>(this);

        // Initialize with the current layout, then register for the layouts after it
        applyLayout(initialLayout);
        dagWatch.setListener(this);
    }

    @Override
    public String topic() {
        return topicName;
    }

    @Override
    public String producerName() {
        return producerConf.getProducerName();
    }

    @Override
    public MessageBuilder<T> newMessage() {
        return new MessageBuilderV5<>(this);
    }

    @Override
    public long lastSequenceId() {
        // Reflect the configured initialSequenceId even before any segment producer has
        // been created (segment producers are spun up lazily on first send), so a caller
        // that sets initialSequenceId(N) and immediately reads lastSequenceId() sees N.
        long max = producerConf.getInitialSequenceId() == null
                ? -1L : producerConf.getInitialSequenceId();
        for (var future : segmentProducers.values()) {
            // Best-effort: only consult producers that have finished initializing.
            if (future.isDone() && !future.isCompletedExceptionally()) {
                max = Math.max(max, future.join().getLastSequenceId());
            }
        }
        return max;
    }

    @Override
    public AsyncProducer<T> async() {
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
            Throwable cause = e.getCause();
            if (cause instanceof PulsarClientException pce) {
                throw pce;
            }
            throw new PulsarClientException(cause);
        }
    }

    /**
     * One message on its way to a segment producer, together with what the client memory limit
     * was charged for it. The payload share is charged from admission until the message is handed
     * to the v4 producer, which accounts for the payload from then on; the
     * {@link #PER_MESSAGE_OVERHEAD_BYTES} share is charged until the send completes.
     */
    private static final class PendingSend<V> {
        final String key;
        final V value;
        /** The value encoded on the caller's thread; null when the v4 producer must encode it. */
        final EncodeData encoded;
        final int payloadSize;
        final Map<String, String> properties;
        final Instant eventTime;
        final Long sequenceId;
        final Duration deliverAfter;
        final Instant deliverAt;
        final List<String> replicationClusters;
        final Transaction txn;
        /** Caller-visible for async sends; tracked by flush for both forms. */
        final CompletableFuture<MessageId> userFuture;
        /**
         * Private blocking result, completed without the user's completion executor. Keeping it
         * separate from userFuture also keeps flush continuations off the dispatch and timer threads.
         */
        final CompletableFuture<MessageId> synchronousResult;
        /**
         * Completed when an async send with a sequence ID set by the application is over: it is still sent
         * after the caller has completed {@link #userFuture}, and flush waits for that. Null for others.
         */
        final CompletableFuture<MessageId> settled;
        /** Cancelled on every terminal path, including close and successful acknowledgement. */
        final AtomicReference<Timeout> timeout = new AtomicReference<>();
        /** The current dispatch attempt, whose queued callbacks must not retain a finished send. */
        final AtomicReference<QueuedDispatch<V>> queuedDispatch = new AtomicReference<>();
        /** Whether this layer currently holds the payload share of the reservation. */
        final AtomicBoolean payloadHeld = new AtomicBoolean(true);
        /** Whether the send has reached its terminal event and given its reservation back. */
        final AtomicBoolean finished = new AtomicBoolean();
        /**
         * Set while the dispatch link hands the message to the v4 producer. A result that arrives
         * while it is set (a failure raised inside {@code sendAsync}, or an acknowledgement that beat
         * the callback registration) is being delivered on the dispatch thread.
         */
        volatile boolean dispatching;

        // Ordering state of a send, guarded by orderLock.
        /** Position in call order, taken before the call can block. */
        final long order;
        /** One of the {@code SEND_*} states. */
        int state = SEND_UNTRACKED;
        /** The segment it is in flight to or parked on, in those states. */
        long segmentId = -1;
        /** The initial attempt is included; retries do not reset this count on a new layout. */
        int attempts = 1;
        /** Last segment failure, surfaced on retry exhaustion or retained as a timeout's cause. */
        Throwable lastFailure;

        PendingSend(String key, V value, EncodeData encoded, int payloadSize,
                    Map<String, String> properties, Instant eventTime, Long sequenceId,
                    Duration deliverAfter, Instant deliverAt, List<String> replicationClusters,
                    Transaction txn, CompletableFuture<MessageId> userFuture, boolean synchronous,
                    long order) {
            this.key = key;
            this.value = value;
            this.encoded = encoded;
            this.payloadSize = payloadSize;
            this.properties = properties;
            this.eventTime = eventTime;
            this.sequenceId = sequenceId;
            this.deliverAfter = deliverAfter;
            this.deliverAt = deliverAt;
            this.replicationClusters = replicationClusters;
            this.txn = txn;
            this.userFuture = userFuture;
            this.synchronousResult = synchronous ? new CompletableFuture<>() : null;
            this.settled = sequenceId != null && !synchronous ? new CompletableFuture<>() : null;
            this.order = order;
        }
    }

    /** An attempt's clearable message reference and removal from a pending creation queue. */
    private static final class QueuedDispatch<V> {
        final AtomicReference<PendingSend<V>> send;
        final AtomicReference<Runnable> cancellation = new AtomicReference<>();

        QueuedDispatch(PendingSend<V> send) {
            this.send = new AtomicReference<>(send);
        }

        PendingSend<V> take() {
            PendingSend<V> pending = send.getAndSet(null);
            cancellation.set(null);
            return pending;
        }

        void removeOnCancellation(Runnable remove) {
            cancellation.set(remove);
            // Timeout/close can have cleared the reference before its waiter was registered.
            if (send.get() == null) {
                cancel();
            }
        }

        /** Remove it from the queue; false if it was already taken from there. */
        boolean cancel() {
            boolean waiting = send.getAndSet(null) != null;
            Runnable remove = cancellation.getAndSet(null);
            if (remove != null) {
                remove.run();
            }
            return waiting;
        }
    }

    private record DispatchWaiter<V>(QueuedDispatch<V> queued,
                                     Consumer<org.apache.pulsar.client.api.Producer<V>> dispatch,
                                     Consumer<Throwable> failure) {
    }

    /** @param settled {@link PendingSend#settled}, or null */
    private record SendCompletion(CompletableFuture<MessageId> settled, CompletableFuture<MessageId> future,
                                  MessageId messageId, Throwable failure) {
    }

    /** Guarded by dispatchLock. The head has one dispatch continuation, regardless of waiter count. */
    private static final class PendingDispatch<V> {
        final CompletableFuture<org.apache.pulsar.client.api.Producer<V>> head = new CompletableFuture<>();
        final Set<DispatchWaiter<V>> waiters = new LinkedHashSet<>();
        boolean running;
        boolean stopped;
    }

    /** Owns closing one physical producer, including a creation that completes after logical close. */
    private static final class SegmentProducerFuture<V>
            extends CompletableFuture<org.apache.pulsar.client.api.Producer<V>> {
        private final AtomicReference<CompletableFuture<Void>> closing = new AtomicReference<>();

        CompletableFuture<Void> closeProducer(org.apache.pulsar.client.api.Producer<V> producer) {
            CompletableFuture<Void> result = new CompletableFuture<>();
            if (!closing.compareAndSet(null, result)) {
                return closing.get();
            }
            CompletableFuture.completedFuture(producer).thenCompose(p -> p.closeAsync())
                    .whenComplete((__, failure) -> {
                        if (failure == null) {
                            result.complete(null);
                        } else {
                            result.completeExceptionally(failure);
                        }
                    });
            return result;
        }
    }

    /**
     * The async sends routed to one segment, guarded by {@link #orderLock}. A segment is retiring
     * once one of its sends failed because the segment is gone, or the layout dropped it while it
     * had sends: from then on new sends that have to stay behind its own are held until its in-flight
     * sends are resolved and the new layout is in, and its parked sends have been re-sent.
     */
    private static final class SegmentSends<V> {
        int inFlight;
        final List<PendingSend<V>> parked = new ArrayList<>();
        boolean retiring;

        boolean isIdle() {
            return inFlight == 0 && parked.isEmpty() && !retiring;
        }
    }

    /**
     * A retiring segment, with the layout it was active in, or null if that is not known: see
     * {@link #holdScopes}.
     */
    private record HoldScope(long segmentId, List<ActiveSegment> layout) {
    }

    /**
     * Encode the value on the caller's thread, so that the memory limit can be charged the exact
     * payload size before the message is queued, and the schema's CPU work stays off the dispatch
     * thread. Left to the v4 producer for the schemas that cannot encode ahead of it: an
     * {@code AUTO_PRODUCE_BYTES} schema only learns the topic schema once the producer is connected,
     * and a key/value schema splits the value between the key and the payload. Their payload is
     * charged by the byte length when it is known.
     */
    private PendingSend<T> newPendingSend(String key, T value, Map<String, String> properties,
                                          Instant eventTime, Long sequenceId, Duration deliverAfter,
                                          Instant deliverAt, List<String> replicationClusters,
                                          Transaction txn, CompletableFuture<MessageId> userFuture,
                                          boolean synchronous) {
        long order = sendOrder.getAndIncrement();
        EncodeData encoded = null;
        int payloadSize = 0;
        if (value != null) {
            if (v4Schema instanceof AutoProduceBytesSchema || v4Schema instanceof KeyValueSchema) {
                payloadSize = value instanceof byte[] bytes ? bytes.length : 0;
            } else {
                encoded = new EncodeData(v4Schema.encode(value));
                payloadSize = encoded.data().length;
            }
        }
        return new PendingSend<>(key, value, encoded, payloadSize, properties, eventTime, sequenceId,
                deliverAfter, deliverAt, replicationClusters, txn, userFuture, synchronous, order);
    }

    /**
     * Charge the client memory limit for a send, on the caller's thread and before the message is
     * queued anywhere: this is the producer's backpressure. Blocks until there is room, or fails
     * right away with {@link PulsarClientException.MemoryBufferIsFullException} when
     * {@code blockIfQueueFull} is off.
     *
     * <p>Never parks one of the client's IO threads, whatever the setting: they deliver the
     * acknowledgements that free the memory, so a wait there could last forever. The user-visible
     * futures complete on the IO thread that received the broker's response, which is where a send
     * chained on a send lands; at the limit it fails fast instead. That check only runs once a
     * reservation has failed, so the usual path is a single reservation.
     */
    private void admit(PendingSend<T> send) throws PulsarClientException {
        long bytes = (long) send.payloadSize + PER_MESSAGE_OVERHEAD_BYTES;
        if (memoryLimit.tryReserveMemory(bytes)) {
            return;
        }
        if (!producerConf.isBlockIfQueueFull()) {
            throw new PulsarClientException.MemoryBufferIsFullException("Client memory buffer is full");
        }
        if (isEventLoopThread()) {
            throw new PulsarClientException.MemoryBufferIsFullException(
                    "Client memory buffer is full, and a send from a Pulsar IO thread cannot wait for it");
        }
        try {
            memoryLimit.reserveMemory(bytes);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulsarClientException("Interrupted while waiting for client memory", e);
        }
    }

    private boolean isEventLoopThread() {
        for (EventExecutor eventLoop : eventLoopGroup) {
            if (eventLoop.inEventLoop()) {
                return true;
            }
        }
        return false;
    }

    /** True once this producer or its client is closing: sends are failed rather than retried. */
    private boolean isShuttingDown() {
        return closed || client.v4Client().isClosed();
    }

    /** The v4 producer accounts for the payload from now on: drop this layer's share of it. */
    private void releasePayloadShare(PendingSend<T> send) {
        if (send.payloadHeld.compareAndSet(true, false)) {
            memoryLimit.releaseMemory(send.payloadSize);
        }
    }

    /**
     * Charge the payload again for a message this layer keeps for another attempt, after the v4
     * producer gave it back. Without blocking: the message was admitted once already.
     */
    private void reholdPayloadShare(PendingSend<T> send) {
        if (send.payloadHeld.compareAndSet(false, true)) {
            memoryLimit.forceReserveMemory(send.payloadSize);
        }
    }

    /** The send is over, one way or the other: release whatever this layer still holds for it. */
    private void releaseAll(PendingSend<T> send) {
        releasePayloadShare(send);
        memoryLimit.releaseMemory(PER_MESSAGE_OVERHEAD_BYTES);
    }

    /**
     * Send a message synchronously with routing. Called by MessageBuilderV5.
     * Returns a MessageIdV5 that includes the segment ID for ack routing.
     */
    MessageIdV5 sendInternal(
            String key, T value, Map<String, String> properties,
            Instant eventTime, Long sequenceId,
            Duration deliverAfter, Instant deliverAt,
            List<String> replicationClusters,
            Transaction txn) throws PulsarClientException {

        if (isEventLoopThread()) {
            throw new PulsarClientException("A synchronous send cannot wait on a Pulsar IO thread");
        }
        CompletableFuture<MessageId> trackedResult = new CompletableFuture<>();
        PendingSend<T> send = newPendingSend(key, value, properties, eventTime, sequenceId,
                deliverAfter, deliverAt, replicationClusters, txn, trackedResult, true);
        admit(send);
        MessageIdV5 messageId = null;
        PulsarClientException failure = null;
        try {
            startSend(send);
            messageId = (MessageIdV5) send.synchronousResult.get();
            return messageId;
        } catch (InterruptedException e) {
            failure = new PulsarClientException("Send interrupted", e);
            // Cancel any unclaimed waiter. A dispatch already handed to v4 cannot be recalled;
            // its result may be unknown to the interrupted caller.
            failWithWaitingSends(send, failure);
            Thread.currentThread().interrupt();
            throw failure;
        } catch (ExecutionException e) {
            failure = V5ExceptionMappings.toV5Exception(e);
            throw failure;
        } catch (RuntimeException e) {
            failure = V5ExceptionMappings.toV5Exception(e);
            finish(send, null, failure);
            throw failure;
        } finally {
            // Flush can attach user code to this future. Complete on the waiting caller, never on
            // the dispatch/timer thread or via an executor that client shutdown can discard.
            complete(trackedResult, messageId, failure);
        }
    }

    /**
     * True if {@code t} (or one of its causes) signals that the target segment is gone —
     * sealed by a split/merge or terminated by a regular-to-scalable migration — so the send
     * should be retried once the new layout arrives. Handles both the v4 exceptions that fail an
     * async send and the V5 exceptions, caused by them, that fail a blocking one.
     */
    private static boolean isSegmentGoneError(Throwable t) {
        for (Throwable cause = t; cause != null; cause = cause.getCause()) {
            if (cause instanceof org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException) {
                return true;
            }
            if (cause instanceof org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException) {
                return true;
            }
            // The per-segment producer-creation path can surface the broker's terminated /
            // already-closed error as a plain (untyped) PulsarClientException whose message
            // carries the server-side class name; match on that too. A send routed just before
            // a layout change, whose segment is not in the layout by the time its producer is
            // created, is gone the same way and lands on an active segment when re-routed.
            String msg = cause.getMessage();
            if (msg != null
                    && (msg.contains("TopicTerminated") || msg.contains("already terminated")
                        || msg.contains("AlreadyClosed") || msg.contains(SEGMENT_NOT_ACTIVE))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Send a message asynchronously with routing. Called by AsyncMessageBuilderV5.
     * Returns a future of MessageIdV5 that includes the segment ID.
     *
     * <p>The message is admitted against the client memory limit here, on the caller's thread
     * (see {@link #admit}), before it is queued on the dispatch chain. The reservation follows the
     * send's own lifecycle, not the returned future: it is given back by {@link #finish} when the
     * send is acknowledged, fails, or is abandoned, whatever the caller did with the future.
     *
     * <p>The returned future is handed to the caller as-is — no identity {@code thenApply}
     * stage in between — so that {@link #flushAsync()} awaits exactly the futures the caller
     * observes. See {@link #inFlightSends}.
     */
    CompletableFuture<MessageId> sendInternalAsync(
            String key, T value, Map<String, String> properties,
            Instant eventTime, Long sequenceId,
            Duration deliverAfter, Instant deliverAt,
            List<String> replicationClusters,
            Transaction txn) {

        CompletableFuture<MessageId> userFuture = new CompletableFuture<>();
        PendingSend<T> send;
        try {
            send = newPendingSend(key, value, properties, eventTime, sequenceId,
                    deliverAfter, deliverAt, replicationClusters, txn, userFuture, false);
            admit(send);
        } catch (Exception e) {
            // Nothing was charged or queued: fail right here, on the caller's thread.
            userFuture.completeExceptionally(e);
            return userFuture;
        }
        startSend(send);
        return userFuture;
    }

    /** Shared lifecycle; synchronous results never wait for a user completion executor. */
    private void startSend(PendingSend<T> send) {
        CompletableFuture<MessageId> result = send.userFuture;
        inFlightSends.add(result);
        // Tracked until the caller-visible future is done, whichever side completes it. Registered
        // before the future is handed out, so it runs after the caller's own continuations.
        result.whenComplete((__, ___) -> inFlightSends.remove(result));
        CompletableFuture<MessageId> settled = send.settled;
        if (settled != null) {
            inFlightSends.add(settled);
            settled.whenComplete((__, ___) -> inFlightSends.remove(settled));
        }
        scheduleSendTimeout(send);
        dispatchSend(send, NOT_RELEASED);
    }

    /**
     * One timer for the logical send: neither a layout change nor a retry restarts its timeout.
     * It starts once the send has been admitted against the client memory limit, as the v4
     * producer's timeout starts when its op is created, so the time a caller spends blocked on the
     * limit ({@link #admit}) does not count against it.
     */
    private void scheduleSendTimeout(PendingSend<T> send) {
        if (sendTimeoutNanos == 0 || isShuttingDown()) {
            return;
        }
        try {
            Timeout timeout = client.v4Client().timer().newTimeout(__ -> expireSend(send),
                    sendTimeoutNanos, TimeUnit.NANOSECONDS);
            send.timeout.set(timeout);
            // A concurrent close or a very short timeout can finish before the handle is installed.
            if (send.finished.get() && send.timeout.compareAndSet(timeout, null)) {
                timeout.cancel();
            }
        } catch (RuntimeException e) {
            finish(send, null, isShuttingDown()
                    ? new PulsarClientException.AlreadyClosedException("Producer already closed") : e);
        }
    }

    private void expireSend(PendingSend<T> send) {
        if (isShuttingDown()) {
            finish(send, null, new PulsarClientException.AlreadyClosedException("Producer already closed"));
            return;
        }
        PulsarClientException.TimeoutException failure = new PulsarClientException.TimeoutException(
                "Send timed out after " + producerConf.getSendTimeoutMs() + " ms");
        synchronized (orderLock) {
            if (send.lastFailure != null) {
                failure.initCause(send.lastFailure);
            }
        }
        failWithWaitingSends(send, failure);
    }

    /**
     * Fail a send whose message may be stored if it is sent again. If the application sets sequence IDs,
     * all other sends that no segment producer has yet fail with it, as a v4 producer fails all its
     * pending sends when one times out. Otherwise a higher ID is likely to be stored first, and the failed
     * message is dropped as a duplicate when the application sends it again.
     *
     * <p>A send that a segment producer has can still succeed, but isn't re-sent if its segment is gone.
     * What is missed here, because another thread is just dispatching it or is still blocked on the
     * memory limit, is found by its order on its way to the segment producer, and fails alone: see
     * {@link #failIfUpToFailed}.
     *
     * <p>This is a best effort, as in v4. It misses a send that another thread hands to its segment producer
     * at this moment, and one that the application calls before it has seen the failure.
     */
    private void failWithWaitingSends(PendingSend<T> send, Throwable failure) {
        failWithWaitingSends(send, failure, null);
    }

    /** @param onlyIfParkedIn if not null, nothing fails unless {@code send} is still parked there */
    private void failWithWaitingSends(PendingSend<T> send, Throwable failure, SegmentSends<T> onlyIfParkedIn) {
        for (var failedSend : claimWithWaitingSends(send, failure, onlyIfParkedIn)) {
            settle(failedSend, null, failure);
        }
    }

    /**
     * The first part of {@link #failWithWaitingSends}: take over failing these sends, and keep the others
     * called so far from their segment producers.
     *
     * @return the sends to {@link #settle}, in call order, or none if {@code send} was already finished
     */
    private List<PendingSend<T>> claimWithWaitingSends(PendingSend<T> send, Throwable failure,
                                                       SegmentSends<T> onlyIfParkedIn) {
        List<PendingSend<T>> failed = new ArrayList<>();
        long upTo = -1;
        synchronized (orderLock) {
            if (onlyIfParkedIn != null && (send.state != SEND_PARKED
                    || segmentSends.get(send.segmentId) != onlyIfParkedIn)) {
                return failed;
            }
            // Claimed together with moving the limit: a dispatch that skips this send because it is
            // finished must find the sends behind it failed too. If its result came first, none fails.
            if (!send.finished.compareAndSet(false, true)) {
                return failed;
            }
            failed.add(send);
            if (sequenceIdsSet) {
                upTo = sendOrder.get() - 1;
                failedUpTo = upTo;
                failedUpToCause = failure;
                claim(heldSends, failed);
                for (var sends : segmentSends.values()) {
                    claim(sends.parked, failed);
                }
            }
        }
        if (upTo >= 0) {
            List<PendingSend<T>> queued = new ArrayList<>();
            synchronized (dispatchLock) {
                for (var pending : pendingDispatches.values()) {
                    for (var waiter : pending.waiters) {
                        PendingSend<T> waiting = waiter.queued().send.get();
                        if (waiting != null && waiting.order <= upTo) {
                            queued.add(waiting);
                        }
                    }
                }
            }
            claim(queued, failed);
            // In call order, whatever the caller does when the first one completes.
            failed.sort(CALL_ORDER);
        }
        return failed;
    }

    /** Take over completing those of {@code sends} that are not finished. */
    private void claim(Collection<PendingSend<T>> sends, List<PendingSend<T>> claimed) {
        for (var send : sends) {
            if (send.finished.compareAndSet(false, true)) {
                claimed.add(send);
            }
        }
    }

    /**
     * Whether a segment producer refused a send for a reason that is permanent for the message itself: no
     * other send fails with it, as it can't be stored when it is sent again. That is only known of a message
     * that is too large, as long as the broker's size limit stays the same. With batching, the same exception
     * fails a batch whose messages can each be small enough. Without batching, the only other cause of it is
     * a message schema that the producer's configuration doesn't allow, which is permanent too. Other
     * refusals can depend on the time, the topic's schemas and policies, or a key provider.
     */
    private boolean isMessageRejected(Throwable failure) {
        return !producerConf.isBatchingEnabled() && FutureUtil.unwrapCompletionException(failure)
                instanceof org.apache.pulsar.client.api.PulsarClientException.InvalidMessageException;
    }

    /**
     * Route a send and append it to its segment's dispatch chain, keeping per-key order
     * across layout changes.
     *
     * <p>When a segment is sealed by a split/merge, or terminated by a regular-to-scalable
     * migration, the sends still pending on it fail and must be re-sent to its successors. Newer
     * sends for the same keys must not reach the successors before them. So once a segment is gone
     * it retires: its failed sends are parked rather than retried one by one, and new sends of the
     * keys it owned are held, in call order, instead of routed. When the new layout is in and the
     * segment has no send in flight any more, {@link #releaseSends} re-sends the parked sends in call
     * order and then the held ones. Routing and the retirement state change together under
     * {@link #orderLock}, so a send of such a key either goes to the old segment and is parked if it
     * fails there, or is held. Sends of other keys, and sends without a key, which have no order to
     * keep, are routed as usual meanwhile.
     *
     * <p>Once the application has set a sequence ID, the sends of all {@link #heldHashes} are held, and none
     * is released before all segments have retired: any of them can end up in the same segment, which
     * wants their IDs in order.
     *
     * @param releasedAt {@link #NOT_RELEASED} for a send from the caller, which is held while new
     *                   sends are held; for a send {@link #releaseSends} dispatches, the
     *                   {@link #layoutChanges} count its batch was taken at: such a send is routed
     *                   even while new sends are held, unless a new layout was applied since
     * @return false if a released send was not dispatched because a new layout was applied
     */
    private boolean dispatchSend(PendingSend<T> send, long releasedAt) {
        if (abandonIfDone(send)) {
            return true;
        }
        long segmentId;
        Throwable failure = null;
        boolean failsAlone = false;
        synchronized (orderLock) {
            if (send.finished.get()) {
                return true;
            }
            if (send.sequenceId != null) {
                sequenceIdsSet = true;
            }
            // Checked under the lock: closeAsync fails the held sends under it after closing.
            if (isShuttingDown()) {
                failure = new PulsarClientException.AlreadyClosedException("Producer already closed");
                segmentId = -1;
            } else if (sequenceIdsSet && send.order <= failedUpTo) {
                failure = failedUpToCause;
                failsAlone = true;
                segmentId = -1;
            } else if (releasedAt == NOT_RELEASED && holdingSends && isHeld(send)) {
                send.state = SEND_HELD;
                heldSends.add(send);
                heldInHold++;
                sendsParkedOrHeld.incrementAndGet();
                return true;
            } else if (releasedAt != NOT_RELEASED && releasedAt != layoutChanges) {
                return false;
            } else {
                try {
                    segmentId = routeMessage(send);
                    segmentSends.computeIfAbsent(segmentId, __ -> new SegmentSends<>()).inFlight++;
                    send.state = SEND_IN_FLIGHT;
                    send.segmentId = segmentId;
                } catch (Exception e) {
                    failure = e;
                    segmentId = -1;
                }
            }
        }
        if (failsAlone) {
            finish(send, null, failure);
            return true;
        }
        if (failure != null) {
            failWithWaitingSends(send, failure);
            return true;
        }
        final long routedSegmentId = segmentId;

        // A segment producer can wait indefinitely for exclusive access. Its dispatch chain must
        // retain only this clearable reference, not the send and its payload after timeout/close.
        QueuedDispatch<T> queued = new QueuedDispatch<>(send);
        send.queuedDispatch.set(queued);
        if (send.finished.get()) {
            queued.cancel();
            send.queuedDispatch.compareAndSet(queued, null);
            return true;
        }
        if (queuedDispatchHook != null) {
            queuedDispatchHook.accept(queued.send);
        }
        appendToDispatchChain(routedSegmentId, queued,
                producer -> {
                    PendingSend<T> queuedSend = queued.take();
                    if (queuedSend == null) {
                        return;
                    }
                    queuedSend.queuedDispatch.compareAndSet(queued, null);
                    if (abandonIfDone(queuedSend)) {
                        return;
                    }
                    queuedSend.dispatching = true;
                    try {
                        CompletableFuture<org.apache.pulsar.client.api.MessageId> ackFuture;
                        try {
                            var message = buildV4Message(producer, queuedSend);
                            // Last, as building the message can run user code and take a while.
                            if (queuedSend.finished.get() || failIfUpToFailed(queuedSend)) {
                                return;
                            }
                            // take() claimed this dispatch. Do not serialize v4/user/crypto code
                            // with finish: timeout must not wait for the handoff to return. If it
                            // ends the send now, an already claimed handoff cannot be recalled.
                            ackFuture = isShuttingDown() ? null : message.sendAsync();
                            if (ackFuture == null) {
                                finish(queuedSend, null,
                                        new PulsarClientException.AlreadyClosedException("Producer already closed"));
                                return;
                            }
                        } catch (Exception e) {
                            // The chain stays healthy for the sends behind it. With sequence IDs, those that
                            // wait can fail with this one.
                            onSendFailure(queuedSend, routedSegmentId, e, isMessageRejected(e));
                            return;
                        }
                        if (afterV4EnqueueHook != null) {
                            afterV4EnqueueHook.accept(ackFuture);
                        }
                        if (!ackFuture.isDone()) {
                            // Handed over: the v4 producer accounts for the payload from here on. A
                            // send whose result is already in keeps its share until finish().
                            releasePayloadShare(queuedSend);
                            if (queuedSend.synchronousResult != null) {
                                // Match blocking send's immediate flush even when batching is on.
                                producer.flushAsync();
                            }
                        }
                        ackFuture.whenComplete((v4MsgId, ex) -> {
                            if (ex == null) {
                                finish(queuedSend, new MessageIdV5(v4MsgId, routedSegmentId), null);
                            } else {
                                // Failure from the v4 send (e.g. the segment sealed mid-flight).
                                onSendFailure(queuedSend, routedSegmentId, ex, isMessageRejected(ex));
                            }
                        });
                    } finally {
                        queuedSend.dispatching = false;
                    }
                },
                // Failure while (re)creating the per-segment producer — e.g. the partition was
                // terminated by a migration between routing and creation.
                createEx -> {
                    PendingSend<T> queuedSend = queued.take();
                    if (queuedSend != null) {
                        queuedSend.queuedDispatch.compareAndSet(queued, null);
                        if (!failIfUpToFailed(queuedSend)) {
                            onSendFailure(queuedSend, routedSegmentId, createEx, false);
                        }
                    }
                });
        // An earlier send can have failed after this one was routed, but before it could be found in the
        // queue. Nothing else might ever look at it there, if the segment producer isn't created. Once it is
        // taken from the queue, whoever took it makes this check.
        if (isUpToFailed(send) && queued.cancel()) {
            failIfUpToFailed(send);
        }
        return true;
    }

    private boolean isUpToFailed(PendingSend<T> send) {
        if (!sequenceIdsSet) {
            return false;
        }
        synchronized (orderLock) {
            return send.order <= failedUpTo;
        }
    }

    /**
     * Fail a send that no segment producer has if an earlier failure covers it: see
     * {@link #failWithWaitingSends}. It fails alone. The sends called after that failure can be those that the
     * application sends again, and mustn't fail with this one. Under {@link #orderLock}, so that a send behind
     * one that has just failed isn't handed over before {@link #failedUpTo} covers it.
     */
    private boolean failIfUpToFailed(PendingSend<T> send) {
        if (!sequenceIdsSet) {
            return false;
        }
        Throwable failure;
        synchronized (orderLock) {
            if (send.order > failedUpTo) {
                return false;
            }
            failure = failedUpToCause;
        }
        finish(send, null, failure);
        return true;
    }

    /**
     * A send failed on {@code segmentId}. If the segment is gone (a split/merge seal or a
     * migration termination) and attempts remain, park it and retire the segment, to be
     * re-sent in call order by {@link #releaseSends}; otherwise fail the user-visible future. No new
     * layout is coming once this producer or its client is closing, so their sends fail right away.
     * Covers both the v4 send failure and the per-segment producer-creation failure.
     *
     * @param messageRejected whether the segment's producer refused the message itself
     */
    private void onSendFailure(PendingSend<T> send, long segmentId, Throwable ex, boolean messageRejected) {
        if (!isSegmentGoneError(ex)) {
            if (messageRejected) {
                finish(send, null, ex);
            } else {
                failWithWaitingSends(send, ex);
            }
            return;
        }
        boolean parked = false;
        Throwable failure = ex;
        SegmentSends<T> startedRetiring = null;
        boolean shuttingDown;
        synchronized (orderLock) {
            if (send.finished.get() || send.state != SEND_IN_FLIGHT || send.segmentId != segmentId) {
                // Already given up on: finish() untracked it.
                return;
            }
            // Checked under the lock, together with parking: failWaitingSends drains under it once
            // closing is visible, and a send parked after that would wait for a layout that never
            // comes. No new layout is coming once this producer or its client is closing.
            shuttingDown = isShuttingDown();
            if (!shuttingDown) {
                SegmentSends<T> sends = segmentSends.get(segmentId);
                send.lastFailure = ex;
                if (sequenceIdsSet && send.order <= failedUpTo) {
                    // Unlike a send that no segment producer had, it fails the waiting ones too: they can
                    // include a later one that must not be stored before the application sends this one again.
                    failure = failedUpToCause;
                } else if (send.attempts < SEND_RETRY_MAX_ATTEMPTS) {
                    sends.inFlight--;
                    send.attempts++;
                    send.state = SEND_PARKED;
                    sends.parked.add(send);
                    // The message stays with this layer until it is re-sent.
                    reholdPayloadShare(send);
                    parkedInHold++;
                    sendsParkedOrHeld.incrementAndGet();
                    parked = true;
                }
                // One that isn't parked stays in flight until it has failed below: the segment must not
                // retire, and release the sends behind it, before that.
                if (!sends.retiring) {
                    // The layout still has the segment: a layout that dropped it while this send
                    // was in flight would have started its retirement.
                    startRetiring(segmentId, sends, activeSegments);
                    startedRetiring = sends;
                }
            }
        }
        if (shuttingDown) {
            finish(send, null, ex);
            // Closing the client does not close this producer: fail what waits for a layout here.
            failWaitingSends();
            return;
        }
        if (parked) {
            log.debug().attr("segmentId", segmentId).attr("attempt", send.attempts)
                    .log("Target segment gone, re-sending in order after layout update");
        } else {
            failWithWaitingSends(send, failure);
        }
        if (startedRetiring != null) {
            scheduleRetirementCheck(segmentId, startedRetiring, 1);
        }
        scheduleRelease();
    }

    private void scheduleRelease() {
        if (!releaseScheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            dispatchExecutor.execute(this::releaseSends);
        } catch (RejectedExecutionException e) {
            // The client is closing and its executors are gone: nothing will release the waiting sends.
            releaseScheduled.set(false);
            failWaitingSends();
        }
    }

    /**
     * No new layout is coming once this producer or its client is closing: fail the sends waiting
     * for one, parked or held. Closing the client does not close this producer, so besides
     * {@link #closeAsync}, every path that finds the client closing calls this. Idempotent. The sends
     * still in flight fail as their segment producers close.
     */
    private void failWaitingSends() {
        List<PendingSend<T>> waiting = new ArrayList<>();
        synchronized (orderLock) {
            waiting.addAll(heldSends);
            heldSends.clear();
            for (var sends : segmentSends.values()) {
                waiting.addAll(sends.parked);
                sends.parked.clear();
            }
            for (var send : waiting) {
                send.state = SEND_UNTRACKED;
                send.segmentId = -1;
            }
            clearHold();
        }
        for (var send : waiting) {
            finish(send, null, new PulsarClientException.AlreadyClosedException("Producer already closed"));
        }
    }

    /**
     * Re-send the parked sends of the segments that have retired, in call order, and once no segment is
     * retiring any more, the held sends. If the application sets sequence IDs, the parked sends wait
     * for that too, and leave together with the held ones, all in call order. A segment has retired
     * when none of its sends is in flight and the layout has dropped it, or all its parked sends
     * have ended. Runs on the dispatch executor, one at a time, and dispatches outside
     * {@link #orderLock}: a send failing right away re-enters it.
     *
     * <p>A batch stops when a new layout is applied while it is dispatched: the rest of the batch
     * would be routed by it, possibly to the successors of a segment its first sends went to. The
     * rest goes back to the head of the held sends: it is older than all of them, and newer than what
     * was dispatched. A send of the batch failing on a segment that is gone while the layout stays
     * does not stop it: the rest goes to the same segments, where any that fail are parked too and
     * re-sent in call order.
     */
    private void releaseSends() {
        synchronized (releaseLock) {
            releaseScheduled.set(false);
            if (isShuttingDown()) {
                failWaitingSends();
                return;
            }
            while (true) {
                List<PendingSend<T>> batch = new ArrayList<>();
                long batchLayout;
                boolean parkedBatch;
                synchronized (orderLock) {
                    if (!holdingSends) {
                        return;
                    }
                    batchLayout = layoutChanges;
                    if (sequenceIdsSet && segmentSends.entrySet().stream()
                            .anyMatch(entry -> entry.getValue().retiring && !hasRetired(entry))) {
                        return;
                    }
                    boolean retiring = false;
                    var it = segmentSends.entrySet().iterator();
                    while (it.hasNext()) {
                        var entry = it.next();
                        SegmentSends<T> sends = entry.getValue();
                        if (!sends.retiring) {
                            continue;
                        }
                        if (hasRetired(entry)) {
                            batch.addAll(sends.parked);
                            it.remove();
                        } else {
                            retiring = true;
                        }
                    }
                    parkedBatch = !batch.isEmpty();
                    if (parkedBatch && sequenceIdsSet) {
                        // Every segment has retired: the held ones go with them.
                        batch.addAll(heldSends);
                        heldSends.clear();
                    }
                    if (!parkedBatch) {
                        if (retiring) {
                            return;
                        }
                        if (heldSends.isEmpty()) {
                            clearHold();
                            return;
                        }
                        batch.addAll(heldSends);
                        heldSends.clear();
                    }
                    for (var send : batch) {
                        send.state = SEND_UNTRACKED;
                        send.segmentId = -1;
                    }
                }
                // Retired segments of a merge interleave: restore the call order. The order of a send is
                // set before it is dispatched and never changes.
                batch.sort(CALL_ORDER);
                for (int i = 0; i < batch.size(); i++) {
                    if (!dispatchSend(batch.get(i), batchLayout)) {
                        boolean closing;
                        // An earlier send that failed meanwhile couldn't find those of the batch.
                        List<PendingSend<T>> upToFailed = new ArrayList<>();
                        synchronized (orderLock) {
                            // failWaitingSends fails the held sends under the lock after closing.
                            closing = isShuttingDown();
                            if (!closing) {
                                for (int j = batch.size() - 1; j >= i; j--) {
                                    var send = batch.get(j);
                                    if (send.finished.get()) {
                                        continue;
                                    }
                                    if (sequenceIdsSet && send.order <= failedUpTo) {
                                        upToFailed.add(0, send);
                                    } else {
                                        send.state = SEND_HELD;
                                        heldSends.addFirst(send);
                                    }
                                }
                            }
                        }
                        if (closing) {
                            for (int j = i; j < batch.size(); j++) {
                                finish(batch.get(j), null,
                                        new PulsarClientException.AlreadyClosedException("Producer already closed"));
                            }
                            failWaitingSends();
                            return;
                        }
                        upToFailed.forEach(this::failIfUpToFailed);
                        break;
                    }
                }
            }
        }
    }

    /** Whether a retiring segment is done: see {@link #releaseSends}. Called under {@link #orderLock}. */
    private boolean hasRetired(Map.Entry<Long, SegmentSends<T>> segment) {
        SegmentSends<T> sends = segment.getValue();
        return sends.inFlight == 0 && (!isActive(segment.getKey()) || sends.parked.isEmpty());
    }

    /**
     * Bound waiting for a layout independently of the logical send timeout. In particular, zero
     * disables that timeout, not segment-gone retry exhaustion. Each check is bounded and the last
     * underlying segment error is retained. The JDK delayed executor also runs after client shutdown,
     * unlike tasks queued on a client executor that shutdownNow can discard.
     */
    private void scheduleRetirementCheck(long segmentId, SegmentSends<T> retiring, int check) {
        retirementCheckExecutor.apply(Math.min(100L * check, SEND_RETRY_MAX_BACKOFF_MS))
                .execute(() -> checkRetirement(segmentId, retiring, check));
    }

    @VisibleForTesting
    void checkRetirement(long segmentId, int check) {
        SegmentSends<T> retiring;
        synchronized (orderLock) {
            retiring = segmentSends.get(segmentId);
        }
        if (retiring != null) {
            checkRetirement(segmentId, retiring, check);
        }
    }

    private void checkRetirement(long segmentId, SegmentSends<T> retiring, int check) {
        if (isShuttingDown()) {
            failWaitingSends();
            return;
        }
        List<PendingSend<T>> expired = List.of();
        PendingSend<T> first = null;
        boolean recheck = false;
        synchronized (orderLock) {
            // A send's deadline may end an earlier retirement while the same stale segment is
            // still active. Its old checks must not shorten a later send's recovery budget.
            if (segmentSends.get(segmentId) != retiring || !retiring.retiring || !isActive(segmentId)) {
                return;
            }
            if (check < SEND_RETRY_MAX_ATTEMPTS || retiring.inFlight > 0) {
                recheck = true;
            } else if (sequenceIdsSet && !retiring.parked.isEmpty()) {
                first = retiring.parked.get(0);
            } else {
                expired = new ArrayList<>(retiring.parked);
                retiring.parked.clear();
                for (var send : expired) {
                    send.state = SEND_UNTRACKED;
                    send.segmentId = -1;
                }
                segmentSends.remove(segmentId);
            }
        }
        if (recheck) {
            scheduleRetirementCheck(segmentId, retiring, check + 1);
            return;
        }
        if (first != null) {
            // Unless a layout has released it since. The other parked ones fail with it, and the segment has
            // retired once they are untracked.
            failWithWaitingSends(first, first.lastFailure, retiring);
            // Ends at once if the segment has retired. If another thread was just failing this send alone, as
            // before the first sequence ID was set, others can still be parked.
            scheduleRetirementCheck(segmentId, retiring, check);
        }
        for (var send : expired) {
            finish(send, null, send.lastFailure);
        }
        scheduleRelease();
    }

    /** Test hook: how many async sends wait to be re-sent or dispatched, parked or held. */
    @VisibleForTesting
    int waitingSendCount() {
        synchronized (orderLock) {
            int waiting = heldSends.size();
            for (var sends : segmentSends.values()) {
                waiting += sends.parked.size();
            }
            return waiting;
        }
    }

    /** Test hook: how many async sends are in flight to a segment. */
    @VisibleForTesting
    int inFlightSendCount() {
        synchronized (orderLock) {
            int inFlight = 0;
            for (var sends : segmentSends.values()) {
                inFlight += sends.inFlight;
            }
            return inFlight;
        }
    }

    /**
     * Start retiring a segment, whose keys are those it owns in {@code layout}: hold the new sends
     * of those keys. Called under {@link #orderLock}.
     */
    private void startRetiring(long segmentId, SegmentSends<T> sends, List<ActiveSegment> layout) {
        sends.retiring = true;
        boolean inLayout = layout.stream().anyMatch(segment -> segment.segmentId() == segmentId);
        // Without the layout it was active in, its keys are unknown: hold the sends of every key.
        holdScopes.add(new HoldScope(segmentId, inLayout ? layout : null));
        if (!inLayout || SegmentRouter.allLegacy(layout)) {
            holdAllHashes();
        } else {
            for (var segment : layout) {
                if (segment.segmentId() == segmentId) {
                    holdHashes(segment.hashRange());
                }
            }
        }
        if (!holdingSends) {
            holdingSends = true;
            log.debug().attr("segmentId", segmentId)
                    .log("Segment retiring: holding the async sends of its keys");
        }
    }

    /** Stop holding sends, once none is held or parked. Called under {@link #orderLock}. */
    private void clearHold() {
        if (holdingSends) {
            log.debug().attr("parked", parkedInHold).attr("held", heldInHold)
                    .log("Retired segments done: no longer holding async sends");
        }
        holdingSends = false;
        holdScopes.clear();
        heldHashes = new BitSet();
        parkedInHold = 0;
        heldInHold = 0;
    }

    /**
     * Extend {@link #heldHashes} by the segments of a new layout that overlap them. Called under
     * {@link #orderLock}, together with the switch to the layout.
     */
    private void extendHeldHashes(List<ActiveSegment> layout) {
        if (SegmentRouter.allLegacy(layout)) {
            holdAllHashes();
            return;
        }
        for (var segment : layout) {
            HashRange range = segment.hashRange();
            int held = heldHashes.nextSetBit(range.start());
            if (held >= 0 && held <= range.end()) {
                holdHashes(range);
            }
        }
    }

    private void holdHashes(HashRange range) {
        heldHashes.set(range.start(), range.end() + 1);
    }

    /** For a synthetic layout, which doesn't route by its hash ranges, or an unknown one. */
    private void holdAllHashes() {
        holdHashes(HashRange.full());
    }

    /**
     * Whether a new send is held while sends are: whether one of {@link #holdScopes} owns its key, or
     * {@link #heldHashes} has its hash if the application sets sequence IDs. Sends with neither a key nor
     * such an ID have no order to keep. Called under {@link #orderLock}.
     */
    private boolean isHeld(PendingSend<T> send) {
        String key = send.key;
        if (sequenceIdsSet) {
            if (key == null && send.sequenceId == null) {
                return false;
            }
            return heldHashes.get(key != null ? SegmentRouter.hash(key)
                    : SegmentRouter.sequenceIdHash(send.sequenceId));
        }
        if (key == null) {
            return false;
        }
        for (var scope : holdScopes) {
            if (scope.layout() == null) {
                return true;
            }
            try {
                if (router.route(key, scope.layout()) == scope.segmentId()) {
                    return true;
                }
            } catch (IllegalStateException e) {
                // Not routable in that layout, which does not happen for a layout that was applied:
                // hold the send rather than risk its order.
                return true;
            }
        }
        return false;
    }

    private boolean isActive(long segmentId) {
        for (var segment : activeSegments) {
            if (segment.segmentId() == segmentId) {
                return true;
            }
        }
        return false;
    }

    /** Drop a finished async send from the ordering state. */
    private void untrack(PendingSend<T> send) {
        boolean release = false;
        synchronized (orderLock) {
            switch (send.state) {
                case SEND_IN_FLIGHT -> {
                    SegmentSends<T> sends = segmentSends.get(send.segmentId);
                    sends.inFlight--;
                    release = sends.retiring;
                    if (sends.isIdle() && !isActive(send.segmentId)) {
                        segmentSends.remove(send.segmentId);
                    }
                }
                case SEND_PARKED -> {
                    SegmentSends<T> sends = segmentSends.get(send.segmentId);
                    sends.parked.remove(send);
                    release = true;
                }
                case SEND_HELD -> {
                    heldSends.remove(send);
                    release = true;
                }
                default -> {
                }
            }
            send.state = SEND_UNTRACKED;
            send.segmentId = -1;
        }
        if (release) {
            scheduleRelease();
        }
    }

    /**
     * This layer's terminal event for a send, whatever the caller did with its future in
     * the meantime: give the reservation back first, then complete the caller's future last, so
     * that the budget is already available to whatever the caller chained on it.
     *
     * <p>The caller's continuations run where the future is completed. That is fine on the IO
     * thread that received the result, where a send from them fails fast rather than waits (see
     * {@link #admit}), and nowhere else: not on the dispatch thread, which has the next links
     * queued behind it, nor on the timer or the thread closing the producer. A result delivered
     * inside the dispatch link, whether a failure raised in {@code sendAsync} or an acknowledgement
     * that beat the callback registration, is on the dispatch thread. Those complete on
     * {@link #completionExecutor}, unless this producer or the client is closing: then they complete
     * in place, as nothing may be left queued on an executor the client is about to shut down. An
     * accepted task retains a separate completion owner so close can deliver its original result if
     * client shutdown discards the task, without repeating this send's cleanup.
     *
     * <p>A synchronous caller waits on a separate, private result, completed in place after cleanup.
     * It must not depend on a completion executor whose thread may itself be that blocking caller.
     * The waiting caller completes the tracked future before returning, keeping any flush
     * continuations off the dispatch and timer threads without relying on a queued completion.
     * A failure is delivered as the V5 exception of its error category, whichever path failed the send.
     */
    private void finish(PendingSend<T> send, MessageId messageId, Throwable sendFailure) {
        if (send.finished.compareAndSet(false, true)) {
            settle(send, messageId, sendFailure);
        }
    }

    /** The rest of {@link #finish}, for the caller that has set {@link PendingSend#finished}. */
    private void settle(PendingSend<T> send, MessageId messageId, Throwable sendFailure) {
        Timeout timeout = send.timeout.getAndSet(null);
        if (timeout != null) {
            timeout.cancel();
        }
        QueuedDispatch<T> queued = send.queuedDispatch.getAndSet(null);
        if (queued != null) {
            queued.cancel();
        }
        Throwable failure = sendFailure != null ? V5ExceptionMappings.toV5Exception(sendFailure) : null;
        untrack(send);
        releaseAll(send);
        if (send.synchronousResult != null) {
            complete(send.synchronousResult, messageId, failure);
            return;
        }
        CompletableFuture<MessageId> result = send.userFuture;
        CompletableFuture<MessageId> settled = send.settled;
        if (settled == null && result.isDone()) {
            // Completed by the caller (cancelled, timed out): nothing left to deliver.
            return;
        }
        boolean offload = send.dispatching || (failure != null && !isEventLoopThread());
        if (!offload || isShuttingDown()) {
            // In place: the result arrived on an IO thread, or this producer or the client is
            // closing. The client's executors are shut down with it, with shutdownNow(), which drops
            // whatever is still queued: a completion handed to the executor now could be lost and the
            // caller's future never complete. Closing the client closes this producer first, so a
            // completion queued while this producer closes could be lost the same way. Once the
            // executors are gone, the same happens below.
            complete(settled, result, messageId, failure);
            return;
        }
        SendCompletion completion = new SendCompletion(settled, result, messageId, failure);
        // Register before submission: execute() may accept a task just as close starts, and even
        // before execute() returns. Recheck closing after registration so close's snapshot cannot
        // miss a result that we then leave dependent on the executor.
        pendingCompletions.add(completion);
        if (isShuttingDown()) {
            deliverCompletion(completion);
            return;
        }
        try {
            completionExecutor.execute(() -> deliverCompletion(completion));
        } catch (RejectedExecutionException e) {
            // The client is shutting down and its executors are gone: complete in place.
            deliverCompletion(completion);
        }
    }

    private void deliverCompletion(SendCompletion completion) {
        try {
            // CompletableFuture publishes the result exactly once. Do not claim/remove our owner
            // before publication: close must be able to help a task paused immediately before it.
            complete(completion.settled(), completion.future(), completion.messageId(), completion.failure());
        } finally {
            pendingCompletions.remove(completion);
        }
    }

    /** Both get the actual result: the caller can have completed {@code future} with another one. */
    private static void complete(CompletableFuture<MessageId> settled, CompletableFuture<MessageId> future,
                                 MessageId messageId, Throwable failure) {
        if (settled != null) {
            complete(settled, messageId, failure);
        }
        complete(future, messageId, failure);
    }

    private static void complete(CompletableFuture<MessageId> future, MessageId messageId, Throwable failure) {
        if (failure == null) {
            future.complete(messageId);
        } else {
            future.completeExceptionally(failure);
        }
    }

    /**
     * A caller that completed the future on its own (cancelled it, or timed it out) is no longer
     * waiting for the send: drop it, and give the reservation back. Not with a sequence ID set by the
     * application, which may send it again: that needs this one to be stored in its place, before the
     * later ones, as a v4 producer does.
     */
    private boolean abandonIfDone(PendingSend<T> send) {
        if (send.finished.get()) {
            return true;
        }
        if (!send.userFuture.isDone() || send.sequenceId != null) {
            return false;
        }
        finish(send, null, null);
        return true;
    }

    /**
     * Append a dispatch step to the per-segment removable queue. The head first waits for the
     * segment producer, then invokes each {@code dispatchOp} outside the queue lock, in call order.
     * A physical send can invoke user/crypto code, so pending steps remain removable even after
     * producer creation, without retaining a future link per expired send behind a blocked handoff.
     * If the chain itself fails (e.g., segment producer creation failed),
     * {@code onCreateFailure} is invoked so the caller can retry (when the segment
     * is merely gone) or fail the user-visible future.
     */
    private void appendToDispatchChain(long segmentId, QueuedDispatch<T> queued,
                                       Consumer<org.apache.pulsar.client.api.Producer<T>> dispatchOp,
                                       Consumer<Throwable> onCreateFailure) {
        PendingDispatch<T> start = null;
        CompletableFuture<org.apache.pulsar.client.api.Producer<T>> failedPrevious = null;
        boolean warmStart = false;
        boolean closing = false;
        synchronized (dispatchLock) {
            if (!closed) {
                PendingDispatch<T> pending = pendingDispatches.get(segmentId);
                if (pending == null) {
                    var previous = dispatchChains.get(segmentId);
                    if (previous != null && previous.isCompletedExceptionally()) {
                        failedPrevious = previous;
                    }
                    warmStart = previous != null;
                    pending = new PendingDispatch<>();
                    pendingDispatches.put(segmentId, pending);
                    // Reserve the head before releasing the lock, so close snapshots all dispatch
                    // work. A previous head leaves pendingDispatches only after its final physical
                    // handoff returned; a new head needs no dependency on that head's completion.
                    dispatchChains.put(segmentId, pending.head);
                    pendingChainHeads.add(pending);
                    PendingDispatch<T> created = pending;
                    pending.head.whenComplete((__, failure) -> {
                        pendingChainHeads.remove(created);
                        if (failure != null) {
                            failPendingDispatch(segmentId, created, failure);
                        }
                    });
                    start = pending;
                }
                DispatchWaiter<T> waiter = new DispatchWaiter<>(queued, dispatchOp, onCreateFailure);
                pending.waiters.add(waiter);
                PendingDispatch<T> waiting = pending;
                queued.removeOnCancellation(() -> {
                    synchronized (dispatchLock) {
                        waiting.waiters.remove(waiter);
                    }
                });
            } else {
                closing = true;
            }
        }
        if (closing) {
            onCreateFailure.accept(new PulsarClientException.AlreadyClosedException("Producer already closed"));
        }
        if (start != null) {
            if (failedPrevious != null) {
                // Keep a failed chain failed, including unexpected errors from a dispatch plugin.
                // This already-completed head invokes the callback outside dispatchLock.
                var next = start;
                failedPrevious.whenComplete((__, failure) -> next.head.completeExceptionally(failure));
            } else {
                startPendingDispatch(segmentId, start, warmStart);
            }
        }
    }

    private void startPendingDispatch(long segmentId, PendingDispatch<T> pending, boolean warmStart) {
        synchronized (dispatchLock) {
            if (pending.stopped || pending.head.isDone() || isShuttingDown()) {
                return;
            }
        }
        // Waiting sends live in the removable queue instead of a chain of future dependents that
        // would retain expired, uncharged nodes behind a blocked handoff.
        Consumer<org.apache.pulsar.client.api.Producer<T>> drain = producer -> {
            synchronized (dispatchLock) {
                if (!pending.stopped && !isShuttingDown()) {
                    // Close may fail an unstarted head, but must await a batch once it owns sends.
                    pending.running = true;
                }
            }
            while (true) {
                DispatchWaiter<T> waiter = null;
                boolean closing;
                synchronized (dispatchLock) {
                    closing = pending.stopped || isShuttingDown() || pending.head.isCompletedExceptionally();
                    if (!closing) {
                        var iterator = pending.waiters.iterator();
                        if (iterator.hasNext()) {
                            waiter = iterator.next();
                            iterator.remove();
                        } else {
                            // The previous dispatch returned before publishing an idle queue. A new
                            // head may start now without running ahead of any physical handoff here.
                            pendingDispatches.remove(segmentId, pending);
                        }
                    }
                }
                if (closing) {
                    pending.head.completeExceptionally(
                            new PulsarClientException.AlreadyClosedException("Producer already closed"));
                    return;
                }
                if (waiter == null) {
                    pending.head.complete(producer);
                    return;
                }
                try {
                    waiter.dispatch().accept(producer);
                } catch (Throwable failure) {
                    try {
                        waiter.failure().accept(failure);
                    } finally {
                        pending.head.completeExceptionally(failure);
                    }
                    return;
                }
            }
        };
        var creation = getOrCreateSegmentProducerAsync(segmentId);
        // Preserve warm dispatch on its caller while keeping a cold creation's burst off the IO
        // thread completing it. Both paths invoke physical/user/crypto code outside dispatchLock.
        var dispatched = warmStart && creation.isDone()
                ? creation.thenAccept(drain) : creation.thenAcceptAsync(drain, dispatchExecutor);
        dispatched.exceptionally(failure -> {
            if (creation.isCompletedExceptionally()) {
                // The creation failed: evict it before the failure reaches any send, so that a send
                // issued from a failure callback creates the segment producer anew instead of
                // finding the failed one cached. The eviction in getOrCreateSegmentProducerAsync
                // may still be pending, since dependents of a future run most recent first.
                segmentProducers.remove(segmentId, creation);
                // Let the next send start a new chain instead of keeping this chain failed.
                // The failed head stays tracked until it completes, as for a dropped chain.
                synchronized (dispatchLock) {
                    if (dispatchChains.remove(segmentId, pending.head)) {
                        droppedChainTails.add(pending.head);
                        pending.head.whenComplete((__, ___) -> droppedChainTails.remove(pending.head));
                    }
                }
            }
            pending.head.completeExceptionally(failure);
            return null;
        });
    }

    private void failPendingDispatch(long segmentId, PendingDispatch<T> pending, Throwable failure) {
        List<DispatchWaiter<T>> waiters;
        List<PendingSend<T>> failed = List.of();
        if (sequenceIdsSet && !isSegmentGoneError(failure)) {
            // Before a new queue can start and hand over sends that were called after these.
            synchronized (dispatchLock) {
                waiters = new ArrayList<>(pending.waiters);
            }
            for (var waiter : waiters) {
                PendingSend<T> send = waiter.queued().send.get();
                // One that an earlier failure covers fails alone below: see failIfUpToFailed.
                if (send != null && failed.isEmpty() && !isUpToFailed(send)) {
                    failed = claimWithWaitingSends(send, failure, null);
                }
            }
        }
        synchronized (dispatchLock) {
            pendingDispatches.remove(segmentId, pending);
            waiters = new ArrayList<>(pending.waiters);
            pending.waiters.clear();
        }
        for (var waiter : waiters) {
            waiter.failure().accept(failure);
        }
        for (var send : failed) {
            settle(send, null, failure);
        }
    }

    @VisibleForTesting
    int queuedDispatchCount() {
        synchronized (dispatchLock) {
            return pendingDispatches.values().stream().mapToInt(pending -> pending.waiters.size()).sum();
        }
    }

    /** Drop the dispatch chain of a segment the layout dropped, keeping its tail until it completes. */
    private void dropDispatchChain(long segmentId) {
        synchronized (dispatchLock) {
            var tail = dispatchChains.remove(segmentId);
            if (tail != null && !tail.isDone()) {
                droppedChainTails.add(tail);
                tail.whenComplete((__, ___) -> droppedChainTails.remove(tail));
            }
        }
    }

    private org.apache.pulsar.client.api.TypedMessageBuilder<T> buildV4Message(
            org.apache.pulsar.client.api.Producer<T> producer, PendingSend<T> send) {

        org.apache.pulsar.client.api.transaction.Transaction v4Txn = TransactionV5.unwrap(send.txn);
        var msgBuilder = v4Txn != null ? producer.newMessage(v4Txn) : producer.newMessage();
        if (send.encoded != null) {
            ((TypedMessageBuilderImpl<T>) msgBuilder).encodedValue(send.encoded);
        } else {
            msgBuilder.value(send.value);
        }

        if (send.key != null) {
            msgBuilder.key(send.key);
        }
        if (send.properties != null && !send.properties.isEmpty()) {
            msgBuilder.properties(send.properties);
        }
        if (send.eventTime != null) {
            msgBuilder.eventTime(send.eventTime.toEpochMilli());
        }
        if (send.sequenceId != null) {
            msgBuilder.sequenceId(send.sequenceId);
        }
        if (send.deliverAfter != null) {
            msgBuilder.deliverAfter(send.deliverAfter.toMillis(), TimeUnit.MILLISECONDS);
        }
        if (send.deliverAt != null) {
            msgBuilder.deliverAt(send.deliverAt.toEpochMilli());
        }
        if (send.replicationClusters != null) {
            msgBuilder.replicationClusters(send.replicationClusters);
        }

        return msgBuilder;
    }

    /**
     * Flush all in-flight sends. The tracked futures of a send complete
     * on broker ack (see {@link #inFlightSends}), so awaiting them is exactly the "all sends so far have
     * landed" guarantee flush() owes the caller. Snapshotting the set means
     * sends issued *after* this call aren't waited on (matches v4 contract).
     */
    CompletableFuture<Void> flushAsync() {
        var pending = inFlightSends.toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(pending);
    }

    /**
     * Close the producer: deliver terminal results still queued on the completion executor, fail the
     * sends waiting for a layout and those behind a dispatch chain head that is still pending, close
     * the segment producers, and wait for the sends on the dispatch chains to be handed to them,
     * which fails them as the segment producers are closed.
     *
     * <p>Nothing this waits for depends on the client's executors or on a segment producer still
     * being created: the client closes its producers first and then shuts its executors down, which
     * drops their queued tasks, and a segment producer waiting for exclusive access may never be
     * created. A segment producer still being created is closed once it is, without waiting for it;
     * closing the client closes it right away. The producer stays registered with the client until
     * this completes, so that closing the client waits for it too. Idempotent.
     */
    CompletableFuture<Void> closeAsync() {
        CompletableFuture<Void> existing = closeFuture.get();
        if (existing != null) {
            return existing;
        }
        closed = true;
        // Complete accepted tasks before claiming the close future. A terminal-result callback can
        // itself close this producer: it must be able to start that close instead of awaiting the
        // same future whose owner is still running its callback here. Concurrent drainers can help
        // publish a result; CompletableFuture.complete makes their deliveries exactly once.
        for (var completion : pendingCompletions.toArray(SendCompletion[]::new)) {
            deliverCompletion(completion);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        if (!closeFuture.compareAndSet(null, result)) {
            return closeFuture.get();
        }
        dagWatch.close();

        // No new layout is coming: fail the sends waiting for one. The sends in flight fail as their
        // segment producers close below.
        failWaitingSends();

        List<CompletableFuture<?>> futures = new ArrayList<>();
        for (var future : segmentProducers.values()) {
            // If creation failed, there's nothing to close — swallow so a single bad
            // segment doesn't fail the overall close.
            var segmentClosed = future.thenCompose(future::closeProducer).exceptionally(__ -> null);
            if (future.isDone()) {
                futures.add(segmentClosed);
            }
        }
        // Collected after closing is visible, under the lock: no chain is started or link appended
        // after this.
        List<PendingDispatch<T>> heads = new ArrayList<>();
        synchronized (dispatchLock) {
            for (var pending : pendingChainHeads) {
                if (!pending.running) {
                    // Claim under the same lock as the drainer: no selected head can start a batch
                    // between this snapshot and the exceptional completion outside the lock.
                    pending.stopped = true;
                    heads.add(pending);
                }
            }
            for (var tail : dispatchChains.values()) {
                futures.add(tail.handle((__, ___) -> null));
            }
            for (var tail : droppedChainTails) {
                futures.add(tail.handle((__, ___) -> null));
            }
        }
        // Outside the lock: the sends behind the heads fail in place, and the caller's code chained
        // on them runs here.
        for (var head : heads) {
            head.head.completeExceptionally(
                    new PulsarClientException.AlreadyClosedException("Producer already closed"));
        }
        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .whenComplete((__, ___) -> {
                    segmentProducers.clear();
                    dispatchChains.clear();
                    client.deregisterProducer(this);
                    result.complete(null);
                });
        return result;
    }

    // --- Layout change handling ---

    @Override
    public void onLayoutChange(ClientSegmentLayout newLayout, ClientSegmentLayout oldLayout) {
        applyLayout(newLayout);
        // After a layout update under an exclusive access mode, we want to claim any
        // newly-introduced segments eagerly so the exclusivity guarantee covers the
        // whole topic, not just segments hit by the next send. Best-effort: this runs
        // off the DagWatchClient callback and any failure is logged; the next send to
        // that segment will surface the error via the normal PulsarClientException
        // path. (The initial-create path uses {@link #eagerAttachInitialAsync} for
        // strict claim.)
        if (requiresExclusiveAttach() && oldLayout != null) {
            CompletableFuture.runAsync(() -> {
                for (var seg : newLayout.activeSegments()) {
                    if (segmentProducers.containsKey(seg.segmentId())) {
                        continue;
                    }
                    try {
                        getOrCreateSegmentProducer(seg.segmentId());
                    } catch (PulsarClientException e) {
                        log.warn().attr("segmentId", seg.segmentId())
                                .exceptionMessage(e)
                                .log("Eager exclusive attach failed; will retry on next send");
                    }
                }
            }, client.v4Client().getInternalExecutorService());
        }
    }

    private void applyLayout(ClientSegmentLayout layout) {
        // Determine which segments are new and which are gone
        Set<Long> newSegmentIds = ConcurrentHashMap.newKeySet();
        for (var seg : layout.activeSegments()) {
            newSegmentIds.add(seg.segmentId());
        }

        // A segment the layout drops while sends are pending on it retires: new sends are held
        // until those are resolved and the failed ones re-sent (see dispatchSend). Done together
        // with the switch to the new layout, so no send is routed by it before the hold is on.
        boolean holding;
        // Retiring segments that the last layout had dropped and this one has again, as after an older layout
        // that arrived late. No layout may drop them soon, so their wait needs its own end. Their sends aren't
        // re-sent to them: the producers that refused them may still have others queued.
        Map<Long, SegmentSends<T>> returned = new HashMap<>();
        synchronized (orderLock) {
            var it = segmentSends.entrySet().iterator();
            while (it.hasNext()) {
                var entry = it.next();
                SegmentSends<T> sends = entry.getValue();
                if (newSegmentIds.contains(entry.getKey())) {
                    if (sends.retiring && !isActive(entry.getKey())) {
                        returned.put(entry.getKey(), sends);
                    }
                    continue;
                }
                if (sends.retiring) {
                    continue;
                }
                if (sends.isIdle()) {
                    it.remove();
                } else {
                    startRetiring(entry.getKey(), sends, activeSegments);
                }
            }
            this.activeSegments = layout.activeSegments();
            layoutChanges++;
            holding = holdingSends;
            if (holding) {
                extendHeldHashes(activeSegments);
            }
        }
        returned.forEach((segmentId, sends) -> scheduleRetirementCheck(segmentId, sends, 1));
        if (holding) {
            scheduleRelease();
        }

        // Close producers for segments that are no longer active
        for (var entry : segmentProducers.entrySet()) {
            if (!newSegmentIds.contains(entry.getKey())) {
                log.info().attr("segmentId", entry.getKey())
                        .log("Closing producer for sealed segment");
                var producerFuture = entry.getValue();
                producerFuture
                        .thenCompose(producerFuture::closeProducer)
                        .whenComplete((__, ex) -> {
                            // A producer whose creation failed, the segment having been sealed
                            // before it attached, has nothing to close.
                            if (ex != null && !producerFuture.isCompletedExceptionally()) {
                                log.warn().attr("segmentId", entry.getKey())
                                        .exceptionMessage(ex).log("Error closing producer for segment");
                            }
                        });
                segmentProducers.remove(entry.getKey());
                dropDispatchChain(entry.getKey());
            }
        }

        log.info().attr("epoch", layout.epoch())
                .attr("activeSegments", newSegmentIds).log("Layout applied");
    }

    /**
     * Strict variant of the eager attach used at initial create time: surfaces any
     * exclusivity failure as a {@link PulsarClientException} so {@code create()} fails
     * up front instead of silently deferring the collision to first send.
     */
    CompletableFuture<Void> eagerAttachInitialAsync() {
        if (!requiresExclusiveAttach()) {
            return CompletableFuture.completedFuture(null);
        }
        return CompletableFuture.runAsync(() -> {
            for (var seg : activeSegments) {
                try {
                    getOrCreateSegmentProducer(seg.segmentId());
                } catch (PulsarClientException e) {
                    throw new CompletionException(e);
                }
            }
        }, client.v4Client().getInternalExecutorService());
    }

    private boolean requiresExclusiveAttach() {
        ProducerAccessMode mode = producerConf.getAccessMode();
        return mode == ProducerAccessMode.Exclusive
                || mode == ProducerAccessMode.ExclusiveWithFencing
                || mode == ProducerAccessMode.WaitForExclusive;
    }

    // --- Internal ---

    private long routeMessage(PendingSend<T> send) {
        List<ActiveSegment> segments = activeSegments;
        if (send.key != null) {
            return router.route(send.key, segments);
        } else if (send.sequenceId != null) {
            return router.routeSequenceId(send.sequenceId, segments);
        } else {
            return router.routeRoundRobin(segments);
        }
    }

    /**
     * Async accessor for the per-segment v4 producer. Returns a shared future so
     * concurrent send-on-cold-segment callers race-free funnel through a single
     * creation attempt — and so callers running on a netty IO thread (e.g. the
     * V5 DLQ dispatch off a v4 receive callback) can chain via {@code thenCompose}
     * instead of blocking on {@code .get()} (which would deadlock against the
     * segment producer's own lookup response, processed on the same IO thread).
     */
    private CompletableFuture<org.apache.pulsar.client.api.Producer<T>> getOrCreateSegmentProducerAsync(
            long segmentId) {
        boolean[] creating = new boolean[1];
        SegmentProducerFuture<T> future = segmentProducers.computeIfAbsent(segmentId, id -> {
            creating[0] = true;
            SegmentProducerFuture<T> created = new SegmentProducerFuture<>();
            // Find the segment and the URI to attach the per-segment v4 producer to.
            // Regular segments use the computed segment:// URI; legacy segments (synthetic
            // layouts wrapping an externally managed persistent:// topic) use that URI directly.
            ActiveSegment segment = null;
            for (var seg : activeSegments) {
                if (seg.segmentId() == id) {
                    segment = seg;
                    break;
                }
            }
            if (segment == null) {
                created.completeExceptionally(
                        new PulsarClientException("Segment " + id + " " + SEGMENT_NOT_ACTIVE));
                return created;
            }

            PulsarClientImpl v4Client = client.v4Client();
            // Clone the user-facing producer config so per-segment producers inherit
            // every builder knob (compression, batching, chunking, encryption,
            // initialSequenceId, accessMode, properties, ...) and not just the few
            // fields explicitly carried over.
            var segConf = producerConf.clone();
            segConf.setTopicName(segment.attachTopicName());
            // Sends are admitted against the client memory limit before they reach the segment
            // producer (see admit): it must only account for their bytes, never block on them.
            segConf.setMemoryLimitAdmittedUpstream(true);
            // Only legacy segments wrap a persistent:// topic that the regular-to-scalable
            // migration pre-check (PIP-475) inspects, so mark just those connections as
            // V5-managed — connections to real segment:// topics are never examined.
            if (segment.isLegacy()) {
                segConf.getProperties().put(
                        ScalableTopicConstants.V5_MANAGED_METADATA_KEY,
                        ScalableTopicConstants.V5_MANAGED_METADATA_VALUE);
            }
            if (producerConf.getProducerName() != null
                    && !producerConf.getProducerName().isEmpty()) {
                segConf.setProducerName(producerConf.getProducerName() + "-seg-" + id);
            }
            applyEntryBucketing(segConf, segment);
            segmentProducersCreated.incrementAndGet();
            v4Client.createSegmentProducerAsync(segConf, v4Schema).whenComplete((producer, failure) -> {
                if (failure != null) {
                    created.completeExceptionally(failure);
                } else {
                    // This direct completion guard also runs when the dispatch executor has stopped.
                    if (isShuttingDown()) {
                        created.closeProducer(producer);
                    }
                    created.complete(producer);
                    if (isShuttingDown()) {
                        created.closeProducer(producer);
                    }
                }
            });
            return created;
        });
        if (creating[0]) {
            // Do not cache a failed creation: evict it, so that the next attempt creates the segment
            // producer anew. This cannot run inside the mapping function above, where the creation
            // may already have failed, before the entry is inserted.
            future.whenComplete((__, failure) -> {
                if (failure != null) {
                    segmentProducers.remove(segmentId, future);
                }
            });
        }
        // Creation may complete inside computeIfAbsent, before map insertion. Either close sees
        // the inserted owner, or this post-insertion check closes it if close already took its snapshot.
        if (isShuttingDown()) {
            future.thenAccept(future::closeProducer);
        }
        return future;
    }

    /**
     * PIP-486: configure a per-segment producer's batching for entry-bucketing. End-to-end encryption
     * disables batching (an encrypted batch can't be reshaped if re-routed across a divergent layout);
     * otherwise, when batching is enabled, group the segment's batches by entry-bucket and stamp each
     * entry's effective entry-bucket hash range. A segment's bucketing is immutable for its life.
     *
     * <p>The stamp is written for every segment, including single-bucket ones (N = 1, e.g. the
     * legacy/synthetic layouts wrapping a regular {@code persistent://} topic): the effective hash
     * range is standalone metadata a consumer or a geo-replicator can use to check whether a batch
     * still lands cleanly in one bucket of a possibly-different target layout, independent of how any
     * single broker dispatches it.
     */
    static void applyEntryBucketing(ProducerConfigurationData segConf, ActiveSegment segment) {
        if (segConf.isEncryptionEnabled()) {
            segConf.setBatchingEnabled(false);
        } else if (segConf.isBatchingEnabled()) {
            segConf.setBatcherBuilder(new EntryBucketBatcherBuilder(segment.entryBucketSplits()));
        }
    }

    /**
     * Sync wrapper around {@link #getOrCreateSegmentProducerAsync}. Only safe to
     * call from user threads (never from a netty IO thread) since it blocks until
     * the segment producer is ready.
     */
    private org.apache.pulsar.client.api.Producer<T> getOrCreateSegmentProducer(long segmentId)
            throws PulsarClientException {
        try {
            return getOrCreateSegmentProducerAsync(segmentId).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulsarClientException("Interrupted while creating segment producer", e);
        } catch (ExecutionException e) {
            throw V5ExceptionMappings.toV5Exception(e);
        }
    }
}
