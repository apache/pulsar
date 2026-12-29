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

import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.DeadLetterProducerBuilderContext;
import org.apache.pulsar.client.api.DeadLetterProducerBuilderCustomizer;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.schema.AutoProduceBytesSchema;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * A {@link RetryOrDlqProducerProvider} implementation that holds a single pair of retry-letter and
 * dead-letter producers to be shared among all partition sub-consumers of the same subscription.
 *
 * <p>Lifecycle semantics:
 * <ul>
 *   <li>Producers are created lazily, on first access, using the same double-checked
 *       locking + backoff-on-failure logic as the historical per-consumer path.</li>
 *   <li>The producer builder customizer context is built using the <b>physical partition</b>
 *       topic name of the sub-consumer that triggered the first creation (or the subscription-level
 *       name when the sub-consumer itself is non-partitioned), matching the historical behavior.
 *       Sharing is therefore only enabled when no customizer is configured.</li>
 *   <li>{@link #close()} MUST be called by the owning {@link MultiTopicsConsumerImpl} when the
 *       subscription is being closed; sub-consumers must not close the shared producers.</li>
 * </ul>
 */
class SharedRetryOrDlqProducerProvider implements RetryOrDlqProducerProvider {

    private static final Logger log = Logger.get(SharedRetryOrDlqProducerProvider.class);

    private final PulsarClientImpl client;
    // Subscription-level topic name (non-partitioned). Used to synthesise the default retry/DLQ
    // topic names, which must be identical for every partition sub-consumer of the subscription.
    private final String subscriptionTopicName;
    private final String subscription;
    private final String consumerName;
    private final DeadLetterPolicy deadLetterPolicy;

    // Set to true after close() has started. Protects against sub-consumers that race with the
    // close path and might otherwise observe (and send on) an already-closed shared producer.
    private final AtomicBoolean closed = new AtomicBoolean(false);

    // Guards the lazy-initialization of the two shared producers. The hot path (producer already
    // created and healthy) stays lock-free via a volatile read.
    private final Object retryProducerInitLock = new Object();
    private final Object deadLetterProducerInitLock = new Object();
    // Guards close() so that concurrent callers all await the same underlying producer closes
    // instead of a later caller getting an immediately-completed future.
    private final Object closeLock = new Object();
    private CompletableFuture<Void> closeFuture;
    // Scheduled backoff tasks and their placeholder futures, updated under the corresponding init
    // lock so close() can cancel a pending backoff and complete the placeholder exceptionally
    // instead of waiting for the backoff to expire.
    private final AtomicReference<ScheduledFuture<?>> retryBackoffTask = new AtomicReference<>();
    private final AtomicReference<CompletableFuture<Producer<byte[]>>> retryBackoffPlaceholder =
            new AtomicReference<>();
    private final AtomicReference<ScheduledFuture<?>> deadLetterBackoffTask = new AtomicReference<>();
    private final AtomicReference<CompletableFuture<Producer<byte[]>>> deadLetterBackoffPlaceholder =
            new AtomicReference<>();

    private volatile CompletableFuture<Producer<byte[]>> retryLetterProducer;
    private final AtomicInteger retryLetterProducerFailureCount = new AtomicInteger();

    private volatile CompletableFuture<Producer<byte[]>> deadLetterProducer;
    private final AtomicInteger deadLetterProducerFailureCount = new AtomicInteger();

    // Expected schema (reference-equality) that all sub-consumers must share. The provider is
    // scoped to a single subscription on a single partitioned topic, where every partition
    // sub-consumer is cloned from the same source schema. Mismatches would indicate incorrect
    // wiring and are logged but not fatal (first-call wins).
    private volatile Schema<?> expectedSchema;

    SharedRetryOrDlqProducerProvider(PulsarClientImpl client,
                                     String subscriptionTopicName,
                                     String subscription,
                                     String consumerName,
                                     DeadLetterPolicy deadLetterPolicy) {
        this.client = client;
        this.subscriptionTopicName = subscriptionTopicName;
        this.subscription = subscription;
        this.consumerName = consumerName;
        this.deadLetterPolicy = deadLetterPolicy;
    }

    // Visible for testing.
    String getSubscriptionTopicNameForTesting() {
        return subscriptionTopicName;
    }

    // Visible for testing.
    DeadLetterPolicy getDeadLetterPolicyForTesting() {
        return deadLetterPolicy;
    }

    /**
     * Returns the currently published shared dead-letter producer instance, or {@code null} if no
     * producer has been created yet. Intended for tests that need to force the producer into a
     * terminal state (close / fenced) and observe the rebuild path.
     */
    @VisibleForTesting
    public Producer<byte[]> getDeadLetterProducerForTesting() {
        CompletableFuture<Producer<byte[]>> f = deadLetterProducer;
        return f == null ? null : f.getNow(null);
    }

    /**
     * Returns the currently published shared retry-letter producer instance, or {@code null} if no
     * producer has been created yet. Intended for tests that need to force the producer into a
     * terminal state (close / fenced) and observe the rebuild path.
     */
    @VisibleForTesting
    public Producer<byte[]> getRetryLetterProducerForTesting() {
        CompletableFuture<Producer<byte[]>> f = retryLetterProducer;
        return f == null ? null : f.getNow(null);
    }

    @Override
    public CompletableFuture<Producer<byte[]>> getOrCreateRetryLetterProducer(Schema<?> schemaForSubscription) {
        if (closed.get()) {
            return FutureUtil.failedFuture(new PulsarClientException.AlreadyClosedException(
                    "Shared retry letter producer provider has been closed"));
        }
        checkSchemaConsistency(schemaForSubscription);
        CompletableFuture<Producer<byte[]>> p = retryLetterProducer;
        // Hot path: stay lock-free when a future exists. Failed futures are rebuilt by the first
        // thread that observes the failure (see slow path below); concurrent callers simply await
        // the same in-flight retry attempt instead of each scheduling their own backoff task,
        // which would amplify the pressure on the retry topic broker.
        if (p != null && !isTerminal(p)) {
            return p;
        }
        synchronized (retryProducerInitLock) {
            // Re-check closed state under the init lock to prevent a race where close() runs
            // between the hot-path check above and acquiring the init lock -- without this guard
            // we would create a brand-new producer that would never be closed.
            if (closed.get()) {
                return FutureUtil.failedFuture(
                        new PulsarClientException.AlreadyClosedException(
                                "Shared retry letter producer provider has been closed"));
            }
            p = retryLetterProducer;
            if (p == null || isTerminal(p)) {
                if (p != null) {
                    // The previously shared producer was fenced / terminated by the broker. Sharing
                    // widens the impact of a stale producer from one partition to the whole topic, so
                    // drop the slot and create a replacement rather than handing the dead producer
                    // to every partition forever.
                    log.warn().attr("retryLetterTopic", deadLetterPolicy.getRetryLetterTopic())
                            .log("Shared retry letter producer became terminal; replacing it");
                }
                p = createRetryLetterProducerLocked(schemaForSubscription);
                retryLetterProducer = p;
                hookRetryLetterProducerFailureRebuild(p, schemaForSubscription);
            }
            return p;
        }
    }

    /**
     * Returns whether a completed producer future holds a producer that can no longer be used
     * (closed, fenced or terminated). Such a future must be replaced rather than returned, since a
     * single shared producer now backs every partition of the subscription.
     */
    private static boolean isTerminal(CompletableFuture<Producer<byte[]>> future) {
        if (future.isCompletedExceptionally() || future.isCancelled()) {
            // A failed future is already handled by the rebuild hook; treat it as needing a rebuild
            // so a caller observing it before the hook runs does not get the dead future.
            return true;
        }
        Producer<byte[]> producer = future.getNow(null);
        // Both ProducerImpl (non-partitioned topic) and PartitionedProducerImpl (partitioned
        // retry/DLQ topic) extend ProducerBase, so checking ProducerBase covers both. Using
        // getState() directly instead of instanceof ProducerImpl ensures a fenced/closed
        // partitioned shared producer is also replaced rather than handed out forever.
        if (!(producer instanceof ProducerBase)) {
            return false;
        }
        HandlerState.State state = ((ProducerBase<?>) producer).getState();
        return state == HandlerState.State.Closed
                || state == HandlerState.State.Closing
                || state == HandlerState.State.Failed
                || state == HandlerState.State.Terminated
                || state == HandlerState.State.ProducerFenced;
    }

    private CompletableFuture<Producer<byte[]>> createRetryLetterProducerLocked(Schema<?> schemaForSubscription) {
        return createProducerWithBackOff(() -> {
            ProducerBuilder<byte[]> builder = client
                    .newProducer(Schema.AUTO_PRODUCE_BYTES(schemaForSubscription))
                    .topic(deadLetterPolicy.getRetryLetterTopic())
                    .enableBatching(false)
                    .enableChunking(true)
                    .blockIfQueueFull(false);
            // Sharing is disabled when a customizer is configured, so no customizer is applied here.
            // Keep the partitionName parameter only for signature symmetry with the DLQ path.
            customizeDeadLetterProducerBuilder(
                    deadLetterPolicy.getRetryLetterProducerBuilderCustomizer(),
                    deadLetterPolicy.getRetryLetterTopic(),
                    subscriptionTopicName, builder);
            CompletableFuture<Producer<byte[]>> newProducer = builder.createAsync();
            newProducer.whenComplete((producer, ex) -> {
                if (ex != null) {
                    log.error().attr("retryLetterTopic", deadLetterPolicy.getRetryLetterTopic())
                            .exception(ex)
                            .log("Failed to create shared retry letter producer");
                    retryLetterProducerFailureCount.incrementAndGet();
                } else {
                    retryLetterProducerFailureCount.set(0);
                }
            });
            return newProducer;
        }, retryLetterProducerFailureCount, () -> "shared retry letter producer (topic: "
                + deadLetterPolicy.getRetryLetterTopic() + ")",
                retryBackoffTask, retryBackoffPlaceholder);
    }

    /**
     * When the shared future finally completes exceptionally, drop it from the volatile slot so
     * that the next request from any sub-consumer will trigger a single, backoff-respecting
     * rebuild under the init lock -- instead of every concurrent caller re-entering the slow path
     * (as `isCompletedExceptionally()` on the hot path would have caused) and scheduling its own
     * backoff task, which multiplies the retry-topic broker pressure by the partition count.
     */
    private void hookRetryLetterProducerFailureRebuild(CompletableFuture<Producer<byte[]>> future,
                                                       Schema<?> schemaForSubscription) {
        future.whenComplete((producer, ex) -> {
            if (ex == null) {
                return;
            }
            synchronized (retryProducerInitLock) {
                if (retryLetterProducer == future) {
                    retryLetterProducer = null;
                }
            }
        });
    }

    @Override
    @SuppressWarnings("unchecked")
    public CompletableFuture<Producer<byte[]>> getOrCreateDeadLetterProducer(Schema<?> schemaForSubscription) {
        if (closed.get()) {
            return FutureUtil.failedFuture(new PulsarClientException.AlreadyClosedException(
                    "Shared dead letter producer provider has been closed"));
        }
        checkSchemaConsistency(schemaForSubscription);
        CompletableFuture<Producer<byte[]>> p = deadLetterProducer;
        if (p != null && !isTerminal(p)) {
            return p;
        }
        synchronized (deadLetterProducerInitLock) {
            // Re-check closed state under the init lock (same rationale as the retry path).
            if (closed.get()) {
                return FutureUtil.failedFuture(
                        new PulsarClientException.AlreadyClosedException(
                                "Shared dead letter producer provider has been closed"));
            }
            p = deadLetterProducer;
            if (p == null || isTerminal(p)) {
                if (p != null) {
                    log.warn().attr("deadLetterTopic", deadLetterPolicy.getDeadLetterTopic())
                            .log("Shared dead letter producer became terminal; replacing it");
                }
                p = createDeadLetterProducerLocked(schemaForSubscription);
                deadLetterProducer = p;
                hookDeadLetterProducerFailureRebuild(p);
            }
            return p;
        }
    }

    @SuppressWarnings("unchecked")
    private CompletableFuture<Producer<byte[]>> createDeadLetterProducerLocked(Schema<?> schemaForSubscription) {
        return createProducerWithBackOff(() -> {
            AutoProduceBytesSchema<byte[]> deadLetterProducerSchema =
                    (AutoProduceBytesSchema<byte[]>) Schema.AUTO_PRODUCE_BYTES(schemaForSubscription);
            deadLetterProducerSchema.setRequireSchemaValidation(false);
            ProducerBuilder<byte[]> builder =
                    ((ProducerBuilderImpl<byte[]>) client.newProducer(deadLetterProducerSchema))
                            .initialSubscriptionName(deadLetterPolicy.getInitialSubscriptionName())
                            .topic(deadLetterPolicy.getDeadLetterTopic())
                            .producerName(
                                    String.format("%s-%s-%s-%s-DLQ",
                                            subscriptionTopicName, subscription, consumerName,
                                            RandomStringUtils.insecure().nextAlphanumeric(5)))
                            .blockIfQueueFull(false)
                            .enableBatching(false)
                            .enableChunking(true);
            customizeDeadLetterProducerBuilder(
                    deadLetterPolicy.getDeadLetterProducerBuilderCustomizer(),
                    deadLetterPolicy.getDeadLetterTopic(),
                    subscriptionTopicName, builder);
            CompletableFuture<Producer<byte[]>> newProducer = builder.createAsync();
            newProducer.whenComplete((producer, ex) -> {
                if (ex != null) {
                    log.error().attr("deadLetterTopic", deadLetterPolicy.getDeadLetterTopic())
                            .exception(ex)
                            .log("Failed to create shared dead letter producer");
                    deadLetterProducerFailureCount.incrementAndGet();
                } else {
                    deadLetterProducerFailureCount.set(0);
                }
            });
            return newProducer;
        }, deadLetterProducerFailureCount, () -> "shared dead letter producer (topic: "
                + deadLetterPolicy.getDeadLetterTopic() + ")",
                deadLetterBackoffTask, deadLetterBackoffPlaceholder);
    }

    private void hookDeadLetterProducerFailureRebuild(CompletableFuture<Producer<byte[]>> future) {
        future.whenComplete((producer, ex) -> {
            if (ex == null) {
                return;
            }
            synchronized (deadLetterProducerInitLock) {
                if (deadLetterProducer == future) {
                    deadLetterProducer = null;
                }
            }
        });
    }

    /**
     * Build and apply the retry/DLQ producer builder customizer.
     *
     * <p>The customizer context receives the <b>physical partition topic name</b> ({@code partitionName})
     * as its input topic, exactly like the historical per-partition path, so that customizers that
     * derive the producer name / encryption settings from the partition suffix keep working after an
     * upgrade. Produce a separate builder per partition when a customizer is configured (see
     * {@link MultiTopicsConsumerImpl#installSharedRetryOrDlqProducerProviderIfNeeded}, which skips
     * sharing in that case).
     */
    private void customizeDeadLetterProducerBuilder(DeadLetterProducerBuilderCustomizer customizer,
                                                    String deadLetterOrRetryLetterTopic,
                                                    String partitionName,
                                                    ProducerBuilder<byte[]> builder) {
        if (customizer != null) {
            DeadLetterProducerBuilderContext context = new DeadLetterProducerBuilderContextImpl(
                    deadLetterOrRetryLetterTopic, partitionName, subscription, consumerName);
            customizer.customize(context, builder);
        }
    }

    private CompletableFuture<Producer<byte[]>> createProducerWithBackOff(
            Supplier<CompletableFuture<Producer<byte[]>>> producerSupplier, AtomicInteger failureCount,
            Supplier<String> logDescription,
            AtomicReference<ScheduledFuture<?>> backoffTaskHolder,
            AtomicReference<CompletableFuture<Producer<byte[]>>> backoffPlaceholderHolder) {
        int snapshot = failureCount.get();
        if (snapshot == 0) {
            backoffTaskHolder.set(null);
            backoffPlaceholderHolder.set(null);
            return producerSupplier.get();
        }
        Backoff backoff = Backoff.builder()
                .mandatoryStop(Duration.ofMillis(client.getConfiguration().getOperationTimeoutMs() * 2))
                .build();
        long backoffTimeMillis = 0;
        for (int i = 0; i < snapshot; i++) {
            backoffTimeMillis = backoff.next().toMillis();
        }
        CompletableFuture<Producer<byte[]>> newProducer = new CompletableFuture<>();
        backoffPlaceholderHolder.set(newProducer);
        ScheduledExecutorService executor =
                (ScheduledExecutorService) client.getScheduledExecutorProvider().getExecutor(this);
        log.info().attr("creating", logDescription.get())
                .attr("backoffTimeMillis", backoffTimeMillis)
                .log("Creating with backoff time of ms");
        ScheduledFuture<?> backoffTask = executor.schedule(() -> {
            // A close() may have run while we were waiting out the backoff. Check it here so we do
            // not run the customizer or connect a producer that nobody will ever reference again.
            if (closed.get()) {
                newProducer.completeExceptionally(new PulsarClientException.AlreadyClosedException(
                        "Shared retry/DLQ producer provider was closed while waiting for backoff"));
                return;
            }
            CompletableFuture<Producer<byte[]>> attempt;
            try {
                attempt = producerSupplier.get();
            } catch (Throwable t) {
                // A throwing supplier (typically a user customizer) must not leave the placeholder
                // future pending forever, otherwise every child waiting on it and close() hang.
                newProducer.completeExceptionally(t);
                return;
            }
            attempt.whenComplete((producer, ex) -> {
                if (ex == null && producer != null && closed.get()) {
                    // close() raced with this creation and may have already completed the
                    // placeholder exceptionally, so nobody will call closeAsync() on this producer.
                    producer.closeAsync().exceptionally(closeEx -> {
                        log.warn().exception(closeEx)
                                .log("Exception ignored in closing producer created during provider close");
                        return null;
                    });
                }
            });
            FutureUtil.completeAfter(newProducer, attempt);
        }, backoffTimeMillis, TimeUnit.MILLISECONDS);
        backoffTaskHolder.set(backoffTask);
        // close() may have run between the closed check above and scheduling the task (or while
        // assigning the task holder). Cancel and complete the placeholder immediately in that case.
        if (closed.get()) {
            backoffTask.cancel(false);
            newProducer.completeExceptionally(new PulsarClientException.AlreadyClosedException(
                    "Shared retry/DLQ producer provider was closed while waiting for backoff"));
        }
        return newProducer;
    }

    /**
     * Verify that every sub-consumer requesting a shared producer brings in the same schema
     * instance. All partition sub-consumers of a single subscription are cloned from the same
     * source schema (see {@link MultiTopicsConsumerImpl#createInternalConsumer}), so reference
     * equality is the correct check. A mismatch indicates incorrect wiring (e.g. mixing
     * subscriptions / topics in the same provider) and is logged at warn level; we do not fail
     * the call to avoid introducing a new failure mode compared to the historical per-consumer
     * behaviour.
     */
    private void checkSchemaConsistency(Schema<?> schemaForSubscription) {
        if (schemaForSubscription == null) {
            return;
        }
        Schema<?> current = expectedSchema;
        if (current == null) {
            // benign race: last writer wins; both writers see the same reference under normal flow.
            expectedSchema = schemaForSubscription;
            return;
        }
        if (current != schemaForSubscription) {
            // Downgraded to debug: Pattern-subscriptions and dynamically re-created sub-consumers
            // can legitimately pass semantically-equal-but-not-reference-equal schema instances.
            // Reference inequality is still a useful diagnostic signal but should not spam user logs.
            log.debug().attr("subscriptionTopicName", subscriptionTopicName)
                    .attr("subscription", subscription)
                    .log("Shared retry/DLQ producer provider received a different schema instance than the first "
                            + "caller; the first schema will continue to be used by the shared producers");
        }
    }

    /**
     * Returns whether this provider has already begun closing. Useful for callers that want to
     * short-circuit before touching the shared producers.
     */
    boolean isClosed() {
        return closed.get();
    }

    /**
     * Returns the stats of the currently live shared dead-letter producer, or {@code null} when
     * no producer has been created yet. Reading this on demand (instead of caching a
     * {@code ProducerStats} reference in each child) means that when a terminal producer is
     * replaced, even idle partitions that never send another dead letter immediately report the
     * live producer's stats; the parent's identity-based dedup then counts that producer once.
     */
    @Override
    @SuppressWarnings("deprecation")
    public org.apache.pulsar.client.api.ProducerStats getCurrentDeadLetterProducerStats() {
        CompletableFuture<Producer<byte[]>> f = deadLetterProducer;
        Producer<byte[]> producer = f == null ? null : f.getNow(null);
        return producer == null || isTerminal(f) ? null : producer.getStats();
    }

    @Override
    @SuppressWarnings("deprecation")
    public org.apache.pulsar.client.api.ProducerStats getCurrentRetryLetterProducerStats() {
        CompletableFuture<Producer<byte[]>> f = retryLetterProducer;
        Producer<byte[]> producer = f == null ? null : f.getNow(null);
        return producer == null || isTerminal(f) ? null : producer.getStats();
    }

    /**
     * Close any producers that have been created. After this call returns, subsequent calls to
     * {@link #getOrCreateRetryLetterProducer}/{@link #getOrCreateDeadLetterProducer} will return
     * a failed future rather than hand out a stale, already-closed producer. Safe to call
     * multiple times -- a subsequent call is a no-op that returns the same close future.
     *
     * @return a future completing after all underlying producers are closed.
     */
    CompletableFuture<Void> close() {
        synchronized (closeLock) {
            if (closeFuture != null) {
                // Subsequent callers must await the exact same close as the first call, otherwise
                // a concurrent close (e.g. closeAsync() vs. topic removal / unsubscribe) could
                // return before the underlying producers are actually disconnected.
                return closeFuture;
            }
            closed.set(true);
            // Snapshot the futures and null out the volatile slots so that any concurrent
            // getOrCreate* call will observe the closed state and fail fast instead of using the
            // producer we are about to close. Cancel any pending backoff and complete its
            // placeholder exceptionally so close() does not wait for the backoff timer to expire.
            CompletableFuture<Producer<byte[]>> retrySnapshot;
            CompletableFuture<Producer<byte[]>> deadLetterSnapshot;
            synchronized (retryProducerInitLock) {
                retrySnapshot = retryLetterProducer;
                retryLetterProducer = null;
                ScheduledFuture<?> backoffTask = retryBackoffTask.getAndSet(null);
                CompletableFuture<Producer<byte[]>> placeholder = retryBackoffPlaceholder.getAndSet(null);
                if (backoffTask != null) {
                    backoffTask.cancel(false);
                }
                if (placeholder != null && placeholder == retrySnapshot && !placeholder.isDone()) {
                    placeholder.completeExceptionally(new PulsarClientException.AlreadyClosedException(
                            "Shared retry/DLQ producer provider was closed while waiting for backoff"));
                }
            }
            synchronized (deadLetterProducerInitLock) {
                deadLetterSnapshot = deadLetterProducer;
                deadLetterProducer = null;
                ScheduledFuture<?> backoffTask = deadLetterBackoffTask.getAndSet(null);
                CompletableFuture<Producer<byte[]>> placeholder = deadLetterBackoffPlaceholder.getAndSet(null);
                if (backoffTask != null) {
                    backoffTask.cancel(false);
                }
                if (placeholder != null && placeholder == deadLetterSnapshot && !placeholder.isDone()) {
                    placeholder.completeExceptionally(new PulsarClientException.AlreadyClosedException(
                            "Shared retry/DLQ producer provider was closed while waiting for backoff"));
                }
            }
            List<CompletableFuture<Void>> closeFutures = new ArrayList<>(2);
            if (retrySnapshot != null) {
                closeFutures.add(retrySnapshot.thenCompose(Producer::closeAsync)
                        .exceptionally(ex -> {
                            log.warn().exception(ex).log("Exception ignored in closing shared retry letter producer");
                            return null;
                        }));
            }
            if (deadLetterSnapshot != null) {
                closeFutures.add(deadLetterSnapshot.thenCompose(Producer::closeAsync)
                        .exceptionally(ex -> {
                            log.warn().exception(ex).log("Exception ignored in closing shared dead letter producer");
                            return null;
                        }));
            }
            // Swallow every failure: an in-flight creation captured above can fail (e.g. a future
            // that was cancelled while waiting out its backoff), and propagating it would make the
            // owning consumer's close() abort before it could mark itself Closed / release pending
            // receives.
            closeFuture = FutureUtil.waitForAll(closeFutures).exceptionally(ex -> {
                log.warn().exception(ex).log("Exception ignored in closing shared retry/DLQ producers");
                return null;
            });
            return closeFuture;
        }
    }
}
