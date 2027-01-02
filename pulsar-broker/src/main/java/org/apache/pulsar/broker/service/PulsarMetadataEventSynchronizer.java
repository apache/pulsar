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
package org.apache.pulsar.broker.service;

import static org.apache.pulsar.broker.service.persistent.PersistentTopic.MESSAGE_RATE_BACKOFF_MS;
import com.google.common.annotations.VisibleForTesting;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.CustomLog;
import lombok.Getter;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataEvent;
import org.apache.pulsar.metadata.api.MetadataEventSynchronizer;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;

@CustomLog
public class PulsarMetadataEventSynchronizer implements MetadataEventSynchronizer {
    protected PulsarService pulsar;
    protected BrokerService brokerService;
    @Getter
    protected String topicName;
    protected volatile PulsarClientImpl client;
    protected volatile Producer<MetadataEvent> producer;
    protected volatile Consumer<MetadataEvent> consumer;
    private MetadataStoreExtended storeToAttach;
    private final CopyOnWriteArrayList<Function<MetadataEvent, CompletableFuture<Void>>>
    listeners = new CopyOnWriteArrayList<>();

    protected static final AtomicReferenceFieldUpdater<PulsarMetadataEventSynchronizer, State> STATE_UPDATER =
            AtomicReferenceFieldUpdater.newUpdater(PulsarMetadataEventSynchronizer.class, State.class, "state");
    @Getter
    private volatile State state;
    public static final String SUBSCRIPTION_NAME = "metadata-syncer";
    private static final int MAX_PRODUCER_PENDING_SIZE = 1000;
    protected final Backoff backOff = Backoff.create();
    private volatile CompletableFuture<Void> closeFuture;

    public enum State {
        Init,
        Starting_Producer,
        Starting_Consumer,
        Started,
        Closing,
        Closed;
    }

    public PulsarMetadataEventSynchronizer(PulsarService pulsar, String topicName) {
        this.pulsar = pulsar;
        this.brokerService = pulsar.getBrokerService();
        this.topicName = topicName;
        this.state = State.Init;
        if (!StringUtils.isNotBlank(topicName)) {
            log.info("Metadata synchronizer is disabled");
        }
    }

    public void start() throws PulsarServerException {
        start(null);
    }

    /** Attach to the store only once the producer can publish writes, before subscribing to the sync topic. */
    public void start(MetadataStoreExtended store) throws PulsarServerException {
        if (StringUtils.isBlank(topicName)) {
            log.info("metadata topic doesn't exist.. skipping metadata synchronizer init..");
            return;
        }
        log.info().attr("topic", topicName).log("Metadata event synchronizer is starting on topic");
        this.client = (PulsarClientImpl) pulsar.getClient();
        if (STATE_UPDATER.compareAndSet(this, State.Init, State.Starting_Producer)) {
            storeToAttach = store;
            startProducer();
        }
    }

    /** Cancel a superseded startup without interrupting the producer still serving the store. */
    public synchronized void closeIfPending() {
        if (state == State.Init || state == State.Starting_Producer) {
            closeAsync();
        }
    }

    @Override
    public CompletableFuture<Void> notify(MetadataEvent event) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        publishAsync(event, future);
        return future;
    }

    @Override
    public void registerSyncListener(Function<MetadataEvent, CompletableFuture<Void>> listener) {
        listeners.add(listener);
    }

    @Override
    public String getClusterName() {
        return pulsar.getConfig().getClusterName();
    }

    private void publishAsync(MetadataEvent event, CompletableFuture<Void> future) {
        if (!isProducerStarted()) {
            log.info()
                    .attr("topic", topicName)
                    .attr("event", event)
                    .log("Producer is not started on, failed to publish");
            future.completeExceptionally(new IllegalStateException("producer is not started yet"));
            return;
        }
        producer.newMessage().value(event).sendAsync().thenAccept(__ -> {
            log.info().attr("event", event).log("successfully published metadata change event");
            future.complete(null);
        }).exceptionally(ex -> {
            log.warn()
                    .attr("topic", topicName)
                    .attr("backoffMs", MESSAGE_RATE_BACKOFF_MS)
                    .exception(ex)
                    .log("failed to publish metadata update, will retry later");
            pulsar.getBrokerService().executor().schedule(() -> publishAsync(event, future), MESSAGE_RATE_BACKOFF_MS,
                    TimeUnit.MILLISECONDS);
            return null;
        });
    }

    @SuppressWarnings("unchecked")
    protected void startProducer() {
        if (isClosingOrClosed()) {
            log.info().attr("topic", topicName).log("Skip to start new producer because the synchronizer is closed");
            return;
        }
        if (producer != null) {
            log.error()
                    .attr("topic", topicName)
                    .attr("state", state)
                    .log("Failed to start the producer because the producer has been set, state");
            return;
        }
        log.info().attr("topic", topicName).log("Starting producer");
        client.newProducer(Schema.AVRO(MetadataEvent.class)).topic(topicName)
            .messageRoutingMode(MessageRoutingMode.SinglePartition).enableBatching(false).enableBatching(false)
            .sendTimeout(0, TimeUnit.SECONDS) //
            .maxPendingMessages(MAX_PRODUCER_PENDING_SIZE).createAsync().thenAccept(prod -> {
                backOff.reset();
                if (installProducer(prod)) {
                    log.info().attr("topic", topicName).log("producer is created successfully");
                    PulsarMetadataEventSynchronizer.this.startConsumer();
                } else {
                    State stateTransient = state;
                    log.info()
                            .attr("prod", prod)
                            .attr("stateTransient", stateTransient)
                            .log("Closing the new producer because the synchronizer state is");
                    CompletableFuture closeProducer = new CompletableFuture<>();
                    closeResource(() -> prod.closeAsync(), closeProducer);
                    closeProducer.thenRun(() -> {
                        log.info()
                                .attr("prod", prod)
                                .attr("stateTransient", stateTransient)
                                .log("Closed the new producer because the synchronizer state is");
                    });
                }
            }).exceptionally(ex -> {
                long waitTimeMs = backOff.next().toMillis();
                log.warn()
                        .attr("topic", topicName)
                        .exceptionMessage(ex)
                        .attr("waitTimeSeconds", waitTimeMs / 1000.0)
                        .log("Failed to create producer, retrying");
                // BackOff before retrying
                pulsar.getExecutor().schedule(this::startProducer, waitTimeMs, TimeUnit.MILLISECONDS);
                return null;
            });
    }

    // Serialize the handoff with closeIfPending and closeAsync so a late producer cannot reattach itself.
    private synchronized boolean installProducer(Producer<MetadataEvent> prod) {
        if (state != State.Starting_Producer) {
            return false;
        }
        producer = prod;
        state = State.Starting_Consumer;
        if (storeToAttach != null) {
            var previous = storeToAttach.getMetadataEventSynchronizer();
            // Updating the store also registers its listener. A consumer with no listener acknowledges events.
            storeToAttach.updateMetadataEventSynchronizer(this);
            previous.ifPresent(MetadataEventSynchronizer::closeAsync);
        }
        return true;
    }

    @VisibleForTesting
    public Producer<MetadataEvent> getProducer() {
        return producer;
    }

    @SuppressWarnings("unchecked")
    private void startConsumer() {
        if (isClosingOrClosed()) {
            log.info().attr("topic", topicName).log("Skip to start new consumer because the synchronizer is closed");
            return;
        }
        if (consumer != null) {
            log.error()
                    .attr("topic", topicName)
                    .attr("state", state)
                    .log("Failed to start the consumer because the consumer has been set, state");
            return;
        }
        log.info().attr("topic", topicName).log("Starting consumer");
        ConsumerBuilder<MetadataEvent> consumerBuilder = client.newConsumer(Schema.AVRO(MetadataEvent.class))
            .topic(topicName).subscriptionName(SUBSCRIPTION_NAME).ackTimeout(60, TimeUnit.SECONDS)
            .subscriptionType(SubscriptionType.Failover).messageListener((c, msg) -> {
                log.info()
                        .attr("path", msg.getValue().getPath())
                        .attr("size", listeners.size())
                        .log("Processing metadata event for with listeners");
                try {
                    if (listeners.size() == 0) {
                        acknowledgeAfter(CompletableFuture.completedFuture(null), c, msg);
                        return;

                    }
                    if (listeners.size() == 1) {
                        acknowledgeAfter(listeners.get(0).apply(msg.getValue()), c, msg);
                    } else {
                        acknowledgeAfter(
                                FutureUtil.waitForAll(listeners.stream().map(listener -> listener.apply(msg.getValue()))
                                        .collect(Collectors.toList())), c, msg);
                    }
                } catch (Exception e) {
                    log.warn()
                            .attr("messageId", msg.getMessageId())
                            .attr("topic", topicName)
                            .exception(e)
                            .log("Failed to synchronize metadata event");
                }
            });
        consumerBuilder.subscribeAsync().thenAccept(consumer -> {
            backOff.reset();
            if (installConsumer(consumer)) {
                log.info().attr("topic", topicName).log("successfully created consumer");
            } else {
                State stateTransient = state;
                log.info()
                        .attr("topic", topicName)
                        .attr("stateTransient", stateTransient)
                        .log("Closing the new consumer because the synchronizer state is");
                CompletableFuture closeConsumer = new CompletableFuture<>();
                closeResource(() -> consumer.closeAsync(), closeConsumer);
                closeConsumer.thenRun(() -> {
                    log.info()
                            .attr("topic", topicName)
                            .attr("stateTransient", stateTransient)
                            .log("Closed the new consumer because the synchronizer state is");
                });
            }
        }).exceptionally(ex -> {
            long waitTimeMs = backOff.next().toMillis();
            log.warn()
                    .attr("topic", topicName)
                    .exceptionMessage(ex)
                    .attr("waitTimeSeconds", waitTimeMs / 1000.0)
                    .log("Failed to create consumer, retrying");
            // BackOff before retrying
            brokerService.executor().schedule(this::startConsumer, waitTimeMs, TimeUnit.MILLISECONDS);
            return null;
        });
    }

    private synchronized boolean installConsumer(Consumer<MetadataEvent> newConsumer) {
        if (state != State.Starting_Consumer) {
            return false;
        }
        consumer = newConsumer;
        state = State.Started;
        return true;
    }

    /**
     * Acknowledge {@code msg} only after {@code processed} completes, and log (rather than silently drop)
     * an exception from either the processing stage or the acknowledgement itself.
     */
    private CompletableFuture<Void> acknowledgeAfter(CompletableFuture<Void> processed, Consumer<MetadataEvent> c,
                                                      Message<MetadataEvent> msg) {
        return processed.thenCompose(__ -> c.acknowledgeAsync(msg))
                .exceptionally(ex -> {
                    log.warn()
                            .attr("messageId", msg.getMessageId())
                            .attr("topic", topicName)
                            .exception(ex)
                            .log("Failed to synchronize metadata event");
                    return null;
                });
    }

    public boolean isStarted() {
        return this.state == State.Started;
    }

    public boolean isProducerStarted() {
        return this.state.ordinal() > State.Starting_Producer.ordinal()
                && this.state.ordinal() < State.Closing.ordinal();
    }

    public boolean isClosingOrClosed() {
        return this.state == State.Closing || this.state == State.Closed;
    }

    @Override
    public synchronized CompletableFuture<Void> closeAsync() {
        int tryChangeStateCounter = 0;
        while (true) {
            if (isClosingOrClosed()) {
                return closeFuture;
            }
            if (STATE_UPDATER.compareAndSet(this, State.Init, State.Closing)
                || STATE_UPDATER.compareAndSet(this, State.Starting_Producer, State.Closing)
                || STATE_UPDATER.compareAndSet(this, State.Starting_Consumer, State.Closing)
                || STATE_UPDATER.compareAndSet(this, State.Started, State.Closing)) {
                break;
            }
            // Just for avoid spinning loop which would cause 100% CPU consumption here.
            if (++tryChangeStateCounter > 100) {
                log.error()
                        .attr("topic", topicName)
                        .attr("state", state)
                        .log("Unexpected error: the state can not be changed to closing");
                return CompletableFuture.failedFuture(new RuntimeException("Unexpected error,"
                        + " the state can not be changed to closing"));
            }
        }
        CompletableFuture<Void> closeProducer = new CompletableFuture<>();
        CompletableFuture<Void> closeConsumer = new CompletableFuture<>();
        if (producer == null) {
            closeProducer.complete(null);
        } else {
            closeResource(() -> producer.closeAsync(), closeProducer);
        }
        if (consumer == null) {
            closeConsumer.complete(null);
        } else {
            closeResource(() -> consumer.closeAsync(), closeConsumer);
        }

        // Add logs.
        closeProducer.thenRun(() -> log.info().attr("topic", topicName).log("Successfully close producer"));
        closeConsumer.thenRun(() -> log.info().attr("topic", topicName).log("Successfully close consumer"));

        closeFuture = FutureUtil.waitForAll(Arrays.asList(closeProducer, closeConsumer));
        closeFuture.thenRun(() -> {
            this.state = State.Closed;
            log.info().attr("topic", topicName).log("Successfully close metadata store synchronizer");
        });
        return closeFuture;
    }

    private void closeResource(final Supplier<CompletableFuture<Void>> asyncCloseable,
                               final CompletableFuture<Void> future) {
        if (asyncCloseable == null) {
            future.complete(null);
            return;
        }
        asyncCloseable.get().whenComplete((ignore, ex) -> {
            if (ex == null) {
                backOff.reset();
                future.complete(null);
                return;
            }
            // Retry.
            long waitTimeMs = backOff.next().toMillis();
            log.warn()
                    .attr("topic", topicName)
                    .attr("className", asyncCloseable.getClass().getSimpleName())
                    .attr("retryAfterSeconds", waitTimeMs / 1000.0)
                    .exception(ex)
                    .log("Exception occurred while trying to close the resource. Retrying");
            brokerService.executor().schedule(() -> closeResource(asyncCloseable, future), waitTimeMs,
                    TimeUnit.MILLISECONDS);
        });
    }
}
