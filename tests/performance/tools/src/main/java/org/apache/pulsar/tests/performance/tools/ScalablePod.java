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
package org.apache.pulsar.tests.performance.tools;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.QueueConsumerBuilder;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.StreamConsumerBuilder;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.config.BackoffPolicy;
import org.apache.pulsar.client.api.v5.config.DeadLetterPolicy;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.v5.V5Interop;

/**
 * A pod that consumes scalable topics through the V5 client, with a consumer per topic, or with
 * {@code topics.scalable.byNamespace} one for the topics' namespace: queue consumers, which acknowledge each message,
 * or stream consumers, which acknowledge cumulatively.
 *
 * <p>The V5 consumers have no message listener, so the pod has threads of its own that receive and process the
 * messages: {@code applications.receiveThreads} for each queue consumer, and one for each stream consumer, since only a
 * single thread keeps the messages in order. They call the blocking {@code receive()}, which takes a message straight
 * from the consumer's queue. {@code receiveAsync()} would hand every message over through one executor thread per
 * consumer first, which the workload would then measure.
 *
 * <p>With more than {@value #MAX_WAITING_THREADS} such threads, as with many topics, the pod does use
 * {@code receiveAsync()}, and processes the messages in its callback, on the client's
 * {@code applications.client.listenerThreads} threads, as the v4 client calls its listener: waking up the many threads
 * at each timeout would cost more. Each receiver still takes its next message only after it has processed the last one.
 * A pod whose processing waits keeps a thread for each receiver: one that paces its receiving, commits batches or
 * hangs with {@code behaviors.podStall}.
 *
 * <p>With {@code applications.acknowledgmentBatch}, the thread of a stream consumer acknowledges once for a number of
 * messages, plainly or in a transaction, and records the commits in {@link AcknowledgmentBatches}. It creates the
 * transaction when it has the batch, so that no transaction is open while it waits for messages.
 */
final class ScalablePod implements Pod {
    private static final long STOP_TIMEOUT_SECONDS = 30;
    // How long a thread without messages takes at most to see that the pod closes
    private static final Duration RECEIVE_TIMEOUT = Duration.ofMillis(100);
    /**
     * The most threads that wait for messages. With more, their wake-ups at each timeout would cost more CPU than the
     * messages do, so a pod with more receives asynchronously, on the client's threads.
     */
    static final int MAX_WAITING_THREADS = 64;

    private final List<Receiver> receivers = new ArrayList<>();
    // Each completes when a receiving thread ends
    private final List<CompletableFuture<Void>> receiving = new ArrayList<>();
    private final DeliveryDetails.PodClose close = new DeliveryDetails.PodClose();
    // Empty with waiting threads
    private final List<AsyncReceiving> asyncReceivers = new ArrayList<>();

    /**
     * Processes a message, which the client returned at the time of System.nanoTime(), and adds it to the thread's last
     * deliveries. Returns whether it was valid.
     */
    interface Processor {
        boolean process(org.apache.pulsar.client.api.Message<byte[]> message, DeliveryDetails.Recent recent,
                        long receivedNanos);
    }

    /** The consumer of one topic, of either type, or of the namespace. */
    private interface Receiver {
        /** Waits for a message up to the timeout, and returns null without one. */
        Message<byte[]> receive(Duration timeout) throws PulsarClientException;

        /** Completes with the next message. Cancelling it leaves the message to another receive. */
        CompletableFuture<Message<byte[]>> receiveAsync();

        void acknowledge(Message<byte[]> message);

        /** Acknowledges in the transaction. Only stream consumers have it. */
        default void acknowledge(Message<byte[]> message, Transaction transaction) {
            throw new UnsupportedOperationException();
        }

        void reject(Message<byte[]> message);

        CompletableFuture<Void> closeAsync();
    }

    /**
     * Opens the pod's consumers and starts to receive.
     *
     * @param process processes a message, and returns whether it was valid, for which the pod acknowledges it. It gets
     *                the v4 message that the V5 message wraps, with the segment's name and message ID
     * @param receipts the application's gate, which each message that the pod processes and acknowledges passes
     * @param batches the application's commits with {@code applications.acknowledgmentBatch}, and null without it
     * @param details the application's details of duplicates, which each receiving thread's deliveries are for
     * @param failed gets the failure that ends a receiving thread while the pod is open
     */
    static ScalablePod open(PulsarClient client, IotScenario scenario, int applicationIndex, int podIndex,
                            Processor process, ReceiptGate receipts, AcknowledgmentBatches batches,
                            DeliveryDetails details, Consumer<Throwable> failed)
            throws PulsarClientException {
        ScalablePod pod = new ScalablePod();
        String name = IotScenario.podName(applicationIndex, podIndex);
        List<CompletableFuture<Receiver>> opening = new ArrayList<>();
        try {
            // All at once, as the v4 client's consumer of several topics subscribes
            List<String> topics = scenario.topics().scalable().byNamespace() ? List.of() : scenario.topicNames();
            if (topics.isEmpty()) {
                opening.add(queueReceiver(client, scenario, null, applicationIndex, name));
            }
            for (String topic : topics) {
                opening.add(scenario.streamConsumers()
                        ? streamReceiver(client, scenario, topic, scenario.subscriptionName(applicationIndex), name)
                        : queueReceiver(client, scenario, topic, applicationIndex, name));
            }
            for (CompletableFuture<Receiver> receiver : opening) {
                pod.receivers.add(receiver.get());
            }
        } catch (InterruptedException | ExecutionException | RuntimeException e) {
            // Also those that are still opening, whenever that ends, so that no consumer stays open on the client,
            // which other pods use. It waits for them uninterruptibly, but not longer than a stop may take
            CompletableFuture.allOf(opening.stream().map(receiver -> receiver.thenCompose(Receiver::closeAsync)
                            .exceptionally(failure -> null)).toArray(CompletableFuture[]::new))
                    .completeOnTimeout(null, STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS).join();
            if (e instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            Throwable cause = e instanceof ExecutionException ? e.getCause() : e;
            throw cause instanceof PulsarClientException failure ? failure : new PulsarClientException(cause);
        }
        // A paced or a batching receiver blocks its thread, and so does the pod that hangs, the first one
        boolean hangs = scenario.behaviors().podStall() != null && applicationIndex == 0 && podIndex == 0;
        if (batches == null && !hangs && ReceivePace.of(scenario, applicationIndex) == null
                && pod.receivers.size() * scenario.applications().receiveThreads() > MAX_WAITING_THREADS) {
            pod.receiveAsync(scenario, podIndex, process, receipts, details, failed);
            return pod;
        }
        for (int topic = 0; topic < pod.receivers.size(); topic++) {
            Receiver receiver = pod.receivers.get(topic);
            for (int i = 0; i < scenario.applications().receiveThreads(); i++) {
                ReceivePace pace = ReceivePace.of(scenario, applicationIndex);
                CompletableFuture<Void> ended = new CompletableFuture<>();
                DeliveryDetails.Recent recent = details.thread(podIndex, pod.close);
                Thread thread = new Thread(() -> {
                    try {
                        if (batches != null) {
                            pod.receiveBatches(client, receiver, scenario.applications().acknowledgmentBatch(),
                                    process, receipts, batches, recent, failed);
                        } else {
                            pod.receive(receiver, process, receipts, pace, recent, failed);
                        }
                    } finally {
                        recent.ended();
                        ended.complete(null);
                    }
                }, name + "-topic-" + topic + "-receive-" + i);
                thread.setDaemon(true);
                pod.receiving.add(ended);
                thread.start();
            }
        }
        return pod;
    }

    /** Opens the consumer of the application's dead letter topic, which has a single receiving thread. */
    static ScalablePod openDeadLetters(PulsarClient client, IotScenario scenario, int applicationIndex, String name,
                                       Processor process, ReceiptGate receipts, DeliveryDetails details,
                                       Consumer<Throwable> failed) throws PulsarClientException {
        ScalablePod pod = new ScalablePod();
        Receiver receiver = receiver(client.newQueueConsumer(Schema.bytes())
                .topic(scenario.deadLetterTopicName(applicationIndex))
                .subscriptionName(scenario.subscriptionName(applicationIndex))
                .consumerName(name)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe());
        pod.receivers.add(receiver);
        CompletableFuture<Void> ended = new CompletableFuture<>();
        DeliveryDetails.Recent recent = details.thread(-1, pod.close);
        Thread thread = new Thread(() -> {
            try {
                pod.receive(receiver, process, receipts, null, recent, failed);
            } finally {
                recent.ended();
                ended.complete(null);
            }
        }, name + "-receive");
        thread.setDaemon(true);
        pod.receiving.add(ended);
        thread.start();
        return pod;
    }

    // Of the topic, or of the topics' namespace when it's null
    private static CompletableFuture<Receiver> queueReceiver(PulsarClient client, IotScenario scenario, String topic,
                                                             int applicationIndex, String consumerName) {
        IotScenario.Client settings = scenario.applications().client();
        QueueConsumerBuilder<byte[]> builder = client.newQueueConsumer(Schema.bytes())
                .subscriptionName(scenario.subscriptionName(applicationIndex))
                .consumerName(consumerName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST);
        if (topic != null) {
            builder.topic(topic);
        } else {
            builder.namespace(scenario.topicNamespace());
        }
        Integer receiverQueueSize = scenario.receiverQueueSize(applicationIndex);
        if (receiverQueueSize != null) {
            builder.receiverQueueSize(receiverQueueSize);
        }
        if (settings.acknowledgmentGroupMillis() != null) {
            builder.acknowledgmentGroupTime(Duration.ofMillis(settings.acknowledgmentGroupMillis()));
        }
        IotScenario.ProcessingFailures failures = scenario.behaviors().processingFailures();
        if (failures.enabled()) {
            // The builder refuses a fixed backoff. With the same shortest and longest delay, this is one
            Duration delay = Duration.ofMillis(failures.retryDelayMillis());
            // The default name of the dead letter topic has only the source topic's, not the subscription's, so the
            // applications would share it
            builder.negativeAckRedeliveryBackoff(BackoffPolicy.exponential(delay, delay))
                    .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(failures.maxRedeliveries())
                            .deadLetterTopic(scenario.deadLetterTopicName(applicationIndex)).build());
        }
        return builder.subscribeAsync().thenApply(ScalablePod::receiver);
    }

    private static Receiver receiver(QueueConsumer<byte[]> consumer) {
        return new Receiver() {
            @Override
            public Message<byte[]> receive(Duration timeout) throws PulsarClientException {
                return consumer.receive(timeout);
            }

            @Override
            public CompletableFuture<Message<byte[]>> receiveAsync() {
                return consumer.async().receive();
            }

            @Override
            public void acknowledge(Message<byte[]> message) {
                consumer.acknowledge(message.id());
            }

            @Override
            public void reject(Message<byte[]> message) {
                consumer.negativeAcknowledge(message.id());
            }

            @Override
            public CompletableFuture<Void> closeAsync() {
                return consumer.async().close();
            }
        };
    }

    private static CompletableFuture<Receiver> streamReceiver(PulsarClient client, IotScenario scenario, String topic,
                                                              String subscription, String consumerName) {
        StreamConsumerBuilder<byte[]> builder = client.newStreamConsumer(Schema.bytes())
                .topic(topic)
                .subscriptionName(subscription)
                .consumerName(consumerName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST);
        Integer acknowledgmentGroupMillis = scenario.applications().client().acknowledgmentGroupMillis();
        if (acknowledgmentGroupMillis != null) {
            builder.acknowledgmentGroupTime(Duration.ofMillis(acknowledgmentGroupMillis));
        }
        return builder.subscribeAsync().thenApply(ScalablePod::receiver);
    }

    private static Receiver receiver(StreamConsumer<byte[]> consumer) {
        return new Receiver() {
            @Override
            public void acknowledge(Message<byte[]> message) {
                consumer.acknowledgeCumulative(message.id());
            }

            @Override
            public Message<byte[]> receive(Duration timeout) throws PulsarClientException {
                return consumer.receive(timeout);
            }

            @Override
            public CompletableFuture<Message<byte[]>> receiveAsync() {
                return consumer.async().receive();
            }

            @Override
            public void acknowledge(Message<byte[]> message, Transaction transaction) {
                consumer.acknowledgeCumulative(message.id(), transaction);
            }

            @Override
            public void reject(Message<byte[]> message) {
                // A stream consumer has no negative acknowledgment: an invalid message, which fails the run, is
                // acknowledged with the next valid one
            }

            @Override
            public CompletableFuture<Void> closeAsync() {
                return consumer.async().close();
            }
        };
    }

    // The checks need what the V5 message doesn't have: the segment, and the message ID's ledger, entry and batch index
    private static org.apache.pulsar.client.api.Message<byte[]> v4Message(Message<byte[]> message) {
        return V5Interop.v4Message(message).orElseThrow(() ->
                new IllegalStateException("The V5 client received a message without a v4 one: " + message));
    }

    // Null when the pod closes, or when nothing closes it since it has crashed
    private Message<byte[]> receiveUntilClose(Receiver receiver) throws PulsarClientException {
        while (!close.begun() && !close.crashed()) {
            Message<byte[]> message = receiver.receive(RECEIVE_TIMEOUT);
            if (message != null) {
                return message;
            }
        }
        return null;
    }

    private void receive(Receiver receiver, Processor process, ReceiptGate receipts, ReceivePace pace,
                         DeliveryDetails.Recent recent, Consumer<Throwable> failed) {
        try {
            while (!close.begun()) {
                if (pace != null) {
                    pace.await(() -> close.begun() || close.crashed());
                    if (close.begun()) {
                        return;
                    }
                }
                Message<byte[]> message;
                try {
                    message = receiveUntilClose(receiver);
                } catch (PulsarClientException.AlreadyClosedException e) {
                    if (close.begun()) {
                        // Closing the consumer ended the wait. Any other failure, also while closing, counts
                        return;
                    }
                    throw e;
                }
                if (message == null) {
                    return;
                }
                if (!processMessage(receiver, message, process, receipts, recent)) {
                    return;
                }
            }
        } catch (Throwable error) {
            // What the consumer of a crashed pod does with its client gone isn't of interest
            if (!close.crashed()) {
                failed.accept(error);
            }
        }
    }

    // Returns false when the application is done and takes no more messages
    private static boolean processMessage(Receiver receiver, Message<byte[]> message, Processor process,
                                          ReceiptGate receipts, DeliveryDetails.Recent recent) {
        long receivedNanos = System.nanoTime();
        if (!receipts.enter()) {
            return false;
        }
        try {
            if (process.process(v4Message(message), recent, receivedNanos)) {
                recent.acknowledging();
                receiver.acknowledge(message);
                recent.acknowledged();
            } else {
                receiver.reject(message);
            }
        } finally {
            receipts.exit();
        }
        return true;
    }

    private void receiveAsync(IotScenario scenario, int podIndex, Processor process, ReceiptGate receipts,
                              DeliveryDetails details, Consumer<Throwable> failed) {
        for (Receiver receiver : receivers) {
            for (int i = 0; i < scenario.applications().receiveThreads(); i++) {
                AsyncReceiving next = new AsyncReceiving(receiver, process, receipts, details.thread(podIndex, close),
                        failed);
                asyncReceivers.add(next);
                receiving.add(next.ended);
            }
        }
        asyncReceivers.forEach(AsyncReceiving::receive);
    }

    /**
     * Receives one message after the other from a topic, as a receiving thread does, but waits without a thread. It
     * processes a message on the thread that completes the receive, a callback thread of the client, or on the thread
     * that opens the pod when the message is there by the time that the callback is attached.
     */
    private final class AsyncReceiving {
        private final Receiver receiver;
        private final Processor process;
        private final ReceiptGate receipts;
        private final DeliveryDetails.Recent recent;
        private final Consumer<Throwable> failed;
        private final CompletableFuture<Void> ended = new CompletableFuture<>();
        private volatile CompletableFuture<Message<byte[]>> pending;

        private AsyncReceiving(Receiver receiver, Processor process, ReceiptGate receipts,
                               DeliveryDetails.Recent recent, Consumer<Throwable> failed) {
            this.receiver = receiver;
            this.process = process;
            this.receipts = receipts;
            this.recent = recent;
            this.failed = failed;
        }

        private void receive() {
            boolean more = true;
            while (more) {
                if (close.begun() || close.crashed()) {
                    end(null);
                    return;
                }
                // Set by the first of the two: this thread, once it leaves the next receive to the callback, or the
                // callback, when it's done by then. This thread goes on then, or a callback that runs right here, for
                // a receive that has a message already, would nest the next one
                AtomicBoolean passed = new AtomicBoolean();
                try {
                    CompletableFuture<Message<byte[]>> next = receiver.receiveAsync();
                    pending = next;
                    // The pod may have begun to close before it could see this one
                    if (close.begun() || close.crashed()) {
                        next.cancel(false);
                    }
                    next.whenComplete((message, error) -> {
                        if (received(message, error) && !passed.compareAndSet(false, true)) {
                            receive();
                        }
                    });
                } catch (Throwable error) {
                    end(error);
                    return;
                }
                more = !passed.compareAndSet(false, true);
            }
        }

        // Returns whether to receive the next message
        private boolean received(Message<byte[]> message, Throwable error) {
            if (error != null) {
                // Closing the pod cancels the receive, and closing its consumer fails it
                end(close.begun() && (error instanceof CancellationException
                        || error instanceof PulsarClientException.AlreadyClosedException) ? null : error);
                return false;
            }
            try {
                if (processMessage(receiver, message, process, receipts, recent)) {
                    return true;
                }
                end(null);
            } catch (Throwable failure) {
                end(failure);
            }
            return false;
        }

        private void cancel() {
            CompletableFuture<Message<byte[]>> waiting = pending;
            if (waiting != null) {
                waiting.cancel(false);
            }
        }

        private void end(Throwable error) {
            try {
                // What the consumer of a crashed pod does with its client gone isn't of interest
                if (error != null && !close.crashed()) {
                    failed.accept(error);
                }
            } finally {
                recent.ended();
                ended.complete(null);
            }
        }
    }

    private void receiveBatches(PulsarClient client, Receiver receiver, IotScenario.AcknowledgmentBatch settings,
                                Processor process, ReceiptGate receipts, AcknowledgmentBatches batches,
                                DeliveryDetails.Recent recent, Consumer<Throwable> failed) {
        BatchReceiver<Message<byte[]>> batchReceiver = new BatchReceiver<>(
                new BatchReceiver.Source<Message<byte[]>>() {
                    @Override
                    public Message<byte[]> receive() throws PulsarClientException {
                        return receiveUntilClose(receiver);
                    }

                    @Override
                    public Message<byte[]> receive(Duration timeout) throws PulsarClientException {
                        // Null also when the pod closes, which ends the batch and has it acknowledged at once
                        long deadline = System.nanoTime() + timeout.toNanos();
                        long remaining = timeout.toNanos();
                        while (remaining > 0 && !close.begun()) {
                            Message<byte[]> message = receiver.receive(
                                    Duration.ofNanos(Math.min(remaining, RECEIVE_TIMEOUT.toNanos())));
                            if (message != null) {
                                return message;
                            }
                            remaining = deadline - System.nanoTime();
                        }
                        return null;
                    }
                }, message -> {
                    if (!receipts.enter()) {
                        return false;
                    }
                    try {
                        return process.process(v4Message(message), recent, System.nanoTime());
                    } finally {
                        receipts.exit();
                    }
                }, settings.messages(), Duration.ofMillis(settings.maxMillis()), System::nanoTime);
        try {
            while (!close.begun()) {
                List<Message<byte[]>> batch;
                try {
                    batch = batchReceiver.next();
                } catch (PulsarClientException.AlreadyClosedException e) {
                    if (close.begun()) {
                        return;
                    }
                    throw e;
                }
                if (batch.isEmpty()) {
                    return;
                }
                commit(client, receiver, settings, batch, batches, recent);
            }
        } catch (Throwable error) {
            failed.accept(error);
        }
    }

    private static void commit(PulsarClient client, Receiver receiver, IotScenario.AcknowledgmentBatch settings,
                               List<Message<byte[]>> batch, AcknowledgmentBatches batches,
                               DeliveryDetails.Recent recent) {
        Message<byte[]> last = batch.get(batch.size() - 1);
        long createNanos = 0;
        long commitNanos = 0;
        // When the commit or the plain acknowledgment returned, before the batch is walked below
        long committedEpochMs;
        if (settings.transactional()) {
            try {
                long started = System.nanoTime();
                Transaction transaction = client.newTransactionAsync().get(settings.timeoutSeconds(),
                        TimeUnit.SECONDS);
                long created = System.nanoTime();
                recent.acknowledging();
                receiver.acknowledge(last, transaction);
                recent.acknowledged();
                // The blocking commit() has no timeout
                transaction.async().commit().get(settings.timeoutSeconds(), TimeUnit.SECONDS);
                commitNanos = System.nanoTime() - created;
                committedEpochMs = System.currentTimeMillis();
                createNanos = created - started;
            } catch (Exception e) {
                batches.failed();
                throw new IllegalStateException("A transaction that acknowledges " + batch.size()
                        + " message(s) wasn't committed, with a timeout of " + settings.timeoutSeconds() + " s", e);
            }
        } else {
            recent.acknowledging();
            receiver.acknowledge(last);
            recent.acknowledged();
            committedEpochMs = System.currentTimeMillis();
        }
        // The gateways wait for the warmup's commits before they send the measured messages, so no batch has both
        batches.committed(batch.stream().mapToLong(message -> message.publishTime().toEpochMilli()).toArray(),
                TelemetryMessage.decode(last.value()).measurement(), createNanos, commitNanos,
                committedEpochMs);
    }

    /**
     * Closes the pod as an application that shuts down cleanly: its threads receive nothing more, and finish and
     * acknowledge the message or batch that they have, and only then the consumers close. Otherwise the pod that takes
     * over would get those messages again. The consumers close too when a thread doesn't end in time, which is a
     * failure.
     */
    @Override
    public CompletableFuture<Void> closeAsync() {
        close.begin();
        asyncReceivers.forEach(AsyncReceiving::cancel);
        return CompletableFuture.allOf(receiving.toArray(CompletableFuture[]::new))
                .orTimeout(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .handle((ignored, failure) -> failure)
                .thenCompose(failure -> CompletableFuture.allOf(receivers.stream().map(Receiver::closeAsync)
                        .toArray(CompletableFuture[]::new)).thenRun(() -> {
                            if (failure != null) {
                                throw new CompletionException(failure);
                            }
                        }));
    }

    @Override
    public void close() throws Exception {
        closeAsync().get();
    }

    @Override
    public LatestValueTracker state() {
        return null;
    }

    @Override
    public void abandon() {
        close.crash();
        // Nothing closes a crashed pod, and its client may never complete the waiting receives
        asyncReceivers.forEach(AsyncReceiving::cancel);
    }

    @Override
    public void pause() {
        throw new UnsupportedOperationException("The V5 consumers can't be paused");
    }

    @Override
    public void resume() {
        throw new UnsupportedOperationException("The V5 consumers can't be paused");
    }
}
