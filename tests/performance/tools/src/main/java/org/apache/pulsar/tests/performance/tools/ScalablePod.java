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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.QueueConsumerBuilder;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.StreamConsumerBuilder;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.v5.V5Interop;

/**
 * A pod that consumes scalable topics through the V5 client, with a consumer per topic, since a V5 consumer has one
 * topic: queue consumers, which acknowledge each message, or stream consumers, which acknowledge cumulatively.
 *
 * <p>The V5 consumers have no message listener, so the pod has threads of its own that receive and process the
 * messages: {@code applications.receiveThreads} for each queue consumer, and one for each stream consumer, since only a
 * single thread keeps the messages in order. They call the blocking {@code receive()}, which takes a message straight
 * from the consumer's queue. {@code receiveAsync()} would hand every message over through one executor thread per
 * consumer first, which the workload would then measure.
 */
final class ScalablePod implements Pod {
    private static final long STOP_TIMEOUT_SECONDS = 30;

    private final List<Receiver> receivers = new ArrayList<>();
    // Each completes when a receiving thread ends
    private final List<CompletableFuture<Void>> receiving = new ArrayList<>();
    private volatile boolean closing;

    /** One topic's consumer, of either type. */
    private interface Receiver {
        /** Waits for a message; closing the consumer ends the wait with a failure. */
        Message<byte[]> receive() throws PulsarClientException;

        void acknowledge(Message<byte[]> message);

        void reject(Message<byte[]> message);

        CompletableFuture<Void> closeAsync();
    }

    /**
     * Opens the pod's consumers and starts to receive.
     *
     * @param process processes a message, and returns whether it was valid, for which the pod acknowledges it. It gets
     *                the v4 message that the V5 message wraps, with the segment's name and message ID
     * @param receipts the application's gate, which each message that the pod processes and acknowledges passes
     * @param failed gets the failure that ends a receiving thread while the pod is open
     */
    static ScalablePod open(PulsarClient client, IotScenario scenario, int applicationIndex, int podIndex,
                            Predicate<org.apache.pulsar.client.api.Message<byte[]>> process,
                            ReceiptGate receipts, Consumer<Throwable> failed) throws PulsarClientException {
        ScalablePod pod = new ScalablePod();
        String name = "iot-application-" + applicationIndex + "-pod-" + podIndex;
        try {
            for (String topic : scenario.topicNames()) {
                pod.receivers.add(scenario.streamConsumers()
                        ? streamReceiver(client, scenario, topic, scenario.subscriptionName(applicationIndex), name)
                        : queueReceiver(client, scenario, topic, scenario.subscriptionName(applicationIndex), name));
            }
        } catch (PulsarClientException | RuntimeException e) {
            // Uninterruptibly, so that no consumer stays open on the client, which other pods use
            pod.closeAsync().exceptionally(failure -> null).join();
            throw e;
        }
        for (int topic = 0; topic < pod.receivers.size(); topic++) {
            Receiver receiver = pod.receivers.get(topic);
            for (int i = 0; i < scenario.applications().receiveThreads(); i++) {
                CompletableFuture<Void> ended = new CompletableFuture<>();
                Thread thread = new Thread(() -> {
                    try {
                        pod.receive(receiver, process, receipts, failed);
                    } finally {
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

    private static Receiver queueReceiver(PulsarClient client, IotScenario scenario, String topic,
                                          String subscription, String consumerName)
            throws PulsarClientException {
        IotScenario.Client settings = scenario.applications().client();
        QueueConsumerBuilder<byte[]> builder = client.newQueueConsumer(Schema.bytes())
                .topic(topic)
                .subscriptionName(subscription)
                .consumerName(consumerName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST);
        if (settings.receiverQueueSize() != null) {
            builder.receiverQueueSize(settings.receiverQueueSize());
        }
        if (settings.acknowledgmentGroupMillis() != null) {
            builder.acknowledgmentGroupTime(Duration.ofMillis(settings.acknowledgmentGroupMillis()));
        }
        QueueConsumer<byte[]> consumer = builder.subscribe();
        return new Receiver() {
            @Override
            public Message<byte[]> receive() throws PulsarClientException {
                return consumer.receive();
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

    private static Receiver streamReceiver(PulsarClient client, IotScenario scenario, String topic,
                                           String subscription, String consumerName)
            throws PulsarClientException {
        StreamConsumerBuilder<byte[]> builder = client.newStreamConsumer(Schema.bytes())
                .topic(topic)
                .subscriptionName(subscription)
                .consumerName(consumerName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST);
        Integer acknowledgmentGroupMillis = scenario.applications().client().acknowledgmentGroupMillis();
        if (acknowledgmentGroupMillis != null) {
            builder.acknowledgmentGroupTime(Duration.ofMillis(acknowledgmentGroupMillis));
        }
        StreamConsumer<byte[]> consumer = builder.subscribe();
        return new Receiver() {
            @Override
            public Message<byte[]> receive() throws PulsarClientException {
                return consumer.receive();
            }

            @Override
            public void acknowledge(Message<byte[]> message) {
                consumer.acknowledgeCumulative(message.id());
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

    private void receive(Receiver receiver, Predicate<org.apache.pulsar.client.api.Message<byte[]>> process,
                         ReceiptGate receipts, Consumer<Throwable> failed) {
        try {
            while (!closing) {
                Message<byte[]> message;
                try {
                    message = receiver.receive();
                } catch (PulsarClientException.AlreadyClosedException e) {
                    if (closing) {
                        // Closing the consumer ended the wait. Any other failure, also while closing, counts
                        return;
                    }
                    throw e;
                }
                if (!receipts.enter()) {
                    return;
                }
                try {
                    if (process.test(v4Message(message))) {
                        receiver.acknowledge(message);
                    } else {
                        receiver.reject(message);
                    }
                } finally {
                    receipts.exit();
                }
            }
        } catch (Throwable error) {
            failed.accept(error);
        }
    }

    /**
     * Closes the consumers. Completes when the threads have processed their last message too, so that nothing is
     * received afterwards, and a pod that replaces this one doesn't receive a device's messages while this one still
     * processes an earlier one.
     */
    @Override
    public CompletableFuture<Void> closeAsync() {
        closing = true;
        CompletableFuture<Void> closed = CompletableFuture.allOf(receivers.stream().map(Receiver::closeAsync)
                .toArray(CompletableFuture[]::new));
        CompletableFuture<Void> stopped = CompletableFuture.allOf(receiving.toArray(CompletableFuture[]::new))
                .orTimeout(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        return CompletableFuture.allOf(closed, stopped);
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
    public void pause() {
        throw new UnsupportedOperationException("The V5 consumers can't be paused");
    }

    @Override
    public void resume() {
        throw new UnsupportedOperationException("The V5 consumers can't be paused");
    }
}
