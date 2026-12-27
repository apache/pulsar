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

import java.util.Arrays;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorCompletionService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.LongSupplier;

/**
 * Sends the gateways' messages, each from a random gateway for a random device, from one or several threads.
 *
 * <p>A run consists of phases, the warmup rounds and the measurement. The threads take the messages of a phase from one
 * count and one schedule, so the number of messages and the rate hold for all of them together, and so does
 * {@code maxOutstanding}. With one thread, the caller of {@link #send} sends the messages itself.
 *
 * <p>Each gateway belongs to one thread, which alone uses its producers, so that a producer's sequence IDs are sent in
 * their order. A device isn't tied to a gateway: each of its messages may go through another one. Its order holds
 * because a device has at most one message in flight, whichever thread sends it.
 */
final class GatewaySenders implements AutoCloseable {
    static final String THREAD_NAME_PREFIX = "gateway-send-";
    private static final long RANDOM_SEED = 0x51c0ffeeL;
    private static final int STOP_TIMEOUT_SECONDS = 10;

    /** Creates a gateway's producer of a topic, when its first message is sent. */
    interface ProducerFactory {
        GatewayProducer create(int gateway, int topic) throws Exception;
    }

    /** Runs once in a phase, right before its first message is sent, when that message's producer is open. */
    interface PhaseStart {
        /** Returns when the phase's schedule starts: {@code startNanos}, or later if this has waited. */
        long run(long startNanos) throws Exception;
    }

    private final IotScenario scenario;
    private final GatewayProducer[] producers;
    private final ProducerFactory producerFactory;
    private final HdrLatencyRecorder sendLatency;
    private final long intervalNanos;
    private final int maxOutstanding;
    private final Semaphore outstanding;
    private final Set<Integer> devicesInFlight = ConcurrentHashMap.newKeySet();
    // An element is used by one thread at a time: the one that has added the device to devicesInFlight
    private final long[] deviceSequences;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicLong completed = new AtomicLong();
    private final AtomicLong warmupCompleted = new AtomicLong();
    private final AtomicLong measurementCompleted = new AtomicLong();
    private final Sender[] senders;

    /**
     * @param producers the producers by gateway and topic, {@code gateway * topics + topic}; those that are null are
     *                  created with {@code producerFactory}, into this array, which the caller closes after this
     */
    GatewaySenders(IotScenario scenario, GatewayProducer[] producers, ProducerFactory producerFactory,
                   HdrLatencyRecorder sendLatency) {
        this.scenario = scenario;
        this.producers = producers;
        this.producerFactory = producerFactory;
        this.sendLatency = sendLatency;
        intervalNanos = scenario.rate() == 0 ? 0 : TimeUnit.SECONDS.toNanos(1) / scenario.rate();
        maxOutstanding = Math.min(scenario.gateways().producer().maxOutstanding(), scenario.deviceCount());
        outstanding = new Semaphore(maxOutstanding);
        deviceSequences = new long[scenario.deviceCount()];
        int threads = scenario.gateways().producer().sendThreads();
        senders = new Sender[threads];
        Arrays.setAll(senders, Sender::new);
    }

    /**
     * Sends a phase's messages and returns when the last one has been sent, which may be before they are stored. One
     * phase at a time.
     *
     * @param phaseStart runs before the first message is sent; null for nothing
     */
    void send(long messages, boolean measurement, PhaseStart phaseStart) throws Exception {
        Phase phase = new Phase(messages, measurement, phaseStart);
        if (senders.length == 1) {
            senders[0].send(phase);
            return;
        }
        BlockingQueue<Future<Void>> finished = new LinkedBlockingQueue<>();
        for (Sender sender : senders) {
            new ExecutorCompletionService<>(sender.executor, finished).submit(() -> {
                sender.send(phase);
                return null;
            });
        }
        for (int i = 0; i < senders.length; i++) {
            try {
                finished.take().get();
            } catch (ExecutionException e) {
                // The others may wait for the phase's start or for a permit
                stop();
                if (e.getCause() instanceof Exception cause) {
                    throw cause;
                }
                throw (Error) e.getCause();
            }
        }
    }

    /** Waits until all sent messages have been stored or have failed, see {@link #failure}. */
    void drain() throws InterruptedException {
        outstanding.acquire(maxOutstanding);
        outstanding.release(maxOutstanding);
    }

    /** The first failure of a message, or null. */
    Throwable failure() {
        return failure.get();
    }

    long completed() {
        return completed.get();
    }

    long warmupCompleted() {
        return warmupCompleted.get();
    }

    long measurementCompleted() {
        return measurementCompleted.get();
    }

    int pending() {
        return maxOutstanding - outstanding.availablePermits();
    }

    /** The next sequence of each device. To be used when nothing is being sent. */
    long[] deviceSequences() {
        return deviceSequences;
    }

    /**
     * Stops the threads, so that the producers can be closed. An interrupt doesn't end the wait, since the producers
     * would then be closed while they are still in use.
     */
    @Override
    public void close() throws Exception {
        stop();
        long deadlineNanos = System.nanoTime() + TimeUnit.SECONDS.toNanos(STOP_TIMEOUT_SECONDS);
        boolean interrupted = false;
        try {
            for (Sender sender : senders) {
                while (sender.executor != null && !sender.executor.isTerminated()) {
                    if (deadlineNanos - System.nanoTime() <= 0) {
                        throw new IllegalStateException("The gateways' sending threads didn't stop within "
                                + STOP_TIMEOUT_SECONDS + " s");
                    }
                    try {
                        sender.executor.awaitTermination(deadlineNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void stop() {
        for (Sender sender : senders) {
            if (sender.executor != null) {
                sender.executor.shutdownNow();
            }
        }
    }

    /** The messages that the threads share: which one is next, and when it is due. */
    private final class Phase {
        private final long messages;
        private final boolean measurement;
        private final PhaseStart phaseStart;
        private final AtomicLong next = new AtomicLong();
        private final CountDownLatch started = new CountDownLatch(1);
        private volatile long startNanos = System.nanoTime();

        private Phase(long messages, boolean measurement, PhaseStart phaseStart) {
            this.messages = messages;
            this.measurement = measurement;
            this.phaseStart = phaseStart;
        }

        /** The index of the next message to send, or {@code messages} when there are none left. */
        private long take() {
            return Math.min(next.getAndIncrement(), messages);
        }

        /** For the sender of the first message, once it can be sent. */
        private void start() throws Exception {
            if (phaseStart != null) {
                startNanos = phaseStart.run(startNanos);
            }
            started.countDown();
        }

        /** Waits until the message is due; for the index after the last one, until the phase's time is over. */
        private void awaitTurn(long index) throws InterruptedException {
            if (index == 0) {
                return;
            }
            started.await();
            long dueNanos = startNanos + index * intervalNanos;
            long wait;
            while ((wait = dueNanos - System.nanoTime()) > 0) {
                LockSupport.parkNanos(wait);
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
            }
        }
    }

    /** Sends the messages of its share of the gateways, on one thread. */
    private final class Sender {
        private final int index;
        // The sender's thread in every phase; null with one sender, which uses the caller's
        private final ExecutorService executor;
        private final int gatewayCount;
        // By the sender's gateways and the topics. An array for each thread, so that they don't share cache lines
        private final long[] producerSequences;
        private final SplittableRandom random;
        // The time that the client sends to the broker, which the applications compare the receipt with
        private final LongSupplier scheduledDeliverAt;

        private Sender(int index) {
            this.index = index;
            int threads = scenario.gateways().producer().sendThreads();
            executor = threads == 1 ? null : Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, THREAD_NAME_PREFIX + index);
                thread.setDaemon(true);
                return thread;
            });
            // Every threads-th gateway, so that the shares differ by at most one
            gatewayCount = (scenario.gatewayCount() - index + threads - 1) / threads;
            producerSequences = new long[gatewayCount * scenario.topicCount()];
            random = new SplittableRandom(RANDOM_SEED + index);
            IotScenario.ScheduledDelivery scheduledDelivery = scenario.behaviors().scheduledDelivery();
            scheduledDeliverAt = !scheduledDelivery.enabled() ? null : () -> {
                long delayMillis = scheduledDelivery.minDelayMillis() + random.nextInt(
                        scheduledDelivery.maxDelayMillis() - scheduledDelivery.minDelayMillis() + 1);
                return System.currentTimeMillis() + delayMillis;
            };
        }

        private void send(Phase phase) throws Exception {
            long message;
            while ((message = phase.take()) < phase.messages) {
                phase.awaitTurn(message);
                Throwable sendFailure = failure.get();
                if (sendFailure != null) {
                    throw new IllegalStateException("Telemetry send failed", sendFailure);
                }
                outstanding.acquire();
                if (executor != null && executor.isShutdown()) {
                    // The interrupt that stops this thread may have been lost in a client's call
                    throw new InterruptedException("The gateways' sending threads are stopping");
                }
                int device;
                do {
                    device = random.nextInt(scenario.deviceCount());
                } while (!devicesInFlight.add(device));
                int ownGateway = random.nextInt(gatewayCount);
                int gateway = index + senders.length * ownGateway;
                int topic = device % scenario.topicCount();
                int producerIndex = gateway * scenario.topicCount() + topic;
                GatewayProducer producer = producers[producerIndex];
                if (producer == null) {
                    producer = producerFactory.create(gateway, topic);
                    producers[producerIndex] = producer;
                }
                if (message == 0) {
                    phase.start();
                }
                send(producer, device, producerSequences[ownGateway * scenario.topicCount() + topic]++,
                        phase.measurement);
            }
            phase.awaitTurn(phase.messages);
        }

        private void send(GatewayProducer producer, int device, long producerSequence, boolean measurement) {
            long deviceSequence = deviceSequences[device]++;
            byte[] payload = TelemetryMessage.encode(device, deviceSequence, measurement, scenario.payloadBytes());
            long sendStartedNanos = System.nanoTime();
            producer.send(device, producerSequence, payload, measurement ? scheduledDeliverAt : null)
                    .whenComplete((messageId, error) -> {
                        if (error != null) {
                            failure.compareAndSet(null, error);
                        } else {
                            completed.incrementAndGet();
                            sendLatency.recordNanos(System.nanoTime() - sendStartedNanos, measurement);
                            if (measurement) {
                                measurementCompleted.incrementAndGet();
                            } else {
                                warmupCompleted.incrementAndGet();
                            }
                        }
                        devicesInFlight.remove(device);
                        outstanding.release();
                    });
        }
    }
}
