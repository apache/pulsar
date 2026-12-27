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
import java.util.BitSet;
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
import org.apache.pulsar.client.api.v5.Transaction;

/**
 * Sends the gateways' messages, each from a random gateway for a random device, from one or several threads.
 *
 * <p>A run consists of phases, the warmup rounds and the measurement. The threads take the messages of a phase from one
 * count and one schedule, so the number of messages and the rate hold for all of them together, and so does
 * {@code maxOutstanding}. With one thread, the caller of {@link #send} sends the messages itself, except with
 * {@code gateways.producer.transactions}.
 *
 * <p>Each gateway belongs to one thread, which alone uses its producers, so that a producer's sequence IDs are sent in
 * their order. A device isn't tied to a gateway: each of its messages may go through another one. Its order holds
 * because a device has at most one message in flight, whichever thread sends it.
 *
 * <p>With {@code gateways.producer.transactions}, a thread sends a group of messages one after another through one
 * gateway, by default in a transaction, and commits it before it takes the next group. The group's devices are its own
 * until then. So the threads are the most transactions at the same time, and each has one message in flight.
 */
final class GatewaySenders implements AutoCloseable {
    static final String THREAD_NAME_PREFIX = "gateway-send-";
    private static final long RANDOM_SEED = 0x51c0ffeeL;
    private static final int STOP_TIMEOUT_SECONDS = 10;
    private static final int ATTEMPT_CHECK_MILLIS = 100;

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
    // With gateways.producer.transactions; null without
    private final IotScenario.SendTransactions transactions;
    private final SendTransactionStats transactionStats;
    // The groups of the earlier phases, so that every nth is aborted across the phases
    private long earlierGroups;
    // Times the groups, and so their limit
    private final LongSupplier groupClock;
    private final Sender[] senders;

    /**
     * @param producers the producers by gateway and topic, {@code gateway * topics + topic}; those that are null are
     *                  created with {@code producerFactory}, into this array, which the caller closes after this
     */
    GatewaySenders(IotScenario scenario, GatewayProducer[] producers, ProducerFactory producerFactory,
                   HdrLatencyRecorder sendLatency) {
        this(scenario, producers, producerFactory, sendLatency, System::nanoTime);
    }

    /** With another clock than {@link System#nanoTime} for the groups' times and limit, for tests. */
    GatewaySenders(IotScenario scenario, GatewayProducer[] producers, ProducerFactory producerFactory,
                   HdrLatencyRecorder sendLatency, LongSupplier groupClock) {
        this.groupClock = groupClock;
        this.scenario = scenario;
        this.producers = producers;
        this.producerFactory = producerFactory;
        this.sendLatency = sendLatency;
        intervalNanos = scenario.rate() == 0 ? 0 : TimeUnit.SECONDS.toNanos(1) / scenario.rate();
        maxOutstanding = Math.min(scenario.gateways().producer().maxOutstanding(), scenario.deviceCount());
        outstanding = new Semaphore(maxOutstanding);
        deviceSequences = new long[scenario.deviceCount()];
        transactions = scenario.gateways().producer().transactions();
        transactionStats = transactions != null ? new SendTransactionStats(transactions) : null;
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
        if (senders[0].executor == null) {
            senders[0].send(phase);
            return;
        }
        BlockingQueue<Future<Void>> finished = new LinkedBlockingQueue<>();
        for (Sender sender : senders) {
            new ExecutorCompletionService<>(sender.executor, finished).submit(() -> {
                if (transactions != null) {
                    sender.sendGroups(phase);
                } else {
                    sender.send(phase);
                }
                return null;
            });
        }
        awaitSenders(finished, senders.length);
        if (transactions != null) {
            earlierGroups += messages / transactions.messages();
        }
    }

    private void awaitSenders(BlockingQueue<Future<Void>> finished, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            Future<Void> next = transactions == null ? finished.take()
                    : finished.poll(ATTEMPT_CHECK_MILLIS, TimeUnit.MILLISECONDS);
            while (next == null) {
                requireAttemptsInTime();
                next = finished.poll(ATTEMPT_CHECK_MILLIS, TimeUnit.MILLISECONDS);
            }
            try {
                next.get();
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

    // The client's blocking calls have no time limit of their own, but an interrupt ends them
    private void requireAttemptsInTime() {
        for (Sender sender : senders) {
            // Before the attempt, so that one that is still going on then has taken at least until this time
            long nanos = groupClock.getAsLong();
            Long startedNanos = sender.attemptStartedNanos;
            if (startedNanos != null) {
                try {
                    requireInTime(startedNanos, nanos);
                } catch (IllegalStateException e) {
                    stop();
                    throw e;
                }
            }
        }
    }

    private void requireInTime(long startedNanos, long nanos) {
        if (nanos - startedNanos > TimeUnit.SECONDS.toNanos(transactions.timeoutSeconds())) {
            throw new IllegalStateException("A group of " + transactions.messages() + " message(s) in mode "
                    + transactions.mode() + ", or a segment's marker, didn't end within"
                    + " gateways.producer.transactions.timeoutSeconds, " + transactions.timeoutSeconds()
                    + " s. If a transaction was being committed, its outcome is unknown");
        }
    }

    /**
     * With {@code gateways.producer.transactions}: ends each segment with a marker, sent without a transaction. To be
     * used after the last phase, when every transaction has ended.
     */
    void endSegments() throws Exception {
        BlockingQueue<Future<Void>> finished = new LinkedBlockingQueue<>();
        new ExecutorCompletionService<>(senders[0].executor, finished).submit(() -> {
            senders[0].endSegments();
            return null;
        });
        awaitSenders(finished, 1);
    }

    /** What was sent with {@code gateways.producer.transactions}, or null without it. */
    SendTransactionStats transactionStats() {
        return transactionStats;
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
            return take(1);
        }

        /** The index of the first of {@code count} messages to send, or {@code messages} when there are none left. */
        private long take(int count) {
            return Math.min(next.getAndAdd(count), messages);
        }

        /** When the message is due, once the phase has started. */
        private long dueNanos(long index) {
            return startNanos + index * intervalNanos;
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
            long dueNanos = dueNanos(index);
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
        // For the time limit of a group or marker, which another thread checks too; null when none is being sent. It's
        // reset before the time of the end is taken, so that the other thread can't find one late that ended in time
        private volatile Long attemptStartedNanos;

        private Sender(int index) {
            this.index = index;
            int threads = scenario.gateways().producer().sendThreads();
            // Transactions always have it, since their time limit interrupts it
            executor = threads == 1 && transactions == null ? null : Executors.newSingleThreadExecutor(runnable -> {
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
                requireRunning();
                int device;
                do {
                    device = random.nextInt(scenario.deviceCount());
                } while (!devicesInFlight.add(device));
                int ownGateway = random.nextInt(gatewayCount);
                int gateway = index + senders.length * ownGateway;
                int topic = device % scenario.topicCount();
                GatewayProducer producer = producer(gateway, topic);
                if (message == 0) {
                    phase.start();
                }
                send(producer, device, producerSequences[ownGateway * scenario.topicCount() + topic]++,
                        phase.measurement);
            }
            phase.awaitTurn(phase.messages);
        }

        private void requireRunning() throws InterruptedException {
            if (executor != null && executor.isShutdown()) {
                // The interrupt that stops this thread may have been lost in a client's call
                throw new InterruptedException("The gateways' sending threads are stopping");
            }
        }

        private GatewayProducer producer(int gateway, int topic) throws Exception {
            int producerIndex = gateway * scenario.topicCount() + topic;
            GatewayProducer producer = producers[producerIndex];
            if (producer == null) {
                producer = producerFactory.create(gateway, topic);
                producers[producerIndex] = producer;
            }
            return producer;
        }

        /** Sends groups of messages, each in a transaction or plainly. The scenario has one topic then. */
        private void sendGroups(Phase phase) throws Exception {
            int messages = transactions.messages();
            long message;
            while ((message = phase.take(messages)) < phase.messages) {
                phase.awaitTurn(message);
                requireRunning();
                int ownGateway = random.nextInt(gatewayCount);
                GatewayProducer producer = producer(index + senders.length * ownGateway, 0);
                if (message == 0) {
                    phase.start();
                }
                int[] devices = new int[transactions.sameDevice() ? 1 : messages];
                int reserved = 0;
                try {
                    while (reserved < devices.length) {
                        int device = random.nextInt(scenario.deviceCount());
                        if (devicesInFlight.add(device)) {
                            devices[reserved++] = device;
                        }
                    }
                    boolean abortFirst = transactions.abortEvery() > 0
                            && (earlierGroups + message / messages + 1) % transactions.abortEvery() == 0;
                    if (abortFirst) {
                        // The same messages follow in a transaction that is committed, as an application would retry
                        attempt(producer, ownGateway, devices, phase.measurement, true);
                    }
                    long endedNanos = attempt(producer, ownGateway, devices, phase.measurement, false);
                    if (phase.measurement && intervalNanos > 0) {
                        transactionStats.measuredFromSchedule(endedNanos - phase.dueNanos(message));
                    }
                } finally {
                    for (int i = 0; i < reserved; i++) {
                        devicesInFlight.remove(devices[i]);
                    }
                }
            }
            phase.awaitTurn(phase.messages);
        }

        /** Sends a group's messages once, and returns when that ended. */
        private long attempt(GatewayProducer producer, int ownGateway, int[] devices, boolean measurement,
                             boolean abort) throws Exception {
            long startedNanos = groupClock.getAsLong();
            attemptStartedNanos = startedNanos;
            try {
                Transaction transaction = transactions.transactional() ? producer.newTransaction() : null;
                long createdNanos = groupClock.getAsLong();
                BitSet segments = new BitSet();
                for (int i = 0; i < transactions.messages(); i++) {
                    int device = devices[i % devices.length];
                    // Counted on in deviceSequences only when the group is committed
                    long sequence = deviceSequences[device] + i / devices.length;
                    byte[] payload = abort
                            ? TelemetryMessage.encodeAborted(device, sequence, measurement, scenario.payloadBytes())
                            : TelemetryMessage.encode(device, sequence, measurement, scenario.payloadBytes());
                    // Never one that was used before, also in an aborted transaction: the broker would drop the message
                    long producerSequence = producerSequences[ownGateway]++;
                    long sendStartedNanos = groupClock.getAsLong();
                    requireInTime(startedNanos, sendStartedNanos);
                    // Always free: each thread has one, and the threads are at most maxOutstanding and the devices
                    outstanding.acquire();
                    try {
                        producer.sendAndWait(device, producerSequence, payload, transaction);
                    } finally {
                        outstanding.release();
                    }
                    if (!abort) {
                        sendLatency.recordNanos(groupClock.getAsLong() - sendStartedNanos, measurement);
                    }
                    segments.set(SegmentRangeRouter.partition(TelemetryMessage.stringKey(device), segmentCount()));
                }
                long sentNanos = groupClock.getAsLong();
                requireInTime(startedNanos, sentNanos);
                if (transaction != null) {
                    if (abort) {
                        transaction.abort();
                    } else {
                        transaction.commit();
                    }
                }
                attemptStartedNanos = null;
                long endedNanos = groupClock.getAsLong();
                requireInTime(startedNanos, endedNanos);
                transactionStats.ended(abort, segments.cardinality());
                if (abort) {
                    return endedNanos;
                }
                if (measurement) {
                    transactionStats.measured(createdNanos - startedNanos, endedNanos - sentNanos,
                            endedNanos - startedNanos);
                }
                for (int device : devices) {
                    deviceSequences[device] += transactions.messages() / devices.length;
                }
                completed.addAndGet(transactions.messages());
                (measurement ? measurementCompleted : warmupCompleted).addAndGet(transactions.messages());
                return endedNanos;
            } finally {
                attemptStartedNanos = null;
            }
        }

        private int segmentCount() {
            return scenario.topics().scalable().initialSegments();
        }

        private void endSegments() throws Exception {
            GatewayProducer producer = producer(index, 0);
            BitSet ended = new BitSet();
            // For each segment, the first device whose key the topic routes to it
            for (int device = 0, left = segmentCount(); left > 0; device++) {
                requireRunning();
                int segment = SegmentRangeRouter.partition(TelemetryMessage.stringKey(device), segmentCount());
                if (ended.get(segment)) {
                    continue;
                }
                long startedNanos = groupClock.getAsLong();
                attemptStartedNanos = startedNanos;
                try {
                    producer.sendAndWait(device, producerSequences[0]++,
                            TelemetryMessage.encodeEndOfSegment(device, segment, scenario.payloadBytes()), null);
                } finally {
                    attemptStartedNanos = null;
                }
                requireInTime(startedNanos, groupClock.getAsLong());
                ended.set(segment);
                left--;
            }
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
