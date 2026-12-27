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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.LongSupplier;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class GatewaySendersTest {
    private static final int GATEWAYS = 10;
    private static final int TOPICS = 3;

    private ScheduledExecutorService broker;
    private Path latencyLog;
    private HdrLatencyRecorder sendLatency;
    // What was sent, in the order of the calls, guarded by itself
    private final List<Sent> sent = new ArrayList<>();

    private record Sent(Thread thread, int gateway, int topic, int device, long producerSequence,
                        TelemetryMessage.Decoded message, long nanos) {
    }

    @BeforeMethod
    public void setUp() throws Exception {
        broker = Executors.newScheduledThreadPool(2);
        latencyLog = Files.createTempFile("gateway-senders", ".hdr");
        sendLatency = new HdrLatencyRecorder(latencyLog, PerformanceTool.MAX_LATENCY_MICROS);
        sent.clear();
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        broker.shutdownNow();
        sendLatency.close();
        Files.deleteIfExists(latencyLog);
    }

    @DataProvider
    public static Object[][] threads() {
        return new Object[][] {{1}, {3}, {4}, {GATEWAYS}};
    }

    @Test(dataProvider = "threads", timeOut = 60_000)
    public void sendsEveryMessageOnceInTheOrderOfItsDeviceAndProducer(int threads) throws Exception {
        int maxOutstanding = 12;
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();
        Set<Integer> devicesInFlight = ConcurrentHashMap.newKeySet();
        List<Integer> overlapping = Collections.synchronizedList(new ArrayList<>());
        // Every thread sends in each phase, however they are scheduled: the first sends wait for each other
        CyclicBarrier firstSends = new CyclicBarrier(threads);
        Set<Thread> haveSent = ConcurrentHashMap.newKeySet();
        try (GatewaySenders senders = senders(threads, maxOutstanding, 0, device -> {
            if (haveSent.add(Thread.currentThread())) {
                await(firstSends);
            }
            maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            if (!devicesInFlight.add(device)) {
                overlapping.add(device);
            }
            CompletableFuture<Void> stored = new CompletableFuture<>();
            broker.schedule(() -> {
                devicesInFlight.remove(device);
                inFlight.decrementAndGet();
                stored.complete(null);
            }, 50, TimeUnit.MICROSECONDS);
            return stored;
        })) {
            senders.send(1_000, false, null);
            senders.drain();
            assertThat(senders.warmupCompleted()).isEqualTo(1_000);
            haveSent.clear();
            senders.send(4_000, true, null);
            senders.drain();
            assertThat(senders.failure()).isNull();
            assertThat(senders.completed()).isEqualTo(5_000);
            assertThat(senders.measurementCompleted()).isEqualTo(4_000);
            assertThat(senders.pending()).isZero();

            assertThat(sent).hasSize(5_000);
            assertThat(sent.subList(0, 1_000)).noneMatch(message -> message.message().measurement());
            assertThat(sent.subList(1_000, 5_000)).allMatch(message -> message.message().measurement());
            Map<Integer, Long> nextOfDevice = new HashMap<>();
            Map<Integer, Long> nextOfProducer = new HashMap<>();
            Map<Integer, Thread> threadOfGateway = new HashMap<>();
            for (Sent message : sent) {
                assertThat(message.message().sequence()).isEqualTo(nextOfDevice.merge(message.device(), 1L, Long::sum)
                        - 1);
                assertThat(message.producerSequence()).isEqualTo(nextOfProducer.merge(
                        message.gateway() * TOPICS + message.topic(), 1L, Long::sum) - 1);
                assertThat(message.topic()).isEqualTo(message.device() % TOPICS);
                assertThat(threadOfGateway.computeIfAbsent(message.gateway(), gateway -> message.thread()))
                        .as("a gateway's thread").isSameAs(message.thread());
            }
            nextOfDevice.forEach((device, next) ->
                    assertThat(senders.deviceSequences()[device]).isEqualTo(next));
            assertThat(new HashSet<>(threadOfGateway.values())).hasSize(threads);
            threadOfGateway.forEach((gateway, thread) -> assertThat(thread.getName()).isEqualTo(threads == 1
                    ? Thread.currentThread().getName() : GatewaySenders.THREAD_NAME_PREFIX + gateway % threads));
        }
        assertThat(overlapping).as("devices with two messages in flight").isEmpty();
        assertThat(maxInFlight.get()).isLessThanOrEqualTo(maxOutstanding);
    }

    @Test
    public void oneThreadDrawsTheDevicesAndGatewaysAsBefore() throws Exception {
        try (GatewaySenders senders = senders(1, 20, 0, device -> CompletableFuture.completedFuture(null))) {
            senders.send(500, false, null);
            senders.send(500, true, null);
        }
        SplittableRandom random = new SplittableRandom(0x51c0ffeeL);
        for (Sent message : sent) {
            assertThat(message.device()).isEqualTo(random.nextInt(100));
            assertThat(message.gateway()).isEqualTo(random.nextInt(GATEWAYS));
        }
    }

    @Test(dataProvider = "threads", timeOut = 60_000)
    public void theRateIsForAllThreadsAndStartsWithThePhase(int threads) throws Exception {
        List<Long> starts = new ArrayList<>();
        try (GatewaySenders senders = senders(threads, 20, 1_000, device -> CompletableFuture.completedFuture(null))) {
            senders.send(300, true, startNanos -> {
                assertThat(sent).isEmpty();
                Thread.sleep(200);
                starts.add(System.nanoTime());
                return starts.get(0);
            });
            long finishedNanos = System.nanoTime();
            assertThat(starts).hasSize(1);
            assertThat(sent).hasSize(300);
            // No message is sent before it is due, so the wait before the start hasn't become a burst
            List<Long> times = sent.stream().map(Sent::nanos).sorted().toList();
            for (int i = 0; i < times.size(); i++) {
                assertThat(times.get(i) - starts.get(0)).isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(i));
            }
            assertThat(finishedNanos - starts.get(0)).isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(300));
        }
    }

    @Test(dataProvider = "threads", timeOut = 60_000)
    public void stopsAfterAMessageFails(int threads) throws Exception {
        IllegalStateException failure = new IllegalStateException("not stored");
        AtomicInteger count = new AtomicInteger();
        try (GatewaySenders senders = senders(threads, 20, 0, device -> count.incrementAndGet() == 100
                ? CompletableFuture.failedFuture(failure) : CompletableFuture.completedFuture(null))) {
            assertThatThrownBy(() -> senders.send(Long.MAX_VALUE, true, null)).hasCause(failure);
            assertThat(senders.failure()).isSameAs(failure);
        }
        // The other threads may send more until the failure is recorded
        assertThat(count.get()).isGreaterThanOrEqualTo(100);
    }

    @Test(dataProvider = "threads", timeOut = 60_000)
    public void stopsWhenThePhaseCannotStart(int threads) throws Exception {
        IllegalStateException failure = new IllegalStateException("not started");
        try (GatewaySenders senders = senders(threads, 20, 0, device -> CompletableFuture.completedFuture(null))) {
            assertThatThrownBy(() -> senders.send(100, true, startNanos -> {
                throw failure;
            })).isSameAs(failure);
        }
        assertThat(sent).isEmpty();
    }

    @Test(timeOut = 60_000)
    public void closeWaitsForTheThreadsAlsoWhenInterrupted() throws Exception {
        CountDownLatch sending = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        AtomicBoolean finished = new AtomicBoolean();
        GatewaySenders senders = senders(2, 20, 0, device -> {
            if (sending.getCount() == 1 && Thread.currentThread().getName().endsWith("-0")) {
                sending.countDown();
                // A send that an interrupt doesn't end
                while (finish.getCount() > 0) {
                    try {
                        finish.await();
                    } catch (InterruptedException e) {
                        // waits on
                    }
                }
                finished.set(true);
            }
            return CompletableFuture.completedFuture(null);
        });
        Thread coordinator = new Thread(() -> {
            try {
                senders.send(Long.MAX_VALUE, true, null);
            } catch (Exception e) {
                // the interrupt below
            }
        });
        coordinator.start();
        sending.await();
        coordinator.interrupt();
        coordinator.join();

        broker.schedule(finish::countDown, 200, TimeUnit.MILLISECONDS);
        Thread.currentThread().interrupt();
        senders.close();
        assertThat(Thread.interrupted()).as("the interrupt is kept").isTrue();
        assertThat(finished).isTrue();
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private interface Broker {
        CompletableFuture<Void> store(int device);
    }

    private GatewaySenders senders(int threads, int maxOutstanding, int rate, Broker storage) {
        IotScenario scenario = new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(1, 1_000), rate, new IotScenario.Payload(64), new IotScenario.Devices(100),
                new IotScenario.Gateways(GATEWAYS, new IotScenario.Producer(1, 1, maxOutstanding, true, false, null,
                        null, null, null, null, threads, null), null),
                new IotScenario.Topics(TOPICS, "persistent://public/default/iot-"),
                new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(2, 2), null), null, 300);
        return new GatewaySenders(scenario, new GatewayProducer[GATEWAYS * TOPICS],
                (gateway, topic) -> new GatewayProducer() {
                    @Override
                    public CompletableFuture<?> send(long deviceId, long sequenceId, byte[] payload,
                                                     LongSupplier deliverAt) {
                        synchronized (sent) {
                            sent.add(new Sent(Thread.currentThread(), gateway, topic, (int) deviceId,
                                    sequenceId, TelemetryMessage.decode(payload), System.nanoTime()));
                        }
                        return storage.store((int) deviceId);
                    }

                    @Override
                    public void close() {
                    }
                }, sendLatency);
    }
}
