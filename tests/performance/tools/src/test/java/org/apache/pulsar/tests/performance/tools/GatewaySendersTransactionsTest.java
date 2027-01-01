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
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import org.apache.pulsar.client.api.v5.MessageBuilder;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.async.AsyncTransaction;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class GatewaySendersTransactionsTest {
    private static final int GATEWAYS = 8;
    private static final int SEGMENTS = 4;

    private Path latencyLog;
    private HdrLatencyRecorder sendLatency;
    // What was sent, in the order of the calls
    private final List<Sent> sent = Collections.synchronizedList(new ArrayList<>());
    private final List<TestTransaction> created = Collections.synchronizedList(new ArrayList<>());

    // Added to the clock of the groups
    private final AtomicLong passedNanos = new AtomicLong();

    private void passSeconds(int seconds) {
        passedNanos.addAndGet(TimeUnit.SECONDS.toNanos(seconds));
    }

    private record Sent(int gateway, long device, long producerSequence, TelemetryMessage.Decoded message,
                        Transaction transaction) {
    }

    /** What the broker does with each call, before it returns. */
    private interface Broker {
        default void create() throws Exception {
        }

        default void store(Sent message) throws Exception {
        }

        default void end(TestTransaction transaction, boolean commit) throws Exception {
        }
    }

    private static final class TestTransaction implements Transaction {
        private final Broker broker;
        private final Thread thread = Thread.currentThread();
        private volatile State state = State.OPEN;

        private TestTransaction(Broker broker) {
            this.broker = broker;
        }

        @Override
        public void commit() {
            end(true);
        }

        @Override
        public void abort() {
            end(false);
        }

        private void end(boolean commit) {
            assertThat(state).isEqualTo(State.OPEN);
            state = commit ? State.COMMITTING : State.ABORTING;
            try {
                broker.end(this, commit);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            state = commit ? State.COMMITTED : State.ABORTED;
        }

        @Override
        public AsyncTransaction async() {
            throw new UnsupportedOperationException();
        }

        @Override
        public State state() {
            return state;
        }
    }

    @BeforeMethod
    public void setUp() throws Exception {
        latencyLog = Files.createTempFile("gateway-senders", ".hdr");
        sendLatency = new HdrLatencyRecorder(latencyLog, PerformanceTool.MAX_LATENCY_MICROS);
        sent.clear();
        created.clear();
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        sendLatency.close();
        Files.deleteIfExists(latencyLog);
    }

    @DataProvider
    public static Object[][] groups() {
        // threads, whether a group has one device, and the devices, the fewest that the scenario allows
        return new Object[][] {{1, true, 2}, {1, false, 20}, {4, true, 8}, {4, false, 80}, {GATEWAYS, true, 1000}};
    }

    @Test(dataProvider = "groups", timeOut = 60_000)
    public void commitsEachGroupOnceInTheOrderOfItsDevices(int threads, boolean sameDevice, int devices)
            throws Exception {
        try (GatewaySenders senders = senders(threads, devices, 0,
                new IotScenario.SendTransactions("transaction", 10, sameDevice, 5, 60), new Broker() { })) {
            senders.send(100, false, null);
            senders.drain();
            assertThat(senders.warmupCompleted()).isEqualTo(100);
            assertThat(created).hasSize(12);
            senders.send(500, true, null);
            senders.drain();
            assertThat(senders.completed()).isEqualTo(600);
            assertThat(senders.measurementCompleted()).isEqualTo(500);
            assertThat(senders.pending()).isZero();

            // 60 groups, of which each fifth was aborted first
            assertThat(created).hasSize(72);
            Map<Transaction, List<Sent>> groups = new HashMap<>();
            sent.forEach(message -> groups.computeIfAbsent(message.transaction(), key -> new ArrayList<>())
                    .add(message));
            assertThat(created.stream().filter(transaction -> transaction.state() == Transaction.State.ABORTED))
                    .hasSize(12);
            Map<Long, Long> nextOfDevice = new HashMap<>();
            Map<Integer, Long> nextOfProducer = new HashMap<>();
            long segments = 0;
            for (Sent message : sent) {
                // Not used again after an abort, since the broker would drop the message
                assertThat(message.producerSequence()).isEqualTo(
                        nextOfProducer.merge(message.gateway(), 1L, Long::sum) - 1);
            }
            for (int i = 0; i < created.size(); i++) {
                TestTransaction transaction = created.get(i);
                List<Sent> group = groups.get(transaction);
                assertThat(group).hasSize(10);
                assertThat(new HashSet<>(group.stream().map(Sent::gateway).toList())).hasSize(1);
                assertThat(new HashSet<>(group.stream().map(Sent::device).toList())).hasSize(sameDevice ? 1 : 10);
                segments += group.stream().map(message -> SegmentRangeRouter.partition(
                        TelemetryMessage.stringKey(message.device()), SEGMENTS)).distinct().count();
                boolean aborted = transaction.state() == Transaction.State.ABORTED;
                assertThat(group).allMatch(message -> message.message().aborted() == aborted);
                if (aborted) {
                    // The thread's next transaction sends the same again
                    TestTransaction next = created.subList(i + 1, created.size()).stream()
                            .filter(other -> other.thread == transaction.thread).findFirst().orElseThrow();
                    assertThat(next.state()).isEqualTo(Transaction.State.COMMITTED);
                    assertThat(groups.get(next).stream().map(message -> message.message().sequence()).toList())
                            .isEqualTo(group.stream().map(message -> message.message().sequence()).toList());
                    assertThat(groups.get(next).stream().map(Sent::device).toList())
                            .isEqualTo(group.stream().map(Sent::device).toList());
                }
            }
            for (Sent message : sent) {
                if (!message.message().aborted()) {
                    assertThat(message.message().sequence()).isEqualTo(
                            nextOfDevice.merge(message.device(), 1L, Long::sum) - 1);
                }
            }
            nextOfDevice.forEach((device, next) ->
                    assertThat(senders.deviceSequences()[device.intValue()]).isEqualTo(next));

            JsonNode stats = stats(senders);
            assertThat(stats.path("committed").asLong()).isEqualTo(60);
            assertThat(stats.path("aborted").asLong()).isEqualTo(12);
            assertThat(stats.path("sentMessages").asLong()).isEqualTo(720);
            assertThat(stats.path("segments").asLong()).isEqualTo(segments);
            assertThat(stats.path("measured").asLong()).isEqualTo(50);
            assertThat(stats.path("commitMillis").isObject()).isTrue();
            assertThat(stats.path("scheduledMillis").isNull()).as("without a rate").isTrue();
        }
    }

    @Test(timeOut = 60_000)
    public void aThreadWaitsForEachMessageAndKeepsTheDevicesUntilTheEnd() throws Exception {
        Set<Long> devicesInUse = ConcurrentHashMap.newKeySet();
        List<String> overlapping = Collections.synchronizedList(new ArrayList<>());
        Map<Thread, Long> deviceOfThread = new ConcurrentHashMap<>();
        AtomicInteger open = new AtomicInteger();
        AtomicInteger mostOpen = new AtomicInteger();
        // All threads have a transaction open at the same time
        CyclicBarrier firstCreations = new CyclicBarrier(4);
        Set<Thread> haveCreated = ConcurrentHashMap.newKeySet();
        Broker broker = new Broker() {
            @Override
            public void create() throws Exception {
                mostOpen.accumulateAndGet(open.incrementAndGet(), Math::max);
                if (haveCreated.add(Thread.currentThread())) {
                    firstCreations.await(30, TimeUnit.SECONDS);
                }
            }

            @Override
            public void store(Sent message) {
                Long before = deviceOfThread.put(Thread.currentThread(), message.device());
                if (before == null && !devicesInUse.add(message.device())) {
                    overlapping.add("device " + message.device());
                }
            }

            @Override
            public void end(TestTransaction transaction, boolean commit) {
                devicesInUse.remove(deviceOfThread.remove(Thread.currentThread()));
                open.decrementAndGet();
            }
        };
        try (GatewaySenders senders = senders(4, 8, 0,
                new IotScenario.SendTransactions("transaction", 10, true, 0, 60), broker)) {
            senders.send(4_000, true, null);
        }
        assertThat(overlapping).isEmpty();
        assertThat(mostOpen.get()).isEqualTo(4);
    }

    @Test(timeOut = 60_000)
    public void sendsTheSameGroupsWithoutTransactions() throws Exception {
        try (GatewaySenders senders = senders(2, 100, 0, new IotScenario.SendTransactions("plain", 10, false, 0, 60),
                new Broker() { })) {
            senders.send(200, true, null);
            assertThat(created).isEmpty();
            assertThat(sent).hasSize(200).allMatch(message -> message.transaction() == null);
            JsonNode stats = stats(senders);
            assertThat(stats.path("committed").asLong()).isEqualTo(20);
            assertThat(stats.path("createMillis").isNull()).isTrue();
            assertThat(stats.path("commitMillis").isNull()).isTrue();
            assertThat(stats.path("groupMillis").isObject()).isTrue();
        }
    }

    @Test(timeOut = 60_000)
    public void theRateIsThatOfTheMessagesAndLatenessCounts() throws Exception {
        long[] start = new long[1];
        List<Long> creations = Collections.synchronizedList(new ArrayList<>());
        Broker broker = new Broker() {
            @Override
            public void create() throws Exception {
                creations.add(System.nanoTime());
                if (creations.size() == 1) {
                    // The only thread is late for the groups that are due meanwhile
                    Thread.sleep(300);
                }
            }
        };
        try (GatewaySenders senders = senders(1, 100, 1_000,
                new IotScenario.SendTransactions("transaction", 10, false, 0, 60), broker)) {
            senders.send(500, true, startNanos -> {
                assertThat(creations).as("before the start").isEmpty();
                Thread.sleep(100);
                start[0] = System.nanoTime();
                return start[0];
            });
            assertThat(System.nanoTime() - start[0]).isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(500));
            for (int i = 0; i < creations.size(); i++) {
                assertThat(creations.get(i) - start[0]).isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(10L * i));
            }
            JsonNode stats = stats(senders);
            // Due after 10 ms and created after 300 ms, and the ones after it are late too
            assertThat(stats.at("/scheduledMillis/p50").asDouble()).isGreaterThan(20);
            assertThat(stats.at("/groupMillis/p50").asDouble())
                    .isLessThan(stats.at("/scheduledMillis/p50").asDouble());
        }
    }

    @DataProvider
    public static Object[][] steps() {
        return new Object[][] {{"create"}, {"store"}, {"commit"}, {"abort"}};
    }

    private static Broker failingAt(String step, Broker failure) {
        AtomicInteger calls = new AtomicInteger();
        return new Broker() {
            @Override
            public void create() throws Exception {
                if (step.equals("create") && calls.incrementAndGet() == 5) {
                    failure.create();
                }
            }

            @Override
            public void store(Sent message) throws Exception {
                if (step.equals("store") && calls.incrementAndGet() == 45) {
                    failure.create();
                }
            }

            @Override
            public void end(TestTransaction transaction, boolean commit) throws Exception {
                if (step.equals(commit ? "commit" : "abort") && calls.incrementAndGet() == 2) {
                    failure.create();
                }
            }
        };
    }

    @Test(dataProvider = "steps", timeOut = 60_000)
    public void stopsAfterAStepFails(String step) throws Exception {
        IllegalStateException failure = new IllegalStateException("not done");
        GatewaySenders senders = senders(4, 100, 0,
                new IotScenario.SendTransactions("transaction", 10, false, 2, 60), failingAt(step, new Broker() {
                    @Override
                    public void create() {
                        throw failure;
                    }
                }));
        try (senders) {
            assertThatThrownBy(() -> senders.send(10_000_000, true, null)).satisfies(e ->
                    assertThat(e == failure || e.getCause() == failure).isTrue());
        }
        // close() has waited for the threads. Each transaction was ended at most once, which it checks itself
        assertThat(senders.pending()).isZero();
    }

    @Test(dataProvider = "steps", timeOut = 60_000)
    public void stopsWhenAStepDoesNotEndInTime(String step) throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        AtomicInteger interrupted = new AtomicInteger();
        try (GatewaySenders senders = senders(1, 100, 0,
                new IotScenario.SendTransactions("transaction", 10, false, 2, 60), failingAt(step, new Broker() {
                    @Override
                    public void create() throws Exception {
                        passSeconds(61);
                        try {
                            never.await();
                        } catch (InterruptedException e) {
                            interrupted.incrementAndGet();
                            throw e;
                        }
                    }
                }))) {
            assertThatThrownBy(() -> senders.send(10_000_000, true, null))
                    .hasMessageContaining("didn't end within gateways.producer.transactions.timeoutSeconds, 60 s");
        }
        // close() has waited for the thread
        assertThat(interrupted.get()).isEqualTo(1);
    }

    @Test(timeOut = 60_000)
    public void abortsEveryNthGroupAcrossThePhasesAndCountsItsRetryFromTheSchedule() throws Exception {
        try (GatewaySenders senders = senders(1, 100, 10_000,
                new IotScenario.SendTransactions("transaction", 10, false, 5, 60), new Broker() { })) {
            senders.send(30, false, null);
            senders.send(30, false, null);
            assertThat(created).as("the fifth group is in the second round").hasSize(7);
            assertThat(created.get(4).state()).isEqualTo(Transaction.State.ABORTED);
            senders.send(40, true, null);
            // The tenth group is the last
            assertThat(created).hasSize(12);
            assertThat(created.get(10).state()).isEqualTo(Transaction.State.ABORTED);
        }
        try (GatewaySenders senders = senders(1, 100, 10_000,
                new IotScenario.SendTransactions("transaction", 10, false, 1, 60), new Broker() { })) {
            senders.send(100, true, null);
            JsonNode stats = stats(senders);
            assertThat(stats.path("aborted").asLong()).isEqualTo(10);
            assertThat(stats.path("measured").asLong()).isEqualTo(10);
            assertThat(stats.path("scheduledMillis").isObject()).isTrue();
        }
    }

    @Test(timeOut = 60_000)
    public void neitherTheNextMessageNorTheCommitStartsBeforeAMessageIsStored() throws Exception {
        CountDownLatch stored = new CountDownLatch(1);
        CountDownLatch lastStored = new CountDownLatch(1);
        CountDownLatch firstArrived = new CountDownLatch(1);
        CountDownLatch lastArrived = new CountDownLatch(1);
        Broker broker = new Broker() {
            @Override
            public void store(Sent message) throws Exception {
                if (sent.size() == 1) {
                    firstArrived.countDown();
                    stored.await();
                } else if (sent.size() == 10) {
                    lastArrived.countDown();
                    lastStored.await();
                }
            }
        };
        try (GatewaySenders senders = senders(1, 100, 0,
                new IotScenario.SendTransactions("transaction", 10, false, 0, 60), broker)) {
            CompletableFuture<Void> sending = CompletableFuture.runAsync(() -> {
                try {
                    senders.send(10, true, null);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });
            firstArrived.await();
            Thread.sleep(200);
            assertThat(sent).hasSize(1);
            stored.countDown();
            lastArrived.await();
            Thread.sleep(200);
            assertThat(created.get(0).state()).isEqualTo(Transaction.State.OPEN);
            assertThat(senders.completed()).isZero();
            lastStored.countDown();
            sending.get();
            assertThat(created.get(0).state()).isEqualTo(Transaction.State.COMMITTED);
        }
    }

    @Test(timeOut = 60_000)
    public void doesNotCountATransactionThatEndsTooLate() throws Exception {
        Broker broker = new Broker() {
            @Override
            public void end(TestTransaction transaction, boolean commit) {
                passSeconds(61);
            }
        };
        GatewaySenders senders = senders(1, 100, 0,
                new IotScenario.SendTransactions("transaction", 10, false, 0, 60), broker);
        try (senders) {
            assertThatThrownBy(() -> senders.send(10, true, null)).hasStackTraceContaining("didn't end within");
        }
        assertThat(created.get(0).state()).isEqualTo(Transaction.State.COMMITTED);
        assertThat(senders.completed()).isZero();
        assertThat(senders.pending()).isZero();
    }

    @DataProvider
    public static Object[][] lateMarkers() {
        // Whether the late call returns at all
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "lateMarkers", timeOut = 60_000)
    public void failsForAMarkerThatEndsTooLate(boolean returns) throws Exception {
        Broker broker = new Broker() {
            @Override
            public void store(Sent message) throws Exception {
                if (message.message().endOfSegment()) {
                    passSeconds(61);
                    if (!returns) {
                        new CountDownLatch(1).await();
                    }
                }
            }
        };
        try (GatewaySenders senders = senders(1, 100, 0,
                new IotScenario.SendTransactions("transaction", 10, false, 0, 60), broker)) {
            senders.send(10, true, null);
            assertThatThrownBy(senders::endSegments).hasStackTraceContaining("didn't end within");
        }
        assertThat(sent).as("the group and one marker").hasSize(11);
    }

    @DataProvider
    public static Object[][] lateMessages() {
        return new Object[][] {{3}, {10}};
    }

    @Test(dataProvider = "lateMessages", timeOut = 60_000)
    public void startsNothingMoreAfterTheTimeLimit(int lateMessage) throws Exception {
        Broker broker = new Broker() {
            @Override
            public void store(Sent message) {
                if (sent.size() == lateMessage) {
                    passSeconds(61);
                }
            }
        };
        try (GatewaySenders senders = senders(1, 100, 0,
                new IotScenario.SendTransactions("transaction", 10, false, 0, 60), broker)) {
            assertThatThrownBy(() -> senders.send(10, true, null)).hasStackTraceContaining("didn't end within");
        }
        assertThat(sent).hasSize(lateMessage);
        assertThat(created.get(0).state()).isEqualTo(Transaction.State.OPEN);
    }

    @Test(timeOut = 60_000)
    public void theTimeLimitIsThatOfEachTransactionAndEachMarker() throws Exception {
        Broker broker = new Broker() {
            @Override
            public void store(Sent message) {
                if (message.transaction() == null) {
                    passSeconds(40);
                }
            }

            @Override
            public void end(TestTransaction transaction, boolean commit) {
                passSeconds(40);
            }
        };
        try (GatewaySenders senders = senders(1, 100, 0,
                new IotScenario.SendTransactions("transaction", 10, false, 0, 60), broker)) {
            senders.send(30, true, null);
            senders.endSegments();
            assertThat(senders.completed()).isEqualTo(30);
        }
    }

    @Test
    public void sendsInTheTransactionWithTheBlockingCall() throws Exception {
        TestTransaction transaction = new TestTransaction(new Broker() { });
        for (Transaction given : new Transaction[] {transaction, null}) {
            Map<String, Object> calls = new HashMap<>();
            MessageBuilder<byte[]> builder = proxy(MessageBuilder.class, calls, null);
            Producer<byte[]> producer = proxy(Producer.class, new HashMap<>(), builder);
            PulsarClient client = proxy(PulsarClient.class, new HashMap<>(), transaction);
            ScalableGatewayClients.ScalableGatewayProducer gateway =
                    new ScalableGatewayClients.ScalableGatewayProducer(client, producer, null);
            assertThat(gateway.newTransaction()).isSameAs(transaction);
            gateway.sendAndWait(3, 7, new byte[] {1}, given);
            assertThat(calls).containsEntry("key", TelemetryMessage.stringKey(3)).containsEntry("sequenceId", 7L)
                    .containsKeys("value", "send");
            assertThat(calls.get("transaction")).isSameAs(given);
        }
    }

    // Records the first argument of each call, and returns the result, or itself without one
    @SuppressWarnings("unchecked")
    private static <T> T proxy(Class<?> type, Map<String, Object> calls, Object result) {
        return (T) Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, args) -> {
            calls.put(method.getName(), args == null ? null : args[0]);
            if (result != null) {
                return result;
            }
            return method.getReturnType().isInstance(proxy) ? proxy : null;
        });
    }

    @Test(timeOut = 60_000)
    public void endsEverySegmentOnceOutsideTransactions() throws Exception {
        try (GatewaySenders senders = senders(2, 100, 0,
                new IotScenario.SendTransactions("transaction", 10, false, 0, 60), new Broker() { })) {
            // The markers go through gateway 0. Its thread may start late and get none of a round's groups
            long next;
            do {
                senders.send(200, true, null);
                next = sent.stream().filter(message -> message.gateway() == 0).count();
            } while (next == 0);
            sent.clear();
            long completed = senders.completed();
            Map<Integer, Long> ends = new HashMap<>();
            senders.endSegments();
            for (Sent message : sent) {
                assertThat(message.message().endOfSegment()).isTrue();
                assertThat(message.transaction()).isNull();
                assertThat(message.gateway()).isZero();
                assertThat(message.producerSequence()).as("not used before").isEqualTo(next + ends.size());
                int segment = SegmentRangeRouter.partition(TelemetryMessage.stringKey(message.device()), SEGMENTS);
                assertThat(message.message().sequence()).isEqualTo(segment);
                ends.merge(segment, 1L, Long::sum);
            }
            assertThat(ends).hasSize(SEGMENTS).allSatisfy((segment, count) -> assertThat(count).isEqualTo(1));
            assertThat(senders.completed()).isEqualTo(completed);
        }
    }

    private static JsonNode stats(GatewaySenders senders) throws Exception {
        return new ObjectMapper().readTree(senders.transactionStats().toJson());
    }

    private GatewaySenders senders(int threads, int devices, int rate, IotScenario.SendTransactions transactions,
                                   Broker broker) {
        IotScenario scenario = new IotScenario("pulsar://localhost:6650", new IotScenario.Warmup(0, 0, 1, 0),
                new IotScenario.Measurement(1, 1_000), rate, new IotScenario.Payload(64),
                new IotScenario.Devices(devices, IotScenario.Devices.STRING_KEYS),
                new IotScenario.Gateways(GATEWAYS, new IotScenario.Producer(1, 1, 100, true, false, null, null, null,
                        null, null, threads, transactions), null, 1),
                new IotScenario.Topics(1, "topic://public/default/iot-", null, null,
                        new IotScenario.Scalable(SEGMENTS)),
                new IotScenario.Applications(1, 2, "app-", new IotScenario.Client(1, 1), null, null, null, null,
                        false, null, null, null, 1, null, IotScenario.Applications.STREAM_CONSUMER, null, null, null,
                        false, null, null, null, null),
                null, 300);
        return new GatewaySenders(scenario, new GatewayProducer[GATEWAYS], (gateway, topic) -> new GatewayProducer() {
            @Override
            public CompletableFuture<?> send(long deviceId, long sequenceId, byte[] payload, LongSupplier deliverAt) {
                throw new UnsupportedOperationException();
            }

            @Override
            public Transaction newTransaction() throws Exception {
                broker.create();
                TestTransaction transaction = new TestTransaction(broker);
                created.add(transaction);
                return transaction;
            }

            @Override
            public void sendAndWait(long deviceId, long sequenceId, byte[] payload, Transaction transaction)
                    throws Exception {
                assertThat(transaction == null || transaction.state() == Transaction.State.OPEN).isTrue();
                Sent message = new Sent(gateway, deviceId, sequenceId, TelemetryMessage.decode(payload), transaction);
                sent.add(message);
                broker.store(message);
            }

            @Override
            public void close() {
            }
        }, sendLatency, () -> System.nanoTime() + passedNanos.get());
    }
}
