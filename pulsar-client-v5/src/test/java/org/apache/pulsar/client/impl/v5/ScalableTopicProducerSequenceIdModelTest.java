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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.channel.EventLoopGroup;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import io.netty.util.concurrent.EventExecutor;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException;
import org.apache.pulsar.client.api.PulsarClientException.CryptoException;
import org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.MemoryLimitController;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TypedMessageBuilderImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.api.proto.ScalableTopicDAG;
import org.apache.pulsar.common.api.proto.SegmentState;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.Test;

/**
 * Runs {@link ScalableTopicProducer} against a model of the broker: segments with deduplication, which drop a
 * message whose sequence ID isn't above the highest one they have stored, but report it as sent, and which
 * refuse messages once they are sealed by a split or merge. A send that succeeds must have stored its message in
 * some segment, unless the application has sent it again after a later one.
 */
public class ScalableTopicProducerSequenceIdModelTest {

    private static final TopicName TOPIC = TopicName.get("topic://public/default/sequence-id-model");
    private static final int HISTORIES = 1000;
    private static final int STEPS = 60;

    /**
     * One application thread that sends increasing IDs, while sends are answered and refused, answers are lost,
     * segments split and merge, layouts arrive late, and segment producers take their time to be created. No send
     * fails, except those that the application cancels and sends again. An older layout that arrives after a newer
     * one isn't part of it: it can drop a segment that is still there, whose sends can fail then.
     */
    @Test(timeOut = 60_000)
    public void layoutChangesAloneLoseNothing() throws Exception {
        int sentDuringAHold = 0;
        for (int seed = 0; seed < HISTORIES; seed++) {
            sentDuringAHold += run(new History(seed, Application.SENDS_ON_WITHOUT_FAILURES), seed).sentDuringAHold;
        }
        // Not all sends wait while some do.
        assertThat(sentDuringAHold).isGreaterThan(HISTORIES);
    }

    /** An application that waits for each send before it calls the next one never loses a message. */
    @Test(timeOut = 60_000)
    public void anApplicationThatSendsOneAtATimeLosesNothing() throws Exception {
        int sentAgain = 0;
        for (int seed = 0; seed < HISTORIES; seed++) {
            sentAgain += run(new History(seed, Application.ONE_AT_A_TIME), seed).sentAgain;
        }
        assertThat(sentAgain).isGreaterThan(HISTORIES);
    }

    /**
     * After a failure, the application calls nothing new until all outstanding sends have a result, and then sends
     * the failed ones again in the order of their IDs. That loses nothing but those with a lower ID than one that
     * has been stored meanwhile, or still can be. Results arrive on an IO thread, or later on the callback executor.
     */
    @Test(timeOut = 60_000)
    public void anApplicationThatWaitsForAllResultsLosesOnlyIdsBelowAStoredOne() throws Exception {
        int sentAgain = 0;
        for (int seed = 0; seed < HISTORIES; seed++) {
            sentAgain += run(new History(seed, Application.WAITS_FOR_ALL_RESULTS), seed).sentAgain;
        }
        assertThat(sentAgain).isGreaterThan(HISTORIES);
    }

    private static History run(History history, int seed) {
        try {
            history.run();
        } catch (Throwable failure) {
            throw new AssertionError("seed " + seed + ":\n" + String.join("\n", history.log), failure);
        }
        return history;
    }

    /**
     * Several threads that share the producer and call send one at a time, on real executors, while segments
     * split and merge: each segment must be given the IDs in order, and store every message.
     */
    @Test(timeOut = 60_000)
    public void sendsOfSeveralThreadsKeepTheOrderOfTheirCalls() throws Exception {
        ExecutorService dispatchExecutor = Executors.newSingleThreadExecutor();
        ExecutorService threads = Executors.newCachedThreadPool();
        try {
            for (int round = 0; round < 40; round++) {
                verifyThreads(round, dispatchExecutor, threads);
            }
        } finally {
            threads.shutdownNow();
            dispatchExecutor.shutdownNow();
        }
    }

    private static void verifyThreads(int round, ExecutorService dispatchExecutor, ExecutorService threads)
            throws Exception {
        Cluster cluster = new Cluster(new Random(round));
        Client client = new Client(cluster, dispatchExecutor, MoreExecutors.newDirectExecutorService());
        Map<Long, CompletableFuture<?>> sends = new TreeMap<>();
        AtomicBoolean done = new AtomicBoolean();
        List<CompletableFuture<Void>> senders = new ArrayList<>();
        for (int thread = 0; thread < 4; thread++) {
            Random random = new Random(round * 10L + thread);
            senders.add(CompletableFuture.runAsync(() -> {
                for (int i = 0; i < 100; i++) {
                    String key = random.nextInt(4) == 0 ? null : "key-" + random.nextInt(50);
                    synchronized (sends) {
                        long id = sends.size();
                        sends.put(id, client.send(key, id));
                    }
                    if (random.nextInt(10) == 0) {
                        Thread.yield();
                    }
                }
            }, threads));
        }
        var layouts = CompletableFuture.runAsync(() -> {
            Random random = new Random(round);
            for (int i = 0; i < 6; i++) {
                sleep(2);
                cluster.changeLayout(random);
                if (random.nextBoolean()) {
                    sleep(1);
                }
                client.deliverLayout();
            }
        }, threads);
        var broker = CompletableFuture.runAsync(() -> {
            while (!done.get() && !Thread.currentThread().isInterrupted()) {
                if (!cluster.answerNext(false)) {
                    Thread.yield();
                }
            }
        }, threads);
        try {
            CompletableFuture.allOf(senders.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
            layouts.get(30, TimeUnit.SECONDS);
            CompletableFuture.allOf(sends.values().toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);
        } finally {
            done.set(true);
        }
        broker.get(30, TimeUnit.SECONDS);

        assertThat(cluster.stored()).as("round %s", round).containsExactlyElementsOf(sends.keySet());
        for (var segment : cluster.segments.values()) {
            assertThat(segment.received).as("round %s, segment %s", round, segment.id).isSorted();
        }
        assertThat(client.memory.currentUsage()).isZero();
        client.producer.closeAsync().get(10, TimeUnit.SECONDS);
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private enum Application {
        SENDS_ON_WITHOUT_FAILURES,
        WAITS_FOR_ALL_RESULTS,
        ONE_AT_A_TIME
    }

    /** One random history, in which everything runs on the test thread. */
    private static final class History {
        final List<String> log = new ArrayList<>();
        private final Random random;
        private final Cluster cluster;
        private final StepExecutor executor = new StepExecutor();
        private final Client client;
        /** The application's sends that it has not seen the result of yet. */
        private final Map<Long, CompletableFuture<?>> pending = new TreeMap<>();
        private final Map<Long, String> keys = new HashMap<>();
        private final TreeSet<Long> failed = new TreeSet<>();
        private final Set<Long> succeeded = new TreeSet<>();
        private final Set<Long> cancelled = new TreeSet<>();
        private long nextId = 1;
        /** New sends that a segment producer got at once while others were waiting. */
        private int sentDuringAHold;
        private final Application application;
        /** The results that don't arrive on an IO thread, if they can be late. */
        private final StepExecutor callbacks = new StepExecutor();
        /** How many failed messages the application has sent again with their IDs, except when it sends on. */
        private int sentAgain;

        History(int seed, Application application) {
            this.application = application;
            random = new Random(seed);
            cluster = new Cluster(random);
            client = new Client(cluster, executor,
                    application != Application.SENDS_ON_WITHOUT_FAILURES ? callbacks
                            : MoreExecutors.newDirectExecutorService());
        }

        private boolean answerNext(boolean answerLost) {
            client.onIoThread.set(application != Application.SENDS_ON_WITHOUT_FAILURES);
            try {
                return cluster.answerNext(answerLost);
            } finally {
                client.onIoThread.set(false);
            }
        }

        void run() throws Exception {
            for (int step = 0; step < STEPS; step++) {
                switch (random.nextInt(20)) {
                    case 0, 1, 2, 3, 4, 5, 6 -> sendNext();
                    case 7, 8, 9, 10, 11 -> {
                        log.add("answer " + answerNext(random.nextInt(8) == 0));
                    }
                    case 12, 13 -> {
                        cluster.changeLayout(random);
                        log.add("layout is now " + cluster.active());
                    }
                    case 14, 15 -> {
                        boolean older = random.nextInt(4) == 0
                                && application != Application.SENDS_ON_WITHOUT_FAILURES;
                        client.deliverLayout(older);
                        log.add(older ? "older layout delivered" : "layout delivered");
                    }
                    case 16, 17 -> log.add("producer created: " + cluster.finishCreation(
                            random.nextInt(6) == 0 && application != Application.SENDS_ON_WITHOUT_FAILURES));
                    case 18 -> {
                        if (application == Application.SENDS_ON_WITHOUT_FAILURES) {
                            continue;
                        }
                        log.add("time out " + client.fireTimeout(random));
                        client.runRetirementChecks();
                    }
                    default -> cancelOne();
                }
                executor.runAll();
                if (application == Application.SENDS_ON_WITHOUT_FAILURES || random.nextInt(3) == 0) {
                    callbacks.runAll();
                }
                observe();
            }
            // Everything recovers, and the application sends what has failed again.
            for (int round = 0; !pending.isEmpty() || !failed.isEmpty(); round++) {
                assertThat(round).as("rounds until all is sent, pending %s, failed %s", pending.keySet(), failed)
                        .isLessThan(1000);
                recover();
                observe();
                if (!failed.isEmpty()) {
                    sendNext();
                    observe();
                }
            }
            // Those that the application has cancelled are still sent.
            for (int round = 0; recover() || client.producer.waitingSendCount() > 0
                    || client.producer.inFlightSendCount() > 0; round++) {
                assertThat(round).as("rounds until all is answered").isLessThan(1000);
            }
            assertThat(cluster.stored()).as("stored").containsAll(succeeded);
            assertThat(client.memory.currentUsage()).isZero();
            client.producer.closeAsync();
        }

        /** Everything goes on by one step. Returns whether a segment had anything to do. */
        private boolean recover() {
            // Only a new one: the same layout again would also release a send that the producer has forgotten.
            if (client.layout.epoch() != cluster.layout().epoch()) {
                client.deliverLayout();
            }
            executor.runAll();
            boolean created = cluster.finishCreation(false) != null;
            executor.runAll();
            boolean answered = answerNext(false);
            executor.runAll();
            client.runRetirementChecks();
            executor.runAll();
            callbacks.runAll();
            return created || answered;
        }

        /** Sends the lowest ID that failed again, or else a new one. */
        private void sendNext() {
            if (application == Application.ONE_AT_A_TIME && !pending.isEmpty()) {
                return;
            }
            if (application != Application.SENDS_ON_WITHOUT_FAILURES && !failed.isEmpty()) {
                if (!pending.isEmpty()) {
                    return;
                }
                if (application == Application.WAITS_FOR_ALL_RESULTS) {
                    // Each of these could be dropped. The application has to use a new producer name for it.
                    long highest = cluster.highestId();
                    failed.removeIf(id -> id < highest);
                }
                // All before anything new, in the order of their IDs.
                for (long id : List.copyOf(failed)) {
                    failed.remove(id);
                    log.add("send " + id + " again");
                    sentAgain++;
                    pending.put(id, client.send(keys.get(id), id));
                }
                executor.runAll();
                return;
            }
            Long id = failed.pollFirst();
            if (id == null) {
                id = nextId++;
                keys.put(id, random.nextInt(3) == 0 ? null : "key-" + random.nextInt(20));
            }
            log.add("send " + id + " key " + keys.get(id));
            boolean holding = client.producer.waitingSendCount() > 0;
            int received = cluster.receivedCount();
            pending.put(id, client.send(keys.get(id), id));
            executor.runAll();
            if (holding && cluster.receivedCount() > received) {
                sentDuringAHold++;
            }
        }

        private void cancelOne() {
            // A cancelled send can still be stored, so its future isn't the result that an application waits for.
            if (!pending.isEmpty() && application != Application.WAITS_FOR_ALL_RESULTS) {
                long id = new ArrayList<>(pending.keySet()).get(random.nextInt(pending.size()));
                log.add("cancel " + id);
                pending.get(id).cancel(false);
                cancelled.add(id);
            }
        }

        private void observe() {
            pending.entrySet().removeIf(send -> {
                if (!send.getValue().isDone()) {
                    return false;
                }
                boolean success = !send.getValue().isCompletedExceptionally();
                log.add("  " + send.getKey() + (success ? " succeeded"
                        : " failed: " + send.getValue().handle((__, failure) -> failure).join()));
                (success ? succeeded : failed).add(send.getKey());
                if (application == Application.SENDS_ON_WITHOUT_FAILURES && !success) {
                    assertThat(cancelled).as("cancelled").contains(send.getKey());
                }
                if (success) {
                    // Now, not only in the end: the first send of a cancelled message could still fail.
                    assertThat(cluster.stored()).as("stored").contains(send.getKey());
                }
                return true;
            });
        }
    }

    private record Frame(long sequenceId, CompletableFuture<MessageId> result) {
    }

    private record Creation(long segmentId, CompletableFuture<Producer<String>> result) {
    }

    /** A segment, with what its producer has sent and the broker hasn't answered yet. */
    private static final class Segment {
        final long id;
        final int start;
        final int end;
        boolean sealed;
        long highest = -1;
        final List<Long> stored = new ArrayList<>();
        /** The sequence IDs in the order in which the producer was given them. */
        final List<Long> received = new ArrayList<>();
        final Queue<Frame> frames = new ArrayDeque<>();

        Segment(long id, int start, int end) {
            this.id = id;
            this.start = start;
            this.end = end;
        }
    }

    /** The segments and the connection to them. Results are completed outside its lock. */
    private static final class Cluster {
        final Map<Long, Segment> segments = Collections.synchronizedMap(new TreeMap<>());
        /** An older layout can bring back a segment whose producer is still being created. */
        private final List<Creation> creations = new ArrayList<>();
        private final Random random;
        /** Whether creating a segment producer waits for {@link #finishCreation}. */
        private boolean slowCreation;
        private int epoch;

        Cluster(Random random) {
            this.random = random;
            segments.put(0L, new Segment(0, 0, 0x7fff));
            segments.put(1L, new Segment(1, 0x8000, 0xffff));
        }

        synchronized List<Long> active() {
            return segments.values().stream().filter(s -> !s.sealed).map(s -> s.id).toList();
        }

        synchronized int receivedCount() {
            return segments.values().stream().mapToInt(s -> s.received.size()).sum();
        }

        /** The highest ID that is stored, or can still be as its segment hasn't answered yet. */
        synchronized long highestId() {
            long highest = stored().stream().mapToLong(id -> id).max().orElse(0);
            return Math.max(highest, segments.values().stream().flatMap(s -> s.frames.stream())
                    .mapToLong(Frame::sequenceId).max().orElse(0));
        }

        synchronized TreeSet<Long> stored() {
            TreeSet<Long> stored = new TreeSet<>();
            segments.values().forEach(s -> stored.addAll(s.stored));
            return stored;
        }

        /** Splits a segment, or merges two neighbors. */
        synchronized void changeLayout(Random random) {
            var active = segments.values().stream().filter(s -> !s.sealed)
                    .sorted((a, b) -> Integer.compare(a.start, b.start)).toList();
            long next = segments.size();
            int index = random.nextInt(active.size());
            Segment segment = active.get(index);
            segment.sealed = true;
            if (index + 1 < active.size() && (active.size() > 3 || random.nextBoolean())) {
                Segment neighbor = active.get(index + 1);
                neighbor.sealed = true;
                segments.put(next, new Segment(next, segment.start, neighbor.end));
            } else {
                int middle = (segment.start + segment.end) / 2;
                segments.put(next, new Segment(next, segment.start, middle));
                segments.put(next + 1, new Segment(next + 1, middle + 1, segment.end));
            }
            epoch++;
        }

        synchronized ClientSegmentLayout layout() {
            ScalableTopicDAG dag = new ScalableTopicDAG().setEpoch(epoch);
            for (var segment : segments.values()) {
                dag.addSegment().setSegmentId(segment.id).setHashStart(segment.start).setHashEnd(segment.end)
                        .setState(segment.sealed ? SegmentState.SEALED : SegmentState.ACTIVE).setCreatedAtEpoch(0);
            }
            return ClientSegmentLayout.fromProto(dag, TOPIC);
        }

        /**
         * Answers the first send of a random segment that has any. A sealed segment refuses it and the ones
         * behind it, as the v4 producer fails all its sends then. If {@code answerLost}, the message is stored
         * and the segment sealed before the answer arrives, which the producer can't tell from a refusal.
         */
        boolean answerNext(boolean answerLost) {
            List<Frame> refused = new ArrayList<>();
            Frame answered = null;
            synchronized (this) {
                var waiting = segments.values().stream().filter(s -> !s.frames.isEmpty()).toList();
                if (waiting.isEmpty()) {
                    return false;
                }
                Segment segment = waiting.get(random.nextInt(waiting.size()));
                if (segment.sealed) {
                    refused.addAll(segment.frames);
                    segment.frames.clear();
                } else {
                    answered = segment.frames.remove();
                    if (answered.sequenceId() > segment.highest) {
                        segment.highest = answered.sequenceId();
                        segment.stored.add(answered.sequenceId());
                    }
                    if (answerLost) {
                        refused.add(answered);
                        refused.addAll(segment.frames);
                        segment.frames.clear();
                        segment.sealed = true;
                        long next = segments.size();
                        segments.put(next, new Segment(next, segment.start, segment.end));
                        epoch++;
                        answered = null;
                    }
                }
            }
            if (answered != null) {
                answered.result().complete(MessageId.earliest);
            }
            refused.forEach(frame ->
                    frame.result().completeExceptionally(new TopicTerminatedException("sealed")));
            return true;
        }

        CompletableFuture<Producer<String>> createProducer(long segmentId) {
            synchronized (this) {
                if (slowCreation && random.nextInt(2) == 0) {
                    var creation = new CompletableFuture<Producer<String>>();
                    creations.add(new Creation(segmentId, creation));
                    return creation;
                }
            }
            return CompletableFuture.completedFuture(producer(segmentId));
        }

        /** Ends the creation of a segment producer; returns its segment, or null if none was pending. */
        Long finishCreation(boolean fail) {
            Creation creation;
            synchronized (this) {
                if (creations.isEmpty()) {
                    return null;
                }
                creation = creations.remove(random.nextInt(creations.size()));
            }
            if (fail) {
                creation.result().completeExceptionally(new CryptoException("no key"));
            } else {
                creation.result().complete(producer(creation.segmentId()));
            }
            return creation.segmentId();
        }

        private synchronized CompletableFuture<MessageId> receive(long segmentId, long sequenceId,
                                                                  AtomicBoolean closed) {
            Segment segment = segments.get(segmentId);
            if (closed.get()) {
                return CompletableFuture.failedFuture(new AlreadyClosedException("closed"));
            }
            Frame frame = new Frame(sequenceId, new CompletableFuture<>());
            segment.received.add(sequenceId);
            segment.frames.add(frame);
            return frame.result();
        }

        @SuppressWarnings("unchecked")
        private Producer<String> producer(long segmentId) {
            // An older layout can bring back a segment, which then gets a new producer.
            AtomicBoolean closed = new AtomicBoolean();
            return mock(Producer.class, withSettings().stubOnly().defaultAnswer(call ->
                    switch (call.getMethod().getName()) {
                        case "newMessage" -> message(segmentId, closed);
                        case "closeAsync" -> {
                            // The sends in flight stay so until the segment answers them.
                            synchronized (this) {
                                closed.set(true);
                            }
                            yield CompletableFuture.completedFuture(null);
                        }
                        default -> null;
                    }));
        }

        private Object message(long segmentId, AtomicBoolean closed) {
            long[] sequenceId = new long[1];
            return mock(TypedMessageBuilderImpl.class, withSettings().stubOnly().defaultAnswer(call ->
                    switch (call.getMethod().getName()) {
                        case "sequenceId" -> {
                            sequenceId[0] = call.getArgument(0);
                            yield call.getMock();
                        }
                        case "sendAsync" -> receive(segmentId, sequenceId[0], closed);
                        default -> call.getMock();
                    }));
        }
    }

    /** The producer under test. */
    private static final class Client {
        final ScalableTopicProducer<String> producer;
        final MemoryLimitController memory = new MemoryLimitController(64 * 1024 * 1024);
        private final Cluster cluster;
        /** The checks that the producer has scheduled for segments that have refused a send. */
        private final Queue<Runnable> retirementChecks = new ConcurrentLinkedQueue<>();
        private final List<ModelTimeout> timeouts = Collections.synchronizedList(new ArrayList<>());
        private DagWatchClient.LayoutChangeListener listener;
        private ClientSegmentLayout layout;
        /** The layout delivered before {@link #layout}. */
        private ClientSegmentLayout olderLayout;
        /** Whether the calling thread is to be taken for one of the client's IO threads. */
        final AtomicBoolean onIoThread = new AtomicBoolean();

        Client(Cluster cluster, ExecutorService dispatchExecutor, ExecutorService callbackExecutor) {
            this.cluster = cluster;
            cluster.slowCreation = dispatchExecutor instanceof StepExecutor;
            PulsarClientImpl v4 = mock(PulsarClientImpl.class, withSettings().stubOnly());
            Timer timer = mock(Timer.class, withSettings().stubOnly().defaultAnswer(call -> {
                ModelTimeout timeout = new ModelTimeout(call.getArgument(0));
                timeouts.add(timeout);
                return timeout;
            }));
            EventLoopGroup eventLoops = mock(EventLoopGroup.class, withSettings().stubOnly());
            EventExecutor eventLoop = mock(EventExecutor.class, withSettings().stubOnly());
            when(eventLoop.inEventLoop()).thenAnswer(__ -> onIoThread.get());
            when(eventLoops.iterator()).thenAnswer(__ -> List.of(eventLoop).iterator());
            ExecutorProvider external = mock(ExecutorProvider.class, withSettings().stubOnly());
            when(external.getExecutor()).thenReturn(callbackExecutor);
            when(v4.timer()).thenReturn(timer);
            when(v4.getMemoryLimitController()).thenReturn(memory);
            when(v4.getInternalExecutorService()).thenReturn(dispatchExecutor);
            when(v4.eventLoopGroup()).thenReturn(eventLoops);
            when(v4.externalExecutorProvider()).thenReturn(external);
            when(v4.createSegmentProducerAsync(any(), any())).thenAnswer(call -> {
                String name = call.<ProducerConfigurationData>getArgument(0).getTopicName();
                return cluster.createProducer(Long.parseLong(name.substring(name.lastIndexOf('-') + 1)));
            });
            DagWatchClient watch = mock(DagWatchClient.class, withSettings().stubOnly());
            when(watch.topicName()).thenReturn(TOPIC);
            doAnswer(call -> {
                listener = call.getArgument(0);
                return null;
            }).when(watch).setListener(any());
            ProducerConfigurationData conf = new ProducerConfigurationData();
            conf.setTopicName(TOPIC.toString());
            layout = cluster.layout();
            producer = new ScalableTopicProducer<>(new PulsarClientV5(v4, "test", null), Schema.string(), conf,
                    watch, layout);
            if (dispatchExecutor instanceof StepExecutor) {
                producer.retirementCheckExecutor = __ -> retirementChecks::add;
            }
        }

        /** Runs the checks scheduled so far, not those that they schedule. */
        void runRetirementChecks() {
            for (int i = retirementChecks.size(); i > 0; i--) {
                retirementChecks.remove().run();
            }
        }

        CompletableFuture<?> send(String key, long sequenceId) {
            return producer.sendInternalAsync(key, "v", null, null, sequenceId, null, null, null, null);
        }

        void deliverLayout() {
            deliverLayout(false);
        }

        /** Delivers the current layout, or the one that was delivered before the last one. */
        void deliverLayout(boolean older) {
            ClientSegmentLayout previous = layout;
            layout = older && olderLayout != null ? olderLayout : cluster.layout();
            olderLayout = previous;
            listener.onLayoutChange(layout, previous);
        }

        /** Lets one of the sends time out that still can. */
        boolean fireTimeout(Random random) throws Exception {
            timeouts.removeIf(timeout -> timeout.done);
            if (timeouts.isEmpty()) {
                return false;
            }
            // Mostly the oldest one, as they all have the same delay.
            var timeout = timeouts.get(random.nextInt(3) == 0 ? random.nextInt(timeouts.size()) : 0);
            timeout.done = true;
            timeout.task.run(timeout);
            return true;
        }
    }

    private static final class ModelTimeout implements Timeout {
        private final TimerTask task;
        private volatile boolean done;

        ModelTimeout(TimerTask task) {
            this.task = task;
        }

        @Override
        public Timer timer() {
            return null;
        }

        @Override
        public TimerTask task() {
            return task;
        }

        @Override
        public boolean isExpired() {
            return done;
        }

        @Override
        public boolean isCancelled() {
            return done;
        }

        @Override
        public boolean cancel() {
            boolean cancelled = !done;
            done = true;
            return cancelled;
        }
    }

    /** Runs its tasks when the history says so, as a dispatch thread that is behind. */
    private static final class StepExecutor extends AbstractExecutorService {
        private final Queue<Runnable> tasks = new ConcurrentLinkedQueue<>();

        @Override
        public void execute(Runnable task) {
            tasks.add(task);
        }

        void runAll() {
            Runnable task;
            while ((task = tasks.poll()) != null) {
                task.run();
            }
        }

        @Override
        public void shutdown() {
        }

        @Override
        public List<Runnable> shutdownNow() {
            return List.of();
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return false;
        }
    }
}
