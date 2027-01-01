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

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.stream.IntStream;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageListener;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.util.RetryMessageUtil;
import org.apache.pulsar.tests.performance.tools.PodClients.PodClient;
import picocli.CommandLine.Command;

/**
 * Runs every application of the scenario in this JVM, as the gateways run in one. An application is a subscription
 * of its own on every topic, of the type {@code applications.subscriptionType}, consumed through its pods, each a
 * Pulsar client with a consumer of the subscription; the applications differ only in their subscription. Every pod's
 * client shares one set of client resources, the event loop and the thread pools, sized by
 * {@code applications.client}, unless {@code applications.clientCount} has the pods share a number of clients, see
 * {@link PodClients}. A pod of scalable topics is a {@link ScalablePod}, and the others have a message listener.
 *
 * <p>Each application checks its own delivery and, unless its subscription is Shared, ordering, and writes its outputs
 * into a directory named after its subscription in {@code --output}, as the run report names it. The progress stream
 * sums the applications' counts.
 *
 * <p>An application with {@code applications.joinSeconds} after the measurement's start creates its subscription at
 * startup, so that the backlog builds up from the start, and opens its pods when it joins. It records when it joined
 * and when it caught up: when each topic, partition or segment had delivered a measured message within
 * {@code applications.caughtUpLatencyMillis} of its publishing. When the launcher prepares the join, by moving the late
 * applications' subscriptions forward with {@code applications.skipMessages} or unloading the topics with
 * {@code applications.unloadBeforeJoin}, the late applications wait for it at their join time; one that skips messages
 * expects every message but those, each device's from the first one it receives.
 *
 * <p>With {@code applications.acknowledgmentBatch}, a warmup round and the run are complete when every message is
 * committed rather than received. The pods then stay open until the launcher has seen the subscriptions without a
 * backlog, see {@link BacklogCheckMarkers}, and a duplicate or a failed commit fails the run. With
 * {@code applications.drainCheckSeconds}, the pods stay open for the same check once every message is received.
 */
@Command(name = "iot-consume", description = "Run the IoT applications, each consuming and validating its own "
        + "subscription")
final class TelemetryConsumer extends PerformanceTool.ScenarioCommand {
    // The most applications that open their pods at the same time; each opens its pods one after another
    private static final int MAX_PARALLEL_STARTS = 32;
    // Starts a line of the workload's startup progress, which the launcher shows on its console
    static final String PROGRESS_PREFIX = "PROGRESS ";
    private static final long STARTUP_PROGRESS_INTERVAL_SECONDS = 5;
    private static final long ACKNOWLEDGE_TIMEOUT_MILLIS = 1000;
    private static final long LISTENER_TIMEOUT_MILLIS = 30_000;
    private static final long LATE_DEAD_LETTERS_MILLIS = 5_000;

    @Override
    public Integer call() throws Exception {
        IotScenario scenario = scenario();
        List<Application> applications = new ArrayList<>(scenario.applicationCount());
        AtomicReference<String> phase = new AtomicReference<>("connecting");
        ProgressStream progress = null;
        MeasurementControl control = null;
        PodClients clients = null;
        Throwable workFailure = null;
        try {
            for (int index = 0; index < scenario.applicationCount(); index++) {
                Path applicationOutput = output.resolve(scenario.subscriptionName(index));
                Files.createDirectories(applicationOutput);
                applications.add(new Application(scenario, index, applicationOutput, coordinationDirectory(), runId));
            }
            progress = new ProgressStream(applications.stream().map(Application::receiveLatency).toList(),
                    line -> status(line, scenario, applications, phase.get()));
            if (controlPort != null) {
                control = MeasurementControl.start(controlPort);
                control.serveProgress(progress);
            }
            clients = PodClients.open(scenario);
            openPods(applications, clients);
            for (Application application : applications) {
                if (application.joinsLater()) {
                    // it doesn't take part in the warmup, which the gateways would otherwise wait for
                    application.skipWarmup(coordinationDirectory(), runId);
                }
            }
            phase.set("receiving");
            // The clients open now; the late applications' pods open when they join
            System.out.println("READY applications=" + applications.size() + " clients="
                    + applications.stream().filter(application -> !application.joinsLater()).count()
                    * scenario.podsPerApplication());
            long deadlineNanos = System.nanoTime() + Duration.ofSeconds(scenario.timeoutSeconds()).toNanos();
            for (Application application : applications) {
                if (application.joinsLater()) {
                    application.scheduleJoin(clients, coordinationDirectory(), runId, deadlineNanos);
                } else {
                    application.startRestarts(clients, deadlineNanos);
                }
            }
            boolean succeeded = receive(scenario, applications);
            phase.set("finished");
            return succeeded ? 0 : 1;
        } catch (Throwable e) {
            workFailure = e;
            throw e;
        } finally {
            Cleanup cleanup = new Cleanup(workFailure);
            for (Application application : applications) {
                cleanup.close(application::close);
            }
            cleanup.close(clients);
            if (!"finished".equals(phase.get())) {
                phase.set("failed");
            }
            cleanup.close(progress != null ? progress::finish : null).close(control).finish();
        }
    }

    /**
     * Receives until every application has received every message, or until the workload's timeout, and finishes each
     * application when it has. Returns whether every application received every message, valid and in order.
     */
    private boolean receive(IotScenario scenario, List<Application> applications) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(scenario.timeoutSeconds()).toNanos();
        boolean succeeded = true;
        List<Application> receiving = new ArrayList<>(applications);
        Integer backlogCheckSeconds = scenario.backlogCheckSeconds();
        // With a check of the backlog, the applications seen to have received, or with acknowledgmentBatch committed,
        // every message, whose pods are still open
        List<Application> committed = new ArrayList<>();
        boolean completedInTime = true;
        while (!receiving.isEmpty() && System.nanoTime() < deadline) {
            for (Iterator<Application> iterator = receiving.iterator(); iterator.hasNext(); ) {
                Application application = iterator.next();
                application.checkRestarts();
                application.checkJoin();
                application.markWarmupRounds(coordinationDirectory(), runId);
                application.followBrokerRestarts();
                if (application.receivedEveryMessage()) {
                    if (backlogCheckSeconds != null) {
                        completedInTime &= System.nanoTime() - deadline < 0;
                        committed.add(application);
                        iterator.remove();
                        continue;
                    }
                    succeeded &= application.finish();
                    // What failed after the check above, such as with the last message
                    application.checkRestarts();
                    iterator.remove();
                }
            }
            if (!receiving.isEmpty()) {
                Thread.sleep(100);
            }
        }
        if (backlogCheckSeconds != null) {
            boolean committedInTime = true;
            if (scenario.applications().acknowledgmentBatch() != null) {
                // By the times of the commits: the last look above can be before a commit that was still in time
                for (Application application : applications) {
                    committedInTime &= application.committedEveryMessageBy(deadline);
                }
            } else {
                // Every message and every restart has to be seen before the deadline, not in the last look's interval
                committedInTime = receiving.isEmpty() && completedInTime;
            }
            // The launcher fails the run at its timeout, which says more than this one
            succeeded &= BacklogCheckMarkers.check(committedInTime, coordinationDirectory(), runId, deadline,
                    backlogCheckSeconds + BacklogCheckMarkers.MARGIN_SECONDS);
            // The last message can be counted before its receipt shows that a source recovered. Without a backlog,
            // every receipt is there
            for (Application application : committed) {
                application.followBrokerRestarts();
            }
            if (scenario.behaviors().processingFailures().enabled()) {
                // Every message is acknowledged at its source, so nothing goes to the dead letter topics anymore. Their
                // consumers get what is still on its way, in case it's a second copy
                Thread.sleep(LATE_DEAD_LETTERS_MILLIS);
            }
        }
        // The applications that timed out write what they received too, and those whose pods stayed open finish now
        receiving.addAll(committed);
        for (Application application : receiving) {
            application.checkRestarts();
            application.checkJoin();
            succeeded &= application.finish();
            application.checkRestarts();
        }
        return succeeded;
    }

    /**
     * Opens every application's pods, up to {@link #MAX_PARALLEL_STARTS} applications at a time, each application's
     * pods one after another. Every {@link #STARTUP_PROGRESS_INTERVAL_SECONDS} s, it prints how many are open as a
     * {@link #PROGRESS_PREFIX} line, which the launcher shows while it waits for the applications to start.
     */
    private static void openPods(List<Application> applications, PodClients clients)
            throws Exception {
        long pods = applications.stream().filter(application -> !application.joinsLater()).count()
                * applications.get(0).scenario.podsPerApplication();
        AtomicLong opened = new AtomicLong();
        ExecutorService executor = Executors.newFixedThreadPool(Math.min(applications.size(), MAX_PARALLEL_STARTS),
                runnable -> {
                    Thread thread = new Thread(runnable, "iot-application-start");
                    thread.setDaemon(true);
                    return thread;
                });
        ScheduledExecutorService reporter = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "iot-application-start-progress");
            thread.setDaemon(true);
            return thread;
        });
        reporter.scheduleAtFixedRate(() -> System.out.println(String.format(Locale.ROOT,
                        PROGRESS_PREFIX + "The applications have opened %,d of %,d pods", opened.get(), pods)),
                STARTUP_PROGRESS_INTERVAL_SECONDS, STARTUP_PROGRESS_INTERVAL_SECONDS, TimeUnit.SECONDS);
        try {
            List<Future<?>> starts = new ArrayList<>(applications.size());
            for (Application application : applications) {
                starts.add(executor.submit(() -> {
                    if (application.joinsLater()) {
                        application.createSubscription(clients);
                    } else {
                        application.openPods(clients, opened);
                    }
                    return null;
                }));
            }
            for (Future<?> start : starts) {
                try {
                    start.get();
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof Exception cause) {
                        throw cause;
                    }
                    throw e;
                }
            }
        } finally {
            reporter.shutdownNow();
            executor.shutdownNow();
            executor.awaitTermination(1, TimeUnit.MINUTES);
        }
    }

    // The container's progress: the applications' counts summed, as the launcher sums the counts of its sources
    private static void status(ObjectNode line, IotScenario scenario, List<Application> applications, String phase) {
        long received = 0;
        long duplicates = 0;
        long orderingViolations = 0;
        long invalidMessages = 0;
        int finished = 0;
        for (Application application : applications) {
            DeviceSequenceTracker.Summary summary = application.summarySoFar();
            received += summary.uniqueMessages();
            duplicates += summary.duplicates();
            orderingViolations += summary.orderingViolations();
            invalidMessages += summary.invalidMessages();
            if (application.finished) {
                finished++;
            }
        }
        line.put("role", "consumer");
        line.put("phase", phase);
        line.put("applications", applications.size());
        line.put("finishedApplications", finished);
        line.put("received", received);
        line.put("duplicates", duplicates);
        line.put("orderingViolations", orderingViolations);
        line.put("invalidMessages", invalidMessages);
        // without the messages that the applications skip, which they don't receive
        line.put("messageCount", applications.stream()
                .mapToLong(Application::expectedMessagesSoFar).sum());
    }

    /** An application: its subscription, the pods that consume it, and the checks of what it received. */
    static final class Application {
        private final IotScenario scenario;
        private final int index;
        private final Path output;
        private final DeviceSequenceTracker tracker;
        private final DeliveryDetails details;
        // The messages that the application receives; -1 until the launcher tells them, for an application that
        // resets its subscription
        private volatile long expectedMessages;
        private final HdrLatencyRecorder receiveLatency;
        // By phase: the warmup's, which nothing reads, and the measurement's, which has the four trackers below
        private final PhaseReceipts[] phases;
        private final LongSupplier uniqueMessages;
        // For an application that joins later: when it joined and when it caught up
        private final CatchUpTracker catchUp;
        private final AtomicReference<Throwable> joinFailure = new AtomicReference<>();
        private final ReceiptGate receipts = new ReceiptGate();
        private volatile Thread joiner;
        // Guarded by itself, as the restarts replace pods
        private final List<Pod> pods;
        private final AtomicBoolean stopping = new AtomicBoolean();
        private final AtomicReference<Throwable> restartFailure = new AtomicReference<>();
        // What ended a scalable pod's receiving thread
        private final AtomicReference<Throwable> receiveFailure = new AtomicReference<>();
        private volatile Thread restarter;
        private volatile Thread pauser;
        // Read by the restarter
        private volatile int nextWarmupRound = 1;
        private volatile boolean finished;
        // For pods that read compacted: what the messages did to the pods' device states, over every pod, each
        // restarted pod's start-up time, until it receives the first message published after its start, and each
        // device's next sequence at the gateways once they have finished
        private final Path coordinationDirectory;
        private final String runId;
        private final AtomicLong stateUpdates = new AtomicLong();
        private final AtomicLong stateRepeats = new AtomicLong();
        private final AtomicLong stateRegressions = new AtomicLong();
        private final AtomicLong stateInvalid = new AtomicLong();
        private final List<Long> podStartUpMillis = Collections.synchronizedList(new ArrayList<>());
        private volatile long[] finalSequences;
        // With mode latestState: each device's latest sequence that the application's pods received, and when the
        // last message arrived. A device's last message may have expired or been evicted, so the application has
        // received everything when it has each device's last message, or when no message has arrived for a while
        // once the gateways have finished
        private final LatestValueTracker applicationState;
        private volatile long lastReceiptNanos = System.nanoTime();
        private static final long QUIET_NANOS = TimeUnit.SECONDS.toNanos(10);
        // Whether the application completed, with each device's last state or by the quiet time, rather than timed out
        private volatile boolean completed;
        // Set once the gateways have finished: the restarter finishes the restart that it's doing, if any, and
        // doesn't start another, since interrupting a restart could leave a closed pod
        private volatile boolean restartsFinished;
        // Checking every device of every pod takes time under the pods' lock, so the receive loop checks once a second
        private long nextStaleCheckNanos;
        private final FailedMessages failedMessages;
        // The latency of the messages that never fail, and the time from a negative acknowledgment to the next
        // delivery; null without processing failures, and the second one with a retry topic too
        private final HdrLatencyRecorder healthyLatency;
        private final HdrLatencyRecorder redeliveryDelay;
        // The retries that the retry topic couldn't take, which the client redelivers instead
        private final AtomicLong retryPublishFailures = new AtomicLong();
        // With scheduled delivery: the messages that arrived earlier than their delivery time allows, and the most
        // that any arrived before it
        private final AtomicLong earlyDeliveries = new AtomicLong();
        private final AtomicLong maxEarlyMillis = new AtomicLong();
        // With behaviors.brokerRestarts; null without them
        private final SourceGaps sourceGaps;
        // The broker's stop to wait for, or whose recovery to wait for
        private int brokerRestart;
        private long brokerStoppedEpochMs;
        // With splits of scalable topics; null without them
        private final SegmentReceipts segments;
        // When a late application's last pod was open; 0 before that, and for one that joined at the start
        private volatile long openedEpochMs;
        // With applications.deliveryGapMillis; null without it
        private final DeliveryGaps gaps;
        // With applications.slowMessageMillis; null without it
        private final SlowMessages slowMessages;
        // With behaviors.podCrash without reconnect, the gate of the pod that crashes, which closes with the crash
        private final ReceiptGate crashReceipts;
        // With pod restarts and the v4 client, the gate of each pod that was opened, which closes before its consumer
        private final List<ReceiptGate> restartReceipts = new CopyOnWriteArrayList<>();
        private volatile Thread crasher;
        // With behaviors.podStall, for the application whose first pod hangs; null for the others
        private final PodStall stall;
        private volatile Thread staller;
        // The pods that were closed and opened again
        private final PodRestartLog restarts;
        // With applications.acknowledgmentBatch, what the pods committed; null without it
        private final AcknowledgmentBatches batches;
        // With gateways.producer.transactions; null without it
        private final TransactionalDelivery transactionalDelivery;
        // Guarded by pods
        private Pod deadLetterPod;

        Application(IotScenario scenario, int index, Path output, Path coordinationDirectory, String runId)
                throws IOException {
            this.scenario = scenario;
            this.index = index;
            this.output = output;
            this.coordinationDirectory = coordinationDirectory;
            this.runId = runId;
            applicationState = IotScenario.Applications.LATEST_STATE_MODE.equals(scenario.applications().mode())
                    ? new LatestValueTracker(scenario.deviceCount()) : null;
            tracker = new DeviceSequenceTracker(scenario.deviceCount(), scenario.startsAtFirstSequence(index),
                    scenario.keepsDeviceOrder(), scenario.splits() != null);
            details = new DeliveryDetails(scenario.podsPerApplication()
                    * (scenario.scalable() ? scenario.scalableConsumersPerPod() : scenario.topicCount())
                    * scenario.applications().receiveThreads());
            // Unknown until the launcher has reset the subscription, which it tells with the prepared join
            expectedMessages = scenario.resetToMillis(index) >= 0 ? -1 : scenario.expectedMessageCount(index);
            catchUp = new CatchUpTracker(scenario.catchUpSources(),
                    scenario.applications().caughtUpLatencyMillis());
            pods = new ArrayList<>(scenario.podsPerApplication());
            Integer deliveryGapMillis = scenario.applications().deliveryGapMillis();
            gaps = deliveryGapMillis != null ? new DeliveryGaps(deliveryGapMillis) : null;
            Integer slowMessageMillis = scenario.applications().slowMessageMillis();
            slowMessages = slowMessageMillis != null ? new SlowMessages(slowMessageMillis) : null;
            segments = scenario.splits() != null ? new SegmentReceipts() : null;
            sourceGaps = scenario.behaviors().brokerRestarts() != null
                    ? new SourceGaps(scenario.catchUpSources(), scenario.measurementMessageCount()) : null;
            phases = PhaseReceipts.ofPhases(catchUp, sourceGaps, gaps, segments, slowMessages,
                    scenario.catchUpSources(), scenario.warmupMessageCount(), deliveryGapMillis);
            uniqueMessages = tracker::uniqueMessages;
            IotScenario.PodCrash crash = scenario.behaviors().podCrash();
            crashReceipts = crash != null && !crash.reconnect() ? new ReceiptGate() : null;
            stall = scenario.behaviors().podStall() != null && index == 0 ? new PodStall() : null;
            restarts = new PodRestartLog(scenario.scheduledRestartRounds()
                    * scenario.behaviors().podRestarts().podsPerRestart(scenario.podsPerApplication()));
            batches = scenario.applications().acknowledgmentBatch() != null
                    ? new AcknowledgmentBatches(scenario.applications().acknowledgmentBatch()) : null;
            transactionalDelivery = scenario.gateways().producer().transactions() != null
                    ? new TransactionalDelivery(scenario.topics().scalable().initialSegments()) : null;
            receiveLatency = new HdrLatencyRecorder(output.resolve("application-latency.hdr"),
                    PerformanceTool.MAX_LATENCY_MICROS);
            IotScenario.ProcessingFailures failures = scenario.behaviors().processingFailures();
            healthyLatency = failures.enabled() ? new HdrLatencyRecorder(output.resolve("healthy-latency.hdr"),
                    PerformanceTool.MAX_LATENCY_MICROS) : null;
            redeliveryDelay = failures.enabled() && !failures.retriesThroughTopic()
                    ? new HdrLatencyRecorder(output.resolve("redelivery-delay.hdr"),
                    PerformanceTool.MAX_LATENCY_MICROS) : null;
            failedMessages = new FailedMessages(failures, redeliveryDelay);
        }

        /** The messages that the application expects, or all of them while it doesn't know yet. */
        long expectedMessagesSoFar() {
            long expected = expectedMessages;
            return expected >= 0 ? expected : scenario.messageCount();
        }

        HdrLatencyRecorder receiveLatency() {
            return receiveLatency;
        }

        boolean joinsLater() {
            return scenario.joinSeconds(index) > 0;
        }

        /**
         * Creates the application's subscription on every topic at the earliest position, without keeping a
         * consumer, so that it keeps the backlog until the application joins.
         */
        void createSubscription(PodClients clients) throws Exception {
            if (scenario.scalable()) {
                // The launcher has created it with the topics
                return;
            }
            try (PodClient client = clients.client(index, 0)) {
                client.client().newConsumer(Schema.BYTES)
                        .topics(scenario.topicNames())
                        .subscriptionName(scenario.subscriptionName(index))
                        .subscriptionType(scenario.subscriptionType())
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .subscribe()
                        .close();
            }
        }

        /** Marks every warmup round received, so that the gateways don't wait for an application that joins later. */
        void skipWarmup(Path coordinationDirectory, String runId) throws IOException {
            for (; nextWarmupRound <= scenario.warmupRounds() && scenario.warmupMessageCountPerRound() > 0;
                 nextWarmupRound++) {
                WarmupBarrier.markApplicationComplete(coordinationDirectory, runId, nextWarmupRound, index);
            }
        }

        /** Opens the application's pods at its join time, counted from the gateways' measurement start. */
        void scheduleJoin(PodClients clients, Path coordinationDirectory, String runId,
                          long deadlineNanos) {
            joiner = new Thread(() -> {
                try {
                    long measurementStart = MeasurementStartMarker.await(coordinationDirectory, runId, deadlineNanos);
                    long waitMillis = measurementStart + TimeUnit.SECONDS.toMillis(scenario.joinSeconds(index))
                            - System.currentTimeMillis();
                    if (waitMillis > 0) {
                        Thread.sleep(waitMillis);
                    }
                    if (scenario.preparesJoin()) {
                        // the launcher skips the late applications' messages and unloads the topics first
                        Map<Integer, Long> expected = JoinPreparedMarker.await(coordinationDirectory, runId,
                                deadlineNanos);
                        if (scenario.resetToMillis(index) >= 0) {
                            Long messages = expected.get(index);
                            if (messages == null) {
                                throw new IllegalStateException("The launcher didn't tell the messages that"
                                        + " application " + index + " expects after resetting its subscription");
                            }
                            expectedMessages = messages;
                        }
                    }
                    // when it starts to open its pods, so the catch-up includes connecting them
                    long joinEpochMs = System.currentTimeMillis();
                    for (PhaseReceipts phase : phases) {
                        phase.joined(joinEpochMs);
                    }
                    System.out.println("JOIN application=" + index + " epochMs=" + joinEpochMs);
                    openPods(clients, new AtomicLong());
                    if (stopping.get()) {
                        return;
                    }
                    openedEpochMs = System.currentTimeMillis();
                    if (scenario.splits() != null) {
                        PodsOpenMarker.mark(coordinationDirectory, runId, index);
                    }
                    startRestarts(clients, deadlineNanos);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } catch (TimeoutException notStarted) {
                    // the receive loop's timeout reports the run as failed and writes the applications' summaries
                    System.out.println("JOIN application=" + index + " didn't join: " + notStarted.getMessage());
                } catch (Throwable error) {
                    joinFailure.compareAndSet(null, error);
                }
            }, "iot-application-join-" + index);
            joiner.setDaemon(true);
            joiner.start();
        }

        void checkJoin() {
            if (joinFailure.get() != null) {
                throw new IllegalStateException("Application " + index + " couldn't join", joinFailure.get());
            }
        }

        void openPods(PodClients clients, AtomicLong opened) throws Exception {
            if (scenario.behaviors().processingFailures().enabled()) {
                Pod created = createDeadLetterPod(clients);
                synchronized (pods) {
                    if (stopping.get()) {
                        created.closeAsync().exceptionally(failure -> null).join();
                        return;
                    }
                    deadLetterPod = created;
                }
            }
            for (int pod = 0; pod < scenario.podsPerApplication(); pod++) {
                Pod created = createPod(clients, pod, false);
                synchronized (pods) {
                    // a late application's joiner can open a pod after the application stopped
                    if (stopping.get()) {
                        // uninterruptibly, so that the client is closed before the shared resources are
                        created.closeAsync().exceptionally(failure -> null).join();
                        return;
                    }
                    pods.add(created);
                }
                opened.incrementAndGet();
            }
        }

        void startRestarts(PodClients clients, long deadlineNanos) {
            if (scenario.behaviors().podRestarts().enabled() && !stopping.get()) {
                Thread thread = new Thread(() -> restartPods(clients, deadlineNanos),
                        "iot-client-restarter-" + index);
                restarter = thread;
                thread.start();
            }
            if (scenario.behaviors().podCrash() != null && !stopping.get()) {
                Thread thread = new Thread(() -> crashPod(clients, deadlineNanos), "iot-client-crasher-" + index);
                thread.setDaemon(true);
                crasher = thread;
                thread.start();
            }
            if (stall != null && !stopping.get()) {
                Thread thread = new Thread(() -> stallPod(deadlineNanos), "iot-client-staller-" + index);
                staller = thread;
                thread.start();
            }
            if (scenario.behaviors().podPauses().enabled() && !stopping.get()) {
                Thread thread = new Thread(this::pausePods, "iot-client-pauser-" + index);
                pauser = thread;
                thread.start();
            }
        }

        void checkRestarts() {
            if (restartFailure.get() != null) {
                throw new IllegalStateException("Cannot restart IoT client", restartFailure.get());
            }
            if (receiveFailure.get() != null) {
                throw new IllegalStateException("Application " + index + " couldn't receive", receiveFailure.get());
            }
        }

        /** Tells the gateways about the next warmup round, once the application has received it. */
        void markWarmupRounds(Path coordinationDirectory, String runId) throws IOException {
            if (nextWarmupRound <= scenario.warmupRounds() && scenario.warmupMessageCountPerRound() > 0
                    && warmupMessagesReceived() >= scenario.warmupMessageCountPerRound() * nextWarmupRound) {
                WarmupBarrier.markApplicationComplete(coordinationDirectory, runId, nextWarmupRound, index);
                nextWarmupRound++;
            }
        }

        // A pod that reads compacted receives every message published after its start, so the warmup's are those of
        // the pod that has received the most
        private long warmupMessagesReceived() {
            if (applicationState != null) {
                return applicationState.receivedMessages();
            }
            if (batches != null) {
                return batches.committedMessages();
            }
            if (!scenario.applications().readsCompacted()) {
                return tracker.uniqueMessages();
            }
            synchronized (pods) {
                return pods.stream().mapToLong(pod -> pod.state().receivedMessages()).max().orElse(0);
            }
        }

        /** Learns from the launcher that a broker stopped, and tells it when every source delivers again. */
        void followBrokerRestarts() throws IOException {
            // Nobody waits for one that joins later and reads a backlog
            if (sourceGaps == null || joinsLater()) {
                return;
            }
            if (brokerStoppedEpochMs == 0) {
                brokerStoppedEpochMs = BrokerRestartMarkers.stoppedEpochMs(coordinationDirectory, runId, brokerRestart);
            }
            long recovered = brokerStoppedEpochMs != 0 ? sourceGaps.recoveredEpochMs(brokerStoppedEpochMs) : 0;
            if (recovered > 0) {
                BrokerRestartMarkers.markRecovered(coordinationDirectory, runId, brokerRestart, index, recovered);
                brokerRestart++;
                brokerStoppedEpochMs = 0;
            }
        }

        // Whether every pod is open, of an application that joins later
        private boolean opened() {
            return !joinsLater() || openedEpochMs != 0;
        }

        boolean receivedEveryMessage() throws IOException {
            if (scenario.applications().keepsLatestState()) {
                long now = System.nanoTime();
                if (now - nextStaleCheckNanos < 0) {
                    return false;
                }
                nextStaleCheckNanos = now + TimeUnit.SECONDS.toNanos(1);
                completed = staleDevices() == 0
                        || applicationState != null && finalSequences != null && now - lastReceiptNanos > QUIET_NANOS;
                return completed;
            }
            if (!opened()) {
                // The first pods can have received everything while the others open, which may still fail
                return false;
            }
            if (transactionalDelivery != null) {
                // Nothing comes after the segments' ends, so finish() finds a missing message as well
                return transactionalDelivery.complete();
            }
            if (expectedMessages < 0 || tracker.uniqueMessages() < expectedMessages) {
                return false;
            }
            if (batches != null && batches.committedMessages() < expectedMessages) {
                return false;
            }
            if (!restarts.complete() || !crashDone()) {
                return false;
            }
            // The dead letters are checked against the poison messages of each device's sequences, which the
            // gateways hand over after their last send has completed
            if (scenario.behaviors().processingFailures().enabled() && finalSequences == null) {
                finalSequences = FinalSequencesMarker.read(coordinationDirectory, runId).orElse(null);
                return finalSequences != null;
            }
            return true;
        }

        /** With acknowledgmentBatch, whether every message was received, and committed by the deadline. */
        boolean committedEveryMessageBy(long deadlineNanos) throws IOException {
            return receivedEveryMessage() && batches.committedBy(expectedMessages, deadlineNanos);
        }

        /**
         * For pods that read compacted: the most devices whose latest state a pod doesn't have, the last message of
         * the device, or every device while the gateways haven't finished or the pods aren't all open.
         */
        private long staleDevices() throws IOException {
            long[] next = finalSequences;
            if (next == null) {
                next = FinalSequencesMarker.read(coordinationDirectory, runId).orElse(null);
                if (next == null) {
                    return scenario.deviceCount();
                }
                finalSequences = next;
                // The gateways have finished: a restart now would only keep a pod rebuilding its state, so the pods
                // wouldn't all have every device's last state at the same time when the restarts take as long as
                // their interval
                restartsFinished = true;
                if (applicationState != null) {
                    // the paused pods resume, and the quiet time that completes the application starts now
                    try {
                        interruptAndAwait(pauser);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    lastReceiptNanos = System.nanoTime();
                }
            }
            if (applicationState != null) {
                return applicationState.staleDevices(next);
            }
            synchronized (pods) {
                if (pods.size() < scenario.podsPerApplication()) {
                    return scenario.deviceCount();
                }
                long stale = 0;
                for (Pod pod : pods) {
                    stale = Math.max(stale, pod.state().staleDevices(next));
                }
                return stale;
            }
        }

        /** The counts so far, for the progress. */
        DeviceSequenceTracker.Summary summarySoFar() {
            if (!scenario.applications().keepsLatestState()) {
                return tracker.summary();
            }
            return new DeviceSequenceTracker.Summary(stateUpdates.get(), stateRepeats.get(), stateRegressions.get(),
                    stateInvalid.get(), 0, 0);
        }

        /**
         * Stops the application and writes its outputs. Returns whether it received every message, valid and in
         * order.
         */
        boolean finish() throws Exception {
            stopRestarts();
            if (scenario.applications().keepsLatestState()) {
                return finishReadingCompacted();
            }
            long expectedDeadLetters = expectedDeadLetters();
            // For the listener that received the last message, which acknowledges it before its consumer closes
            receipts.awaitIdle(ACKNOWLEDGE_TIMEOUT_MILLIS);
            for (ReceiptGate podReceipts : restartReceipts) {
                podReceipts.awaitIdle(ACKNOWLEDGE_TIMEOUT_MILLIS);
            }
            // Before the outputs, so that they have everything that the pods received and nothing changes them
            // afterwards. A failure is thrown after them
            Cleanup closing = new Cleanup().close(this::closePods).close(this::closeReceipts).close(details::close);
            DeviceSequenceTracker.Summary summary = tracker.summary();
            closing.close(() -> writeOutputs(summary, expectedDeadLetters));
            finished = true;
            closing.finish();
            // with skipped messages, the count tells a lost message from a skipped one
            return summary.valid(scenario.applications().failOnRepublishedDuplicates())
                    && failedMessages.valid(expectedDeadLetters,
                    scenario.applications().failOnRepublishedDuplicates())
                    && expectedMessages >= 0 && summary.uniqueMessages() == expectedMessages
                    && earlyDeliveries.get() == 0 && restarts.complete() && crashDone() && opened()
                    && (stall == null || stall.done())
                    && committedOnce(summary)
                    && (transactionalDelivery == null || transactionalDelivery.valid(index, summary));
        }

        // With acknowledgmentBatch, whether each message was committed, once: a duplicate would be in two batches
        private boolean committedOnce(DeviceSequenceTracker.Summary summary) {
            if (batches == null) {
                return true;
            }
            boolean once = batches.failures() == 0 && summary.duplicates() == 0
                    && batches.committedMessages() == expectedMessages;
            if (!once) {
                System.out.println(String.format(Locale.ROOT, "Application %d committed %,d of %,d messages, with"
                                + " %,d duplicate(s) and %,d failed commit(s)", index, batches.committedMessages(),
                        expectedMessages, summary.duplicates(), batches.failures()));
            }
            return once;
        }

        private void closeReceipts() throws Exception {
            List<ReceiptGate> gates = new ArrayList<>(restartReceipts);
            gates.add(receipts);
            if (crashReceipts != null) {
                gates.add(crashReceipts);
            }
            // All of them at first, so that a listener that doesn't return leaves none open
            gates.forEach(ReceiptGate::stop);
            Cleanup closing = new Cleanup();
            gates.forEach(gate -> closing.close(() -> gate.close(LISTENER_TIMEOUT_MILLIS)));
            closing.finish();
        }

        private void writeOutputs(DeviceSequenceTracker.Summary summary, long expectedDeadLetters)
                throws IOException {
            receiveLatency.close();
            if (healthyLatency != null) {
                healthyLatency.close();
            }
            if (redeliveryDelay != null) {
                redeliveryDelay.close();
            }
            tracker.writeState(output.resolve("application-state.bin"));
            tracker.writeViolationSamples(output.resolve("ordering-violations.txt"));
            tracker.writeRepublishedSamples(output.resolve("republished-duplicates.txt"));
            details.write(output.resolve(DeliveryDetails.FILE_NAME));
            restarts.write(output.resolve(PodRestartLog.FILE_NAME));
            if (segments != null) {
                segments.write(output.resolve(SegmentReceipts.FILE_NAME));
                tracker.writeRepublishedSegments(output.resolve("republished-segments.csv"));
            }
            if (sourceGaps != null) {
                sourceGaps.write(output.resolve(SourceGaps.FILE_NAME));
            }
            DeliveryGaps.Result gapsResult = gaps != null ? gaps.result() : null;
            if (gaps != null) {
                gapsResult.write(output);
            }
            SlowMessages.Result slowResult = slowMessages != null ? slowMessages.result() : null;
            if (slowMessages != null) {
                slowResult.write(output.resolve(SlowMessages.FILE_NAME));
            }
            Files.writeString(output.resolve("application-summary.json"), "{\n"
                    + "  \"applicationIndex\": " + index + ",\n"
                    + "  \"uniqueMessages\": " + summary.uniqueMessages() + ",\n"
                    + "  \"skippedMessages\": " + (scenario.messageCount() - expectedMessagesSoFar())
                    + ",\n"
                    + "  \"duplicates\": " + summary.duplicates() + ",\n"
                    + "  \"redeliveredDuplicates\": " + summary.redeliveredDuplicates() + ",\n"
                    + "  \"republishedDuplicates\": " + summary.republishedDuplicates() + ",\n"
                    + "  \"orderingViolations\": " + summary.orderingViolations() + ",\n"
                    + "  \"invalidMessages\": " + summary.invalidMessages() + ",\n"
                    + "  \"firstMeasurementMessageReceivedEpochMs\": "
                    + phases[TelemetryMessage.MEASUREMENT].firstEpochMs() + ",\n"
                    + "  \"lastMeasurementMessageReceivedEpochMs\": "
                    + phases[TelemetryMessage.MEASUREMENT].lastEpochMs() + ",\n"
                    + "  \"joinSeconds\": " + scenario.joinSeconds(index) + ",\n"
                    + "  \"joinEpochMs\": " + catchUp.joinEpochMs() + ",\n"
                    + "  \"openedEpochMs\": " + openedEpochMs + ",\n"
                    + "  \"tracksCatchUp\": " + catchUp.tracks() + ",\n"
                    + "  \"catchUpTopics\": " + catchUp.topics() + ",\n"
                    + "  \"caughtUpTopics\": " + catchUp.caughtUpTopics() + ",\n"
                    + "  \"firstCaughtUpEpochMs\": " + catchUp.firstCaughtUpEpochMs() + ",\n"
                    + "  \"caughtUpLatencyMillis\": " + catchUp.thresholdMillis() + ",\n"
                    + "  \"caughtUpEpochMs\": " + catchUp.caughtUpEpochMs() + ",\n"
                    + "  \"messagesWhenCaughtUp\": " + catchUp.messagesWhenCaughtUp() + ",\n"
                    + "  \"podRestarts\": " + restarts.toJson() + ",\n"
                    + (gaps != null ? "  \"deliveryGaps\": " + gapsResult.toJson() + ",\n" : "")
                    + (slowMessages != null ? "  \"slowMessages\": " + slowResult.toJson() + ",\n" : "")
                    + (gaps != null && gaps.hasCrash() ? "  \"podCrash\": " + gapsResult.crashJson() + ",\n" : "")
                    + (stall != null ? "  \"podStall\": " + stall.toJson() + ",\n" : "")
                    + failedMessages.toJsonFields(expectedDeadLetters)
                    + "  \"retryPublishFailures\": " + retryPublishFailures.get() + ",\n"
                    + "  \"earlyDeliveries\": " + earlyDeliveries.get() + ",\n"
                    + "  \"maxEarlyMillis\": " + maxEarlyMillis.get()
                    + (transactionalDelivery != null ? ",\n  \"abortedMessages\": "
                            + transactionalDelivery.abortedMessages() : "")
                    + (batches != null ? ",\n  \"acknowledgmentBatch\": " + batches.toJson() : "") + "\n}\n");
        }

        /**
         * The messages that fail at every attempt, which end in the dead letter topic: 0 without processing failures,
         * and -1 while the gateways haven't told each device's last message.
         */
        private long expectedDeadLetters() throws IOException {
            IotScenario.ProcessingFailures failures = scenario.behaviors().processingFailures();
            if (!failures.enabled()) {
                return 0;
            }
            long[] next = finalSequences;
            if (next == null) {
                next = FinalSequencesMarker.read(coordinationDirectory, runId).orElse(null);
                if (next == null) {
                    return -1;
                }
            }
            long poison = 0;
            for (int device = 0; device < next.length; device++) {
                for (long sequence = 0; sequence < next[device]; sequence++) {
                    if (failures.poison(device, sequence)) {
                        poison++;
                    }
                }
            }
            return poison;
        }

        /**
         * The most devices whose latest sequence, at a pod or at the application, passes the gateways' last one:
         * they received a message that the gateways didn't send.
         */
        private long aheadDevices() {
            long[] next = finalSequences;
            if (next == null) {
                return 0;
            }
            if (applicationState != null) {
                return applicationState.aheadDevices(next);
            }
            synchronized (pods) {
                return pods.stream().mapToLong(pod -> pod.state().aheadDevices(next)).max().orElse(0);
            }
        }

        /**
         * Finishes an application whose pods read compacted: a repeated or older sequence of a device, an invalid
         * message, or a pod without a device's latest state fails it.
         */
        private boolean finishReadingCompacted() throws Exception {
            long stale = staleDevices();
            // A pod that a restart replaced after the receive loop's last check rebuilds its state now that the
            // restarts have stopped, within a pod's start-up time
            long deadline = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
            while (stale > 0 && applicationState == null && finalSequences != null
                    && System.nanoTime() - deadline < 0) {
                Thread.sleep(1000);
                stale = staleDevices();
            }
            // Before the pods close, whose states the outputs need: nothing changes them from here on
            closeReceipts();
            stale = staleDevices();
            long ahead = aheadDevices();
            receiveLatency.close();
            // the state of the pod that lacks the most devices' last messages, or the application's, which the
            // launcher checks
            if (applicationState != null) {
                applicationState.writeState(output.resolve("application-state.bin"));
            } else {
                synchronized (pods) {
                    long[] next = finalSequences;
                    pods.stream()
                            .max(Comparator.comparingLong(pod -> next != null ? pod.state().staleDevices(next) : 0))
                            .ifPresent(pod -> {
                                try {
                                    pod.state().writeState(output.resolve("application-state.bin"));
                                } catch (IOException e) {
                                    throw new UncheckedIOException(e);
                                }
                            });
                }
            }
            restarts.write(output.resolve(PodRestartLog.FILE_NAME));
            List<Long> startUps;
            synchronized (podStartUpMillis) {
                startUps = new ArrayList<>(podStartUpMillis);
            }
            Files.writeString(output.resolve("application-summary.json"), "{\n"
                    + "  \"applicationIndex\": " + index + ",\n"
                    + "  \"mode\": \"" + scenario.applications().mode() + "\",\n"
                    + "  \"uniqueMessages\": " + stateUpdates.get() + ",\n"
                    + "  \"skippedMessages\": 0,\n"
                    + "  \"duplicates\": " + stateRepeats.get() + ",\n"
                    + "  \"redeliveredDuplicates\": 0,\n"
                    + "  \"republishedDuplicates\": 0,\n"
                    + "  \"orderingViolations\": " + stateRegressions.get() + ",\n"
                    + "  \"invalidMessages\": " + (stateInvalid.get() + ahead + (applicationState != null ? 0 : stale))
                    + ",\n"
                    + "  \"staleDevices\": " + stale + ",\n"
                    + "  \"podStartUpMillis\": " + startUps + ",\n"
                    + "  \"podRestarts\": " + restarts.toJson() + ",\n"
                    + "  \"firstMeasurementMessageReceivedEpochMs\": "
                    + phases[TelemetryMessage.MEASUREMENT].firstEpochMs() + ",\n"
                    + "  \"lastMeasurementMessageReceivedEpochMs\": "
                    + phases[TelemetryMessage.MEASUREMENT].lastEpochMs() + ",\n"
                    + "  \"joinSeconds\": 0,\n"
                    + "  \"joinEpochMs\": 0,\n"
                    + "  \"caughtUpLatencyMillis\": " + catchUp.thresholdMillis() + ",\n"
                    + "  \"caughtUpEpochMs\": 0,\n"
                    + "  \"messagesWhenCaughtUp\": 0\n}\n");
            closePods();
            finished = true;
            // A repeated state, as after a reader reconnects, is reported as a duplicate, but a state service takes it
            // with latestState, a device without its last state lost it to the message TTL or the backlog quota
            return (stale == 0 || applicationState != null && completed) && finalSequences != null && ahead == 0
                    && stateRegressions.get() == 0 && stateInvalid.get() == 0;
        }

        /** Closes the application's pods, when it hasn't finished, such as after a failure. */
        void close() throws Exception {
            // so that they don't open pods after they're closed, or use the shared resources after they are
            stopRestarts();
            new Cleanup().close(this::closePods).close(details::close).finish();
        }

        private void stopRestarts() throws InterruptedException {
            stopping.set(true);
            interruptAndAwait(joiner);
            interruptAndAwait(restarter);
            interruptAndAwait(crasher);
            interruptAndAwait(staller);
            interruptAndAwait(pauser);
        }

        /** Interrupts the thread and waits for it, which takes up to a client's close timeout when it opens a pod. */
        private static void interruptAndAwait(Thread thread) throws InterruptedException {
            if (thread == null) {
                return;
            }
            thread.interrupt();
            thread.join(TimeUnit.SECONDS.toMillis(90));
            if (thread.isAlive()) {
                System.err.println("WARN " + thread.getName() + " didn't stop within 90 s");
            }
        }

        // All at the same time: one after another, an application's 100 pods take more than a second to close
        private void closePods() throws Exception {
            synchronized (pods) {
                try {
                    List<Pod> all = new ArrayList<>(pods);
                    if (deadLetterPod != null) {
                        all.add(deadLetterPod);
                    }
                    CompletableFuture<Void> closed = CompletableFuture.allOf(all.stream().map(Pod::closeAsync)
                            .toArray(CompletableFuture[]::new));
                    if (batches != null) {
                        closed.get(scenario.applications().acknowledgmentBatch().timeoutSeconds(), TimeUnit.SECONDS);
                    } else {
                        closed.get();
                    }
                } catch (ExecutionException e) {
                    throw e.getCause() instanceof Exception cause ? cause : e;
                } finally {
                    pods.clear();
                    deadLetterPod = null;
                }
            }
        }

        private Pod createPod(PodClients clients, int podIndex, boolean restart) throws Exception {
            if (scenario.applications().readsCompacted()) {
                return createReaderPod(clients, podIndex, restart);
            }
            boolean crashes = crashReceipts != null && podIndex == crashingPod();
            boolean ownReceipts = !crashes && !scenario.scalable() && scenario.behaviors().podRestarts().enabled();
            ReceiptGate podReceipts = crashes ? crashReceipts : ownReceipts ? new ReceiptGate() : receipts;
            if (ownReceipts) {
                restartReceipts.add(podReceipts);
            }
            PodStall podStall = podIndex == 0 ? stall : null;
            if (scenario.scalable()) {
                return ScalablePod.open(clients.scalableClient(index, podIndex), scenario, index, podIndex,
                        (message, recent, receivedNanos) -> {
                            awaitStall(podStall);
                            return receivedScalable(message, podIndex, recent, receivedNanos);
                        },
                        podReceipts, batches, details,
                        error -> receiveFailure.compareAndSet(null, error));
            }
            PodClient client = clients.client(index, podIndex);
            boolean cumulative = scenario.applications().acknowledgesCumulatively();
            try {
                MessageListener<byte[]> listener = (currentConsumer, message) -> {
                    awaitStall(podStall);
                    long receivedEpochMs = System.currentTimeMillis();
                    long receivedNanos = redeliveryDelay != null ? System.nanoTime() : 0;
                    if (!podReceipts.enter()) {
                        return;
                    }
                    try {
                        TelemetryMessage.Decoded decoded = decode(message);
                        // a failed attempt isn't a receipt: the message's latency is that of the attempt
                        // that succeeds, since its last publication, which is to the retry topic for a
                        // message that the retry topic retries, or since its delivery time when scheduled,
                        // which the retry topic keeps
                        if (failedAttempt(message, decoded, receivedNanos)) {
                            retry(currentConsumer, message);
                            return;
                        }
                        if (applicationState != null) {
                            receivedLatestState(currentConsumer, message, decoded, receivedEpochMs);
                            return;
                        }
                        recordReceipt(message, decoded, receivedEpochMs, podIndex, null, 0);
                        if (cumulative) {
                            currentConsumer.acknowledgeCumulativeAsync(message);
                        } else {
                            currentConsumer.acknowledgeAsync(message);
                        }
                    } catch (RuntimeException error) {
                        tracker.invalidMessage();
                        if (applicationState != null) {
                            stateInvalid.incrementAndGet();
                        }
                        currentConsumer.negativeAcknowledge(message);
                    } finally {
                        podReceipts.exit();
                    }
                };
                ReceivePace pace = ReceivePace.of(scenario, index);
                ConsumerBuilder<byte[]> builder = client.client().newConsumer(Schema.BYTES);
                if (scenario.topics().subscribedByPattern()) {
                    builder.topicsPattern(scenario.topics().pattern())
                            .patternAutoDiscoveryPeriod(scenario.topics().patternDiscoverySeconds(), TimeUnit.SECONDS);
                } else {
                    builder.topics(scenario.topicNames());
                }
                builder.subscriptionName(scenario.subscriptionName(index))
                        .consumerName(IotScenario.podName(index, podIndex))
                        .subscriptionType(scenario.subscriptionType())
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .receiverQueueSize(receiverQueueSize());
                if (pace == null) {
                    builder.messageListener(listener);
                }
                IotScenario.Client settings = scenario.applications().client();
                if (settings.acknowledgmentGroupMillis() != null) {
                    builder.acknowledgmentGroupTime(settings.acknowledgmentGroupMillis(), TimeUnit.MILLISECONDS);
                }
                if (settings.maxTotalReceiverQueueSize() != null) {
                    builder.maxTotalReceiverQueueSizeAcrossPartitions(settings.maxTotalReceiverQueueSize());
                }
                IotScenario.ProcessingFailures failures = scenario.behaviors().processingFailures();
                if (failures.enabled()) {
                    DeadLetterPolicy.DeadLetterPolicyBuilder deadLetterPolicy = DeadLetterPolicy.builder()
                            .maxRedeliverCount(failures.maxRedeliveries())
                            .deadLetterTopic(scenario.deadLetterTopicName(index));
                    if (failures.retriesThroughTopic()) {
                        deadLetterPolicy.retryLetterTopic(scenario.retryTopicName(index));
                    }
                    builder.negativeAckRedeliveryDelay(failures.retryDelayMillis(), TimeUnit.MILLISECONDS)
                            .enableRetry(failures.retriesThroughTopic())
                            .deadLetterPolicy(deadLetterPolicy.build());
                }
                Consumer<byte[]> consumer = builder.subscribe();
                if (pace != null) {
                    startReceivingAtPace(consumer, listener, pace, podIndex);
                }
                return new ClientAndConsumer(client, consumer, List.of(), null, ownReceipts ? podReceipts : null);
            } catch (Throwable error) {
                // uninterruptibly: an interrupted subscription would otherwise leave the client closing
                client.closeAsync().exceptionally(failure -> null).join();
                throw error;
            }
        }

        // On a thread of its own until the consumer closes: waiting on the client's listener thread would hold up the
        // other pods that share it
        private void startReceivingAtPace(Consumer<byte[]> consumer, MessageListener<byte[]> listener,
                                          ReceivePace pace, int podIndex) {
            Thread thread = new Thread(() -> receiveAtPace(consumer, listener, pace, stopping, receiveFailure),
                    IotScenario.podName(index, podIndex) + "-receive");
            thread.setDaemon(true);
            thread.start();
        }

        /**
         * Passes the consumer's messages to the listener, no faster than the pace, until the application stops or the
         * consumer closes.
         */
        @VisibleForTesting
        static void receiveAtPace(Consumer<byte[]> consumer, MessageListener<byte[]> listener, ReceivePace pace,
                                  AtomicBoolean stopping, AtomicReference<Throwable> receiveFailure) {
            try {
                while (true) {
                    pace.await(stopping::get);
                    Message<byte[]> message = null;
                    while (message == null) {
                        if (stopping.get()) {
                            // The pace has ended: the rest, received at once, would hide that the application was short
                            return;
                        }
                        // With a timeout, after which a stop or a closed consumer is noticed
                        message = consumer.receive(100, TimeUnit.MILLISECONDS);
                    }
                    listener.received(consumer, message);
                }
            } catch (PulsarClientException.AlreadyClosedException e) {
                // The end when the application closes its pods, and a failure before
                if (!stopping.get()) {
                    receiveFailure.compareAndSet(null, e);
                }
            } catch (Throwable error) {
                receiveFailure.compareAndSet(null, error);
            }
        }

        // Records a valid message, whichever client received it: the checks of its device's sequence, and its latency
        // and the receipt times unless it is a duplicate, whose delivery isn't the one that the application waited for
        // and returns whether it was the first receipt
        private boolean recordReceipt(Message<byte[]> message, TelemetryMessage.Decoded decoded, long receivedEpochMs,
                                      int podIndex, DeliveryDetails.Recent recent, long receivedNanos) {
            long latencyMillis = receivedEpochMs - deliveryDue(message, receivedEpochMs);
            if (recent != null) {
                // Before the tracker has it, so that another pod that finds a duplicate finds this delivery
                recent.received(decoded.deviceId(), decoded.sequence(), message.getMessageId(), receivedNanos);
            }
            DeviceSequenceTracker.Receipt receipt = tracker.received(decoded.deviceId(), decoded.sequence(),
                    message.getMessageId(),
                    decoded.sentNanos(), message.getTopicName(), Thread.currentThread().getName(),
                    message.getRedeliveryCount(), receivedEpochMs);
            boolean first = receipt.first();
            PhaseReceipts phase = phases[decoded.phase()];
            addDetails(receipt, message, decoded, podIndex, recent, receivedNanos);
            if (first) {
                phase.received(receivedEpochMs);
                receiveLatency.recordMillis(latencyMillis, decoded.phase());
                phase.delivered(message.getTopicName(), podIndex, latencyMillis, receivedEpochMs);
                if (healthyLatency != null && !scenario.behaviors().processingFailures()
                        .fails(decoded.deviceId(), decoded.sequence(), 0)) {
                    healthyLatency.recordMillis(latencyMillis, decoded.phase());
                }
                if (stall != null && podIndex == 0) {
                    stall.processed(message.getPublishTime(), receivedEpochMs);
                }
            }
            // after counting the message, which then counts for the catch-up
            phase.receivedFrom(message.getTopicName(), podIndex, message.getPublishTime(), receivedEpochMs, first,
                    uniqueMessages);
            return first;
        }

        private void addDetails(DeviceSequenceTracker.Receipt receipt, Message<byte[]> message,
                                TelemetryMessage.Decoded decoded, int podIndex, DeliveryDetails.Recent recent,
                                long receivedNanos) {
            if (receipt == DeviceSequenceTracker.Receipt.DUPLICATE
                    || receipt == DeviceSequenceTracker.Receipt.OUT_OF_ORDER) {
                details.add(receipt.first() ? DeliveryDetails.Kind.OUT_OF_ORDER : DeliveryDetails.Kind.DUPLICATE,
                        message.getTopicName(), decoded.deviceId(), decoded.sequence(), message.getMessageId(),
                        podIndex, recent != null ? receivedNanos : System.nanoTime(), message.getRedeliveryCount(),
                        recent);
            }
        }

        // Processes a message of a scalable topic, and returns whether it is valid
        boolean receivedScalable(Message<byte[]> message, int podIndex, DeliveryDetails.Recent recent,
                                         long receivedNanos) {
            long receivedEpochMs = System.currentTimeMillis();
            try {
                TelemetryMessage.Decoded decoded = decode(message);
                if (failedAttempt(message, decoded, receivedNanos)) {
                    // The pod acknowledges it negatively
                    return false;
                }
                if (transactionalDelivery == null || transactionalDelivery.received(decoded)) {
                    boolean first = recordReceipt(message, decoded, receivedEpochMs, podIndex, recent,
                            receivedNanos);
                    if (first) {
                        phases[decoded.phase()].receivedFromSegment(message.getTopicName(), receivedEpochMs);
                    }
                }
                return true;
            } catch (RuntimeException error) {
                tracker.invalidMessage();
                return false;
            }
        }

        // The client's default unless the scenario sets it
        private int receiverQueueSize() {
            Integer size = scenario.receiverQueueSize(index);
            return size != null ? size : 1000;
        }

        /**
         * When the message was due: its delivery time, for a message whose delivery the gateway scheduled, which
         * counts as early when it arrives before the time by more than the tolerance; otherwise its publishing.
         */
        private long deliveryDue(Message<byte[]> message, long receivedEpochMs) {
            String deliverAt = message.getProperty(IotScenario.ScheduledDelivery.DELIVER_AT_PROPERTY);
            if (deliverAt == null) {
                return message.getPublishTime();
            }
            long due = Long.parseLong(deliverAt);
            long early = due - receivedEpochMs;
            if (early > 0) {
                maxEarlyMillis.accumulateAndGet(early, Math::max);
                if (early > scenario.behaviors().scheduledDelivery().earlyToleranceMillis()) {
                    earlyDeliveries.incrementAndGet();
                }
            }
            return Math.min(due, receivedEpochMs);
        }

        /**
         * With mode latestState: updates the device's latest state with the message, which may follow a gap of
         * expired or evicted messages, and acknowledges it.
         */
        private void receivedLatestState(Consumer<byte[]> consumer, Message<byte[]> message,
                                         TelemetryMessage.Decoded decoded, long receivedEpochMs) {
            lastReceiptNanos = System.nanoTime();
            switch (applicationState.received(decoded.deviceId(), decoded.sequence())) {
                case UPDATE -> stateUpdates.incrementAndGet();
                case REPEAT -> stateRepeats.incrementAndGet();
                case REGRESSION -> stateRegressions.incrementAndGet();
                case INVALID -> stateInvalid.incrementAndGet();
            }
            phases[decoded.phase()].received(receivedEpochMs);
            receiveLatency.recordMillis(receivedEpochMs - message.getPublishTime(), decoded.phase());
            consumer.acknowledgeAsync(message);
        }

        /** Whether the processing failures fail this attempt to process the message, which then has to be retried. */
        private boolean failedAttempt(Message<byte[]> message, TelemetryMessage.Decoded decoded, long receivedNanos) {
            IotScenario.ProcessingFailures failures = scenario.behaviors().processingFailures();
            return failures.enabled() && failedMessages.fails(decoded,
                    failures.retriesThroughTopic() ? reconsumeTimes(message) : message.getRedeliveryCount(),
                    receivedNanos);
        }

        private void retry(Consumer<byte[]> consumer, Message<byte[]> message) {
            IotScenario.ProcessingFailures failures = scenario.behaviors().processingFailures();
            if (failures.retriesThroughTopic()) {
                consumer.reconsumeLaterAsync(message, failures.retryDelayMillis(), TimeUnit.MILLISECONDS)
                        .exceptionally(failure -> {
                            retryPublishFailures.incrementAndGet();
                            return null;
                        });
            } else {
                consumer.negativeAcknowledge(message);
            }
        }

        // The times that the retry topic has retried the message, 0 for a message from its topic
        private static int reconsumeTimes(Message<byte[]> message) {
            String times = message.getProperty(RetryMessageUtil.SYSTEM_PROPERTY_RECONSUMETIMES);
            return times != null ? Integer.parseInt(times) : 0;
        }

        /**
         * The application's consumer of its dead letter topic, which receives the messages that failed every
         * attempt: they count as received, once, and those that weren't to fail every attempt are unexpected.
         */
        private Pod createDeadLetterPod(PodClients clients) throws Exception {
            String name = "iot-application-" + index + "-dead-letters";
            if (scenario.scalable()) {
                return ScalablePod.openDeadLetters(clients.scalableClient(index, 0), scenario, index, name,
                        (message, recent, receivedNanos) -> {
                            receivedDeadLetter(message);
                            return true;
                        }, receipts, details, error -> receiveFailure.compareAndSet(null, error));
            }
            PodClient client = clients.client(index, 0);
            try {
                Consumer<byte[]> consumer = client.client().newConsumer(Schema.BYTES)
                        .topic(scenario.deadLetterTopicName(index))
                        .subscriptionName(scenario.subscriptionName(index))
                        .consumerName(name)
                        .subscriptionType(SubscriptionType.Shared)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .messageListener((currentConsumer, message) -> {
                            if (!receipts.enter()) {
                                return;
                            }
                            try {
                                receivedDeadLetter(message);
                                currentConsumer.acknowledgeAsync(message);
                            } finally {
                                receipts.exit();
                            }
                        })
                        .subscribe();
                return new ClientAndConsumer(client, consumer, List.of(), null, null);
            } catch (Throwable error) {
                client.closeAsync().exceptionally(failure -> null).join();
                throw error;
            }
        }

        // Counts a dead letter. An invalid one counts as such
        private void receivedDeadLetter(Message<byte[]> message) {
            try {
                TelemetryMessage.Decoded decoded = decode(message);
                failedMessages.deadLetter(decoded, message.getMessageId());
                // The pod of the dead letters has no index
                addDetails(tracker.received(decoded.deviceId(), decoded.sequence(), message.getMessageId(),
                        decoded.sentNanos(), message.getTopicName(), Thread.currentThread().getName(),
                        message.getRedeliveryCount(), System.currentTimeMillis()), message, decoded, -1, null, 0);
            } catch (RuntimeException error) {
                tracker.invalidMessage();
            }
        }

        /**
         * A pod that reads each topic compacted from the start, as a digital twin service rebuilds the devices'
         * latest state, with each device's latest sequence its state.
         */
        private Pod createReaderPod(PodClients clients, int podIndex, boolean restart) throws Exception {
            PodClient client = clients.client(index, podIndex);
            LatestValueTracker state = new LatestValueTracker(scenario.deviceCount());
            long startEpochMs = System.currentTimeMillis();
            // A restarted pod has read the compacted state and the backlog when it receives a message published
            // after its start
            AtomicBoolean startedUp = new AtomicBoolean(!restart);
            List<Reader<byte[]>> readers = new ArrayList<>(scenario.topicCount());
            try {
                for (String topic : scenario.topicNames()) {
                    readers.add(client.client().newReader(Schema.BYTES)
                            .topic(topic)
                            .startMessageId(MessageId.earliest)
                            .readCompacted(true)
                            .readerListener((reader, message) ->
                                    receivedState(message, state, startEpochMs, startedUp))
                            .create());
                }
                return new ClientAndConsumer(client, null, readers, state, null);
            } catch (Throwable error) {
                // uninterruptibly: an interrupted creation would otherwise leave the client closing
                readers.forEach(reader -> reader.closeAsync().exceptionally(failure -> null).join());
                client.closeAsync().exceptionally(failure -> null).join();
                throw error;
            }
        }

        // A message whose payload isn't whole, such as a chunked message put together wrongly, or whose key isn't its
        // device's is invalid
        private TelemetryMessage.Decoded decode(Message<byte[]> message) {
            byte[] payload = message.getData();
            if (payload.length != scenario.payloadBytes()) {
                throw new IllegalArgumentException("Telemetry payload has " + payload.length + " bytes, not "
                        + scenario.payloadBytes());
            }
            TelemetryMessage.Decoded decoded = TelemetryMessage.decode(payload);
            if (!TelemetryMessage.hasKey(message, decoded.deviceId(), scenario.stringKeys())) {
                throw new IllegalArgumentException("Telemetry key does not match payload device ID");
            }
            return decoded;
        }

        private void receivedState(Message<byte[]> message, LatestValueTracker state, long podStartEpochMs,
                                   AtomicBoolean startedUp) {
            long receivedEpochMs = System.currentTimeMillis();
            if (!receipts.enter()) {
                return;
            }
            try {
                TelemetryMessage.Decoded decoded = decode(message);
                switch (state.received(decoded.deviceId(), decoded.sequence())) {
                    case UPDATE -> stateUpdates.incrementAndGet();
                    case REPEAT -> stateRepeats.incrementAndGet();
                    case REGRESSION -> stateRegressions.incrementAndGet();
                    case INVALID -> stateInvalid.incrementAndGet();
                }
                // Only the messages published since the pod started have a delivery latency: the earlier ones are
                // the state that it rebuilds
                if (message.getPublishTime() >= podStartEpochMs) {
                    if (startedUp.compareAndSet(false, true)) {
                        podStartUpMillis.add(receivedEpochMs - podStartEpochMs);
                    }
                    phases[decoded.phase()].received(receivedEpochMs);
                    receiveLatency.recordMillis(receivedEpochMs - message.getPublishTime(), decoded.phase());
                }
            } catch (RuntimeException error) {
                stateInvalid.incrementAndGet();
            } finally {
                receipts.exit();
            }
        }

        // When the restart is due and until when it has to begin are -1 without a schedule
        private void restartPod(PodClients clients, int podIndex, long scheduledEpochMs, long endEpochMs)
                throws Exception {
            synchronized (pods) {
                long startEpochMs = System.currentTimeMillis();
                if (scheduledEpochMs >= 0) {
                    PodRestartLog.requireInTime(podIndex, scheduledEpochMs, endEpochMs, startEpochMs);
                }
                long started = System.nanoTime();
                pods.get(podIndex).close();
                long closed = System.nanoTime();
                pods.set(podIndex, createPod(clients, podIndex, true));
                restarts.restarted(scheduledEpochMs >= 0 ? scheduledEpochMs : startEpochMs, startEpochMs, podIndex,
                        closed - started, System.nanoTime() - closed);
            }
        }

        // Restarts pods at fixed times after the measurement's start, whose number the application then checks
        private void restartPodsOnSchedule(PodClients clients, long deadlineNanos) throws Exception {
            IotScenario.PodRestarts settings = scenario.behaviors().podRestarts();
            long measurementStart = MeasurementStartMarker.await(coordinationDirectory, runId, deadlineNanos);
            // The same pods in each run, so that a scenario and its control restart the same ones
            Random random = new Random(index);
            List<Integer> podIndexes = new ArrayList<>(IntStream.range(0, scenario.podsPerApplication()).boxed()
                    .toList());
            for (int round = 0; round < scenario.scheduledRestartRounds(); round++) {
                long due = measurementStart + scenario.restartRoundMillis(round);
                long end = measurementStart + scenario.restartRoundEndMillis(round);
                long waitMillis = due - System.currentTimeMillis();
                if (waitMillis > 0) {
                    Thread.sleep(waitMillis);
                }
                Collections.shuffle(podIndexes, random);
                for (int podIndex : podIndexes.subList(0, settings.podsPerRestart(scenario.podsPerApplication()))) {
                    if (stopping.get()) {
                        return;
                    }
                    restartPod(clients, podIndex, due, end);
                }
            }
        }

        private boolean crashDone() {
            return scenario.behaviors().podCrash() == null || gaps.hasCrash();
        }

        // The same pod in each run, and another one for the next application
        private int crashingPod() {
            return index % scenario.podsPerApplication();
        }

        // Waits while the pod hangs, before it processes a message
        private static void awaitStall(PodStall stall) {
            if (stall != null) {
                stall.await();
            }
        }

        private void stallPod(long deadlineNanos) {
            IotScenario.PodStall settings = scenario.behaviors().podStall();
            try {
                boolean stalled = stall.runInMeasurement(coordinationDirectory, runId, deadlineNanos, settings);
                System.out.println("STALL application=" + index + (stalled ? " pod=0 seconds=" + settings.seconds()
                        : " none: the measurement hasn't started"));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (Exception error) {
                if (!stopping.get()) {
                    restartFailure.compareAndSet(null, error);
                }
            }
        }

        // Takes a pod's client down, or only its connections, without closing the pod's consumers
        private void crashPod(PodClients clients, long deadlineNanos) {
            IotScenario.PodCrash settings = scenario.behaviors().podCrash();
            int podIndex = crashingPod();
            try {
                long measurementStart = MeasurementStartMarker.await(coordinationDirectory, runId, deadlineNanos);
                long due = measurementStart + TimeUnit.SECONDS.toMillis(settings.startSeconds());
                long waitMillis = due - System.currentTimeMillis();
                if (waitMillis > 0) {
                    Thread.sleep(waitMillis);
                }
                if (crashReceipts != null) {
                    // From here on, the pod neither counts nor acknowledges a message, as a process that is gone
                    crashReceipts.close(LISTENER_TIMEOUT_MILLIS);
                }
                if (stopping.get()) {
                    return;
                }
                clients.requireConnected(index, podIndex);
                long crashEpochMs = gaps.crashing(podIndex, settings.reconnect(), System::currentTimeMillis);
                if (crashEpochMs >= measurementStart + scenario.plannedMeasurementMillis()) {
                    throw new IllegalStateException(String.format(Locale.ROOT, "Application %d's pod %d would crash"
                            + " only after the measurement, %.1f s after its time", index, podIndex,
                            (crashEpochMs - due) / 1000.0));
                }
                if (settings.reconnect()) {
                    clients.disconnect(index, podIndex);
                } else {
                    synchronized (pods) {
                        if (stopping.get()) {
                            return;
                        }
                        // Nothing closes the pod anymore
                        pods.get(podIndex).abandon();
                        pods.set(podIndex, CrashedPod.INSTANCE);
                    }
                    clients.crash(index, podIndex);
                }
                // Only now that it has happened, which the application waits for
                gaps.crashed();
                System.out.println("CRASH application=" + index + " pod=" + podIndex + " reconnect="
                        + settings.reconnect());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (TimeoutException notDone) {
                // The receive loop's timeout fails the run too, and writes the applications' summaries
                System.out.println("CRASH application=" + index + " none: " + notDone.getMessage());
            } catch (Exception error) {
                // One that the application's stop interrupts isn't a failure of its own
                if (!stopping.get()) {
                    restartFailure.compareAndSet(null, error);
                }
            }
        }

        private void restartPods(PodClients clients, long deadlineNanos) {
            if (scenario.behaviors().podRestarts().scheduled()) {
                try {
                    restartPodsOnSchedule(clients, deadlineNanos);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } catch (TimeoutException notStarted) {
                    // The receive loop's timeout fails the run too, and writes the applications' summaries
                    System.out.println("RESTARTS application=" + index + " none: " + notStarted.getMessage());
                } catch (Exception error) {
                    // a restart that the application's stop interrupts isn't a failure
                    if (!stopping.get()) {
                        restartFailure.compareAndSet(null, error);
                    }
                }
                return;
            }
            int restartCount = scenario.behaviors().podRestarts().podsPerRestart(scenario.podsPerApplication());
            while (!stopping.get() && !restartsFinished) {
                try {
                    Thread.sleep(TimeUnit.SECONDS.toMillis(scenario.behaviors().podRestarts().intervalSeconds()));
                    // A pod that reads compacted counts the warmup's messages that it received since its start, which
                    // a restart in the warmup could keep every pod from reaching
                    if (scenario.applications().readsCompacted() && nextWarmupRound <= scenario.warmupRounds()
                            && scenario.warmupMessageCountPerRound() > 0) {
                        continue;
                    }
                    for (int i = 0; i < restartCount && !stopping.get() && !restartsFinished; i++) {
                        synchronized (pods) {
                            restartPod(clients, ThreadLocalRandom.current().nextInt(pods.size()), -1, -1);
                        }
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception error) {
                    // a restart that the application's stop interrupts isn't a failure
                    if (!stopping.get()) {
                        restartFailure.compareAndSet(null, error);
                    }
                    return;
                }
            }
        }

        // Pauses random pods' consumers for the pause's time every interval, and resumes them then, also when the
        // pauses stop. A pod that a restart replaces meanwhile is resumed, closed, harmlessly.
        private void pausePods() {
            IotScenario.PodPauses podPauses = scenario.behaviors().podPauses();
            int pauseCount = Math.max(1, (int) Math.ceil(scenario.podsPerApplication() * podPauses.fraction()));
            List<Pod> paused = new ArrayList<>(pauseCount);
            try {
                while (!stopping.get()) {
                    Thread.sleep(TimeUnit.SECONDS.toMillis(podPauses.intervalSeconds()) - podPauses.pauseMillis());
                    synchronized (pods) {
                        List<Pod> candidates = new ArrayList<>(pods);
                        Collections.shuffle(candidates);
                        for (Pod pod : candidates.subList(0, Math.min(pauseCount, candidates.size()))) {
                            pod.pause();
                            paused.add(pod);
                        }
                    }
                    Thread.sleep(podPauses.pauseMillis());
                    paused.forEach(Pod::resume);
                    paused.clear();
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException error) {
                restartFailure.compareAndSet(null, error);
            } finally {
                paused.forEach(Pod::resume);
            }
        }
    }

    /** The place of a pod whose client is gone, with nothing left to close. */
    private enum CrashedPod implements Pod {
        INSTANCE;

        @Override
        public CompletableFuture<Void> closeAsync() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
        }

        @Override
        public LatestValueTracker state() {
            return null;
        }

        @Override
        public void pause() {
        }

        @Override
        public void resume() {
        }
    }

    /**
     * A pod: its client, and either its consumer of the subscription, or its readers of the topics with the devices'
     * state that they keep. With receipts of its own, the consumer closes only after its listener has finished and
     * acknowledged the message that it has, as in an application that shuts down cleanly.
     */
    @VisibleForTesting
    record ClientAndConsumer(PodClient client, Consumer<byte[]> consumer, List<Reader<byte[]>> readers,
                             LatestValueTracker state, ReceiptGate ownReceipts) implements Pod {
        @Override
        public void pause() {
            consumer.pause();
        }

        @Override
        public void resume() {
            consumer.resume();
        }

        @Override
        public void close() throws Exception {
            Cleanup cleanup = new Cleanup();
            if (ownReceipts != null) {
                cleanup.close(() -> ownReceipts.close(LISTENER_TIMEOUT_MILLIS));
            }
            cleanup.close(consumer);
            readers.forEach(cleanup::close);
            cleanup.close(client).finish();
        }

        /**
         * Closes the consumer or the readers, then the client, also when closing them failed. A pod that a restart
         * closed and couldn't replace, as when the application stops during the restart, is already closed, which
         * isn't a failure.
         */
        @Override
        public CompletableFuture<Void> closeAsync() {
            // The consumer closes also when a listener doesn't return in time, which is a failure
            CompletableFuture<Void> closed = ownReceipts != null
                    ? ownReceipts.closeAsync(LISTENER_TIMEOUT_MILLIS).handle((ignored, failure) -> failure)
                    .thenCompose(failure -> consumer.closeAsync().thenRun(() -> {
                        if (failure != null) {
                            throw new CompletionException(failure);
                        }
                    }))
                    : consumer != null ? consumer.closeAsync()
                    : CompletableFuture.allOf(readers.stream().map(Reader::closeAsync)
                    .toArray(CompletableFuture[]::new));
            return closed.handle((ignored, consumerFailure) -> unlessAlreadyClosed(consumerFailure))
                    .thenCompose(consumerFailure -> client.closeAsync()
                            .exceptionallyCompose(failure -> unlessAlreadyClosed(failure) == null
                                    ? CompletableFuture.completedFuture(null) : CompletableFuture.failedFuture(failure))
                            .thenRun(() -> {
                                if (consumerFailure != null) {
                                    throw new CompletionException(consumerFailure);
                                }
                            }));
        }

        private static Throwable unlessAlreadyClosed(Throwable failure) {
            Throwable cause = failure instanceof CompletionException && failure.getCause() != null
                    ? failure.getCause() : failure;
            return cause instanceof PulsarClientException.AlreadyClosedException ? null : failure;
        }
    }
}
