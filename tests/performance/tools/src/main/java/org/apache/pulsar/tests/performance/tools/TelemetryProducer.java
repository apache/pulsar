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

import java.io.BufferedOutputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

@Command(name = "iot-produce", description = "Produce keyed IoT telemetry through isolated gateway clients")
final class TelemetryProducer extends PerformanceTool.ScenarioCommand {
    private static final int STATE_VERSION = 1;

    @Option(names = "--await-measurement-start",
            description = "Before the first measured message, wait for the launcher to start the measurement over "
                    + "the control port, for example after letting the host cool down")
    boolean awaitMeasurementStart;

    @Option(names = "--await-run-start",
            description = "Before creating the clients, wait for the launcher to start the run over the control port, "
                    + "for example after setting up the run's network conditions")
    boolean awaitRunStart;

    // What the producer is doing, for the progress stream
    private volatile String phase = "connecting";
    private volatile int warmupRound;
    private volatile long measurementStartEpochMs = -1;
    private volatile long measurementStartedNanos = -1;

    @Override
    public Integer call() throws Exception {
        IotScenario scenario = scenario();
        Files.createDirectories(output);
        GatewayProducer[] producers =
                new GatewayProducer[Math.multiplyExact(scenario.gatewayCount(), scenario.topicCount())];
        GatewayClients clients = null;
        HdrLatencyRecorder sendLatency = new HdrLatencyRecorder(output.resolve("gateways-latency.hdr"),
                PerformanceTool.MAX_LATENCY_MICROS);

        if (awaitMeasurementStart && controlPort == null) {
            throw new IllegalArgumentException("--await-measurement-start needs --control-port");
        }
        if (awaitRunStart && controlPort == null) {
            throw new IllegalArgumentException("--await-run-start needs --control-port");
        }
        AtomicReference<GatewayClients> openClients = new AtomicReference<>();
        GatewaySenders senders = new GatewaySenders(scenario, producers,
                (gateway, topic) -> createProducer(openClients.get(), gateway, topic), sendLatency);
        ProgressStream progress = new ProgressStream(sendLatency, line -> {
            line.put("role", "producer");
            line.put("phase", phase);
            line.put("sent", senders.completed());
            line.put("pending", senders.pending());
            line.put("messageCount", scenario.messageCount());
            line.put("warmupMessageCount", scenario.warmupMessageCount());
            line.put("warmupRound", warmupRound);
            line.put("warmupRounds", scenario.warmupMessageCount() > 0 ? scenario.warmupRounds() : 0);
            line.put("measurementStartEpochMs", measurementStartEpochMs);
        });
        MeasurementControl control = null;
        Throwable workFailure = null;
        if (controlPort != null) {
            control = MeasurementControl.start(controlPort);
            control.serveProgress(progress);
            System.out.println("CONTROL_READY port=" + control.port());
            if (awaitRunStart) {
                phase = "awaiting-run-start";
                control.awaitRunStart(System.nanoTime() + TimeUnit.SECONDS.toNanos(scenario.timeoutSeconds()));
                System.out.println("RUN_START");
                phase = "connecting";
            }
        }
        try {
            clients = GatewayClients.open(scenario);
            openClients.set(clients);
            if (scenario.gateways().producer().precreate()) {
                precreateProducers(scenario, clients, producers);
            }
            phase = scenario.warmupMessageCount() > 0 ? "warmup" : "measurement";
            long startedNanos = System.nanoTime();
            long runDeadlineNanos = startedNanos
                    + TimeUnit.SECONDS.toNanos(scenario.timeoutSeconds());
            long warmupMessagesPerRound = scenario.warmupMessageCountPerRound();
            for (int round = 1; warmupMessagesPerRound > 0 && round <= scenario.warmupRounds(); round++) {
                senders.send(warmupMessagesPerRound, false, null);
                senders.drain();
                if (senders.failure() != null) {
                    throw new IllegalStateException("Telemetry warmup send failed", senders.failure());
                }
                warmupRound = round;
                WarmupBarrier.awaitApplications(coordinationDirectory(), runId, round, scenario.applicationCount(),
                        runDeadlineNanos);
                System.out.println("WARMUP_ROUND_COMPLETE round=" + round + "/" + scenario.warmupRounds()
                        + " produced=" + senders.warmupCompleted()
                        + " applicationsReceived=" + scenario.applicationCount()
                        + " delaySeconds=" + scenario.warmupRoundDelaySeconds());
                if (scenario.warmupRoundDelaySeconds() > 0) {
                    TimeUnit.SECONDS.sleep(scenario.warmupRoundDelaySeconds());
                }
            }
            MeasurementControl measurementControl = control;
            senders.send(scenario.measurementMessageCount(), true,
                    startNanos -> startMeasurement(scenario, measurementControl, startNanos, runDeadlineNanos));
            phase = "draining";
            senders.drain();
            if (senders.failure() != null) {
                throw new IllegalStateException("Telemetry send failed", senders.failure());
            }
            long measurementEndEpochMs = System.currentTimeMillis();
            long finishedNanos = System.nanoTime();
            long elapsedNanos = finishedNanos - startedNanos;
            long measurementElapsedNanos = finishedNanos - measurementStartedNanos;
            if (senders.transactionStats() != null) {
                senders.endSegments();
            }
            if (scenario.backlogCheckSeconds() != null) {
                BacklogCheckMarkers.markSent(coordinationDirectory(), runId);
            }
            phase = "finished";
            sendLatency.close();
            writeState(senders.deviceSequences());
            if (scenario.handsOverFinalSequences()) {
                // the applications check what they received against each device's last message
                FinalSequencesMarker.mark(coordinationDirectory(), runId, senders.deviceSequences());
            }
            Files.writeString(output.resolve("gateways-summary.json"),
                    "{\n  \"sent\": " + senders.completed()
                            + ",\n  \"warmupMessages\": " + senders.warmupCompleted()
                            + ",\n  \"warmupMessagesPerRound\": " + warmupMessagesPerRound
                            + ",\n  \"warmupRounds\": " + scenario.warmupRounds()
                            + ",\n  \"warmupRoundDelaySeconds\": " + scenario.warmupRoundDelaySeconds()
                            + ",\n  \"measurementMessages\": " + senders.measurementCompleted()
                            + ",\n  \"sendThreads\": " + scenario.gateways().producer().sendThreads()
                            + ",\n  \"devices\": " + scenario.deviceCount()
                            + ",\n  \"elapsedSeconds\": " + elapsedNanos / 1_000_000_000.0
                            + ",\n  \"measurementElapsedSeconds\": "
                            + measurementElapsedNanos / 1_000_000_000.0
                            + ",\n  \"wholeRunMessagesPerSecond\": "
                            + senders.completed() * 1_000_000_000.0 / elapsedNanos
                            + ",\n  \"messagesPerSecond\": "
                            + senders.measurementCompleted() * 1_000_000_000.0 / measurementElapsedNanos
                            + ",\n  \"measurementStartEpochMs\": " + measurementStartEpochMs
                            + ",\n  \"measurementEndEpochMs\": " + measurementEndEpochMs
                            + (senders.transactionStats() != null
                                    ? ",\n  \"transactions\": " + senders.transactionStats().toJson() : "")
                            + "\n}\n");
        } catch (Throwable e) {
            workFailure = e;
            throw e;
        } finally {
            Cleanup cleanup = new Cleanup(workFailure).close(senders);
            for (GatewayProducer producer : producers) {
                cleanup.close(producer != null ? producer::close : null);
            }
            cleanup.close(clients);
            if (!"finished".equals(phase)) {
                phase = "failed";
            }
            cleanup.close(progress::finish).close(control).finish();
        }
        return 0;
    }

    /**
     * Starts the measurement, right before its first message is sent.
     *
     * @return when the measurement's schedule starts: {@code startNanos}, or once the launcher has started it
     */
    private long startMeasurement(IotScenario scenario, MeasurementControl control, long startNanos,
                                  long runDeadlineNanos) throws Exception {
        long scheduleStartNanos = startNanos;
        if (awaitMeasurementStart) {
            // The warmup rounds have been received; the launcher lets the host cool down first.
            phase = "awaiting-measurement-start";
            control.markReady();
            System.out.println("MEASUREMENT_READY");
            control.awaitStart(runDeadlineNanos);
            // Do not turn the wait into a rate-limiter catch-up burst.
            scheduleStartNanos = System.nanoTime();
        }
        measurementStartedNanos = System.nanoTime();
        measurementStartEpochMs = System.currentTimeMillis();
        phase = "measurement";
        System.out.println("MEASUREMENT_START epochMs=" + measurementStartEpochMs);
        if (scenario.awaitsMeasurementStart()) {
            // the applications that join later count their join time from it, and scheduled restarts theirs
            MeasurementStartMarker.mark(coordinationDirectory(), runId, measurementStartEpochMs);
        }
        return scheduleStartNanos;
    }

    private static GatewayProducer createProducer(GatewayClients clients, int gateway, int topic) throws Exception {
        try {
            return clients.createProducer(gateway, topic).get();
        } catch (ExecutionException e) {
            throw e.getCause() instanceof Exception cause ? cause : e;
        }
    }

    /**
     * Creates every gateway's producer of every topic, up to {@code precreateConcurrency} at a time, in a random
     * order. Real gateways connect independently, many at the same time, for example when they reconnect after a
     * broker restart. A gateway's client connects to the service URL for its lookup and then to the topic's broker;
     * created one at a time, every gateway's two connections would reach the broker one after the other, and a broker,
     * which assigns the connections that it accepts to its I/O threads in turn, would serve every data connection on
     * every other I/O thread. After a creation fails, no more are started, and the failure is thrown once the started
     * ones have completed.
     */
    private void precreateProducers(IotScenario scenario, GatewayClients clients, GatewayProducer[] producers)
            throws Exception {
        int topicCount = scenario.topicCount();
        int concurrency = scenario.gateways().producer().precreateConcurrency();
        precreate(precreateOrder(producers.length, concurrency), concurrency, producers,
                producerIndex -> clients.createProducer(producerIndex / topicCount, producerIndex % topicCount));
    }

    /**
     * Creates the objects in the given order, up to {@code concurrency} at a time, into {@code created} at their
     * index. After a creation fails, no more are started, and the first failure is thrown once the started ones have
     * completed.
     */
    static <T> void precreate(int[] order, int concurrency, T[] created, IntFunction<CompletableFuture<T>> create)
            throws Exception {
        Semaphore permits = new Semaphore(concurrency);
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        List<CompletableFuture<?>> creations = new ArrayList<>(order.length);
        for (int index : order) {
            permits.acquire();
            if (firstFailure.get() != null) {
                permits.release();
                break;
            }
            CompletableFuture<T> creation;
            try {
                creation = create.apply(index);
            } catch (RuntimeException e) {
                permits.release();
                firstFailure.compareAndSet(null, e);
                break;
            }
            creations.add(creation.whenComplete((object, failure) -> {
                if (object != null) {
                    created[index] = object;
                } else {
                    firstFailure.compareAndSet(null, failure instanceof CompletionException && failure.getCause()
                            != null ? failure.getCause() : failure);
                }
                permits.release();
            }));
        }
        // Waiting for the started creations also makes the created objects visible to this thread, so that they're
        // closed with the others if a creation failed
        CompletableFuture.allOf(creations.toArray(new CompletableFuture<?>[0])).handle((ignored, failure) -> null)
                .get();
        Throwable failure = firstFailure.get();
        if (failure instanceof Exception exception) {
            throw exception;
        } else if (failure != null) {
            throw new IllegalStateException("A creation failed", failure);
        }
    }

    /**
     * The order in which the gateways' producers are precreated: the order of the gateways and topics for a
     * concurrency of 1, otherwise a random order, the same for every run of a scenario.
     */
    static int[] precreateOrder(int producerCount, int concurrency) {
        List<Integer> order = new ArrayList<>(producerCount);
        for (int producerIndex = 0; producerIndex < producerCount; producerIndex++) {
            order.add(producerIndex);
        }
        if (concurrency > 1) {
            Collections.shuffle(order, new Random(0x9a7e3aL));
        }
        return order.stream().mapToInt(Integer::intValue).toArray();
    }

    private void writeState(long[] sequences) throws Exception {
        try (var data = new DataOutputStream(new BufferedOutputStream(
                Files.newOutputStream(output.resolve("gateways-state.bin"))))) {
            data.writeInt(STATE_VERSION);
            data.writeInt(sequences.length);
            for (long sequence : sequences) {
                data.writeLong(sequence);
            }
        }
    }
}
