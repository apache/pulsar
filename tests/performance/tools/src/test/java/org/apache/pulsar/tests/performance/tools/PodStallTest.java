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
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.testng.annotations.Test;

public class PodStallTest {
    private static final int TIMEOUT_MILLIS = 30_000;

    private final List<Thread> threads = new ArrayList<>();

    @Test(timeOut = TIMEOUT_MILLIS)
    public void holdsMessagesOnlyWhileThePodHangs() throws Exception {
        PodStall stall = new PodStall();
        // Not yet
        stall.await();
        assertThat(stall.held()).isFalse();
        long begun = System.currentTimeMillis();
        stall.processed(begun - 5, begun);
        CompletableFuture<Void> running = start(() -> stall.run(begun, 2));
        List<CompletableFuture<Void>> receivers = receivers(stall);
        assertThat(stall.done()).isFalse();
        running.get();
        for (CompletableFuture<Void> receiver : receivers) {
            receiver.get();
        }

        assertThat(stall.done()).isTrue();
        long ended = System.currentTimeMillis();
        assertThat(ended - begun).isGreaterThanOrEqualTo(2_000);
        stall.processed(begun, ended);
        stall.processed(begun + 100, ended + 1);
        // Published after the pod went on
        stall.processed(ended + 1_000, ended + 1_010);
        assertThat(stall.toJson()).contains("\"heldMessages\": 2", "\"longestWaitMillis\": " + (ended - begun));
    }

    @Test(timeOut = TIMEOUT_MILLIS)
    public void leavesItToTheApplicationsWhenTheMeasurementDoesntStart() throws Exception {
        PodStall stall = new PodStall();
        IotScenario.PodStall settings = new IotScenario.PodStall(0, 0);
        Path directory = Files.createTempDirectory("pod-stall");
        try {
            assertThat(stall.runInMeasurement(directory, "run", System.nanoTime(), settings)).isFalse();
            assertThat(stall.done()).isFalse();
            assertThat(stall.toJson()).startsWith("{\"startEpochMs\": null, \"endEpochMs\": null,");
            // Any other fault still fails the run
            MeasurementStartMarker.mark(directory, "run", System.currentTimeMillis());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            assertThatThrownBy(() -> stall.runInMeasurement(directory, "run", deadline, settings))
                    .hasMessageContaining("received no message");
        } finally {
            Files.deleteIfExists(directory.resolve("measurement-start-run"));
            Files.deleteIfExists(directory);
        }
    }

    @Test(timeOut = TIMEOUT_MILLIS)
    public void goesOnWhenTheApplicationStops() throws Exception {
        PodStall stall = new PodStall();
        CompletableFuture<Void> running = start(() -> stall.run(System.currentTimeMillis(), 600));
        Thread staller = threads.get(threads.size() - 1);
        List<CompletableFuture<Void>> receivers = receivers(stall);
        staller.interrupt();
        assertThatThrownBy(running::join).isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(InterruptedException.class);
        for (CompletableFuture<Void> receiver : receivers) {
            receiver.get();
        }
        assertThat(stall.done()).isFalse();
    }

    @Test(timeOut = TIMEOUT_MILLIS)
    public void failsWhenNoMessageHadToWait() {
        PodStall stall = new PodStall();
        assertThatThrownBy(() -> stall.run(System.currentTimeMillis(), 1)).hasMessageContaining("received no message");
        assertThat(stall.done()).isFalse();
        stall.await();
    }

    // Two threads that wait with a message
    private List<CompletableFuture<Void>> receivers(PodStall stall) throws Exception {
        List<CompletableFuture<Void>> receivers = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            receivers.add(start(() -> {
                while (!stall.held()) {
                    stall.await();
                    Thread.sleep(1);
                }
                stall.await();
            }));
        }
        for (Thread receiver : threads.subList(threads.size() - 2, threads.size())) {
            while (receiver.getState() != Thread.State.WAITING) {
                Thread.sleep(1);
            }
        }
        assertThat(receivers).noneMatch(CompletableFuture::isDone);
        return receivers;
    }

    private CompletableFuture<Void> start(Task task) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                task.run();
                done.complete(null);
            } catch (Throwable e) {
                done.completeExceptionally(e);
            }
        });
        thread.setDaemon(true);
        threads.add(thread);
        thread.start();
        return done;
    }

    private interface Task {
        void run() throws Exception;
    }
}
