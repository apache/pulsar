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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.testng.annotations.Test;

public class BacklogCheckMarkersTest {
    private static long deadline(long millis) {
        return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
    }

    @Test
    public void failsWithoutACheckWhenTheLastCommitWasLate() throws Exception {
        Path directory = Files.createTempDirectory("coordination");
        // The launcher would find no backlog, but the applications don't ask for it after the workload's timeout
        BacklogCheckMarkers.markDrained(directory, "run-1");
        BacklogCheckMarkers.markSent(directory, "run-1");
        BacklogCheckMarkers.markSent(directory, "run-2");

        assertThat(BacklogCheckMarkers.check(false, directory, "run-1", deadline(10_000), 10)).isFalse();
        assertThatThrownBy(() -> BacklogCheckMarkers.awaitCommitted(directory, "run-1", deadline(50)))
                .isInstanceOf(TimeoutException.class);

        assertThat(BacklogCheckMarkers.check(true, directory, "run-1", deadline(10_000), 10)).isTrue();
        BacklogCheckMarkers.awaitCommitted(directory, "run-1", deadline(10_000));
        assertThatThrownBy(() -> BacklogCheckMarkers.check(true, directory, "run-2", deadline(10_000), 0))
                .isInstanceOf(TimeoutException.class);
    }

    @Test
    public void asksForTheCheckOnlyOnceTheGatewaysHaveSentEverything() throws Exception {
        Path directory = Files.createTempDirectory("coordination");
        BacklogCheckMarkers.markDrained(directory, "run-1");
        // A gateway may still repeat a send whose answer it lost, although every message has been received
        assertThat(BacklogCheckMarkers.check(true, directory, "run-1", deadline(50), 10)).isFalse();
        CompletableFuture<Boolean> check = CompletableFuture.supplyAsync(() -> {
            try {
                return BacklogCheckMarkers.check(true, directory, "run-1", deadline(10_000), 10);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        assertThatThrownBy(() -> BacklogCheckMarkers.awaitCommitted(directory, "run-1", deadline(200)))
                .isInstanceOf(TimeoutException.class);
        BacklogCheckMarkers.markSent(directory, "run-1");
        assertThat(check.get(10, TimeUnit.SECONDS)).isTrue();
        BacklogCheckMarkers.awaitCommitted(directory, "run-1", deadline(10_000));
    }

    @Test
    public void eachSideWaitsForTheOthersMarkerOfTheRun() throws Exception {
        Path directory = Files.createTempDirectory("coordination").resolve("created");
        BacklogCheckMarkers.markCommitted(directory, "run-1");

        assertThatCode(() -> BacklogCheckMarkers.awaitCommitted(directory, "run-1", deadline(10_000)))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> BacklogCheckMarkers.awaitDrained(directory, "run-1", deadline(50)))
                .isInstanceOf(TimeoutException.class)
                .hasMessageContaining("the launcher to see the subscriptions without a backlog");
        BacklogCheckMarkers.markDrained(directory, "run-1");
        assertThatCode(() -> BacklogCheckMarkers.awaitDrained(directory, "run-1", deadline(10_000)))
                .doesNotThrowAnyException();
        // another run's marker isn't this run's
        assertThatThrownBy(() -> BacklogCheckMarkers.awaitCommitted(directory, "run-2", deadline(50)))
                .isInstanceOf(TimeoutException.class);
    }
}
