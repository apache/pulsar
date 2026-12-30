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
import java.util.concurrent.TimeUnit;
import org.testng.annotations.Test;

public class PodRestartLogTest {
    @Test
    public void isCompleteWithEveryScheduledRestart() throws Exception {
        PodRestartLog restarts = new PodRestartLog(2);
        assertThat(restarts.complete()).isFalse();
        restarts.restarted(1_000, 1_000, 3, TimeUnit.MILLISECONDS.toNanos(20), TimeUnit.MILLISECONDS.toNanos(70));
        assertThat(restarts.complete()).isFalse();
        restarts.restarted(1_970, 2_000, 0, TimeUnit.MILLISECONDS.toNanos(40), TimeUnit.MILLISECONDS.toNanos(50));
        assertThat(restarts.complete()).isTrue();
        assertThat(restarts.toJson()).isEqualTo(
                "{\"restarted\": 2, \"scheduled\": 2, \"maxLateMillis\": 30, \"maxCloseMillis\": 40,"
                        + " \"maxOpenMillis\": 70}");

        Path directory = Files.createTempDirectory("restarts");
        Path file = directory.resolve(PodRestartLog.FILE_NAME);
        restarts.write(file);
        assertThat(file).hasContent("scheduled_epoch_ms,start_epoch_ms,pod,close_ms,open_ms\n"
                + "1000,1000,3,20,70\n1970,2000,0,40,50\n");
        Files.delete(file);
        Files.delete(directory);
    }

    @Test
    public void rejectsARestartThatIsTooLate() {
        PodRestartLog.requireInTime(3, 1_000, 31_000, 1_000);
        PodRestartLog.requireInTime(3, 1_000, 31_000, 30_999);
        assertThatThrownBy(() -> PodRestartLog.requireInTime(3, 1_000, 31_000, 31_500))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Too late to restart pod 3: its restart was due 30.5 s ago, and had to begin"
                        + " within 30.0 s");
        assertThatThrownBy(() -> PodRestartLog.requireInTime(3, 1_000, 31_000, 31_000))
                .hasMessageContaining("Too late");
    }

    @Test
    public void writesNothingWithoutRestarts() throws Exception {
        PodRestartLog restarts = new PodRestartLog(0);
        assertThat(restarts.complete()).isTrue();
        Path file = Path.of("no-such-directory", PodRestartLog.FILE_NAME);
        restarts.write(file);
        assertThat(file).doesNotExist();
    }
}
