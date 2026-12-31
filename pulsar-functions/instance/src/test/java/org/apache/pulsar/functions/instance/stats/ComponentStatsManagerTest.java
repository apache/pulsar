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
package org.apache.pulsar.functions.instance.stats;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.Queue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.pulsar.functions.proto.InstanceCommunication.FunctionStatus.ExceptionInformation;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ComponentStatsManagerTest {

    private ScheduledExecutorService executor;

    @BeforeMethod
    public void setup() {
        executor = Executors.newSingleThreadScheduledExecutor();
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() {
        executor.shutdownNow();
    }

    private static String[] labels(String instanceId) {
        return new String[]{"public", "public/default", "fn", instanceId, "standalone", "public/default/fn"};
    }

    @Test
    public void testLatestExceptionSnapshotsDuringEviction() throws Exception {
        FunctionCollectorRegistry registry = FunctionCollectorRegistry.getDefaultImplementation();
        try (var function = new FunctionStatsManager(registry, labels("0"), executor);
             var source = new SourceStatsManager(registry, labels("0"), executor);
             var sink = new SinkStatsManager(registry, labels("0"), executor)) {
            assertExceptionSnapshot(function::incrUserExceptions, function::getLatestUserExceptions);
            assertExceptionSnapshot(function::incrSysExceptions, function::getLatestSystemExceptions);
            assertExceptionSnapshot(source::incrSourceExceptions, source::getLatestSourceExceptions);
            assertExceptionSnapshot(source::incrSysExceptions, source::getLatestSystemExceptions);
            assertExceptionSnapshot(sink::incrSinkExceptions, sink::getLatestSinkExceptions);
            assertExceptionSnapshot(sink::incrSysExceptions, sink::getLatestSystemExceptions);
        }
    }

    private void assertExceptionSnapshot(Consumer<Throwable> recordException,
                                         Supplier<Queue<ExceptionInformation>> latestExceptions) throws Exception {
        for (int i = 0; i < 10; i++) {
            recordException.accept(new RuntimeException("error-" + i));
        }
        // A status request has obtained its iterator when a callback evicts the oldest entry.
        var iterator = latestExceptions.get().iterator();
        executor.submit(() -> recordException.accept(new RuntimeException("error-10"))).get(10, TimeUnit.SECONDS);

        for (int i = 0; i < 10; i++) {
            assertThat(iterator.next().getExceptionString()).endsWith("error-" + i);
        }
        assertThat(iterator.hasNext()).isFalse();
        assertThat(latestExceptions.get()).hasSize(10)
                .last().extracting(ExceptionInformation::getExceptionString).asString().endsWith("error-10");
    }
}
