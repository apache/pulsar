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
import java.util.Set;
import java.util.stream.Collectors;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

public class ScalableGatewayClientsTest {
    private static final IotScenario SCENARIO = new IotScenario("pulsar://localhost:6650",
            new IotScenario.Warmup(0, 0, 1, 0), new IotScenario.Measurement(120, 0), 10, new IotScenario.Payload(64),
            new IotScenario.Devices(1_000, "string"),
            new IotScenario.Gateways(3, new IotScenario.Producer(1, 1, 100, true, true, null), null, 3),
            new IotScenario.Topics(1, "topic://public/default/iot-", null, null, new IotScenario.Scalable(2, false)),
            new IotScenario.Applications(1, 1, "app-", new IotScenario.Client(1, 1), null, null, null, null, false,
                    null, null, null, 1, null, "queue", null), null, 300);

    /** Without a producer: the timer of a partitioned v4 producer's client runs before the first message too. */
    @Test
    public void startsTheTimerOfEachClient() throws Exception {
        Set<Thread> before = timerThreads();
        Set<Thread> started;
        try (ScalableGatewayClients clients = ScalableGatewayClients.open(SCENARIO)) {
            started = timerThreads();
            started.removeAll(before);
            assertThat(started).hasSize(3);
        }
        Awaitility.await().untilAsserted(() -> assertThat(started).noneMatch(Thread::isAlive));
    }

    /** The applications' clients have the timer only when they need it, as in an application. */
    @Test
    public void doesNotStartTheTimerOfOtherClients() throws Exception {
        Set<Thread> before = timerThreads();
        try (ScalableClients clients = ScalableClients.open(SCENARIO, 2, 1, 1, null, null)) {
            assertThat(before).containsAll(timerThreads());
        }
    }

    private static Set<Thread> timerThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("pulsar-timer")).collect(Collectors.toSet());
    }
}
