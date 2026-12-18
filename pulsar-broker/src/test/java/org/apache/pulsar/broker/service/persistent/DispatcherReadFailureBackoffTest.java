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
package org.apache.pulsar.broker.service.persistent;

import static org.testng.Assert.assertTrue;
import java.time.Duration;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class DispatcherReadFailureBackoffTest {

    private static void assertAround(Duration actual, long expectedMillis) {
        // Backoff lowers a delay by up to 10% at random.
        assertTrue(actual.toMillis() >= expectedMillis * 0.9 && actual.toMillis() <= expectedMillis,
                "expected about " + expectedMillis + " ms but was " + actual.toMillis() + " ms");
    }

    @Test
    public void testFollowsDynamicUpdateOfInitialDelay() {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setDispatcherReadFailureBackoffInitialTimeInMs(100);
        DispatcherReadFailureBackoff backoff = new DispatcherReadFailureBackoff(config);
        assertAround(backoff.next(), 100);

        config.setDispatcherReadFailureBackoffInitialTimeInMs(10_000);
        assertAround(backoff.next(), 10_000);
    }

    @Test
    public void testFollowsDynamicUpdateOfMaxDelay() {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setDispatcherReadFailureBackoffInitialTimeInMs(100);
        config.setDispatcherReadFailureBackoffMaxTimeInMs(60_000);
        DispatcherReadFailureBackoff backoff = new DispatcherReadFailureBackoff(config);

        config.setDispatcherReadFailureBackoffMaxTimeInMs(400);
        long last = 0;
        for (int i = 0; i < 5; i++) {
            last = backoff.next().toMillis();
        }
        assertAround(Duration.ofMillis(last), 400);
    }

    @Test
    public void testFollowsDynamicUpdateOfMandatoryStop() {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setDispatcherReadFailureBackoffInitialTimeInMs(100);
        config.setDispatcherReadFailureBackoffMaxTimeInMs(60_000);
        config.setDispatcherReadFailureBackoffMandatoryStopTimeInMs(0);
        DispatcherReadFailureBackoff backoff = new DispatcherReadFailureBackoff(config);

        // With a mandatory stop of 1 s, the fifth delay (1600 ms without it) is cut to the time left until the stop.
        config.setDispatcherReadFailureBackoffMandatoryStopTimeInMs(1_000);
        for (int i = 0; i < 4; i++) {
            backoff.next();
        }
        long fifth = backoff.next().toMillis();
        assertTrue(fifth <= 1_000 && fifth >= 850, "expected the delay to be cut to about 1000 ms but was " + fifth);
    }

    @Test
    public void testReduceToHalf() {
        ServiceConfiguration config = new ServiceConfiguration();
        config.setDispatcherReadFailureBackoffInitialTimeInMs(100);
        DispatcherReadFailureBackoff backoff = new DispatcherReadFailureBackoff(config);
        backoff.next();
        backoff.next();
        backoff.reduceToHalf();
        // The next delay was 400 ms and is halved.
        assertAround(backoff.next(), 200);
    }
}
