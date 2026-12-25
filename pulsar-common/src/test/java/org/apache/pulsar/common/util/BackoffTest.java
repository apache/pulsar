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
package org.apache.pulsar.common.util;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class BackoffTest {
    boolean withinTenPercentAndDecrementTimer(Backoff backoff, long t2) {
        long t1 = backoff.next().toMillis();
        return (t1 >= t2 * 0.9 && t1 <= t2);
    }

    boolean checkExactAndDecrementTimer(Backoff backoff, long t2) {
        long t1 = backoff.next().toMillis();
        return t1 == t2;
    }

    @Test
    public void mandatoryStopTestNegativeTest() {
        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .maxBackoff(Duration.ofSeconds(60))
                .mandatoryStop(Duration.ofMillis(1900))
                .build();
        assertEquals(backoff.next().toMillis(), 100);
        backoff.next(); // 200
        backoff.next(); // 400
        backoff.next(); // 800
        assertFalse(withinTenPercentAndDecrementTimer(backoff, 400));
    }

    @Test
    public void firstBackoffTimerTest() {
        Clock mockClock = Mockito.mock(Clock.class);
        Mockito.when(mockClock.instant())
            .thenReturn(Instant.ofEpochMilli(0))
            .thenReturn(Instant.ofEpochMilli(300));

        Backoff backoff = Backoff.builder()
            .initialDelay(Duration.ofMillis(100))
            .maxBackoff(Duration.ofSeconds(60))
            .mandatoryStop(Duration.ofMillis(1900))
            .clock(mockClock)
            .build();

        assertEquals(backoff.next().toMillis(), 100);

        Instant firstBackOffTime = backoff.getFirstBackoffTime();
        backoff.reset();
        assertEquals(backoff.next().toMillis(), 100);
        long diffBackOffTime = Duration.between(firstBackOffTime, backoff.getFirstBackoffTime()).toMillis();
        assertEquals(diffBackOffTime, 300);
    }

    @Test
    public void mandatoryStopShouldWorkWithConstantBackoff() {
        Clock mockClock = Mockito.mock(Clock.class);
        Mockito.when(mockClock.instant())
                .thenReturn(Instant.ofEpochMilli(0))
                .thenReturn(Instant.ofEpochMilli(400));

        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .maxBackoff(Duration.ofMillis(100))
                .mandatoryStop(Duration.ofMillis(300))
                .clock(mockClock)
                .build();

        // first call starts the mandatory-stop timer
        backoff.next();
        Instant firstBackoffTime = backoff.getFirstBackoffTime();

        // elapsed wall-clock time should exceed mandatory stop
        backoff.next();
        assertEquals(backoff.getFirstBackoffTime(), firstBackoffTime,
                "firstBackoffTime should not be updated after the first call to next()");
        assertTrue(backoff.isMandatoryStopMade(),
                "mandatory stop should be reached even when initial == max (constant backoff)");
    }

    @Test
    public void reduceToHalfShouldNotResetMandatoryStopTimer() {
        Clock mockClock = Mockito.mock(Clock.class);
        Mockito.when(mockClock.instant())
                .thenReturn(Instant.ofEpochMilli(0))
                .thenReturn(Instant.ofEpochMilli(200));

        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .maxBackoff(Duration.ofMillis(400))
                .mandatoryStop(Duration.ofMillis(250))
                .clock(mockClock)
                .build();

        // first call starts the mandatory-stop timer (next becomes 200)
        backoff.next();
        Instant firstBackoffTime = backoff.getFirstBackoffTime();

        // This can bring the next delay back to initial, but it should not reset firstBackoffTime.
        backoff.reduceToHalf();

        backoff.next();
        assertEquals(backoff.getFirstBackoffTime(), firstBackoffTime,
                "reduceToHalf should not reset firstBackoffTime");
        assertTrue(backoff.isMandatoryStopMade(),
                "mandatory stop should be reached based on wall-clock time since the first call to next()");
    }

    @Test
    public void resetShouldStartNewMandatoryStopCycle() {
        Clock mockClock = Mockito.mock(Clock.class);
        Mockito.when(mockClock.instant())
                .thenReturn(Instant.ofEpochMilli(0))
                .thenReturn(Instant.ofEpochMilli(400))
                .thenReturn(Instant.ofEpochMilli(1000))
                .thenReturn(Instant.ofEpochMilli(1400));

        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .maxBackoff(Duration.ofMillis(100))
                .mandatoryStop(Duration.ofMillis(300))
                .clock(mockClock)
                .build();

        // Cycle 1: reach mandatory stop
        backoff.next();
        Instant firstCycleStart = backoff.getFirstBackoffTime();
        backoff.next();
        assertTrue(backoff.isMandatoryStopMade(), "mandatory stop should be reached in cycle-1");

        // Reset should clear mandatory-stop state so a new cycle can start.
        backoff.reset();
        assertFalse(backoff.isMandatoryStopMade(), "reset should clear mandatoryStopMade");
        assertEquals(backoff.getFirstBackoffTime(), Instant.EPOCH, "reset should clear firstBackoffTime");

        // Cycle 2: should start timing again and be able to reach mandatory stop again.
        backoff.next();
        Instant secondCycleStart = backoff.getFirstBackoffTime();
        assertEquals(secondCycleStart, Instant.ofEpochMilli(1000),
                "reset should start a new mandatory-stop timing window");
        assertEquals(Duration.between(firstCycleStart, secondCycleStart).toMillis(), 1000,
                "reset should not reuse the old timing window");

        backoff.next();
        assertTrue(backoff.isMandatoryStopMade(), "mandatory stop should be reached in cycle-2");
    }

    @Test
    public void basicTest() {
        Clock mockClock = Clock.fixed(Instant.EPOCH, ZoneId.systemDefault());
        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(5))
                .maxBackoff(Duration.ofSeconds(60))
                .mandatoryStop(Duration.ofSeconds(60))
                .clock(mockClock)
                .build();
        assertTrue(checkExactAndDecrementTimer(backoff, 5));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 10));
        backoff.reset();
        assertTrue(checkExactAndDecrementTimer(backoff, 5));
    }

    @Test
    public void maxTest() {
        Clock mockClock = Mockito.mock(Clock.class);
        Mockito.when(mockClock.instant())
            .thenReturn(Instant.ofEpochMilli(0))
            .thenReturn(Instant.ofEpochMilli(10))
            .thenReturn(Instant.ofEpochMilli(20))
            .thenReturn(Instant.ofEpochMilli(40));

        Backoff backoff = Backoff.builder()
            .initialDelay(Duration.ofMillis(5))
            .maxBackoff(Duration.ofMillis(20))
            .mandatoryStop(Duration.ofMillis(20))
            .clock(mockClock)
            .build();

        assertTrue(checkExactAndDecrementTimer(backoff, 5));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 10));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 5));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 20));
    }

    @Test
    public void initialDelayAboveMaxIsLimitedToMax() {
        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofSeconds(60))
                .maxBackoff(Duration.ofSeconds(1))
                .build();
        assertEquals(backoff.next().toMillis(), 1000);
        assertEquals(backoff.next().toMillis(), 1000);

        backoff.reduceToHalf();
        assertEquals(backoff.next().toMillis(), 1000);

        backoff.reset();
        assertEquals(backoff.next().toMillis(), 1000);
        // only the second delay after a reset comes from the value that reset() sets
        assertEquals(backoff.next().toMillis(), 1000);

        // the configured value is still reported
        assertEquals(backoff.getInitial(), Duration.ofSeconds(60));
    }

    @Test
    public void initialDelayAboveMaxIsLimitedToMaxAtMandatoryStop() {
        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofSeconds(60))
                .maxBackoff(Duration.ofSeconds(1))
                .mandatoryStop(Duration.ofMillis(500))
                .build();
        assertEquals(backoff.next().toMillis(), 1000);
        assertTrue(backoff.isMandatoryStopMade());
    }

    @Test
    public void maxBelowOneMillisecondDoesNotRemoveInitialDelay() {
        for (Duration max : new Duration[] {Duration.ZERO, Duration.ofNanos(500_000)}) {
            Backoff backoff = Backoff.builder()
                    .initialDelay(Duration.ofMillis(100))
                    .maxBackoff(max)
                    .build();
            assertEquals(backoff.next().toMillis(), 100);
            assertEquals(backoff.next().toMillis(), 100);
        }
    }

    @Test
    public void mandatoryStopTest() {
        Clock mockClock = Mockito.mock(Clock.class);

        Backoff backoff = Backoff.builder()
            .initialDelay(Duration.ofMillis(100))
            .maxBackoff(Duration.ofSeconds(60))
            .mandatoryStop(Duration.ofMillis(1900))
            .clock(mockClock)
            .build();

        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(0));
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(100));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(300));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(700));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 800));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(1500));

        // would have been 1600 w/o the mandatory stop
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));
        assertTrue(backoff.isMandatoryStopMade());
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(1900));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 3200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(3200));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 6400));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(3200));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 12800));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(6400));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 25600));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(12800));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 51200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(25600));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 60000));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(51200));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 60000));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(60000));

        backoff.reset();
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(0));
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(100));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(300));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(700));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 800));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(1500));
        // would have been 1600 w/o the mandatory stop
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));

        backoff.reset();
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(0));
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(100));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(300));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(700));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 800));

        backoff.reset();
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(0));
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(100));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(300));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(700));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 800));
    }

}
