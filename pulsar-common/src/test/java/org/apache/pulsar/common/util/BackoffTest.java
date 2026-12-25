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
import java.time.Instant;
import java.time.ZoneId;
import java.util.concurrent.TimeUnit;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class BackoffTest {
    boolean withinTenPercentAndDecrementTimer(Backoff backoff, long t2) {
        long t1 = backoff.next();
        return (t1 >= t2 * 0.9 && t1 <= t2);
    }

    boolean checkExactAndDecrementTimer(Backoff backoff, long t2) {
        long t1 = backoff.next();
        return t1 == t2;
    }
    @Test
    public void shouldBackoffTest() {
        // gives false
        assertFalse(Backoff.shouldBackoff(0L, TimeUnit.NANOSECONDS, 0));
        long currentTimestamp = System.nanoTime();
        // gives true
        assertTrue(Backoff.shouldBackoff(currentTimestamp, TimeUnit.NANOSECONDS, 100));
    }

    @Test
    public void mandatoryStopTestNegativeTest() {
        Backoff backoff = new Backoff(100, TimeUnit.MILLISECONDS, 60, TimeUnit.SECONDS, 1900, TimeUnit.MILLISECONDS);
        assertEquals(backoff.next(), 100);
        backoff.next(); // 200
        backoff.next(); // 400
        backoff.next(); // 800
        assertFalse(withinTenPercentAndDecrementTimer(backoff, 400));
    }

    @Test
    public void firstBackoffTimerTest() {
        Clock mockClock = Mockito.mock(Clock.class);
        Mockito.when(mockClock.millis())
            .thenReturn(0L)
            .thenReturn(300L);

        Backoff backoff = new Backoff(
            100, TimeUnit.MILLISECONDS,
            60, TimeUnit.SECONDS,
            1900, TimeUnit.MILLISECONDS,
            mockClock
        );

        assertEquals(backoff.next(), 100);

        long firstBackOffTime = backoff.getFirstBackoffTimeInMillis();
        backoff.reset();
        assertEquals(backoff.next(), 100);
        long diffBackOffTime = backoff.getFirstBackoffTimeInMillis() - firstBackOffTime;
        assertEquals(diffBackOffTime, 300);
    }

    @Test
    public void mandatoryStopShouldWorkWithConstantBackoff() {
        Clock mockClock = Mockito.mock(Clock.class);
        Mockito.when(mockClock.millis())
                .thenReturn(0L)
                .thenReturn(400L);

        Backoff backoff = new Backoff(
                100, TimeUnit.MILLISECONDS,
                100, TimeUnit.MILLISECONDS,
                300, TimeUnit.MILLISECONDS,
                mockClock
        );

        // first call starts the mandatory-stop timer
        backoff.next();
        long firstBackoffTime = backoff.getFirstBackoffTimeInMillis();

        // elapsed wall-clock time should exceed mandatory stop
        backoff.next();
        assertEquals(backoff.getFirstBackoffTimeInMillis(), firstBackoffTime,
                "firstBackoffTime should not be updated after the first call to next()");
        assertTrue(backoff.isMandatoryStopMade(),
                "mandatory stop should be reached even when initial == max (constant backoff)");
    }

    @Test
    public void reduceToHalfShouldNotResetMandatoryStopTimer() {
        Clock mockClock = Mockito.mock(Clock.class);
        Mockito.when(mockClock.millis())
                .thenReturn(0L)
                .thenReturn(200L);

        Backoff backoff = new Backoff(
                100, TimeUnit.MILLISECONDS,
                400, TimeUnit.MILLISECONDS,
                250, TimeUnit.MILLISECONDS,
                mockClock
        );

        // first call starts the mandatory-stop timer (next becomes 200)
        backoff.next();
        long firstBackoffTime = backoff.getFirstBackoffTimeInMillis();

        // This can bring the next delay back to initial, but it should not reset firstBackoffTime.
        backoff.reduceToHalf();

        backoff.next();
        assertEquals(backoff.getFirstBackoffTimeInMillis(), firstBackoffTime,
                "reduceToHalf should not reset firstBackoffTime");
        assertTrue(backoff.isMandatoryStopMade(),
                "mandatory stop should be reached based on wall-clock time since the first call to next()");
    }

    @Test
    public void resetShouldStartNewMandatoryStopCycle() {
        Clock mockClock = Mockito.mock(Clock.class);
        Mockito.when(mockClock.millis())
                .thenReturn(0L)
                .thenReturn(400L)
                .thenReturn(1000L)
                .thenReturn(1400L);

        Backoff backoff = new Backoff(
                100, TimeUnit.MILLISECONDS,
                100, TimeUnit.MILLISECONDS,
                300, TimeUnit.MILLISECONDS,
                mockClock
        );

        // Cycle 1: reach mandatory stop
        backoff.next();
        long firstCycleStart = backoff.getFirstBackoffTimeInMillis();
        backoff.next();
        assertTrue(backoff.isMandatoryStopMade(), "mandatory stop should be reached in cycle-1");

        // Reset should clear mandatory-stop state so a new cycle can start.
        backoff.reset();
        assertFalse(backoff.isMandatoryStopMade(), "reset should clear mandatoryStopMade");
        assertEquals(backoff.getFirstBackoffTimeInMillis(), 0L, "reset should clear firstBackoffTime");

        // Cycle 2: should start timing again and be able to reach mandatory stop again.
        backoff.next();
        long secondCycleStart = backoff.getFirstBackoffTimeInMillis();
        assertEquals(secondCycleStart, 1000L,
                "reset should start a new mandatory-stop timing window");
        assertEquals(secondCycleStart - firstCycleStart, 1000L,
                "reset should not reuse the old timing window");

        backoff.next();
        assertTrue(backoff.isMandatoryStopMade(), "mandatory stop should be reached in cycle-2");
    }

    @Test
    public void basicTest() {
        Clock mockClock = Clock.fixed(Instant.EPOCH, ZoneId.systemDefault());
        Backoff backoff = new Backoff(5, TimeUnit.MILLISECONDS, 60, TimeUnit.SECONDS, 60, TimeUnit.SECONDS, mockClock);
        assertTrue(checkExactAndDecrementTimer(backoff, 5));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 10));
        backoff.reset();
        assertTrue(checkExactAndDecrementTimer(backoff, 5));
    }

    @Test
    public void maxTest() {
        Clock mockClock = Mockito.mock(Clock.class);
        Mockito.when(mockClock.millis())
            .thenReturn(0L)
            .thenReturn(10L)
            .thenReturn(20L)
            .thenReturn(40L);

        Backoff backoff = new Backoff(
            5, TimeUnit.MILLISECONDS,
            20, TimeUnit.MILLISECONDS,
            20, TimeUnit.MILLISECONDS,
            mockClock
        );

        assertTrue(checkExactAndDecrementTimer(backoff, 5));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 10));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 5));
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 20));
    }

    @Test
    public void initialDelayAboveMaxIsLimitedToMax() {
        Backoff backoff = new BackoffBuilder()
                .setInitialTime(60, TimeUnit.SECONDS)
                .setMax(1, TimeUnit.SECONDS)
                .create();
        assertEquals(backoff.next(), 1000);
        assertEquals(backoff.next(), 1000);

        backoff.reduceToHalf();
        assertEquals(backoff.next(), 1000);

        backoff.reset();
        assertEquals(backoff.next(), 1000);
        // only the second delay after a reset comes from the value that reset() sets
        assertEquals(backoff.next(), 1000);

        // the configured value is still reported
        assertEquals(backoff.getInitial(), 60_000);
    }

    @Test
    public void initialDelayAboveMaxIsLimitedToMaxAtMandatoryStop() {
        Backoff backoff = new BackoffBuilder()
                .setInitialTime(60, TimeUnit.SECONDS)
                .setMax(1, TimeUnit.SECONDS)
                .setMandatoryStop(500, TimeUnit.MILLISECONDS)
                .create();
        assertEquals(backoff.next(), 1000);
        assertTrue(backoff.isMandatoryStopMade());
    }

    @Test
    public void maxBelowOneMillisecondDoesNotRemoveInitialDelay() {
        for (long maxNanos : new long[] {0, 500_000}) {
            Backoff backoff = new BackoffBuilder()
                    .setInitialTime(100, TimeUnit.MILLISECONDS)
                    .setMax(maxNanos, TimeUnit.NANOSECONDS)
                    .create();
            assertEquals(backoff.next(), 100);
            assertEquals(backoff.next(), 100);
        }
    }

    @Test
    public void mandatoryStopTest() {
        Clock mockClock = Mockito.mock(Clock.class);

        Backoff backoff = new Backoff(
            100, TimeUnit.MILLISECONDS,
            60, TimeUnit.SECONDS,
            1900, TimeUnit.MILLISECONDS,
            mockClock
        );

        Mockito.when(mockClock.millis()).thenReturn(0L);
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.millis()).thenReturn(100L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.millis()).thenReturn(300L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.millis()).thenReturn(700L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 800));
        Mockito.when(mockClock.millis()).thenReturn(1500L);

        // would have been 1600 w/o the mandatory stop
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));
        assertTrue(backoff.isMandatoryStopMade());
        Mockito.when(mockClock.millis()).thenReturn(1900L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 3200));
        Mockito.when(mockClock.millis()).thenReturn(3200L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 6400));
        Mockito.when(mockClock.millis()).thenReturn(3200L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 12800));
        Mockito.when(mockClock.millis()).thenReturn(6400L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 25600));
        Mockito.when(mockClock.millis()).thenReturn(12800L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 51200));
        Mockito.when(mockClock.millis()).thenReturn(25600L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 60000));
        Mockito.when(mockClock.millis()).thenReturn(51200L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 60000));
        Mockito.when(mockClock.millis()).thenReturn(60000L);

        backoff.reset();
        Mockito.when(mockClock.millis()).thenReturn(0L);
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.millis()).thenReturn(100L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.millis()).thenReturn(300L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.millis()).thenReturn(700L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 800));
        Mockito.when(mockClock.millis()).thenReturn(1500L);
        // would have been 1600 w/o the mandatory stop
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));

        backoff.reset();
        Mockito.when(mockClock.millis()).thenReturn(0L);
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.millis()).thenReturn(100L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.millis()).thenReturn(300L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.millis()).thenReturn(700L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 800));

        backoff.reset();
        Mockito.when(mockClock.millis()).thenReturn(0L);
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.millis()).thenReturn(100L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.millis()).thenReturn(300L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.millis()).thenReturn(700L);
        assertTrue(withinTenPercentAndDecrementTimer(backoff, 800));
    }

}
