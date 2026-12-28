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
import java.util.concurrent.atomic.AtomicLong;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class BackoffTest {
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
                .jitterPercent(0)
                .build();
        assertEquals(backoff.next().toMillis(), 100);
        backoff.next(); // 200
        backoff.next(); // 400
        backoff.next(); // 800
        assertFalse(checkExactAndDecrementTimer(backoff, 400));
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
            .jitterPercent(0)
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
                .jitterPercent(0)
                .clock(mockClock)
                .build();
        assertTrue(checkExactAndDecrementTimer(backoff, 5));
        assertTrue(checkExactAndDecrementTimer(backoff, 10));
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
            .jitterPercent(0)
            .clock(mockClock)
            .build();

        assertTrue(checkExactAndDecrementTimer(backoff, 5));
        assertTrue(checkExactAndDecrementTimer(backoff, 10));
        assertTrue(checkExactAndDecrementTimer(backoff, 5));
        assertTrue(checkExactAndDecrementTimer(backoff, 20));
    }

    @Test
    public void initialDelayAboveMaxIsLimitedToMax() {
        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofSeconds(60))
                .maxBackoff(Duration.ofSeconds(1))
                .jitterPercent(0)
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
                .jitterPercent(0)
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
                    .jitterPercent(0)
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
            .jitterPercent(0)
            .clock(mockClock)
            .build();

        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(0));
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(100));
        assertTrue(checkExactAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(300));
        assertTrue(checkExactAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(700));
        assertTrue(checkExactAndDecrementTimer(backoff, 800));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(1500));

        // would have been 1600 w/o the mandatory stop
        assertTrue(checkExactAndDecrementTimer(backoff, 400));
        assertTrue(backoff.isMandatoryStopMade());
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(1900));
        assertTrue(checkExactAndDecrementTimer(backoff, 3200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(3200));
        assertTrue(checkExactAndDecrementTimer(backoff, 6400));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(3200));
        assertTrue(checkExactAndDecrementTimer(backoff, 12800));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(6400));
        assertTrue(checkExactAndDecrementTimer(backoff, 25600));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(12800));
        assertTrue(checkExactAndDecrementTimer(backoff, 51200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(25600));
        assertTrue(checkExactAndDecrementTimer(backoff, 60000));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(51200));
        assertTrue(checkExactAndDecrementTimer(backoff, 60000));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(60000));

        backoff.reset();
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(0));
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(100));
        assertTrue(checkExactAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(300));
        assertTrue(checkExactAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(700));
        assertTrue(checkExactAndDecrementTimer(backoff, 800));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(1500));
        // would have been 1600 w/o the mandatory stop
        assertTrue(checkExactAndDecrementTimer(backoff, 400));

        backoff.reset();
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(0));
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(100));
        assertTrue(checkExactAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(300));
        assertTrue(checkExactAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(700));
        assertTrue(checkExactAndDecrementTimer(backoff, 800));

        backoff.reset();
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(0));
        assertTrue(checkExactAndDecrementTimer(backoff, 100));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(100));
        assertTrue(checkExactAndDecrementTimer(backoff, 200));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(300));
        assertTrue(checkExactAndDecrementTimer(backoff, 400));
        Mockito.when(mockClock.instant()).thenReturn(Instant.ofEpochMilli(700));
        assertTrue(checkExactAndDecrementTimer(backoff, 800));
    }

    @Test
    public void jitterIsAppliedSymmetricallyOnFirstCall() {
        // With jitterPercent=20, the returned delay is in [base*0.9, base*1.1).
        // Verify that across many calls we observe values both below and above the base, including
        // on the very first call after a reset.
        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(1000))
                .maxBackoff(Duration.ofMillis(1000))
                .jitterPercent(20)
                .build();

        boolean sawBelow = false;
        boolean sawAbove = false;
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (int i = 0; i < 500; i++) {
            backoff.reset();
            long t = backoff.next().toMillis();
            assertTrue(t >= 900 && t <= 1100, "value out of range: " + t);
            if (t < 1000) {
                sawBelow = true;
            }
            if (t > 1000) {
                sawAbove = true;
            }
            min = Math.min(min, t);
            max = Math.max(max, t);
        }
        assertTrue(sawBelow, "expected at least one jittered value below base, min=" + min);
        assertTrue(sawAbove, "expected at least one jittered value above base, max=" + max);
    }

    @Test
    public void jitterKeepsTheRetriesByTheMandatoryStop() {
        // A producer's reconnection backoff: its retries must come by the mandatory stop, sendTimeout - 100 ms after
        // the first next() call, so that one comes before the messages pending at the disconnection time out.
        AtomicLong nowMillis = new AtomicLong();
        Clock mockClock = Mockito.mock(Clock.class);
        Mockito.when(mockClock.instant()).thenAnswer(invocation -> Instant.ofEpochMilli(nowMillis.get()));

        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .maxBackoff(Duration.ofSeconds(60))
                .mandatoryStop(Duration.ofMillis(29_900))
                .clock(mockClock)
                .build();

        int atTheStop = 0;
        for (int i = 0; i < 1000; i++) {
            backoff.reset();
            nowMillis.set(0);
            for (int j = 0; j < 7; j++) {
                backoff.next(); // 100 ms to 6.4 s
            }

            // The 12.8 s delay, 13.2 s before the stop: an upward jitter of up to 5 % could take its retry past it
            nowMillis.set(16_700);
            long retryMillis = nowMillis.get() + backoff.next().toMillis();
            assertFalse(backoff.isMandatoryStopMade());
            assertTrue(retryMillis <= 29_900, "a retry came at " + retryMillis + " ms, past the stop");

            // The 25.6 s delay, truncated to the 4.4 s left to the stop
            nowMillis.set(25_500);
            retryMillis = nowMillis.get() + backoff.next().toMillis();
            assertTrue(backoff.isMandatoryStopMade());
            assertTrue(retryMillis <= 29_900, "the mandatory stop's retry came at " + retryMillis + " ms, past it");
            if (retryMillis == 29_900) {
                atTheStop++;
            }
        }
        // The jitter still spreads the mandatory stop's retries before it, rather than piling them up at it
        assertTrue(atTheStop < 100, atTheStop + " of 1000 mandatory stop retries came right at the stop");
    }

    @Test
    public void jitterPercentZeroDisablesJitter() {
        Backoff backoff = Backoff.builder()
                .initialDelay(Duration.ofMillis(100))
                .maxBackoff(Duration.ofMillis(100))
                .jitterPercent(0)
                .build();
        for (int i = 0; i < 100; i++) {
            backoff.reset();
            assertEquals(backoff.next().toMillis(), 100);
        }
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void negativeJitterIsRejected() {
        Backoff.builder().jitterPercent(-1);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void jitterAboveHundredIsRejected() {
        Backoff.builder().jitterPercent(101);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void nanJitterIsRejected() {
        Backoff.builder().jitterPercent(Double.NaN);
    }

}
