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
package org.apache.bookkeeper.mledger.impl.cache;

import static io.opentelemetry.sdk.testing.assertj.OpenTelemetryAssertions.assertThat;
import static org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.InflightReadLimiterUtilization.FREE;
import static org.apache.pulsar.opentelemetry.OpenTelemetryAttributes.InflightReadLimiterUtilization.USED;
import static org.mockito.Mockito.mock;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.commons.lang3.tuple.Pair;
import org.assertj.core.api.Assertions;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class InflightReadsLimiterTest {
    private static final int ACQUIRE_QUEUE_SIZE = 1000;
    private static final int ACQUIRE_TIMEOUT_MILLIS = 500;

    @DataProvider
    private static Object[][] isDisabled() {
        return new Object[][]{
                {0, true},
                {-1, true},
                {1, false},
        };
    }

    @DataProvider
    private static Object[] booleanValues() {
        return new Object[]{ true, false };
    }

    @Test(dataProvider = "isDisabled")
    public void testDisabled(long maxReadsInFlightSize, boolean shouldBeDisabled) throws Exception {
        var otel = buildOpenTelemetryAndReader();
        @Cleanup var openTelemetry = otel.getLeft();
        @Cleanup var metricReader = otel.getRight();

        var limiter = new InflightReadsLimiter(maxReadsInFlightSize, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS,
                mock(ScheduledExecutorService.class), openTelemetry);
        assertThat(limiter.isDisabled()).isEqualTo(shouldBeDisabled);

        if (shouldBeDisabled) {
            // Verify metrics are not present
            var metrics = metricReader.collectAllMetrics();
            assertThat(metrics).noneSatisfy(metricData -> assertThat(metricData)
                    .hasName(InflightReadsLimiter.INFLIGHT_READS_LIMITER_LIMIT_METRIC_NAME));
            assertThat(metrics).noneSatisfy(metricData -> assertThat(metricData)
                    .hasName(InflightReadsLimiter.INFLIGHT_READS_LIMITER_USAGE_METRIC_NAME));
        }
    }

    @Test
    public void testBasicAcquireRelease() throws Exception {
        var otel = buildOpenTelemetryAndReader();
        @Cleanup var openTelemetry = otel.getLeft();
        @Cleanup var metricReader = otel.getRight();

        InflightReadsLimiter limiter =
                new InflightReadsLimiter(100, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS,
                        mock(ScheduledExecutorService.class), openTelemetry);
        assertThat(limiter.getRemainingBytes()).isEqualTo(100);
        assertLimiterMetrics(metricReader, 100, 0, 100);

        Optional<InflightReadsLimiter.Handle> optionalHandle = limiter.acquire(100, null);
        assertThat(limiter.getRemainingBytes()).isZero();
        assertThat(optionalHandle).isPresent();
        InflightReadsLimiter.Handle handle = optionalHandle.get();
        assertThat(handle.success()).isTrue();
        assertThat(handle.permits()).isEqualTo(100);
        assertLimiterMetrics(metricReader, 100, 100, 0);

        limiter.release(handle);
        assertThat(limiter.getRemainingBytes()).isEqualTo(100);
        assertLimiterMetrics(metricReader, 100, 0, 100);
    }

    @Test
    public void tryAcquireWhenBelowUtilizationThresholdTakesOnlyPermitsWithinItThatAreNotAwaited() throws Exception {
        InflightReadsLimiter limiter =
                new InflightReadsLimiter(100, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS,
                        mock(ScheduledExecutorService.class), OpenTelemetry.noop());
        assertThat(InflightReadsLimiter.TRY_ACQUIRE_UTILIZATION_THRESHOLD).isEqualTo(0.7);
        // more than 70 % of the limit is never in use after it
        assertThat(limiter.tryAcquireWhenBelowUtilizationThreshold(71)).isEmpty();
        assertThat(limiter.getRemainingBytes()).isEqualTo(100);
        Optional<InflightReadsLimiter.Handle> first = limiter.tryAcquireWhenBelowUtilizationThreshold(40);
        assertThat(first).isPresent();
        assertThat(first.get().success()).isTrue();
        assertThat(limiter.getRemainingBytes()).isEqualTo(60);
        // the rest of the permits within the threshold
        assertThat(limiter.tryAcquireWhenBelowUtilizationThreshold(31)).isEmpty();
        Optional<InflightReadsLimiter.Handle> second = limiter.tryAcquireWhenBelowUtilizationThreshold(30);
        assertThat(second).isPresent();
        assertThat(limiter.getRemainingBytes()).isEqualTo(30);
        assertThat(limiter.tryAcquireWhenBelowUtilizationThreshold(1)).isEmpty();
        assertThat(limiter.getRemainingBytes()).isEqualTo(30);
        limiter.release(second.get());
        // a read waiting for permits keeps them for itself, though the permits would stay within the threshold
        AtomicReference<InflightReadsLimiter.Handle> queued = new AtomicReference<>();
        assertThat(limiter.acquire(80, queued::set)).isEmpty();
        assertThat(limiter.getRemainingBytes()).isEqualTo(60);
        assertThat(limiter.tryAcquireWhenBelowUtilizationThreshold(10)).isEmpty();
        limiter.release(first.get());
        assertThat(queued.get()).isNotNull();
        assertThat(queued.get().success()).isTrue();
        assertThat(limiter.getRemainingBytes()).isEqualTo(20);
        limiter.release(queued.get());
        assertThat(limiter.tryAcquireWhenBelowUtilizationThreshold(10)).isPresent();
    }

    @Test
    public void testNotEnoughPermits() throws Exception {
        InflightReadsLimiter limiter =
                new InflightReadsLimiter(100, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS,
                        mock(ScheduledExecutorService.class), OpenTelemetry.noop());
        assertThat(limiter.getRemainingBytes()).isEqualTo(100);
        Optional<InflightReadsLimiter.Handle> optionalHandle = limiter.acquire(100, null);
        assertThat(limiter.getRemainingBytes()).isZero();
        assertThat(optionalHandle).isPresent();
        InflightReadsLimiter.Handle handle = optionalHandle.get();
        assertThat(handle.success()).isTrue();
        assertThat(handle.permits()).isEqualTo(100);

        AtomicReference<InflightReadsLimiter.Handle> handle2Reference = new AtomicReference<>();
        Optional<InflightReadsLimiter.Handle> optionalHandle2 = limiter.acquire(100, handle2Reference::set);
        assertThat(limiter.getRemainingBytes()).isZero();
        assertThat(optionalHandle2).isNotPresent();

        limiter.release(handle);
        assertThat(handle2Reference)
                .hasValueSatisfying(h ->
                        assertThat(h.success()).isTrue());

        limiter.release(handle2Reference.get());
        assertThat(limiter.getRemainingBytes()).isEqualTo(100);
    }

    @Test
    public void testTryAcquire() throws Exception {
        InflightReadsLimiter limiter =
                new InflightReadsLimiter(100, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS,
                        mock(ScheduledExecutorService.class), OpenTelemetry.noop());
        Optional<InflightReadsLimiter.Handle> optionalHandle = limiter.tryAcquire(60);
        assertThat(optionalHandle).isPresent();
        assertThat(optionalHandle.get().success()).isTrue();
        assertThat(optionalHandle.get().permits()).isEqualTo(60);
        assertThat(limiter.getRemainingBytes()).isEqualTo(40);

        // Not enough permits: the acquire fails instead of queueing and leaves the limiter untouched.
        assertThat(limiter.tryAcquire(50)).isNotPresent();
        assertThat(limiter.getRemainingBytes()).isEqualTo(40);

        limiter.release(optionalHandle.get());
        assertThat(limiter.getRemainingBytes()).isEqualTo(100);
    }

    @Test
    public void testTryAcquireDoesNotOvertakeQueuedAcquires() throws Exception {
        InflightReadsLimiter limiter =
                new InflightReadsLimiter(100, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS,
                        mock(ScheduledExecutorService.class), OpenTelemetry.noop());
        InflightReadsLimiter.Handle handle = limiter.acquire(60, null).get();
        assertThat(limiter.getRemainingBytes()).isEqualTo(40);

        // 40 permits are available, but an acquire for 50 permits is already queued: a non-queueing
        // acquire for the 40 permits must not overtake it.
        AtomicReference<InflightReadsLimiter.Handle> queuedHandle = new AtomicReference<>();
        assertThat(limiter.acquire(50, queuedHandle::set)).isNotPresent();
        assertThat(limiter.tryAcquire(40)).isNotPresent();
        assertThat(limiter.getRemainingBytes()).isEqualTo(40);

        // Once the queued acquire has been served, the permits it left are granted without queueing.
        limiter.release(handle);
        assertThat(queuedHandle).hasValueSatisfying(h -> assertThat(h.success()).isTrue());
        assertThat(limiter.getRemainingBytes()).isEqualTo(50);
        Optional<InflightReadsLimiter.Handle> optionalHandle = limiter.tryAcquire(40);
        assertThat(optionalHandle).isPresent();
        assertThat(limiter.getRemainingBytes()).isEqualTo(10);

        limiter.release(optionalHandle.get());
        limiter.release(queuedHandle.get());
        assertThat(limiter.getRemainingBytes()).isEqualTo(100);
    }

    @Test
    public void testAcquireTimeout() throws Exception {
        @Cleanup("shutdownNow")
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        InflightReadsLimiter limiter =
                new InflightReadsLimiter(100, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS,
                        executor, OpenTelemetry.noop());
        assertThat(limiter.getRemainingBytes()).isEqualTo(100);
        limiter.acquire(100, null);

        AtomicReference<InflightReadsLimiter.Handle> handle2Reference = new AtomicReference<>();
        Optional<InflightReadsLimiter.Handle> optionalHandle2 = limiter.acquire(100, handle2Reference::set);
        assertThat(optionalHandle2).isNotPresent();

        Thread.sleep(ACQUIRE_TIMEOUT_MILLIS + 100);

        assertThat(handle2Reference).hasValueSatisfying(h -> assertThat(h.success()).isFalse());
    }

    @Test
    public void testMultipleQueuedEntriesWithExceptionInFirstCallback() throws Exception {
        InflightReadsLimiter limiter = new InflightReadsLimiter(100, ACQUIRE_QUEUE_SIZE, 0,
                mock(ScheduledExecutorService.class), OpenTelemetry.noop());
        assertThat(limiter.getRemainingBytes())
                .as("Initial remaining bytes should be 100")
                .isEqualTo(100);

        // Acquire the initial permits
        Optional<InflightReadsLimiter.Handle> handle1 = limiter.acquire(100, null);
        assertThat(handle1)
                .as("Initial handle should be present")
                .isPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should be 0 after acquiring 100 permits")
                .isEqualTo(0);

        List<Long> callbackPermits = new ArrayList<>();

        // Queue the first handle with a callback that throws an exception
        AtomicReference<InflightReadsLimiter.Handle> handle2Reference = new AtomicReference<>();
        Optional<InflightReadsLimiter.Handle> handle2 = limiter.acquire(37, handle -> {
            callbackPermits.add(handle.permits());
            handle2Reference.set(handle);
            throw new RuntimeException("Callback exception");
        });
        assertThat(handle2)
                .as("Second handle should not be present")
                .isNotPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should still be 0 after failed acquisition")
                .isEqualTo(0);

        // Queue the second handle with a successful callback
        AtomicReference<InflightReadsLimiter.Handle> handle3Reference = new AtomicReference<>();
        Optional<InflightReadsLimiter.Handle> handle3 = limiter.acquire(63, handle -> {
            callbackPermits.add(handle.permits());
            handle3Reference.set(handle);
        });
        assertThat(handle3)
                .as("Third request is queued while capacity is exhausted")
                .isNotPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should still be 0")
                .isEqualTo(0);

        // Release the initial handle to trigger the queued callbacks
        limiter.release(handle1.get());

        assertThat(callbackPermits)
                .as("Each queued callback should run once in order even if the first one throws")
                .containsExactly(37L, 63L);
        assertThat(handle2Reference)
                .as("Handle2 should have been set in the callback despite the exception")
                .hasValueSatisfying(handle -> assertThat(handle.success())
                        .as("Handle2 should be marked as successful")
                        .isTrue());
        assertThat(handle3Reference)
                .as("Handle3 should have been set successfully")
                .hasValueSatisfying(handle -> assertThat(handle.success())
                        .as("Handle3 should be marked as successful")
                        .isTrue());
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should still be 0 after first releases are acquired")
                .isEqualTo(0);

        assertThat(handle2Reference.get().permits()).isEqualTo(37);
        assertThat(handle3Reference.get().permits()).isEqualTo(63);
        limiter.release(handle2Reference.get());
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should be 37 after releasing handle2")
                .isEqualTo(37);

        // Release the third handle
        limiter.release(handle3Reference.get());
        assertThat(limiter.getRemainingBytes())
                .as("All bytes should be released, so remaining bytes should be 100")
                .isEqualTo(100);
    }

    @Test
    public void testMultipleQueuedEntriesWithTimeoutAndExceptionInFirstCallback() throws Exception {
        @Cleanup("shutdownNow")
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        InflightReadsLimiter limiter =
                new InflightReadsLimiter(100, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS,
                        executor, OpenTelemetry.noop());
        assertThat(limiter.getRemainingBytes())
                .as("Initial remaining bytes should be 100")
                .isEqualTo(100);

        // Acquire the initial permits
        Optional<InflightReadsLimiter.Handle> handle1 = limiter.acquire(100, null);
        assertThat(handle1)
                .as("The first handle should be present after acquiring 100 permits")
                .isPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should be 0 after acquiring all permits")
                .isEqualTo(0);

        // Queue the first handle with a callback that times out and throws an exception
        AtomicReference<InflightReadsLimiter.Handle> handle2Reference = new AtomicReference<>();
        Optional<InflightReadsLimiter.Handle> handle2 = limiter.acquire(50, handle -> {
            handle2Reference.set(handle);
            throw new RuntimeException("Callback exception on timeout");
        });
        assertThat(handle2)
                .as("The second handle should not be present as the callback throws an exception")
                .isNotPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should still be 0 after failed acquisition")
                .isEqualTo(0);

        // Introduce a delay to differentiate operations between queued entries
        Thread.sleep(50);

        // Queue the second handle with a successful callback
        AtomicReference<InflightReadsLimiter.Handle> handle3Reference = new AtomicReference<>();
        Optional<InflightReadsLimiter.Handle> handle3 = limiter.acquire(50, handle3Reference::set);
        assertThat(handle3)
                .as("The third handle should not be present as permits are still unavailable")
                .isNotPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should still be 0 after failed acquisition attempt")
                .isEqualTo(0);

        // Wait for the timeout to occur
        Thread.sleep(ACQUIRE_TIMEOUT_MILLIS + 100);

        // Verify the first callback timed out and threw an exception, and the second callback was handled
        assertThat(handle2Reference)
                .as("Handle2 should have been set in the callback despite the exception")
                .hasValueSatisfying(handle -> assertThat(handle.success())
                        .as("Handle2 should be marked as unsuccessful due to a timeout")
                        .isFalse());
        assertThat(handle3Reference)
                .as("Handle3 should have been set in the callback after the permits became available")
                .hasValueSatisfying(handle -> Assertions.assertThat(handle.success())
                        .as("Handle3 should be marked as unsuccessful due to a timeout")
                        .isFalse());
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should still be 0 as no permits were released")
                .isEqualTo(0);

        // Release the first handle
        limiter.release(handle1.get());
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should be fully restored to 100 after releasing all permits")
                .isEqualTo(100);
    }

    @Test
    public void testMultipleQueuedEntriesWithTimeoutsThatAreTimedOutWhenPermitsAreAvailable() throws Exception {
        // Use a mock executor to simulate scenarios where timed out queued handles are processed when permits become
        // available
        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        InflightReadsLimiter limiter =
                new InflightReadsLimiter(100, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS,
                        executor, OpenTelemetry.noop());
        assertThat(limiter.getRemainingBytes())
                .as("Initial remaining bytes should be 100")
                .isEqualTo(100);

        // Acquire the initial permits
        Optional<InflightReadsLimiter.Handle> handle1 = limiter.acquire(100, null);
        assertThat(handle1)
                .as("The first handle should be present after acquiring 100 permits")
                .isPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should be 0 after acquiring all permits")
                .isEqualTo(0);

        // Queue the first handle
        AtomicReference<InflightReadsLimiter.Handle> handle2Reference = new AtomicReference<>();
        Optional<InflightReadsLimiter.Handle> handle2 = limiter.acquire(50, handle2Reference::set);
        assertThat(handle2)
                .as("The second handle should not be present as permits are unavailable")
                .isNotPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should still be 0 after failed acquisition attempt for handle2")
                .isEqualTo(0);

        // Queue the second handle
        AtomicReference<InflightReadsLimiter.Handle> handle3Reference = new AtomicReference<>();
        Optional<InflightReadsLimiter.Handle> handle3 = limiter.acquire(50, handle3Reference::set);
        assertThat(handle3)
                .as("The third handle should not be present as permits are unavailable")
                .isNotPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should still be 0 after failed acquisition attempt for handle3")
                .isEqualTo(0);

        // Wait for the timeout to occur
        Thread.sleep(ACQUIRE_TIMEOUT_MILLIS + 100);

        // Queue another handle
        AtomicReference<InflightReadsLimiter.Handle> handle4Reference = new AtomicReference<>();
        Optional<InflightReadsLimiter.Handle> handle4 = limiter.acquire(50, handle4Reference::set);
        assertThat(handle4)
                .as("The fourth handle should not be present because permits are unavailable")
                .isNotPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should still be 0 after failed acquisition attempt for handle4")
                .isEqualTo(0);

        // Queue another handle
        AtomicReference<InflightReadsLimiter.Handle> handle5Reference = new AtomicReference<>();
        Optional<InflightReadsLimiter.Handle> handle5 = limiter.acquire(100, handle5Reference::set);
        assertThat(handle5)
                .as("The fifth handle should not be present as permits are unavailable")
                .isNotPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should still be 0 after failed acquisition attempt for handle5")
                .isEqualTo(0);

        // Release the first handle
        limiter.release(handle1.get());

        assertThat(handle2Reference)
                .as("Handle2 should have been set in the callback and marked unsuccessful")
                .hasValueSatisfying(handle -> assertThat(handle.success()).isFalse());

        assertThat(handle3Reference)
                .as("Handle3 should have been set in the callback and marked unsuccessful")
                .hasValueSatisfying(handle -> assertThat(handle.success()).isFalse());

        assertThat(handle4Reference)
                .as("Handle4 should have been set in the callback and marked successful")
                .hasValueSatisfying(handle -> assertThat(handle.success()).isTrue());

        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should be 50 after releasing handle4")
                .isEqualTo(50);

        limiter.release(handle4Reference.get());

        assertThat(handle5Reference)
                .as("Handle5 should have been set in the callback and marked successful")
                .hasValueSatisfying(handle -> assertThat(handle.success()).isTrue());

        limiter.release(handle5Reference.get());

        assertThat(limiter.getRemainingBytes())
                .as("All bytes should be released, so remaining bytes should be back to 100")
                .isEqualTo(100);
    }

    @Test
    public void testQueueSizeLimitReached() throws Exception {
        @Cleanup("shutdownNow")
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();

        // Minimum queue size is 4.
        final int queueSizeLimit = 4;
        InflightReadsLimiter limiter =
                new InflightReadsLimiter(100, queueSizeLimit, ACQUIRE_TIMEOUT_MILLIS, executor, OpenTelemetry.noop());

        assertThat(limiter.getRemainingBytes())
                .as("Initial remaining bytes should be 100")
                .isEqualTo(100);

        // Acquire all available permits (consume 100 bytes)
        Optional<InflightReadsLimiter.Handle> handle1 = limiter.acquire(100, null);
        assertThat(handle1)
                .as("The first handle should be present after acquiring all available permits")
                .isPresent()
                .hasValueSatisfying(handle -> assertThat(handle.success()).isTrue());
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should be zero after acquiring all permits")
                .isEqualTo(0);

        // Queue up to the limit (4 requests)
        AtomicReference<InflightReadsLimiter.Handle> handle2Reference = new AtomicReference<>();
        assertThat(limiter.acquire(50, handle2Reference::set)).isNotPresent();

        AtomicReference<InflightReadsLimiter.Handle> handle3Reference = new AtomicReference<>();
        assertThat(limiter.acquire(50, handle3Reference::set)).isNotPresent();

        AtomicReference<InflightReadsLimiter.Handle> handle4Reference = new AtomicReference<>();
        assertThat(limiter.acquire(50, handle4Reference::set)).isNotPresent();

        AtomicReference<InflightReadsLimiter.Handle> handle5Reference = new AtomicReference<>();
        assertThat(limiter.acquire(50, handle5Reference::set)).isNotPresent();

        // Attempt to add one more request, which should fail as the queue is full
        Optional<InflightReadsLimiter.Handle> handle6 = limiter.acquire(50, null);
        assertThat(handle6)
                .as("The sixth handle should not be successfull since the queue is full")
                .hasValueSatisfying(handle -> assertThat(handle.success()).isFalse());
    }

    @Test(dataProvider = "booleanValues")
    public void testAcquireExceedingMaxReadsInFlightSize(boolean firstInQueue) throws Exception {
        @Cleanup("shutdownNow")
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();

        long maxReadsInFlightSize = 100;
        InflightReadsLimiter limiter =
                new InflightReadsLimiter(maxReadsInFlightSize, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS, executor,
                        OpenTelemetry.noop());

        // Initial state
        assertThat(limiter.getRemainingBytes())
                .as("Initial remaining bytes should match maxReadsInFlightSize")
                .isEqualTo(maxReadsInFlightSize);

        // Acquire all permits (consume 100 bytes)
        Optional<InflightReadsLimiter.Handle> handle1 = limiter.acquire(100, null);
        assertThat(handle1)
                .as("The first handle should be present")
                .isPresent();
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should be zero after acquiring all permits")
                .isEqualTo(0);


        AtomicReference<InflightReadsLimiter.Handle> handle2Reference = new AtomicReference<>();

        if (!firstInQueue) {
            Optional<InflightReadsLimiter.Handle> handle2 = limiter.acquire(50, handle2Reference::set);
            assertThat(handle2)
                    .as("The second handle should not be present as remaining permits are zero")
                    .isNotPresent();
        }

        // Attempt to acquire more than maxReadsInFlightSize while all permits are in use
        AtomicReference<InflightReadsLimiter.Handle> handleExceedingMaxReference = new AtomicReference<>();
        Optional<InflightReadsLimiter.Handle> handleExceedingMaxOptional =
                limiter.acquire(200, handleExceedingMaxReference::set);
        assertThat(handleExceedingMaxOptional)
                .as("The second handle should not be present as remaining permits are zero")
                .isNotPresent();

        // Release handle1 permits
        limiter.release(handle1.get());

        if (!firstInQueue) {
            assertThat(handle2Reference)
                    .as("Handle2 should have been set in the callback and marked successful")
                    .hasValueSatisfying(handle -> {
                        assertThat(handle.success()).isTrue();
                        assertThat(handle.permits()).isEqualTo(50);
                    });
            limiter.release(handle2Reference.get());
        }

        assertThat(handleExceedingMaxReference)
                .as("Handle2 should have been set in the callback and marked successful")
                .hasValueSatisfying(handle -> {
                    assertThat(handle.success()).isTrue();
                    assertThat(handle.permits()).isEqualTo(maxReadsInFlightSize);
                });

        limiter.release(handleExceedingMaxReference.get());

        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should be fully replenished after releasing all permits")
                .isEqualTo(maxReadsInFlightSize);
    }

    @Test
    public void testAcquireExceedingMaxReadsWhenAllPermitsAvailable() throws Exception {
        @Cleanup("shutdownNow")
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();

        long maxReadsInFlightSize = 100;
        InflightReadsLimiter limiter =
                new InflightReadsLimiter(maxReadsInFlightSize, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS, executor,
                        OpenTelemetry.noop());

        // Initial state
        assertThat(limiter.getRemainingBytes())
                .as("Initial remaining bytes should match maxReadsInFlightSize")
                .isEqualTo(maxReadsInFlightSize);

        // Acquire permits > maxReadsInFlightSize
        Optional<InflightReadsLimiter.Handle> handleExceedingMaxOptional =
                limiter.acquire(2 * maxReadsInFlightSize, null);
        assertThat(handleExceedingMaxOptional)
                .as("The handle for exceeding max permits should be present")
                .hasValueSatisfying(handle -> {
                    assertThat(handle.success()).isTrue();
                    assertThat(handle.permits()).isEqualTo(maxReadsInFlightSize);
                });
        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should be zero after acquiring all permits")
                .isEqualTo(0);

        // Release permits
        limiter.release(handleExceedingMaxOptional.get());

        assertThat(limiter.getRemainingBytes())
                .as("Remaining bytes should be fully replenished after releasing all permits")
                .isEqualTo(maxReadsInFlightSize);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testPrometheusMetrics() throws Exception {
        long maxReadsInFlightSize = 100;
        @Cleanup
        InflightReadsLimiter limiter = new InflightReadsLimiter(maxReadsInFlightSize, ACQUIRE_QUEUE_SIZE,
                ACQUIRE_TIMEOUT_MILLIS, mock(ScheduledExecutorService.class), OpenTelemetry.noop());

        Assertions.assertThat(InflightReadsLimiter.PULSAR_ML_READS_BUFFER_SIZE.get()).isZero();
        Assertions.assertThat(InflightReadsLimiter.PULSAR_ML_READS_AVAILABLE_BUFFER_SIZE.get())
                .isEqualTo(maxReadsInFlightSize);
    }

    @Test
    public void testAcquireReleaseCountMetrics() throws Exception {
        var otel = buildOpenTelemetryAndReader();
        @Cleanup var openTelemetry = otel.getLeft();
        @Cleanup var metricReader = otel.getRight();

        InflightReadsLimiter limiter =
                new InflightReadsLimiter(100, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS,
                        mock(ScheduledExecutorService.class), openTelemetry);

        // Normal acquire: remainingBytes decreases -> acquire count +1
        Optional<InflightReadsLimiter.Handle> h1 = limiter.acquire(50, null);
        assertThat(h1).isPresent();
        assertCountMetrics(metricReader, 1, 0);

        // Normal acquire again
        Optional<InflightReadsLimiter.Handle> h2 = limiter.acquire(50, null);
        assertThat(h2).isPresent();
        assertCountMetrics(metricReader, 2, 0);

        // Queue a request (not yet acquired, so count unchanged)
        AtomicReference<InflightReadsLimiter.Handle> h3Ref = new AtomicReference<>();
        limiter.acquire(50, h3Ref::set);
        assertCountMetrics(metricReader, 2, 0);

        // Release h1: release count +1, queued h3 gets processed -> acquire count +1
        limiter.release(h1.get());
        assertThat(h3Ref).hasValueSatisfying(h -> assertThat(h.success()).isTrue());
        assertCountMetrics(metricReader, 3, 1);

        // Release h2
        limiter.release(h2.get());
        assertCountMetrics(metricReader, 3, 2);

        // Release h3
        limiter.release(h3Ref.get());
        assertCountMetrics(metricReader, 3, 3);
    }

    @Test
    public void testAcquireCountMetricsExceedingMax() throws Exception {
        var otel = buildOpenTelemetryAndReader();
        @Cleanup var openTelemetry = otel.getLeft();
        @Cleanup var metricReader = otel.getRight();

        InflightReadsLimiter limiter =
                new InflightReadsLimiter(100, ACQUIRE_QUEUE_SIZE, ACQUIRE_TIMEOUT_MILLIS,
                        mock(ScheduledExecutorService.class), openTelemetry);

        // Acquire > maxReadsInFlightSize from internalAcquire (remainingBytes == maxReadsInFlightSize)
        Optional<InflightReadsLimiter.Handle> h1 = limiter.acquire(200, null);
        assertThat(h1).hasValueSatisfying(h -> {
            assertThat(h.success()).isTrue();
            assertThat(h.permits()).isEqualTo(100);
        });
        assertCountMetrics(metricReader, 1, 0);

        // Queue another request > maxReadsInFlightSize (will be handled by handleQueuedHandle)
        AtomicReference<InflightReadsLimiter.Handle> h2Ref = new AtomicReference<>();
        limiter.acquire(200, h2Ref::set);
        assertCountMetrics(metricReader, 1, 0);

        // Release h1 -> triggers h2 queued handle processing -> acquire count +1
        limiter.release(h1.get());
        assertThat(h2Ref).hasValueSatisfying(h -> {
            assertThat(h.success()).isTrue();
            assertThat(h.permits()).isEqualTo(100);
        });
        assertCountMetrics(metricReader, 2, 1);

        // Release h2
        limiter.release(h2Ref.get());
        assertCountMetrics(metricReader, 2, 2);
    }

    private Pair<OpenTelemetrySdk, InMemoryMetricReader> buildOpenTelemetryAndReader() {
        var metricReader = InMemoryMetricReader.create();
        var openTelemetry = AutoConfiguredOpenTelemetrySdk.builder()
                .disableShutdownHook()
                .addPropertiesSupplier(() -> Map.of("otel.metrics.exporter", "none",
                        "otel.traces.exporter", "none",
                        "otel.logs.exporter", "none"))
                .addMeterProviderCustomizer((builder, __) -> builder.registerMetricReader(metricReader))
                .build()
                .getOpenTelemetrySdk();
        return Pair.of(openTelemetry, metricReader);
    }

    private void assertCountMetrics(InMemoryMetricReader metricReader,
                                     long expectedAcquireCount, long expectedReleaseCount) {
        var metrics = metricReader.collectAllMetrics();
        assertMetricCount(metrics, InflightReadsLimiter.INFLIGHT_READS_LIMITER_ACQUIRE_COUNT_METRIC_NAME,
                expectedAcquireCount);
        assertMetricCount(metrics, InflightReadsLimiter.INFLIGHT_READS_LIMITER_RELEASE_COUNT_METRIC_NAME,
                expectedReleaseCount);
    }

    private static void assertMetricCount(Collection<MetricData> metrics, String metricName, long expectedValue) {
        var matches = metrics.stream()
                .filter(m -> m.getName().equals(metricName))
                .collect(Collectors.toList());
        if (expectedValue == 0 && matches.isEmpty()) {
            return;
        }
        assertThat(matches).hasSize(1);
        assertThat(matches.get(0))
                .hasLongSumSatisfying(longSum -> longSum.hasPointsSatisfying(
                        point -> point.hasValue(expectedValue)));
    }

    private void assertLimiterMetrics(InMemoryMetricReader metricReader,
                                      long expectedLimit, long expectedUsed, long expectedFree) {
        var metrics = metricReader.collectAllMetrics();
        assertThat(metrics).anySatisfy(metricData -> assertThat(metricData)
                .hasName(InflightReadsLimiter.INFLIGHT_READS_LIMITER_LIMIT_METRIC_NAME)
                .hasLongSumSatisfying(longSum -> longSum.hasPointsSatisfying(point -> point.hasValue(expectedLimit))));
        assertThat(metrics).anySatisfy(metricData -> assertThat(metricData)
                .hasName(InflightReadsLimiter.INFLIGHT_READS_LIMITER_USAGE_METRIC_NAME)
                .hasLongSumSatisfying(longSum -> longSum.hasPointsSatisfying(
                        point -> point.hasValue(expectedFree).hasAttributes(FREE.attributes),
                        point -> point.hasValue(expectedUsed).hasAttributes(USED.attributes))));
    }
}
