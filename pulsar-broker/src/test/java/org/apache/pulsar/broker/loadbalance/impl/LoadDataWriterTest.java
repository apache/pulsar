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
package org.apache.pulsar.broker.loadbalance.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import org.apache.pulsar.broker.loadbalance.LoadData;
import org.apache.pulsar.broker.resources.LoadBalanceResources;
import org.apache.pulsar.broker.resources.LoadBalanceResources.BrokerTimeAverageDataResources;
import org.apache.pulsar.broker.resources.LoadBalanceResources.BundleDataResources;
import org.apache.pulsar.policies.data.loadbalancer.BrokerData;
import org.apache.pulsar.policies.data.loadbalancer.BundleData;
import org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class LoadDataWriterTest {
    private static final class Fixture {
        final Object bundleDataLock = new Object();
        final LoadData data = new LoadData();
        final BundleDataResources bundles = mock(BundleDataResources.class);
        final BrokerTimeAverageDataResources brokers = mock(BrokerTimeAverageDataResources.class);
        // Runs the first batch inline unless a test replaces it.
        Executor worker = Runnable::run;
        // Collects the delayed batches so a test can run them one at a time.
        final Queue<Runnable> timers = new ArrayDeque<>();
        Executor nextBatchExecutor = timers::add;
        final AtomicBoolean leader = new AtomicBoolean(true);
        final LoadBalanceResources resources;
        final LoadDataWriter writer;

        Fixture(int batchSize) {
            resources = mock(LoadBalanceResources.class);
            when(resources.getBundleDataResources()).thenReturn(bundles);
            when(resources.getBrokerTimeAverageDataResources()).thenReturn(brokers);
            when(bundles.updateBundleData(anyString(), any())).thenReturn(CompletableFuture.completedFuture(null));
            when(brokers.updateTimeAverageBrokerData(anyString(), any()))
                    .thenReturn(CompletableFuture.completedFuture(null));
            when(bundles.deleteBundleData(anyString())).thenReturn(CompletableFuture.completedFuture(null));
            when(brokers.deleteTimeAverageBrokerData(anyString())).thenReturn(CompletableFuture.completedFuture(null));
            data.getBundleData().put("a", new BundleData(10, 1000));
            data.getBundleData().put("b", new BundleData(10, 1000));
            data.getBrokerData().put("broker", new BrokerData(new LocalBrokerData()));
            writer = LoadDataWriter.builder()
                    .data(data)
                    .resources(resources)
                    .bundleDataLock(bundleDataLock)
                    .worker(task -> worker.execute(task))
                    .nextBatchExecutor(task -> nextBatchExecutor.execute(task))
                    .batchSize(batchSize)
                    .build();
        }

        CompletableFuture<Void> start() {
            return writer.write(leader::get, () -> List.of("a", "b"));
        }
    }

    @Test
    public void rejectedInitialTaskFailsTheRound() {
        Fixture f = new Fixture(1);
        f.worker = task -> {
            throw new RejectedExecutionException("stopped");
        };
        assertThatThrownBy(f.start()::join).hasCauseInstanceOf(RejectedExecutionException.class);
    }

    @Test
    public void stopReleasesCallersBeforeQueuedAggregationStarts() {
        Fixture f = new Fixture(1);
        Queue<Runnable> queued = new ArrayDeque<>();
        f.worker = queued::add;
        CompletableFuture<Void> first = f.start();
        CompletableFuture<Void> overlap = f.start();
        assertThat(queued).hasSize(1);
        assertThat(first).isNotDone();
        assertThat(overlap).isNotDone();

        f.writer.stop();
        assertThat(first).isCompleted();
        assertThat(overlap).isCompleted();
        queued.remove().run();
        verify(f.bundles, never()).updateBundleData(anyString(), any());
        assertThat(f.timers).isEmpty();
    }

    @Test
    public void selectionAndDelayedWritesHoldTheManagersLock() {
        Fixture f = new Fixture(2);
        doAnswer(invocation -> {
            assertThat(Thread.holdsLock(f.bundleDataLock)).isTrue();
            return CompletableFuture.completedFuture(null);
        }).when(f.brokers).updateTimeAverageBrokerData(eq("broker"), any());

        CompletableFuture<Void> round = f.writer.write(f.leader::get, () -> {
            assertThat(Thread.holdsLock(f.bundleDataLock)).isTrue();
            return List.of("a", "b");
        });
        f.timers.remove().run();
        assertThat(round).isCompleted();
        verify(f.brokers).updateTimeAverageBrokerData(eq("broker"), any());
    }

    @Test
    public void waitsForWholeBatchAndCoalescesOverlappingRounds() {
        Fixture f = new Fixture(2);
        CompletableFuture<Void> slow = new CompletableFuture<>();
        when(f.bundles.updateBundleData(eq("a"), any())).thenReturn(slow);
        CompletableFuture<Void> first = f.start();
        CompletableFuture<Void> overlap = f.start();
        verify(f.bundles).updateBundleData(eq("a"), any());
        verify(f.bundles).updateBundleData(eq("b"), any());
        assertThat(f.timers).isEmpty();
        assertThat(first).isNotDone();
        slow.complete(null);
        verify(f.brokers, never()).updateTimeAverageBrokerData(anyString(), any());
        assertThat(f.timers).hasSize(1);
        f.timers.remove().run();
        verify(f.brokers).updateTimeAverageBrokerData(eq("broker"), any());
        assertThat(first).isCompleted();
        assertThat(overlap).isCompleted();
        assertThat(f.timers).isEmpty();
    }

    @Test
    public void failedWriteDoesNotStarveLaterBatchesOrTheNextRound() {
        Fixture f = new Fixture(1);
        RuntimeException failure = new IllegalStateException("failed write");
        when(f.bundles.updateBundleData(eq("a"), any())).thenThrow(failure)
                .thenReturn(CompletableFuture.completedFuture(null));
        CompletableFuture<Void> first = f.start();
        f.timers.remove().run();
        f.timers.remove().run();
        verify(f.brokers).updateTimeAverageBrokerData(eq("broker"), any());
        assertThatThrownBy(first::join).hasCause(failure);
        CompletableFuture<Void> second = f.start();
        f.timers.remove().run();
        f.timers.remove().run();
        assertThat(second).isCompleted();
    }

    @Test
    public void losingLeadershipBetweenBatchesStopsBothTypesOfWrite() {
        Fixture f = new Fixture(1);
        CompletableFuture<Void> round = f.start();
        f.leader.set(false);
        f.timers.remove().run();
        assertThat(round).isCompleted();
        verify(f.bundles, never()).updateBundleData(eq("b"), any());
        verify(f.brokers, never()).updateTimeAverageBrokerData(anyString(), any());
        assertThat(f.timers).isEmpty();
    }

    @Test
    public void deletionSkipsQueuedKeysAndFollowsEvenAFailedInFlightWrite() {
        Fixture f = new Fixture(1);
        CompletableFuture<Void> slow = new CompletableFuture<>();
        when(f.bundles.updateBundleData(eq("a"), any())).thenReturn(slow);
        CompletableFuture<Void> round = f.start();
        CompletableFuture<Void> deletion = f.writer.deleteBundle("a");
        verify(f.bundles, never()).deleteBundleData("a");
        assertThat(f.writer.deleteBundle("b")).isCompleted();
        assertThat(f.writer.deleteBroker("broker")).isCompleted();
        slow.completeExceptionally(new IllegalStateException("late failure"));
        verify(f.bundles).deleteBundleData("a");
        assertThat(deletion).isCompleted();
        f.timers.remove().run();
        assertThat(round).isCompletedExceptionally();
        verify(f.bundles, never()).updateBundleData(eq("b"), any());
        verify(f.brokers, never()).updateTimeAverageBrokerData(anyString(), any());
    }

    @Test
    public void zeroBatchSizeSubmitsAllWritesAndSnapshotsMutableAverages() {
        Fixture f = new Fixture(0);
        CompletableFuture<Void> slow = new CompletableFuture<>();
        when(f.brokers.updateTimeAverageBrokerData(eq("broker"), any())).thenReturn(slow);
        CompletableFuture<Void> round = f.start();
        ArgumentCaptor<BundleData> captured = ArgumentCaptor.forClass(BundleData.class);
        verify(f.bundles).updateBundleData(eq("a"), captured.capture());
        verify(f.bundles).updateBundleData(eq("b"), any());
        BundleData original = f.data.getBundleData().get("a");
        assertThat(captured.getValue()).isEqualTo(original);
        original.update(new NamespaceBundleStats());
        assertThat(captured.getValue().getShortTermData().getNumSamples()).isZero();
        assertThat(captured.getValue().getLongTermData().getNumSamples()).isZero();
        CompletableFuture<Void> deletion = f.writer.deleteBroker("broker");
        assertThat(deletion).isNotDone();
        slow.complete(null);
        assertThat(round).isCompleted();
        assertThat(deletion).isCompleted();
        assertThat(f.timers).isEmpty();
    }

    @Test
    public void stoppingWithAPendingTimerPreventsFurtherWrites() {
        Fixture f = new Fixture(1);
        CompletableFuture<Void> round = f.start();
        f.writer.stop();
        assertThat(round).isCompleted();
        f.timers.remove().run();
        verify(f.bundles, never()).updateBundleData(eq("b"), any());
        verify(f.brokers, never()).updateTimeAverageBrokerData(anyString(), any());
    }

    @Test
    public void sharesTheBatchBudgetAcrossBundleAndBrokerWrites() {
        Fixture f = new Fixture(32);
        List<String> keys = IntStream.range(0, 3000).mapToObj(Integer::toString).toList();
        keys.forEach(key -> f.data.getBundleData().put(key, new BundleData(10, 1000)));
        for (int i = 1; i < 300; i++) {
            f.data.getBrokerData().put("broker-" + i, new BrokerData(new LocalBrokerData()));
        }
        AtomicInteger writes = new AtomicInteger();
        doAnswer(invocation -> {
            writes.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }).when(f.bundles).updateBundleData(anyString(), any());
        doAnswer(invocation -> {
            writes.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }).when(f.brokers).updateTimeAverageBrokerData(anyString(), any());

        CompletableFuture<Void> round = f.writer.write(f.leader::get, () -> keys);
        assertThat(writes.get()).isEqualTo(32);
        for (int i = 1; i < 104; i++) {
            assertThat(f.timers).hasSize(1);
            f.timers.remove().run();
            assertThat(writes.get()).isEqualTo(Math.min(3300, 32 * (i + 1)));
        }
        assertThat(round).isCompleted();
        assertThat(f.timers).isEmpty();
    }

    @Test
    public void rejectedTimerFailsRoundWithoutHanging() {
        Fixture f = new Fixture(1);
        f.nextBatchExecutor = task -> {
            throw new RejectedExecutionException();
        };
        assertThatThrownBy(f.start()::join).hasCauseInstanceOf(RejectedExecutionException.class);
    }

    @Test
    public void configuredDelayRunsEachLaterBatchOnTheWorker() throws Exception {
        Fixture f = new Fixture(1);
        ExecutorService worker = Executors.newSingleThreadExecutor();
        try {
            Thread workerThread = worker.submit(Thread::currentThread).get();
            doAnswer(invocation -> {
                assertThat(Thread.currentThread()).isSameAs(workerThread);
                return CompletableFuture.completedFuture(null);
            }).when(f.brokers).updateTimeAverageBrokerData(eq("broker"), any());
            LoadDataWriter writer = LoadDataWriter.builder()
                    .data(f.data)
                    .resources(f.resources)
                    .bundleDataLock(f.bundleDataLock)
                    .worker(worker)
                    .nextBatchExecutor(LoadDataWriter.delayed(worker, 50))
                    .batchSize(1)
                    .build();
            long start = System.nanoTime();
            writer.write(f.leader::get, () -> List.of("a", "b")).get(10, TimeUnit.SECONDS);
            // Three single-write batches are separated by two delays.
            assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)).isGreaterThanOrEqualTo(100);
            verify(f.bundles).updateBundleData(eq("b"), any());
            verify(f.brokers).updateTimeAverageBrokerData(eq("broker"), any());
        } finally {
            worker.shutdownNow();
        }
    }

    @Test
    public void roundCompletesOutsideTheManagersLock() {
        Fixture f = new Fixture(0);
        Queue<Runnable> queued = new ArrayDeque<>();
        f.worker = queued::add;
        CompletableFuture<Void> round = f.start();
        AtomicBoolean lockHeldOnCompletion = new AtomicBoolean(true);
        round.whenComplete((ignored, error) -> lockHeldOnCompletion.set(Thread.holdsLock(f.bundleDataLock)));
        queued.remove().run();
        assertThat(round).isCompleted();
        assertThat(lockHeldOnCompletion).as("callbacks must not run under bundleDataLock").isFalse();
    }

    @Test
    public void stopDoesNotWaitForTheManagersLock() throws Exception {
        Fixture f = new Fixture(1);
        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Thread holder = new Thread(() -> {
            synchronized (f.bundleDataLock) {
                locked.countDown();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });
        holder.start();
        try {
            assertThat(locked.await(10, TimeUnit.SECONDS)).isTrue();
            CompletableFuture.runAsync(f.writer::stop).get(10, TimeUnit.SECONDS);
            assertThat(f.start()).isCompleted();
        } finally {
            release.countDown();
            holder.join();
        }
    }

    @Test
    public void deletionDoesNotWaitForAnUnrelatedSlowWrite() {
        Fixture f = new Fixture(0);
        CompletableFuture<Void> slow = new CompletableFuture<>();
        when(f.bundles.updateBundleData(eq("a"), any())).thenReturn(slow);
        CompletableFuture<Void> round = f.start();
        verify(f.bundles).updateBundleData(eq("b"), any());

        assertThat(f.writer.deleteBundle("b")).as("b's own write is done").isCompleted();
        assertThat(f.writer.deleteBroker("broker")).as("the broker's own write is done").isCompleted();
        CompletableFuture<Void> deletion = f.writer.deleteBundle("a");
        assertThat(deletion).as("a's write is still in flight").isNotDone();
        verify(f.bundles, never()).deleteBundleData("a");

        slow.complete(null);
        assertThat(deletion).isCompleted();
        assertThat(round).isCompleted();
    }
}
