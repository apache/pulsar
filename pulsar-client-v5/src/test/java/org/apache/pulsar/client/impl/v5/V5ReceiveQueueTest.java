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
package org.apache.pulsar.client.impl.v5;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;
import com.google.common.util.concurrent.MoreExecutors;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import io.netty.util.TimerTask;
import java.lang.reflect.Field;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.util.ExecutorProvider;
import org.apache.pulsar.common.util.collections.GrowableArrayBlockingQueue;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class V5ReceiveQueueTest {

    private ExecutorService executor;
    private HashedWheelTimer timer;
    private V5ReceiveQueue<Integer> queue;

    @BeforeMethod
    public void setup() {
        executor = Executors.newSingleThreadExecutor();
        timer = new HashedWheelTimer();
        queue = new V5ReceiveQueue<>(executor, timer, 1000);
    }

    /** Wait for the single-threaded executor to drain queued tasks (offer/receive run there). */
    private void flush() throws Exception {
        CompletableFuture<Void> f = new CompletableFuture<>();
        executor.execute(() -> f.complete(null));
        f.get(5, TimeUnit.SECONDS);
    }

    @AfterMethod(alwaysRun = true)
    public void teardown() {
        executor.shutdownNow();
        timer.stop();
    }

    @Test
    public void bufferedMessageIsDeliveredToReceiveAsync() throws Exception {
        Message<Integer> m = msg(1);
        queue.offer(m);
        assertSame(queue.receiveAsync().get(5, TimeUnit.SECONDS), m);
    }

    @Test
    public void receiveAsyncCompletesWhenMessageArrivesLater() throws Exception {
        CompletableFuture<Message<Integer>> f = queue.receiveAsync();
        assertTrue(!f.isDone());
        Message<Integer> m = msg(1);
        queue.offer(m);
        assertSame(f.get(5, TimeUnit.SECONDS), m);
    }

    @Test
    public void deferredEnqueueDoesNotInvokeEvenDirectExecutorReceivers() throws Exception {
        ExecutorService direct = MoreExecutors.newDirectExecutorService();
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(direct, timer, 4);
        try {
            CompletableFuture<Message<Integer>> pending = q.receiveAsync();
            AtomicBoolean notified = new AtomicBoolean();
            pending.thenRun(() -> notified.set(true));
            Message<Integer> message = msg(1);
            assertTrue(q.enqueueToBuffer(message));
            assertTrue(!pending.isDone());
            assertTrue(!notified.get());
            q.afterEnqueue().get(5, TimeUnit.SECONDS);
            assertSame(pending.get(5, TimeUnit.SECONDS), message);
            assertTrue(notified.get());
        } finally {
            q.close();
            direct.shutdown();
        }
    }

    @Test
    public void receiverRegisteringBetweenEnqueueAndDispatchCannotLoseOrDuplicateMessage() throws Exception {
        ExecutorService direct = MoreExecutors.newDirectExecutorService();
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(direct, timer, 4);
        try {
            Message<Integer> message = msg(1);
            assertTrue(q.enqueueToBuffer(message));
            assertSame(q.receiveAsync().get(5, TimeUnit.SECONDS), message);
            q.afterEnqueue().get(5, TimeUnit.SECONDS);
            assertNull(q.poll(Duration.ZERO));
        } finally {
            q.close();
            direct.shutdown();
        }
    }

    @Test
    public void deferredEnqueueRetainsCapacityBackpressureUntilTheBufferDrains() throws Exception {
        ExecutorService direct = MoreExecutors.newDirectExecutorService();
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(direct, timer, 2);
        try {
            Message<Integer> first = msg(1);
            Message<Integer> second = msg(2);
            assertTrue(q.enqueueToBuffer(first));
            assertTrue(q.enqueueToBuffer(second));
            CompletableFuture<Void> capacity = q.afterEnqueue();
            assertTrue(!capacity.isDone());
            assertSame(q.receiveAsync().get(5, TimeUnit.SECONDS), first);
            capacity.get(5, TimeUnit.SECONDS);
            assertSame(q.receiveAsync().get(5, TimeUnit.SECONDS), second);
            assertNull(q.poll(Duration.ZERO));
        } finally {
            q.close();
            direct.shutdown();
        }
    }

    @Test
    public void closeBetweenEnqueueAndDispatchFailsTheWaiterWithoutStrandingCapacity() throws Exception {
        ExecutorService direct = MoreExecutors.newDirectExecutorService();
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(direct, timer, 1);
        try {
            CompletableFuture<Message<Integer>> pending = q.receiveAsync();
            assertTrue(q.enqueueToBuffer(msg(1)));
            q.close();
            ExecutionException error = expectThrows(ExecutionException.class,
                    () -> pending.get(5, TimeUnit.SECONDS));
            assertTrue(error.getCause() instanceof PulsarClientException.AlreadyClosedException);
            q.afterEnqueue().get(5, TimeUnit.SECONDS);
            assertTrue(!q.enqueueToBuffer(msg(2)));
        } finally {
            q.close();
            direct.shutdown();
        }
    }

    @Test
    public void deliversInFifoOrder() throws Exception {
        Message<Integer> m1 = msg(1);
        Message<Integer> m2 = msg(2);
        Message<Integer> m3 = msg(3);
        queue.offer(m1);
        queue.offer(m2);
        queue.offer(m3);
        assertSame(queue.receiveAsync().get(5, TimeUnit.SECONDS), m1);
        assertSame(queue.receiveAsync().get(5, TimeUnit.SECONDS), m2);
        assertSame(queue.receiveAsync().get(5, TimeUnit.SECONDS), m3);
    }

    @Test
    public void timedReceiveReturnsNullOnTimeout() throws Exception {
        assertNull(queue.receiveAsync(Duration.ofMillis(150)).get(5, TimeUnit.SECONDS));
    }

    @Test
    public void messageBeatsTimeout() throws Exception {
        CompletableFuture<Message<Integer>> f = queue.receiveAsync(Duration.ofSeconds(30));
        Message<Integer> m = msg(1);
        queue.offer(m);
        assertSame(f.get(5, TimeUnit.SECONDS), m);
    }

    @Test
    public void blockingTakeReturnsBufferedMessage() throws Exception {
        Message<Integer> m = msg(1);
        queue.offer(m);
        assertSame(queue.take(), m);
    }

    @Test
    public void blockingPollTimesOutToNull() throws Exception {
        assertNull(queue.poll(Duration.ofMillis(150)));
    }

    @Test
    public void takePreservesRealInterruptThatOverlapsWithClose() throws Exception {
        // A real interrupt of a thread blocked in take() must survive even when another thread
        // closes the queue before the woken receiver reaches take()'s catch block: the condition
        // wait that carried the interrupt clears the flag, and take() must restore it instead of
        // swallowing it behind the AlreadyClosedException.
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicBoolean flagAfter = new AtomicBoolean();
        CountDownLatch finished = new CountDownLatch(1);
        Thread taker = new Thread(() -> {
            try {
                queue.take();
            } catch (Throwable t) {
                thrown.set(t);
            } finally {
                flagAfter.set(Thread.currentThread().isInterrupted());
                finished.countDown();
            }
        }, "v5-take-taker");
        taker.start();
        // Wait until the taker is parked in the buffer's condition wait inside take(). The wait
        // releases the head lock before parking, so this thread can hold it from here on.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (taker.getState() != Thread.State.WAITING) {
            if (System.nanoTime() > deadline) {
                fail("taker never reached the take() wait");
            }
            Thread.sleep(1);
        }
        ReentrantLock headLock = bufferHeadLock();
        headLock.lock();
        try {
            // Real interrupt: wakes the condition wait, which clears the flag. The woken taker
            // must re-acquire the head lock before its InterruptedException surfaces, so it
            // queues on the lock held here and cannot run ahead of close().
            taker.interrupt();
            while (!headLock.hasQueuedThread(taker)) {
                if (System.nanoTime() > deadline) {
                    fail("taker never queued on the head lock");
                }
                Thread.sleep(1);
            }
            // close() lands deterministically inside the window between the real interrupt and
            // the taker's catch block: closed = true, buffer terminated.
            queue.close();
        } finally {
            headLock.unlock();
        }
        assertTrue(finished.await(10, TimeUnit.SECONDS), "take() never returned");
        assertNotNull(thrown.get(), "take() must fail here, not return a message");
        assertTrue(flagAfter.get(),
                "the real interrupt flag was lost: take() threw " + thrown.get());
    }

    /** The private head lock of the queue's buffer, taken by reflection. */
    private ReentrantLock bufferHeadLock() throws Exception {
        Field bufferField = V5ReceiveQueue.class.getDeclaredField("buffer");
        bufferField.setAccessible(true);
        GrowableArrayBlockingQueue<?> buffer =
                (GrowableArrayBlockingQueue<?>) bufferField.get(queue);
        Field headLockField = GrowableArrayBlockingQueue.class.getDeclaredField("headLock");
        headLockField.setAccessible(true);
        return (ReentrantLock) headLockField.get(buffer);
    }

    @Test
    public void closeFailsPendingReceive() {
        CompletableFuture<Message<Integer>> f = queue.receiveAsync();
        queue.close();
        ExecutionException ex = expectThrows(ExecutionException.class, () -> f.get(5, TimeUnit.SECONDS));
        assertTrue(ex.getCause() instanceof PulsarClientException.AlreadyClosedException);
    }

    @Test
    public void receiveAfterCloseFailsFast() {
        queue.close();
        ExecutionException ex = expectThrows(ExecutionException.class,
                () -> queue.receiveAsync().get(5, TimeUnit.SECONDS));
        assertTrue(ex.getCause() instanceof PulsarClientException.AlreadyClosedException);
    }

    @Test
    public void closeFailsReceivesWhenTheBusyExecutorIsShutDown() throws Exception {
        ExecutorProvider provider = new ExecutorProvider(1, "receive-queue-test");
        ExecutorService busyExecutor = provider.getExecutor();
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(busyExecutor, timer, 4);
        CompletableFuture<Message<Integer>> registered = q.receiveAsync();
        busyExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        // A receive callback of the application that is still running when the client is closed.
        busyExecutor.execute(V5ReceiveQueueTest::blockUntilInterrupted);
        List<CompletableFuture<?>> receives = List.of(registered, q.receiveAsync(),
                q.receiveAsync(Duration.ofMinutes(1)), q.receiveMultiAsync(2, Duration.ofMinutes(1)));

        closeWithClient(q, provider);

        for (CompletableFuture<?> receive : receives) {
            assertFailsWithAlreadyClosed(receive);
        }
        // The executor is gone now.
        q.close();
        assertFailsWithAlreadyClosed(q.receiveAsync());
        assertFailsWithAlreadyClosed(q.receiveAsync(Duration.ofMinutes(1)));
        assertFailsWithAlreadyClosed(q.receiveMultiAsync(2, Duration.ofMinutes(1)));
    }

    @Test
    public void closeReleasesAPausedProducerWhenTheExecutorIsShutDown() throws Exception {
        ExecutorProvider provider = new ExecutorProvider(1, "receive-queue-test");
        ExecutorService busyExecutor = provider.getExecutor();
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(busyExecutor, timer, 1);
        CompletableFuture<Void> paused = q.offer(msg(1));
        busyExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
        assertTrue(!paused.isDone(), "the producer must be paused");
        CountDownLatch start = new CountDownLatch(1);
        busyExecutor.submit(() -> start.await(5, TimeUnit.SECONDS));
        // Taking the message makes room for the producer, but its callback runs first.
        CountDownLatch callbackRunning = new CountDownLatch(1);
        q.receiveAsync().thenRun(() -> {
            callbackRunning.countDown();
            blockUntilInterrupted();
        });
        start.countDown();
        assertTrue(callbackRunning.await(5, TimeUnit.SECONDS));

        closeWithClient(q, provider);

        paused.get(5, TimeUnit.SECONDS);
    }

    @DataProvider
    public Object[][] singleAndBatch() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "singleAndBatch")
    public void closeFailsATimedReceiveThatIsBeingRegisteredWhenTheTimerIsStopped(boolean batch) throws Exception {
        ExecutorProvider provider = new ExecutorProvider(1, "receive-queue-test");
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(provider.getExecutor(), timer, 4);
        CountDownLatch callbackRunning = new CountDownLatch(1);
        q.receiveAsync().thenRun(() -> {
            callbackRunning.countDown();
            blockUntilInterrupted();
        });
        provider.getExecutor().submit(() -> { }).get(5, TimeUnit.SECONDS);
        // Registering the timed receive hands this message to the older one, which runs its callback.
        assertTrue(q.enqueueToBuffer(msg(1)));
        CompletableFuture<?> timed = batch ? q.receiveMultiAsync(2, Duration.ofMinutes(1))
                : q.receiveAsync(Duration.ofMinutes(1));
        assertTrue(callbackRunning.await(5, TimeUnit.SECONDS));

        closeWithClient(q, provider);

        assertFailsWithAlreadyClosed(timed);
    }

    /**
     * Closes the queue as closing the client does: the timer is stopped next, and the executor interrupts the
     * running task and discards the queued ones.
     */
    private void closeWithClient(V5ReceiveQueue<Integer> q, ExecutorProvider provider) {
        q.close();
        timer.stop();
        provider.shutdownNow();
    }

    private static void blockUntilInterrupted() {
        try {
            new CountDownLatch(1).await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void assertFailsWithAlreadyClosed(CompletableFuture<?> receive) {
        ExecutionException ex = expectThrows(ExecutionException.class, () -> receive.get(5, TimeUnit.SECONDS));
        assertTrue(ex.getCause() instanceof PulsarClientException.AlreadyClosedException);
    }

    @Test
    public void cancelledWaiterDoesNotConsumeMessage() throws Exception {
        CompletableFuture<Message<Integer>> cancelled = queue.receiveAsync();
        cancelled.cancel(true);
        Message<Integer> m = msg(1);
        queue.offer(m);
        // The message must reach a live receiver, not be swallowed by the cancelled one.
        assertSame(queue.receiveAsync().get(5, TimeUnit.SECONDS), m);
    }

    @Test
    public void receiveMultiReturnsUpToMax() throws Exception {
        for (int i = 1; i <= 5; i++) {
            queue.offer(msg(i));
        }
        List<Message<Integer>> batch = queue.receiveMulti(3, Duration.ofSeconds(5));
        assertEquals(batch.size(), 3);
        assertEquals(batch.get(0).value(), Integer.valueOf(1));
        assertEquals(batch.get(1).value(), Integer.valueOf(2));
        assertEquals(batch.get(2).value(), Integer.valueOf(3));
    }

    @Test
    public void receiveMultiReturnsPartialOnTimeout() throws Exception {
        queue.offer(msg(1));
        queue.offer(msg(2));
        List<Message<Integer>> batch = queue.receiveMultiAsync(5, Duration.ofMillis(300))
                .get(5, TimeUnit.SECONDS);
        assertEquals(batch.size(), 2);
    }

    @Test
    public void receiveMultiEmptyOnTimeoutWithNoMessages() throws Exception {
        List<Message<Integer>> batch = queue.receiveMultiAsync(5, Duration.ofMillis(150))
                .get(5, TimeUnit.SECONDS);
        assertTrue(batch.isEmpty());
    }

    @Test
    public void fastPathGrantsCapacityImmediatelyWhenBufferHasRoom() {
        // Empty buffer, nobody paused: offer() must return an already-completed (shared)
        // future decided on the caller thread — no executor hop before the loop re-arms.
        assertTrue(queue.offer(msg(1)).isDone());
    }

    @Test
    public void offerBelowWatermarkCompletesImmediately() throws Exception {
        // receiverQueueSize=4 -> pause at 4, resume at 2.
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 4);
        for (int i = 1; i <= 3; i++) {
            // Completes right away while there is room in the buffer.
            q.offer(msg(i)).get(5, TimeUnit.SECONDS);
            flush();
        }
    }

    @Test
    public void offerAtHighWatermarkPausesUntilDrain() throws Exception {
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 4);
        for (int i = 1; i <= 3; i++) {
            q.offer(msg(i)).get(5, TimeUnit.SECONDS);
            // Let the enqueue task run so the fast-path size snapshot is exact and the
            // 4th offer deterministically takes the slow path.
            flush();
        }
        // The 4th message hits the high watermark and parks the producer.
        CompletableFuture<Void> paused = q.offer(msg(4));
        flush();
        assertTrue(!paused.isDone());

        // Draining below the low watermark (2) resumes it.
        q.receiveAsync().get(5, TimeUnit.SECONDS); // buffer 4 -> 3, still above low
        assertTrue(!paused.isDone());
        q.receiveAsync().get(5, TimeUnit.SECONDS); // buffer 3 -> 2, resume
        paused.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void fairnessPausesSubsequentOffersOncePeerIsPaused() throws Exception {
        // receiverQueueSize=8 -> pause at 8 (or at >4 once a peer is paused), resume at 4.
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 8);
        for (int i = 1; i <= 7; i++) {
            q.offer(msg(i)).get(5, TimeUnit.SECONDS);
            flush();
        }
        CompletableFuture<Void> pausedA = q.offer(msg(8)); // buffer 8 >= high -> parked
        flush();
        assertTrue(!pausedA.isDone());

        for (int i = 0; i < 3; i++) {
            q.receiveAsync().get(5, TimeUnit.SECONDS);     // buffer 8 -> 5, above low
        }
        assertTrue(!pausedA.isDone());

        // v4 fairness clause: with a peer already paused, a new offer above the low
        // watermark must park too instead of overtaking the paused one indefinitely.
        CompletableFuture<Void> pausedB = q.offer(msg(9)); // buffer 6 > low(4) with peer paused
        flush();
        assertTrue(!pausedB.isDone());

        q.receiveAsync().get(5, TimeUnit.SECONDS);         // buffer 6 -> 5
        q.receiveAsync().get(5, TimeUnit.SECONDS);         // buffer 5 -> 4 == low, resume all
        pausedA.get(5, TimeUnit.SECONDS);
        pausedB.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void resumeViaReceiveMultiDrain() throws Exception {
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 4);
        for (int i = 1; i <= 3; i++) {
            q.offer(msg(i)).get(5, TimeUnit.SECONDS);
            flush();
        }
        CompletableFuture<Void> paused = q.offer(msg(4));
        flush();
        assertTrue(!paused.isDone());

        // Batch drain crosses the low watermark (4 -> 1) and must resume the producer.
        List<Message<Integer>> batch = q.receiveMulti(3, Duration.ofSeconds(5));
        assertEquals(batch.size(), 3);
        paused.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void resumeViaTimedReceiveDrain() throws Exception {
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 2);
        q.offer(msg(1)).get(5, TimeUnit.SECONDS);
        flush();
        CompletableFuture<Void> paused = q.offer(msg(2)); // buffer 2 >= high -> parked
        flush();
        assertTrue(!paused.isDone());

        // Timed receive's immediate-poll path (2 -> 1 == low) must resume the producer.
        assertEquals(q.poll(Duration.ofSeconds(5)).value(), Integer.valueOf(1));
        paused.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void closeReleasesPausedProducers() throws Exception {
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 2);
        q.offer(msg(1)).get(5, TimeUnit.SECONDS);          // buffer 1, below watermark
        flush();
        CompletableFuture<Void> paused = q.offer(msg(2));  // buffer 2, parked
        flush();
        assertTrue(!paused.isDone());
        // close() must release parked producers so their receive loops observe the close.
        q.close();
        paused.get(5, TimeUnit.SECONDS);
    }

    @Test
    public void blockingReceiveDoesNotDependOnTheExecutor() throws Exception {
        // Stall the executor: nothing posted to it can run until the gate opens.
        CountDownLatch gate = new CountDownLatch(1);
        executor.execute(() -> {
            try {
                gate.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        try {
            Message<Integer> m1 = msg(1);
            Message<Integer> m2 = msg(2);
            queue.offer(m1);
            queue.offer(m2);
            // The blocking receives pull straight from the buffer on the caller thread — no
            // round trip through the (stalled) executor per message.
            assertSame(queue.take(), m1);
            assertSame(queue.poll(Duration.ofSeconds(5)), m2);
            assertNull(queue.poll(Duration.ofMillis(50)));
        } finally {
            gate.countDown();
        }
    }

    @Test
    public void fastPathHoldsUpToTheHighWatermark() throws Exception {
        // receiverQueueSize=4 -> the fast path (shared completed future, decided on the caller
        // thread) must apply while the buffer is below 4, not just below the low watermark (2).
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 4);
        CountDownLatch gate = new CountDownLatch(1);
        executor.execute(() -> {
            try {
                gate.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        try {
            for (int i = 1; i <= 3; i++) {
                assertTrue(q.offer(msg(i)).isDone(), "offer " + i + " should take the fast path");
            }
            // The 4th fills the buffer: the grant is decided on the executor, so it is still
            // pending while the executor is stalled.
            assertTrue(!q.offer(msg(4)).isDone());
        } finally {
            gate.countDown();
        }
    }

    @Test
    public void directReceiveDuringPausePublicationStillResumesTheProducer() throws Exception {
        // receiverQueueSize=1: the first message fills the buffer, so its offer goes to the
        // executor to decide the pause.
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 1);
        AtomicReference<Message<Integer>> taken = new AtomicReference<>();
        // Between the executor's size check and the pause publication, a blocking receive
        // drains the buffer. It sees producersPaused == false, so it schedules no resume.
        q.beforePausePublishedHook = () -> {
            q.beforePausePublishedHook = null;
            try {
                taken.set(q.take());
            } catch (PulsarClientException e) {
                throw new RuntimeException(e);
            }
        };
        Message<Integer> m = msg(1);
        CompletableFuture<Void> capacity = q.offer(m);
        // The producer must not stay parked against an empty buffer.
        capacity.get(5, TimeUnit.SECONDS);
        assertSame(taken.get(), m);
    }

    @Test
    public void olderPendingReceiveIsServedBeforeANewerOne() throws Exception {
        CompletableFuture<Message<Integer>> a = queue.receiveAsync();
        flush(); // A is registered, waiting on an empty buffer
        CountDownLatch gate = stallExecutor();
        try {
            CompletableFuture<Message<Integer>> b = queue.receiveAsync(); // queued behind the gate
            Message<Integer> m1 = msg(1);
            Message<Integer> m2 = msg(2);
            queue.offer(m1); // appended straight to the buffer; A's drain queues behind B
            queue.offer(m2);
            gate.countDown();
            assertSame(a.get(5, TimeUnit.SECONDS), m1);
            assertSame(b.get(5, TimeUnit.SECONDS), m2);
        } finally {
            gate.countDown();
        }
    }

    @Test
    public void olderPendingReceiveIsServedBeforeANewerTimedOne() throws Exception {
        CompletableFuture<Message<Integer>> a = queue.receiveAsync(Duration.ofSeconds(30));
        flush();
        CountDownLatch gate = stallExecutor();
        try {
            CompletableFuture<Message<Integer>> b = queue.receiveAsync(Duration.ofSeconds(30));
            Message<Integer> m1 = msg(1);
            Message<Integer> m2 = msg(2);
            queue.offer(m1);
            queue.offer(m2);
            gate.countDown();
            assertSame(a.get(5, TimeUnit.SECONDS), m1);
            assertSame(b.get(5, TimeUnit.SECONDS), m2);
        } finally {
            gate.countDown();
        }
    }

    @Test
    public void receiveMultiDoesNotOvertakeAnOlderPendingReceive() throws Exception {
        CompletableFuture<Message<Integer>> a = queue.receiveAsync();
        flush();
        CountDownLatch gate = stallExecutor();
        try {
            CompletableFuture<List<Message<Integer>>> batch = queue.receiveMultiAsync(2, Duration.ofSeconds(30));
            Message<Integer> m1 = msg(1);
            Message<Integer> m2 = msg(2);
            Message<Integer> m3 = msg(3);
            queue.offer(m1);
            queue.offer(m2);
            queue.offer(m3);
            gate.countDown();
            assertSame(a.get(5, TimeUnit.SECONDS), m1);
            List<Message<Integer>> got = batch.get(5, TimeUnit.SECONDS);
            assertEquals(got.size(), 2);
            assertSame(got.get(0), m2);
            assertSame(got.get(1), m3);
        } finally {
            gate.countDown();
        }
    }

    @Test
    public void olderReceiveContinuationCancellingTheNewcomerDoesNotLoseAMessage() throws Exception {
        CompletableFuture<Message<Integer>> a = queue.receiveAsync();
        flush();
        CountDownLatch gate = stallExecutor();
        try {
            CompletableFuture<Message<Integer>> b = queue.receiveAsync();
            // Serving A runs this inline on the executor, right before B would poll for itself.
            a.thenRun(() -> b.cancel(false));
            Message<Integer> m1 = msg(1);
            Message<Integer> m2 = msg(2);
            queue.offer(m1);
            queue.offer(m2);
            gate.countDown();
            assertSame(a.get(5, TimeUnit.SECONDS), m1);
            flush();
            assertTrue(b.isCancelled());
            // The cancelled B must not have taken m2 with it.
            assertSame(queue.poll(Duration.ofSeconds(1)), m2);
        } finally {
            gate.countDown();
        }
    }

    @Test
    public void olderReceiveContinuationCancellingTheNewcomerTimedDoesNotLoseAMessage() throws Exception {
        CompletableFuture<Message<Integer>> a = queue.receiveAsync(Duration.ofSeconds(30));
        flush();
        CountDownLatch gate = stallExecutor();
        try {
            CompletableFuture<Message<Integer>> b = queue.receiveAsync(Duration.ofSeconds(30));
            a.thenRun(() -> b.cancel(false));
            Message<Integer> m1 = msg(1);
            Message<Integer> m2 = msg(2);
            queue.offer(m1);
            queue.offer(m2);
            gate.countDown();
            assertSame(a.get(5, TimeUnit.SECONDS), m1);
            flush();
            assertTrue(b.isCancelled());
            assertSame(queue.poll(Duration.ofSeconds(1)), m2);
        } finally {
            gate.countDown();
        }
    }

    @Test(timeOut = 30_000)
    public void cancelledReceiveMultiLeavesItsMessagesInOrder() throws Exception {
        CompletableFuture<List<Message<Integer>>> batch = queue.receiveMultiAsync(3, Duration.ofSeconds(30));
        Message<Integer> m1 = msg(1);
        Message<Integer> m2 = msg(2);
        Message<Integer> m3 = msg(3);
        queue.offer(m1);
        queue.offer(m2);
        flush();
        assertTrue(batch.cancel(false));
        queue.offer(m3);
        flush();
        assertSame(queue.poll(Duration.ofSeconds(1)), m1);
        assertSame(queue.receiveAsync(Duration.ofSeconds(1)).get(), m2);
        assertSame(queue.receiveMulti(1, Duration.ofSeconds(1)).get(0), m3);
    }

    /** The cancellation comes while the executor is taking the message for the receive. */
    @Test(timeOut = 30_000)
    public void receiveCancelledDuringItsDeliveryDoesNotLoseTheMessage() throws Exception {
        CompletableFuture<Message<Integer>> receive = queue.receiveAsync();
        flush();
        Message<Integer> m = msg(1);
        ReentrantLock headLock = bufferHeadLock();
        Thread canceller = new Thread(() -> receive.cancel(false), "v5-receive-canceller");
        headLock.lock();
        try {
            queue.offer(m);
            while (!headLock.hasQueuedThreads()) {
                Thread.sleep(1);
            }
            canceller.start();
            // The cancellation either takes effect now, or waits until the message has been taken.
            while (canceller.isAlive() && canceller.getState() != Thread.State.BLOCKED) {
                Thread.sleep(1);
            }
        } finally {
            headLock.unlock();
        }
        canceller.join();
        flush();
        if (receive.isCancelled()) {
            assertSame(queue.poll(Duration.ofSeconds(1)), m, "the cancelled receive took the message");
        } else {
            assertSame(receive.get(), m);
        }
    }

    /** Whatever the interleaving, each message is returned by exactly one receive, in order. */
    @Test(timeOut = 60_000)
    public void receivesRacingWithTheirCancellationReturnEveryMessageInOrder() throws Exception {
        int next = 0;
        for (int i = 0; i < 20_000; i++) {
            CompletableFuture<?> receive = i % 2 == 0 ? queue.receiveAsync()
                    : queue.receiveMultiAsync(1, Duration.ofSeconds(30));
            queue.offer(msg(i));
            if (!receive.cancel(false)) {
                Object result = receive.get();
                Message<?> received = (Message<?>) (result instanceof List<?> batch ? batch.get(0) : result);
                assertEquals(received.value(), next++);
            }
            while (next <= i) {
                Message<Integer> left = queue.poll(Duration.ofSeconds(5));
                assertNotNull(left, "message " + next + " was lost");
                assertEquals(left.value(), Integer.valueOf(next++));
            }
        }
    }

    /** A message must not be held back by an unfinished batch while a later one can be received. */
    @Test(timeOut = 30_000)
    public void unfinishedReceiveMultiHoldsNoMessages() throws Exception {
        CompletableFuture<List<Message<Integer>>> batch = queue.receiveMultiAsync(2, Duration.ofSeconds(30));
        flush();
        Message<Integer> m1 = msg(1);
        Message<Integer> m2 = msg(2);
        Message<Integer> m3 = msg(3);
        queue.offer(m1);
        flush();
        assertSame(queue.poll(Duration.ofSeconds(1)), m1);
        queue.offer(m2);
        queue.offer(m3);
        assertEquals(batch.get(10, TimeUnit.SECONDS), List.of(m2, m3));
    }

    @Test(timeOut = 30_000)
    public void interruptedReceiveMultiLeavesItsMessages() throws Exception {
        Message<Integer> m = msg(1);
        queue.offer(m);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread receiver = new Thread(() -> {
            try {
                queue.receiveMulti(2, Duration.ofSeconds(30));
            } catch (Throwable t) {
                thrown.set(t);
            }
        }, "v5-batch-receiver");
        receiver.start();
        while (receiver.getState() != Thread.State.WAITING) {
            Thread.sleep(1);
        }
        flush();
        receiver.interrupt();
        receiver.join();
        assertTrue(thrown.get() instanceof PulsarClientException, "unexpected: " + thrown.get());
        assertSame(queue.poll(Duration.ofSeconds(1)), m);
    }

    /** The batch waits in the buffer, whose limit must not keep it from filling up. */
    @Test(timeOut = 30_000)
    public void receiveMultiLargerThanTheReceiverQueueFillsUp() throws Exception {
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 4);
        for (int i = 0; i < 3; i++) {
            q.offer(msg(i)).get(5, TimeUnit.SECONDS);
        }
        CompletableFuture<Void> paused = q.offer(msg(3));
        flush();
        assertTrue(!paused.isDone());
        CompletableFuture<List<Message<Integer>>> batch = q.receiveMultiAsync(20, Duration.ofSeconds(30));
        paused.get(5, TimeUnit.SECONDS);
        for (int i = 4; i < 20; i++) {
            q.offer(msg(i)).get(5, TimeUnit.SECONDS);
        }
        List<Message<Integer>> received = batch.get(5, TimeUnit.SECONDS);
        assertEquals(received.size(), 20);
        for (int i = 0; i < 20; i++) {
            assertEquals(received.get(i).value(), Integer.valueOf(i));
        }
    }

    /** Once a batch receive is cancelled, the buffer has its usual limit again. */
    @Test(timeOut = 30_000)
    public void cancelledReceiveMultiRestoresTheBufferLimit() throws Exception {
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 2);
        CompletableFuture<List<Message<Integer>>> batch = q.receiveMultiAsync(20, Duration.ofSeconds(30));
        flush();
        assertTrue(batch.cancel(false));
        flush();
        q.offer(msg(1)).get(5, TimeUnit.SECONDS);
        CompletableFuture<Void> paused = q.offer(msg(2));
        flush();
        assertTrue(!paused.isDone());
    }

    @DataProvider
    public Object[][] externalCompletions() {
        List<Consumer<CompletableFuture<?>>> completions = List.of(
                receive -> receive.cancel(false),
                receive -> receive.complete(null),
                receive -> receive.completeExceptionally(new IllegalStateException("failed by the application")),
                receive -> receive.orTimeout(1, TimeUnit.MILLISECONDS),
                receive -> receive.completeOnTimeout(null, 1, TimeUnit.MILLISECONDS),
                receive -> receive.completeAsync(() -> null),
                receive -> receive.completeAsync(() -> null, ForkJoinPool.commonPool()),
                receive -> receive.completeAsync(() -> {
                    throw new IllegalStateException("failed supplier");
                }));
        return completions.stream().flatMap(completion -> Stream.of(false, true)
                .map(batch -> new Object[]{completion, batch})).toArray(Object[][]::new);
    }

    /** A receive that the application has completed in whatever way takes no message. */
    @Test(timeOut = 30_000, dataProvider = "externalCompletions")
    public void receiveCompletedByTheApplicationTakesNoMessage(Consumer<CompletableFuture<?>> completion,
                                                               boolean batch) throws Exception {
        CompletableFuture<?> receive = batch ? queue.receiveMultiAsync(2, Duration.ofSeconds(30))
                : queue.receiveAsync();
        flush();
        completion.accept(receive);
        while (!receive.isDone()) {
            Thread.sleep(1);
        }
        Message<Integer> m1 = msg(1);
        Message<Integer> m2 = msg(2);
        queue.offer(m1);
        queue.offer(m2);
        flush();
        assertSame(queue.poll(Duration.ofSeconds(1)), m1);
        assertSame(queue.poll(Duration.ofSeconds(1)), m2);
    }

    /** The completion comes while the executor is taking the messages for the receive, and has to wait. */
    @Test(timeOut = 30_000, dataProvider = "externalCompletions")
    public void receiveCompletedByTheApplicationDuringItsDeliveryLosesNoMessage(
            Consumer<CompletableFuture<?>> completion, boolean batch) throws Exception {
        CompletableFuture<?> receive = batch ? queue.receiveMultiAsync(2, Duration.ofSeconds(30))
                : queue.receiveAsync();
        flush();
        List<Message<Integer>> messages = List.of(msg(1), msg(2));
        ReentrantLock headLock = bufferHeadLock();
        Thread completer = new Thread(() -> completion.accept(receive), "v5-receive-completer");
        headLock.lock();
        try {
            queue.offer(messages.get(0));
            queue.offer(messages.get(1));
            while (!headLock.hasQueuedThreads()) {
                Thread.sleep(1);
            }
            completer.start();
            // On whatever thread the JDK completes the future.
            while (!isCompletionWaiting()) {
                Thread.sleep(1);
            }
        } finally {
            headLock.unlock();
        }
        completer.join();
        flush();
        // The queue came first.
        assertEquals(receive.get(), batch ? messages : messages.get(0));
        if (!batch) {
            assertSame(queue.poll(Duration.ofSeconds(1)), messages.get(1));
        }
        assertNull(queue.poll(Duration.ZERO));
    }

    /** Whether a thread is completing a receive that the queue is taking messages for. */
    private static boolean isCompletionWaiting() {
        return Thread.getAllStackTraces().entrySet().stream().anyMatch(thread -> {
            StackTraceElement[] stack = thread.getValue();
            return thread.getKey().getState() == Thread.State.BLOCKED && stack.length > 0
                    && stack[0].getClassName().startsWith(V5ReceiveQueue.class.getName())
                    && stack[0].getMethodName().equals("claim");
        });
    }

    /** An invalid completion is rejected, and the receive goes on. */
    @Test(timeOut = 30_000)
    public void receiveCanCompleteAfterAnInvalidCompletion() throws Exception {
        CompletableFuture<Message<Integer>> receive = queue.receiveAsync();
        assertThrows(NullPointerException.class, () -> receive.completeExceptionally(null));
        assertThrows(NullPointerException.class, () -> receive.completeAsync(null));
        assertThrows(NullPointerException.class, () -> receive.completeAsync(null, executor));
        Message<Integer> m = msg(1);
        queue.offer(m);
        assertSame(receive.get(10, TimeUnit.SECONDS), m);
    }

    @DataProvider
    public Object[][] supplierFailures() {
        return new Object[][]{{new IllegalStateException("failed")}, {new CancellationException("cancelled")},
                {new CompletionException(new IllegalStateException("wrapped"))}};
    }

    /** A failed supplier has the same effect as on any other future. */
    @Test(timeOut = 30_000, dataProvider = "supplierFailures")
    public void failedSupplierCompletesTheReceiveLikeAnyFuture(RuntimeException failure) throws Exception {
        List<String> outcomes = new ArrayList<>();
        for (CompletableFuture<Message<Integer>> future : List.of(new CompletableFuture<Message<Integer>>(),
                queue.receiveAsync())) {
            future.completeAsync(() -> {
                throw failure;
            });
            Throwable observed = future.handle((msg, ex) -> ex).get(10, TimeUnit.SECONDS);
            Throwable thrown = expectThrows(Exception.class, () -> future.get(10, TimeUnit.SECONDS));
            outcomes.add(observed + ", " + observed.getCause() + ", " + thrown + ", " + future.isCancelled());
        }
        assertEquals(outcomes.get(1), outcomes.get(0));
    }

    @Test
    public void receiveCannotBeObtruded() {
        CompletableFuture<Message<Integer>> receive = queue.receiveAsync();
        assertThrows(UnsupportedOperationException.class, () -> receive.obtrudeValue(null));
        assertThrows(UnsupportedOperationException.class, () -> receive.obtrudeException(new Exception()));
    }

    /** The application can hold the monitor of its future while it waits for it. */
    @Test(timeOut = 30_000)
    public void lockedFutureCanBeCompleted() throws Exception {
        CompletableFuture<Message<Integer>> receive = queue.receiveAsync();
        Message<Integer> m = msg(1);
        synchronized (receive) {
            queue.offer(m);
            assertSame(receive.get(10, TimeUnit.SECONDS), m);
        }
    }

    /** Blocking receives on another thread get messages before or after a batch, but not from its middle. */
    @Test(timeOut = 60_000)
    public void blockingReceiveTakesNoMessageFromTheMiddleOfABatch() throws Exception {
        int rounds = 5_000;
        int batchSize = 10;
        // In each round, both start at the same time, with enough messages for both.
        CyclicBarrier start = new CyclicBarrier(2);
        CompletableFuture<Void> takenSingly = CompletableFuture.runAsync(() -> {
            try {
                for (int i = 0; i < rounds; i++) {
                    start.await(10, TimeUnit.SECONDS);
                    for (int j = 0; j < batchSize; j++) {
                        queue.take();
                    }
                }
            } catch (Exception e) {
                throw new CompletionException(e);
            }
        });
        for (int i = 0; i < rounds; i++) {
            for (int j = 0; j < 2 * batchSize; j++) {
                queue.offer(msg(2 * batchSize * i + j));
            }
            start.await(10, TimeUnit.SECONDS);
            List<Message<Integer>> batch = queue.receiveMulti(batchSize, Duration.ofSeconds(10));
            assertEquals(batch.size(), batchSize);
            for (int j = 1; j < batchSize; j++) {
                assertEquals(batch.get(j).value(), Integer.valueOf(batch.get(0).value() + j),
                        "a message is missing from the middle of the batch");
            }
        }
        takenSingly.get(10, TimeUnit.SECONDS);
    }

    /** An interrupt that comes when the batch has been taken: the batch is returned, and the interrupt preserved. */
    @Test(timeOut = 30_000)
    public void receiveMultiInterruptedDuringItsHandoffReturnsTheBatch() throws Exception {
        CountDownLatch taken = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 1000, msg -> {
            taken.countDown();
            try {
                resume.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        Message<Integer> m1 = msg(1);
        Message<Integer> m2 = msg(2);
        q.offer(m1);
        q.offer(m2);
        AtomicReference<Object> result = new AtomicReference<>();
        AtomicBoolean interrupted = new AtomicBoolean();
        Thread receiver = new Thread(() -> {
            try {
                result.set(q.receiveMulti(2, Duration.ofSeconds(30)));
            } catch (Throwable t) {
                result.set(t);
            }
            interrupted.set(Thread.currentThread().isInterrupted());
        }, "v5-batch-receiver");
        receiver.start();
        assertTrue(taken.await(10, TimeUnit.SECONDS));
        receiver.interrupt();
        // The interrupt has ended get(), and the receiver waits for the batch in join().
        while (Arrays.stream(receiver.getStackTrace()).noneMatch(frame ->
                frame.getClassName().equals(CompletableFuture.class.getName())
                        && frame.getMethodName().equals("join"))) {
            Thread.sleep(1);
        }
        resume.countDown();
        receiver.join();
        assertEquals(result.get(), List.of(m1, m2));
        assertTrue(interrupted.get(), "the interrupt was lost");
    }

    @DataProvider
    public Object[][] noTimeToWait() {
        return new Object[][]{{Duration.ZERO, 0}, {Duration.ZERO, 2}, {Duration.ofMillis(-1), 0},
                {Duration.ofMillis(-1), 2}};
    }

    /** A continuation runs on the queue's executor, so a receive in it that answers at once mustn't wait for that. */
    @Test(timeOut = 30_000, dataProvider = "noTimeToWait")
    public void receiveMultiWithoutTimeToWaitWorksInAContinuation(Duration timeout, int buffered) throws Exception {
        CompletableFuture<List<Message<Integer>>> batch = queue.receiveAsync().thenApply(msg -> {
            for (int i = 0; i < buffered; i++) {
                queue.offer(msg(i));
            }
            assertTrue(queue.receiveMultiAsync(10, timeout).isDone());
            try {
                return queue.receiveMulti(10, timeout);
            } catch (PulsarClientException e) {
                throw new CompletionException(e);
            }
        });
        flush();
        queue.offer(msg(100));
        assertEquals(batch.get(10, TimeUnit.SECONDS), List.of());
        for (int i = 0; i < buffered; i++) {
            assertEquals(queue.poll(Duration.ofSeconds(1)).value(), Integer.valueOf(i));
        }
    }

    @DataProvider
    public Object[][] elapsedTimeouts() {
        return new Object[][]{{Duration.ZERO}, {Duration.ofMillis(-1)}, {Duration.ofNanos(Long.MIN_VALUE)},
                {Duration.ofSeconds(Long.MIN_VALUE)}};
    }

    /** A single receive without time to wait returns what the buffer holds. */
    @Test(timeOut = 30_000, dataProvider = "elapsedTimeouts")
    public void receiveWithoutTimeToWaitOnlyLooksAtTheBuffer(Duration timeout) throws Exception {
        assertNull(queue.receiveAsync(timeout).get(10, TimeUnit.SECONDS));
        Message<Integer> m = msg(1);
        queue.offer(m);
        assertSame(queue.receiveAsync(timeout).get(10, TimeUnit.SECONDS), m);
    }

    @DataProvider
    public Object[][] longTimeouts() {
        return new Object[][]{{Duration.ofNanos(Long.MAX_VALUE)}, {Duration.ofMillis(Long.MAX_VALUE)},
                {Duration.ofSeconds(Long.MAX_VALUE)}};
    }

    /** However long the timeout is, the receive waits for its messages. */
    @Test(timeOut = 30_000, dataProvider = "longTimeouts")
    public void receiveWithALongTimeoutWaits(Duration timeout) throws Exception {
        CompletableFuture<Message<Integer>> single = queue.receiveAsync(timeout);
        CompletableFuture<List<Message<Integer>>> batch = queue.receiveMultiAsync(2, timeout);
        // Expires after them, had they been given a shorter time by mistake.
        assertNull(queue.receiveAsync(Duration.ofMillis(300)).get(10, TimeUnit.SECONDS));
        assertTrue(!single.isDone());
        assertTrue(!batch.isDone());
        List<Message<Integer>> messages = List.of(msg(1), msg(2), msg(3));
        messages.forEach(queue::offer);
        assertSame(single.get(10, TimeUnit.SECONDS), messages.get(0));
        assertEquals(batch.get(10, TimeUnit.SECONDS), messages.subList(1, 3));
    }

    @DataProvider
    public Object[][] batchExpires() {
        return new Object[][]{{false}, {true}};
    }

    /** A message that arrives when the older receive has just found the buffer empty is still for that receive. */
    @Test(timeOut = 30_000, dataProvider = "batchExpires")
    public void batchesDoNotOvertakeAnOlderReceiveWhenAMessageArrives(boolean expires) throws Exception {
        List<TimerTask> timeouts = new CopyOnWriteArrayList<>();
        Timer manualTimer = mock(Timer.class);
        when(manualTimer.newTimeout(any(), anyLong(), any())).thenAnswer(invocation -> {
            timeouts.add(invocation.getArgument(0));
            return mock(Timeout.class);
        });
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, manualTimer, 1000);
        CompletableFuture<Message<Integer>> single = q.receiveAsync();
        flush();
        Message<Integer> m1 = msg(1);
        Runnable arrival = () -> {
            q.beforeReceiveChosenHook = null;
            q.offer(m1);
        };
        // The message arrives while a batch is registered, or while the first one expires.
        if (!expires) {
            q.beforeReceiveChosenHook = arrival;
        }
        CompletableFuture<List<Message<Integer>>> small = q.receiveMultiAsync(1, Duration.ofSeconds(30));
        CompletableFuture<List<Message<Integer>>> large = q.receiveMultiAsync(3, Duration.ofSeconds(30));
        flush();
        if (expires) {
            q.beforeReceiveChosenHook = arrival;
            assertEquals(timeouts.size(), 2);
            for (TimerTask timeout : timeouts) {
                timeout.run(mock(Timeout.class));
            }
        }
        assertSame(single.get(10, TimeUnit.SECONDS), m1);
        if (expires) {
            assertEquals(small.get(10, TimeUnit.SECONDS), List.of());
            assertEquals(large.get(10, TimeUnit.SECONDS), List.of());
        } else {
            Message<Integer> m2 = msg(2);
            q.offer(m2);
            assertEquals(small.get(10, TimeUnit.SECONDS), List.of(m2));
            assertTrue(!large.isDone());
        }
    }

    @DataProvider(name = "bufferedBefore")
    public static Object[][] bufferedBefore() {
        return new Object[][]{{false}, {true}};
    }

    /** A batch that the buffer fills is served before a newer receive. */
    @Test(timeOut = 30_000, dataProvider = "bufferedBefore")
    public void receiveDoesNotOvertakeAnOlderBatchThatIsFull(boolean bufferedBefore) throws Exception {
        CountDownLatch gate = stallExecutor();
        Message<Integer> m1 = msg(1);
        Message<Integer> m2 = msg(2);
        if (bufferedBefore) {
            queue.offer(m1);
        }
        CompletableFuture<List<Message<Integer>>> batch = queue.receiveMultiAsync(1, Duration.ofSeconds(30));
        CompletableFuture<Message<Integer>> single = queue.receiveAsync();
        gate.countDown();
        flush();
        if (!bufferedBefore) {
            queue.offer(m1);
        }
        assertEquals(batch.get(10, TimeUnit.SECONDS), List.of(m1));
        assertTrue(!single.isDone());
        queue.offer(m2);
        assertSame(single.get(10, TimeUnit.SECONDS), m2);
    }

    /** A message that arrives when the older batch has just been passed over is still for that batch. */
    @Test(timeOut = 30_000)
    public void batchDoesNotOvertakeAnOlderOneWhenAMessageArrives() throws Exception {
        CompletableFuture<List<Message<Integer>>> older = queue.receiveMultiAsync(1, Duration.ofSeconds(30));
        flush();
        Message<Integer> m1 = msg(1);
        Message<Integer> m2 = msg(2);
        queue.beforeReceiveChosenHook = () -> {
            queue.beforeReceiveChosenHook = null;
            queue.offer(m1);
        };
        CompletableFuture<List<Message<Integer>>> newer = queue.receiveMultiAsync(1, Duration.ofSeconds(30));
        assertEquals(older.get(10, TimeUnit.SECONDS), List.of(m1));
        flush();
        assertTrue(!newer.isDone());
        queue.offer(m2);
        assertEquals(newer.get(10, TimeUnit.SECONDS), List.of(m2));
    }

    /** A batch that isn't full yet holds up neither a newer receive nor a newer batch. */
    @Test(timeOut = 30_000)
    public void unfilledBatchIsPassedOver() throws Exception {
        CompletableFuture<List<Message<Integer>>> large = queue.receiveMultiAsync(3, Duration.ofSeconds(30));
        CompletableFuture<Message<Integer>> single = queue.receiveAsync();
        CompletableFuture<List<Message<Integer>>> small = queue.receiveMultiAsync(1, Duration.ofSeconds(30));
        List<Message<Integer>> messages = IntStream.range(0, 5).mapToObj(V5ReceiveQueueTest::msg).toList();
        for (Message<Integer> m : messages) {
            queue.offer(m);
            flush();
        }
        assertSame(single.get(10, TimeUnit.SECONDS), messages.get(0));
        assertEquals(small.get(10, TimeUnit.SECONDS), messages.subList(1, 2));
        assertEquals(large.get(10, TimeUnit.SECONDS), messages.subList(2, 5));
    }

    /** A batch gives up its room although no batch can be served, because a receive waits. */
    @Test(timeOut = 30_000, dataProvider = "externalCompletions")
    public void completedBatchGivesUpItsRoomWhileAReceiveWaits(Consumer<CompletableFuture<?>> completion,
                                                               boolean unused) throws Exception {
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 2);
        CompletableFuture<Message<Integer>> single = q.receiveAsync();
        CompletableFuture<List<Message<Integer>>> batch = q.receiveMultiAsync(20, Duration.ofSeconds(30));
        flush();
        assertEquals(q.bufferLimit(), 22);
        completion.accept(batch);
        while (q.bufferLimit() != 2) {
            Thread.sleep(1);
        }
        assertTrue(batch.isDone());
        assertTrue(!single.isDone());
    }

    /** However the largest batch ends, the buffer's limit is that of the remaining one, then the original one. */
    @Test(timeOut = 30_000, dataProvider = "externalCompletions")
    public void completedBatchGivesUpItsRoomInTheBuffer(Consumer<CompletableFuture<?>> completion, boolean unused)
            throws Exception {
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 2);
        CompletableFuture<List<Message<Integer>>> large = q.receiveMultiAsync(20, Duration.ofSeconds(30));
        CompletableFuture<List<Message<Integer>>> small = q.receiveMultiAsync(5, Duration.ofSeconds(30));
        flush();
        for (int i = 0; i < 3; i++) {
            assertTrue(q.offer(msg(i)).isDone());
        }
        completion.accept(large);
        while (q.bufferLimit() != 7) {
            Thread.sleep(1);
        }
        assertTrue(q.offer(msg(3)).isDone(), "the remaining batch must be able to fill up");
        completion.accept(small);
        while (q.bufferLimit() != 2) {
            Thread.sleep(1);
        }
        CompletableFuture<Void> paused = q.offer(msg(4));
        flush();
        assertTrue(!paused.isDone(), "the buffer must have its original limit again");
        for (int i = 0; i < 5; i++) {
            assertEquals(q.poll(Duration.ofSeconds(1)).value(), Integer.valueOf(i));
        }
        paused.get(10, TimeUnit.SECONDS);
    }

    /** The continuations of a batch can take long: producers mustn't fill the room of the batch meanwhile. */
    @Test(timeOut = 30_000)
    public void batchGivesUpItsRoomBeforeItsContinuationsRun() throws Exception {
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 1);
        CompletableFuture<Boolean> hasRoom = q.receiveMultiAsync(3, Duration.ofSeconds(30))
                .thenApply(batch -> q.offer(msg(3)).isDone());
        flush();
        for (int i = 0; i < 3; i++) {
            q.offer(msg(i));
        }
        assertEquals(hasRoom.get(10, TimeUnit.SECONDS), Boolean.FALSE);
    }

    /** The time that a receive waits for the executor counts. */
    @Test(timeOut = 30_000)
    public void timeoutCountsFromTheCall() throws Exception {
        CountDownLatch gate = stallExecutor();
        Duration timeout = Duration.ofSeconds(2);
        CompletableFuture<Message<Integer>> single = queue.receiveAsync(timeout);
        CompletableFuture<List<Message<Integer>>> batch = queue.receiveMultiAsync(2, timeout);
        Thread.sleep(timeout.toMillis() + 1);
        gate.countDown();
        flush();
        assertTrue(single.isDone());
        assertTrue(batch.isDone());
        assertNull(single.get());
        assertEquals(batch.get(), List.of());
    }

    /** A timeout that the timer rejects, as when the client is closing, fails the receive, which then takes nothing. */
    @Test(timeOut = 30_000)
    public void receiveWhoseTimeoutCannotBeSetUpFails() throws Exception {
        timer.stop();
        V5ReceiveQueue<Integer> q = new V5ReceiveQueue<>(executor, timer, 1);
        CompletableFuture<Message<Integer>> single = q.receiveAsync(Duration.ofSeconds(30));
        CompletableFuture<List<Message<Integer>>> batch = q.receiveMultiAsync(2, Duration.ofSeconds(30));
        flush();
        assertTrue(single.isCompletedExceptionally());
        assertTrue(batch.isCompletedExceptionally());
        Message<Integer> m = msg(1);
        CompletableFuture<Void> paused = q.offer(m);
        flush();
        assertTrue(!paused.isDone(), "the failed batch must not keep room in the buffer");
        assertSame(q.poll(Duration.ofSeconds(1)), m);
    }

    /** Block the single executor thread until the returned latch is counted down. */
    private CountDownLatch stallExecutor() {
        CountDownLatch gate = new CountDownLatch(1);
        executor.execute(() -> {
            try {
                gate.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        return gate;
    }

    private static Message<Integer> msg(int id) {
        return new IntMessage(id);
    }

    /** Minimal {@link Message} whose {@link #value()} carries a test id; other accessors are inert. */
    private static final class IntMessage implements Message<Integer> {
        private final int id;

        IntMessage(int id) {
            this.id = id;
        }

        @Override
        public Integer value() {
            return id;
        }

        @Override
        public byte[] data() {
            return new byte[0];
        }

        @Override
        public MessageId id() {
            return null;
        }

        @Override
        public Optional<String> key() {
            return Optional.empty();
        }

        @Override
        public Map<String, String> properties() {
            return Map.of();
        }

        @Override
        public Instant publishTime() {
            return Instant.EPOCH;
        }

        @Override
        public Optional<Instant> eventTime() {
            return Optional.empty();
        }

        @Override
        public long sequenceId() {
            return id;
        }

        @Override
        public Optional<String> producerName() {
            return Optional.empty();
        }

        @Override
        public String topic() {
            return "test";
        }

        @Override
        public int redeliveryCount() {
            return 0;
        }

        @Override
        public int size() {
            return 0;
        }

        @Override
        public Optional<String> replicatedFrom() {
            return Optional.empty();
        }
    }
}
