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
package org.apache.pulsar.common.util.collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Lists;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.testng.annotations.Test;

public class GrowableArrayBlockingQueueTest {

    @Test
    public void rejectsNullElementsWithoutGrowingOrChangingTheQueue() {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(2);
        queue.addAll(List.of(1, 2));

        assertThatThrownBy(() -> queue.put(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> queue.add(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> queue.offer(null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> queue.offer(null, 1, TimeUnit.SECONDS)).isInstanceOf(NullPointerException.class);

        assertThat(queue.capacity()).isEqualTo(2);
        assertThat(queue.toList()).containsExactly(1, 2);
    }

    @Test
    public void rejectsNullElementsBeforeCallingTerminationHandler() {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>();
        List<Integer> lateItems = new ArrayList<>();
        queue.terminate(lateItems::add);

        assertThatThrownBy(() -> queue.put(null)).isInstanceOf(NullPointerException.class);
        queue.put(1);
        assertThat(lateItems).containsExactly(1);
    }

    @Test
    public void arraySnapshotsPreserveOrderAcrossWrapAndGrowth() {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(4);
        queue.addAll(List.of(1, 2, 3, 4));
        queue.poll();
        queue.poll();
        queue.addAll(List.of(5, 6));
        Object[] wrapped = queue.toArray();
        assertEquals(wrapped, new Object[]{3, 4, 5, 6});
        queue.offer(7);
        Integer[] target = {99, 99, 99, 99, 99, 99, 99};
        assertTrue(queue.toArray(target) == target);
        assertEquals(target, new Integer[]{3, 4, 5, 6, 7, null, 99});
        queue.clear();
        assertEquals(wrapped, new Object[]{3, 4, 5, 6});
    }

    @Test
    public void containsChecksOnlyQueuedElementsAcrossWrapAndGrowth() {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(4);
        queue.addAll(List.of(1, 2, 3, 4));
        queue.poll();
        queue.poll();
        queue.addAll(List.of(5, 6));

        assertTrue(queue.contains(6));
        assertTrue(queue.containsAll(List.of(3, 5)));
        assertFalse(queue.contains(1));
        assertFalse(queue.contains(null));
        assertThat(queue.toList()).containsExactly(3, 4, 5, 6);

        queue.add(7);
        assertTrue(queue.contains(7));
        assertFalse(queue.containsAll(List.of(4, 8)));
        assertThat(queue.toList()).containsExactly(3, 4, 5, 6, 7);
    }

    @Test
    public void containsUsesValueEquality() {
        GrowableArrayBlockingQueue<List<Integer>> queue = new GrowableArrayBlockingQueue<>();
        assertFalse(queue.contains(List.of(1)));
        queue.add(List.of(1));

        assertTrue(queue.contains(new ArrayList<>(List.of(1))));
    }

    @Test
    public void drainToRejectsNullTargetEvenWhenEmpty() {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>();

        assertThatThrownBy(() -> queue.drainTo(null)).isInstanceOf(NullPointerException.class);
    }

    @Test
    public void drainToRejectsItselfWithoutReorderingElements() {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(4);
        queue.addAll(List.of(1, 2));

        assertThatThrownBy(() -> queue.drainTo(queue, 1)).isInstanceOf(IllegalArgumentException.class);
        assertThat(queue.toList()).containsExactly(1, 2);
    }

    @Test
    public void drainToKeepsRemainingItemsWhenTargetIsFull() {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(4);
        queue.addAll(List.of(1, 2, 3));
        ArrayBlockingQueue<Integer> target = new ArrayBlockingQueue<>(1);

        assertThatThrownBy(() -> queue.drainTo(target)).isInstanceOf(IllegalStateException.class);

        assertThat(target).as("transferred items").containsExactly(1);
        assertThat(queue.size()).as("remaining size").isEqualTo(2);
        assertThat(queue.toList()).as("remaining items in FIFO order").containsExactly(2, 3);
    }

    @Test
    public void executorShutdownDrainsTaskOfferedAfterInitialDrain() {
        AtomicInteger executions = new AtomicInteger();
        Runnable initial = executions::incrementAndGet;
        Runnable late = executions::decrementAndGet;
        AtomicBoolean injectLateOffer = new AtomicBoolean(true);
        GrowableArrayBlockingQueue<Runnable> queue = new GrowableArrayBlockingQueue<>() {
            @Override
            public int drainTo(Collection<? super Runnable> target) {
                int drained = super.drainTo(target);
                // Model an in-flight execute() offer completing after shutdown's first drain.
                if (injectLateOffer.getAndSet(false)) {
                    offer(late);
                }
                return drained;
            }
        };
        ThreadPoolExecutor executor = new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, queue);
        queue.offer(initial);
        try {
            assertEquals(executor.shutdownNow(), List.of(initial, late));
            assertTrue(queue.isEmpty());
            assertTrue(executor.isTerminated());
            assertEquals(executions.get(), 0);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void simple() throws Exception {
        BlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(4);

        assertNull(queue.poll());

        assertEquals(queue.remainingCapacity(), Integer.MAX_VALUE);
        assertEquals(queue.toString(), "[]");

        try {
            queue.element();
            fail("Should have thrown exception");
        } catch (NoSuchElementException e) {
            // Expected
        }

        try {
            queue.iterator();
            fail("Should have thrown exception");
        } catch (UnsupportedOperationException e) {
            // Expected
        }

        // Test index rollover
        for (int i = 0; i < 100; i++) {
            queue.add(i);

            assertEquals(queue.take().intValue(), i);
        }

        queue.offer(1);
        assertEquals(queue.toString(), "[1]");
        queue.offer(2);
        assertEquals(queue.toString(), "[1, 2]");
        queue.offer(3);
        assertEquals(queue.toString(), "[1, 2, 3]");
        queue.offer(4);
        assertEquals(queue.toString(), "[1, 2, 3, 4]");

        AtomicInteger value = new AtomicInteger(1);
        queue.forEach(v -> {
            assertEquals(v.intValue(), value.get());
            value.incrementAndGet();
        });

        assertEquals(queue.size(), 4);

        List<Integer> list = new ArrayList<>();
        queue.drainTo(list, 3);

        assertEquals(queue.size(), 1);
        assertEquals(list, Lists.newArrayList(1, 2, 3));
        assertEquals(queue.toString(), "[4]");
        assertEquals(queue.peek().intValue(), 4);

        assertEquals(queue.element().intValue(), 4);
        assertEquals(queue.remove().intValue(), 4);
        try {
            queue.remove();
            fail("Should have thrown exception");
        } catch (NoSuchElementException e) {
            // Expected
        }
    }

    @Test(timeOut = 10000)
    public void blockingTake() throws Exception {
        BlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>();

        CountDownLatch latch = new CountDownLatch(1);

        new Thread(() -> {
            try {
                int expected = 0;

                for (int i = 0; i < 100; i++) {
                    int n = queue.take();

                    assertEquals(n, expected++);
                }

                latch.countDown();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }).start();

        int n = 0;
        for (int i = 0; i < 10; i++) {
            for (int j = 0; j < 10; j++) {
                queue.put(n);
                ++n;
            }

            // Wait until all the entries are consumed
            while (!queue.isEmpty()) {
                Thread.sleep(1);
            }
        }

        latch.await();
    }

    @Test
    public void growArray() throws Exception {
        BlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(4);

        assertNull(queue.poll());

        assertTrue(queue.offer(1));
        assertTrue(queue.offer(2));
        assertTrue(queue.offer(3));
        assertTrue(queue.offer(4));
        assertTrue(queue.offer(5));

        assertEquals(queue.size(), 5);

        queue.clear();
        assertEquals(queue.size(), 0);

        assertTrue(queue.offer(1, 1, TimeUnit.SECONDS));
        assertTrue(queue.offer(2, 1, TimeUnit.SECONDS));
        assertTrue(queue.offer(3, 1, TimeUnit.SECONDS));
        assertEquals(queue.size(), 3);

        List<Integer> list = new ArrayList<>();
        queue.drainTo(list);
        assertEquals(queue.size(), 0);

        assertEquals(list, Lists.newArrayList(1, 2, 3));
    }

    @Test(timeOut = 10000)
    public void pollTimeout() throws Exception {
        BlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(4);

        assertNull(queue.poll(1, TimeUnit.MILLISECONDS));

        queue.put(1);
        assertEquals(queue.poll(1, TimeUnit.MILLISECONDS).intValue(), 1);

        // 0 timeout should not block
        assertNull(queue.poll(0, TimeUnit.HOURS));

        queue.put(2);
        queue.put(3);
        assertEquals(queue.poll(1, TimeUnit.HOURS).intValue(), 2);
        assertEquals(queue.poll(1, TimeUnit.HOURS).intValue(), 3);
    }

    @Test(timeOut = 10000)
    public void pollTimeout2() throws Exception {
        BlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>();

        CountDownLatch latch = new CountDownLatch(1);

        new Thread(() -> {
            try {
                queue.poll(1, TimeUnit.HOURS);

                latch.countDown();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }).start();

        // Make sure background thread is waiting on poll
        Thread.sleep(100);
        queue.put(1);

        latch.await();
    }

    /**
     * test that multi-threads calling take(), and then terminate the queue, these threads will be properly interrupted.
     */
    @Test(timeOut = 10000)
    public void testTakeBlockingThreadsTermination() throws InterruptedException {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(2);
        int threadCount = 10;
        CountDownLatch terminateCompletedLatch = new CountDownLatch(threadCount);
        CountDownLatch allThreadReadyLatch = new CountDownLatch(threadCount);
        AtomicInteger interruptedThreadCount = new AtomicInteger(0);
        for (int i = 0; i < threadCount; i++) {
            new Thread(() -> {
                try {
                    allThreadReadyLatch.countDown();
                    queue.take();
                    fail("thread should have been interrupted");
                } catch (InterruptedException e) {
                    // Expected interruption, record and notify
                    interruptedThreadCount.incrementAndGet();
                    terminateCompletedLatch.countDown();
                }
            }).start();
        }
        // all threads should be ready in at most 1 second
        assertTrue(allThreadReadyLatch.await(1, TimeUnit.SECONDS));
        // Terminate the queue - this should interrupt all threads blocked on take()
        queue.terminate(null);
        // all threads should be interrupted in at most 1 second
        assertTrue(terminateCompletedLatch.await(1, TimeUnit.SECONDS));
        // Verify all threads were properly interrupted
        assertEquals(interruptedThreadCount.get(), threadCount);
    }

    /**
     * test that multi-threads calling poll(), and then terminate the queue,
     * these threads will be terminated by return null value.
     */
    @Test(timeOut = 10000)
    public void testPollBlockingThreadsTermination() throws InterruptedException {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(2);
        int threadCount = 10;
        CountDownLatch terminateCompletedLatch = new CountDownLatch(threadCount);
        CountDownLatch allThreadReadyLatch = new CountDownLatch(threadCount);
        AtomicInteger terminateThreadCount = new AtomicInteger(0);
        for (int i = 0; i < threadCount; i++) {
            new Thread(() -> {
                try {
                    allThreadReadyLatch.countDown();
                    // poll message at a very long timeout, so it will keep pending
                    Integer poll = queue.poll(1, TimeUnit.HOURS);
                    // should return a null value if queue is terminated
                    assertNull(poll);
                    terminateThreadCount.incrementAndGet();
                    terminateCompletedLatch.countDown();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }).start();
        }
        // all threads should be ready in at most 1 second
        assertTrue(allThreadReadyLatch.await(1, TimeUnit.SECONDS));
        // Terminate the queue - this should make all threads return null value
        queue.terminate(null);
        // all threads should be terminated in at most 1 second
        assertTrue(terminateCompletedLatch.await(1, TimeUnit.SECONDS));
        assertEquals(terminateThreadCount.get(), threadCount);
    }

    /**
     * test that multi-threads calling take() and poll() mix, and then terminate the queue,
     * the queue will signal all these threads properly.
     */
    @Test(timeOut = 10000)
    public void testPollTakeMixBlockingThreadsTermination() throws InterruptedException {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(2);
        int threadCount = 10;
        CountDownLatch terminateCompletedLatch = new CountDownLatch(threadCount);
        CountDownLatch allThreadReadyLatch = new CountDownLatch(threadCount);
        AtomicInteger terminateThreadCount = new AtomicInteger(0);
        for (int i = 0; i < threadCount; i++) {
            int finalI = i;
            new Thread(() -> {
                allThreadReadyLatch.countDown();
                if (finalI % 2 == 0) {
                    try {
                        queue.take();
                    } catch (InterruptedException e) {
                        terminateThreadCount.incrementAndGet();
                        terminateCompletedLatch.countDown();
                    }
                } else {
                    try {
                        Integer poll = queue.poll(1, TimeUnit.HOURS);
                        assertNull(poll);
                        terminateThreadCount.incrementAndGet();
                        terminateCompletedLatch.countDown();
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            }).start();
        }
        // all threads should be ready in at most 1 second
        assertTrue(allThreadReadyLatch.await(1, TimeUnit.SECONDS));
        // Terminate the queue - this should make all threads return null value
        queue.terminate(null);
        // all threads should be terminated in at most 1 second
        assertTrue(terminateCompletedLatch.await(1, TimeUnit.SECONDS));
        assertEquals(terminateThreadCount.get(), threadCount);
    }

    @Test
    public void removeTest() {
        BlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(4);

        assertNull(queue.poll());

        assertTrue(queue.offer(1));
        assertTrue(queue.offer(2));
        assertTrue(queue.offer(3));

        assertEquals(queue.size(), 3);

        assertFalse(queue.remove(4));
        assertEquals(queue.size(), 3);
        assertEquals(queue.toString(), "[1, 2, 3]");

        assertTrue(queue.remove(2));
        assertEquals(queue.size(), 2);
        assertEquals(queue.toString(), "[1, 3]");

        assertTrue(queue.remove(3));
        assertEquals(queue.size(), 1);
        assertEquals(queue.toString(), "[1]");

        assertTrue(queue.remove(1));
        assertEquals(queue.size(), 0);
        assertEquals(queue.toString(), "[]");

        // Test queue rollover
        queue.offer(1);
        queue.offer(2);
        queue.offer(3);

        assertEquals(queue.poll().intValue(), 1);
        assertEquals(queue.poll().intValue(), 2);

        assertTrue(queue.offer(4));
        assertTrue(queue.offer(5));

        assertTrue(queue.remove(5));
        assertEquals(queue.size(), 2);
        assertEquals(queue.toString(), "[3, 4]");

        queue.offer(6);
        queue.offer(7);
        assertTrue(queue.remove(6));
        assertEquals(queue.size(), 3);
        assertEquals(queue.toString(), "[3, 4, 7]");

        queue.offer(8);
        assertTrue(queue.remove(8));
        assertEquals(queue.size(), 3);
        assertEquals(queue.toString(), "[3, 4, 7]");

        queue.offer(8);
        assertEquals(queue.toString(), "[3, 4, 7, 8]");

        assertTrue(queue.remove(4));
        assertEquals(queue.size(), 3);
        assertEquals(queue.toString(), "[3, 7, 8]");

        assertTrue(queue.remove(8));
        assertEquals(queue.size(), 2);
        assertEquals(queue.toString(), "[3, 7]");

        assertTrue(queue.remove(7));
        assertEquals(queue.size(), 1);
        assertEquals(queue.toString(), "[3]");
    }

    @Test
    public void removeIfKeepsOrderAcrossWrap() {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(4);
        assertFalse(queue.removeIf(i -> true));

        // Fill the array, with the items wrapping around its end
        queue.addAll(List.of(1, 2, 3));
        queue.poll();
        queue.addAll(List.of(4, 5));
        assertEquals(queue.capacity(), 4);
        assertFalse(queue.removeIf(i -> i > 5));
        assertTrue(queue.removeIf(i -> i % 2 == 0));
        assertEquals(queue.size(), 2);
        assertEquals(queue.toList(), List.of(3, 5));

        // The slots of the removed items are reused
        queue.addAll(List.of(6, 7));
        assertEquals(queue.capacity(), 4);
        assertEquals(queue.toList(), List.of(3, 5, 6, 7));

        assertTrue(queue.removeIf(i -> true));
        assertEquals(queue.size(), 0);
        assertNull(queue.poll());
        assertTrue(queue.offer(8));
        assertEquals(queue.poll(), Integer.valueOf(8));
    }

    @Test
    public void removeIfLeavesQueueUnchangedWhenFilterThrows() {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(4);
        queue.addAll(List.of(1, 2, 3));
        assertThrows(IllegalStateException.class, () -> queue.removeIf(i -> {
            if (i == 3) {
                throw new IllegalStateException();
            }
            return true;
        }));
        assertEquals(queue.toList(), List.of(1, 2, 3));
    }

    @Test(timeOut = 10000)
    public void takeWithTerminationSignalReturnsItemWhenAvailable() throws InterruptedException {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(4);
        queue.offer(42);
        assertEquals(queue.takeWithTerminationSignal(), Integer.valueOf(42));
    }

    @Test(timeOut = 10000)
    public void takeWithTerminationSignalReturnsNullOnTermination() throws InterruptedException {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(2);
        int threadCount = 5;
        CountDownLatch readyLatch = new CountDownLatch(threadCount);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);
        AtomicInteger returnedNull = new AtomicInteger(0);
        AtomicInteger threw = new AtomicInteger(0);
        for (int i = 0; i < threadCount; i++) {
            new Thread(() -> {
                try {
                    readyLatch.countDown();
                    Integer v = queue.takeWithTerminationSignal();
                    if (v == null) {
                        returnedNull.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    threw.incrementAndGet();
                } finally {
                    doneLatch.countDown();
                }
            }).start();
        }
        assertTrue(readyLatch.await(1, TimeUnit.SECONDS));
        // Give threads a moment to actually block inside the queue wait, not just pass the latch.
        Thread.sleep(50);
        queue.terminate(null);
        assertTrue(doneLatch.await(2, TimeUnit.SECONDS));
        // On termination (not a real interrupt) every waiter must return null, not throw.
        assertEquals(returnedNull.get(), threadCount);
        assertEquals(threw.get(), 0);
    }

    @Test(timeOut = 10000)
    public void takeWithTerminationSignalThrowsOnRealInterrupt() throws InterruptedException {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(2);
        AtomicBoolean threw = new AtomicBoolean(false);
        AtomicBoolean returnedNull = new AtomicBoolean(false);
        CountDownLatch readyLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(1);
        Thread t = new Thread(() -> {
            try {
                readyLatch.countDown();
                Integer v = queue.takeWithTerminationSignal();
                if (v == null) {
                    returnedNull.set(true);
                }
            } catch (InterruptedException e) {
                threw.set(true);
            } finally {
                doneLatch.countDown();
            }
        });
        t.start();
        assertTrue(readyLatch.await(1, TimeUnit.SECONDS));
        // Make sure the thread is actually waiting inside the queue, not pre-interrupt.
        Thread.sleep(50);
        t.interrupt();
        assertTrue(doneLatch.await(2, TimeUnit.SECONDS));
        // A real interrupt must throw, not return null — the caller needs to tell these apart.
        assertTrue(threw.get());
        assertFalse(returnedNull.get());
    }

    /**
     * Guards against a regression where take() leaves the worker interrupted after the queue
     * termination signal. A JDK ThreadPoolExecutor wrapping this queue would then spin on its
     * next take() instead of running newly submitted tasks.
     */
    @Test(timeOut = 10000)
    public void takeDoesNotLeaveFlagSetAfterTermination() throws InterruptedException {
        GrowableArrayBlockingQueue<Integer> queue = new GrowableArrayBlockingQueue<>(2);
        AtomicBoolean flagAfter = new AtomicBoolean(true);
        CountDownLatch readyLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(1);
        Thread t = new Thread(() -> {
            try {
                readyLatch.countDown();
                queue.take();
            } catch (InterruptedException e) {
                // Expected on termination; the flag at this point reflects queue behavior.
                flagAfter.set(Thread.currentThread().isInterrupted());
            } finally {
                doneLatch.countDown();
            }
        });
        t.start();
        assertTrue(readyLatch.await(1, TimeUnit.SECONDS));
        Thread.sleep(50);
        queue.terminate(null);
        assertTrue(doneLatch.await(2, TimeUnit.SECONDS));
        assertFalse(flagAfter.get(), "take() must not leave the worker interrupted after termination; "
                + "a wrapping executor would spin instead of running queued work");
    }
}
