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
package org.apache.bookkeeper.mledger.impl;

import com.google.common.annotations.VisibleForTesting;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import lombok.CustomLog;

/**
 * Runs tasks after a delay with one scheduled task for the tasks that fall due together, instead of one scheduled
 * task per task.
 *
 * <p>A managed ledger's cursors that wait for new entries check again after the same delay, and the subscriptions of
 * a topic usually reach its end at about the same time, after the dispatch of the same entry. Scheduling each check
 * on its own costs a scheduled task, a sift of the scheduler's queue and a possible wake-up of a scheduler thread for
 * every check. Here the tasks are queued, and one scheduled drain runs the queued tasks that are due, or due within
 * {@link #TOLERANCE_NANOS}, so a task can run up to that much before its deadline. The drain then schedules the next
 * one for the task at the head of the queue.
 *
 * <p>The queue is in the order of adding. Tasks are expected to be added with the same delay, so that this is about
 * the order of their deadlines: tasks added concurrently can be queued in another order than their deadlines', by the
 * time between taking the time and queueing, and a task added with a shorter delay than the tasks before it, after a
 * change of the delay, runs when they are due.
 *
 * <p>The tasks run on the scheduler's thread, one after the other, so a task that takes long holds up the tasks after
 * it and the other work of that thread. A drain runs at most {@link #MAX_TASKS_PER_DRAIN} tasks, whatever time they
 * take; one that leaves due tasks schedules the next one without a delay, so that other work can run in between. A
 * task that throws is logged, and the others still run.
 *
 * <p>The scheduler is expected to reject tasks only when it is shut down, as the managed ledgers' scheduler, which
 * has no limit for its queue. Tasks that are still queued then don't run, like the scheduled tasks that the scheduler
 * drops itself. {@link #schedule} throws the {@link RejectedExecutionException} to a caller that finds the scheduler
 * shut down or whose drain is rejected. Callers that added their tasks before that aren't told.
 */
@CustomLog
class CoalescingDelayedTasks {
    // A task due within this time of the drain's run runs in that drain, so that the tasks added within a short time of
    // each other share one drain instead of a drain each
    static final long TOLERANCE_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
    static final int MAX_TASKS_PER_DRAIN = 256;

    private record DelayedTask(long deadlineNanos, Runnable task) {
    }

    private final ScheduledExecutorService scheduler;
    private final LongSupplier nanoTime;
    private final ConcurrentLinkedQueue<DelayedTask> queue = new ConcurrentLinkedQueue<>();
    // Whether a drain is scheduled, or a thread is about to schedule one or to find the queue empty
    private final AtomicBoolean drainScheduled = new AtomicBoolean();

    CoalescingDelayedTasks(ScheduledExecutorService scheduler) {
        this(scheduler, System::nanoTime);
    }

    @VisibleForTesting
    CoalescingDelayedTasks(ScheduledExecutorService scheduler, LongSupplier nanoTime) {
        this.scheduler = scheduler;
        this.nanoTime = nanoTime;
    }

    /**
     * Runs {@code task} after about {@code delayMillis}, up to {@link #TOLERANCE_NANOS} earlier.
     *
     * @throws RejectedExecutionException if the scheduler rejects the drain or is shut down
     */
    void schedule(Runnable task, long delayMillis) {
        if (scheduler.isShutdown()) {
            // A shutdown can discard a scheduled drain, which leaves drainScheduled set and the tasks queued: don't
            // queue more tasks that no drain would run
            queue.clear();
            throw new RejectedExecutionException("The scheduler is shut down");
        }
        queue.offer(new DelayedTask(nanoTime.getAsLong() + TimeUnit.MILLISECONDS.toNanos(delayMillis), task));
        if (drainScheduled.compareAndSet(false, true)) {
            scheduleDrain();
        }
    }

    /**
     * Schedules a drain for the task at the head of the queue. Called by the thread that set {@link #drainScheduled},
     * which keeps it set while a drain is scheduled and clears it when it finds the queue empty.
     */
    private void scheduleDrain() {
        while (true) {
            DelayedTask next = queue.peek();
            if (next != null) {
                try {
                    // The deadline of the queue's head, not the delay of the task that is added, which can be later
                    scheduler.schedule(this::drain, Math.max(0, next.deadlineNanos() - nanoTime.getAsLong()),
                            TimeUnit.NANOSECONDS);
                    return;
                } catch (RejectedExecutionException e) {
                    queue.clear();
                    drainScheduled.set(false);
                    throw e;
                }
            }
            // A task added before this finds the drain scheduled and relies on the check below; one added after it
            // schedules a drain itself
            drainScheduled.set(false);
            if (queue.isEmpty() || !drainScheduled.compareAndSet(false, true)) {
                return;
            }
        }
    }

    @VisibleForTesting
    void drain() {
        runDueTasks();
        drainScheduled.set(false);
        if (!queue.isEmpty() && drainScheduled.compareAndSet(false, true)) {
            try {
                scheduleDrain();
            } catch (RejectedExecutionException e) {
                log.debug().exception(e).log("The scheduler rejected the next drain of the delayed tasks");
            }
        }
    }

    // Runs the due queued tasks, at most MAX_TASKS_PER_DRAIN
    private void runDueTasks() {
        long now = nanoTime.getAsLong();
        DelayedTask next;
        for (int ran = 0; (next = queue.peek()) != null; ran++) {
            if (ran == MAX_TASKS_PER_DRAIN || next.deadlineNanos() - now > TOLERANCE_NANOS) {
                return;
            }
            queue.poll();
            try {
                next.task().run();
            } catch (Throwable t) {
                log.warn().exception(t).log("A delayed task failed");
            }
        }
    }

    @VisibleForTesting
    int size() {
        return queue.size();
    }
}
