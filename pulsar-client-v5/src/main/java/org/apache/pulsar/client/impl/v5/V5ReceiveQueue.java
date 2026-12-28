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

import com.google.common.annotations.VisibleForTesting;
import io.netty.util.Timeout;
import io.netty.util.Timer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.common.util.CleanupTask;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.GrowableArrayBlockingQueue;

/**
 * Async-native receive queue shared by the v5 scalable consumers.
 *
 * <p>Mirrors the v4 {@code ConsumerBase} delivery model. The buffer of ready messages is a
 * thread-safe blocking queue: producers (the per-segment receive loops, on a v4 client executor)
 * append to it directly, and the blocking {@link #take()}/{@link #poll(Duration)} pull from it on
 * the caller's own thread, so in steady state a message never has to cross to another thread just
 * to be handed over. Only the bookkeeping that needs ordering — the pending {@link #receiveAsync()}
 * futures and the paused producers — is confined to one pinned executor (obtained from the
 * client's external executor provider, so one thread per consumer), and every async receive
 * future is completed there, so user continuations chained on it never run on a netty IO thread.
 *
 * <p>A message leaves the buffer only for a receive that is certain to return it: taking it and claiming the
 * receive's future are one step, with which a cancellation competes. A batch receive leaves its messages in the
 * buffer until it completes. A cancelled receive therefore leaves the messages for the next one, in order. This
 * matters most for a stream consumer, whose next cumulative ack would acknowledge a message that got lost here.
 *
 * <p>Each receive takes its messages from the head of the buffer in one step, so a batch never has a gap. Asynchronous
 * receives are served in the order of their registration, except that a batch which the buffer doesn't fill yet is
 * passed over. There is no order between receives on different threads: a blocking receive can return its message
 * before the application gets an earlier one that another receive took. An application that depends on the order, as
 * with cumulative acks, must not receive on several threads at a time.
 *
 * <p>Backpressure: {@link #offer} returns a future that completes only when the buffer has room.
 * Producers gate re-arming on it, so the buffer is bounded by {@code receiverQueueSize} plus one
 * in-flight message per producer (each producer offers at most one message before observing the
 * pause) and the size of the largest batch being waited for — modelled on v4
 * {@code MultiTopicsConsumerImpl}'s pause/resume of sub-consumers,
 * including its fairness rule: once any producer is paused, further offers pause at the half-way
 * mark too, so active producers can't hold the buffer above the resume threshold and starve the
 * paused ones.
 */
final class V5ReceiveQueue<T> implements StreamMessageSink<T> {

    /** Shared pre-completed capacity grant for the fast path — no allocation, no executor hop. */
    private static final CompletableFuture<Void> READY = CompletableFuture.completedFuture(null);

    private final ExecutorService executor;
    private final Timer timer;
    /** Called with each message as it is handed to the application, before the receive returns or completes. */
    private final Consumer<Message<T>> onHandoff;
    /** Producers pause once the buffer reaches this size, and resume once it drains to half. */
    private final int highWatermark;
    private final int lowWatermark;

    /**
     * Ready messages. Thread-safe: producers append from their own threads, blocking receives
     * poll from the caller thread, and the executor drains it for pending async receives.
     */
    private final GrowableArrayBlockingQueue<Message<T>> buffer = new GrowableArrayBlockingQueue<>();

    // Touched only on `executor`, so plain (non-concurrent) collections are safe.
    private final ArrayDeque<ReceiveFuture<Message<T>>> pendingReceives = new ArrayDeque<>();
    /** Batch receives waiting for their batch to fill up, or for their timeout. */
    private final ArrayDeque<BatchFuture<T>> pendingBatches = new ArrayDeque<>();
    // Capacity futures handed back to producers that were paused because the buffer was full.
    private final ArrayDeque<CompletableFuture<Void>> capacityWaiters = new ArrayDeque<>();

    // Snapshots of the executor-confined state, readable from producer and receiver threads so
    // the hot paths can decide without a hop. Written only on `executor` (except `closed`).
    /** True while {@link #pendingReceives} may hold a future that the next message belongs to. */
    private volatile boolean hasPendingReceives = false;
    /** The sizes of the smallest and the largest of {@link #pendingBatches}, 0 if there is none. */
    private volatile int smallestPendingBatch = 0;
    private volatile int largestPendingBatch = 0;
    private volatile boolean producersPaused = false;
    private volatile boolean closed = false;

    /** The place of the next asynchronous receive in the order of registration. */
    private long nextOrder = 0;

    /** Test seam: runs on the executor between looking at the number of messages and choosing a receive for them. */
    @VisibleForTesting
    volatile Runnable beforeReceiveChosenHook;

    /** Test seam: runs on the executor between the pause decision and its publication. */
    @VisibleForTesting
    volatile Runnable beforePausePublishedHook;

    V5ReceiveQueue(ExecutorService executor, Timer timer, int receiverQueueSize) {
        this(executor, timer, receiverQueueSize, __ -> { });
    }

    V5ReceiveQueue(ExecutorService executor, Timer timer, int receiverQueueSize, Consumer<Message<T>> onHandoff) {
        this.executor = executor;
        this.timer = timer;
        this.onHandoff = onHandoff;
        this.highWatermark = Math.max(1, receiverQueueSize);
        this.lowWatermark = highWatermark / 2;
    }

    /**
     * Deposit a freshly-arrived message. Called from the per-segment receive loops (which
     * run on a v4 client executor). Appends straight to the buffer — waking a blocked
     * {@link #take()}/{@link #poll(Duration)} if it was empty — and hands it over on the
     * executor only if an async receive is waiting.
     *
     * @return a future that completes when the sink is ready for the next message — right
     *     away unless the buffer is full, in which case it defers until the consumer drains it
     *     below the low watermark (backpressure).
     */
    CompletableFuture<Void> offer(Message<T> msg) {
        return enqueueToBuffer(msg) ? afterEnqueue() : READY;
    }

    /**
     * Enqueue without scheduling or completing any future, so callers can atomically bind a handoff to their
     * reader generation. A successful caller must invoke {@link #afterEnqueue()} outside its lifecycle lock.
     * The caller retains ownership of the message when this returns false.
     */
    @Override
    public boolean enqueueToBuffer(Message<T> msg) {
        if (closed) {
            return false;
        }
        buffer.put(msg);
        return true;
    }

    /** Wake asynchronous receivers and apply backpressure after a successful buffer handoff. */
    @Override
    public CompletableFuture<Void> afterEnqueue() {
        int batch = smallestPendingBatch;
        if (hasPendingReceives || (batch > 0 && buffer.size() >= batch)) {
            // A receiver registering concurrently re-checks the buffer after publishing the
            // flag or batch size, and we read them after appending, so one side always sees the other.
            executor.execute(this::servePendingReceives);
        }
        // Fast path, decided on the caller thread: while the buffer is below the high watermark
        // and nobody is paused, grant capacity with a shared completed future so the hot path
        // pays no allocation and no serialized hop through our executor before the segment
        // loop re-arms.
        if (!producersPaused && buffer.size() < withPendingBatch(highWatermark)) {
            return READY;
        }
        CompletableFuture<Void> capacity = new CompletableFuture<>();
        executor.execute(() -> grantCapacity(capacity));
        return capacity;
    }

    /** Runs on {@code executor}: park the producer while the buffer is full, else grant now. */
    private void grantCapacity(CompletableFuture<Void> capacity) {
        // Pause when full — or, once any producer is paused, already at the half-way mark, so
        // active producers can't keep the buffer hovering above the resume threshold while the
        // paused ones starve (v4 MultiTopicsConsumerImpl's fairness clause).
        if (!closed && (buffer.size() >= withPendingBatch(highWatermark)
                || (!capacityWaiters.isEmpty() && buffer.size() > withPendingBatch(lowWatermark)))) {
            Runnable hook = beforePausePublishedHook;
            if (hook != null) {
                hook.run();
            }
            capacityWaiters.add(capacity);
            producersPaused = true;
            // A direct receive that drained the buffer between the check above and this
            // publication saw producersPaused == false and posted no resume. Look again now that
            // the pause is visible: that receive decrements the size before reading the flag and
            // we publish the flag before reading the size, so one side always sees the other.
            maybeResumeProducers();
        } else {
            capacity.complete(null);
        }
    }

    /**
     * A pending batch leaves its messages in the buffer, so the watermark applies to the messages beyond it:
     * otherwise, a batch larger than the receiver queue could never fill up.
     */
    private int withPendingBatch(int watermark) {
        return (int) Math.min(Integer.MAX_VALUE, (long) watermark + largestPendingBatch);
    }

    /** The number of buffered messages at which producers pause. */
    @VisibleForTesting
    int bufferLimit() {
        return withPendingBatch(highWatermark);
    }

    /**
     * Resume paused producers once the buffer has drained to the low watermark. Does nothing after the
     * close, which releases them itself: the executor may already be shut down.
     */
    private void maybeResumeProducers() {
        if (!closed && buffer.size() <= withPendingBatch(lowWatermark) && !capacityWaiters.isEmpty()) {
            CompletableFuture<Void> capacity;
            while ((capacity = capacityWaiters.poll()) != null) {
                // Post each completion as its own task (as v4 does) instead of completing
                // inline: each grant synchronously runs a segment loop's re-arm, and a wide
                // release would otherwise stall queued user receive completions behind it.
                CompletableFuture<Void> c = capacity;
                executor.execute(() -> c.complete(null));
            }
            producersPaused = false;
        }
    }

    /** After a receive pulled straight from the buffer: resume producers once it drained enough. */
    private void afterDirectPoll() {
        if (producersPaused && buffer.size() <= withPendingBatch(lowWatermark)) {
            executor.execute(this::maybeResumeProducers);
        }
    }

    /** Receive a message, completing as soon as one is available. Never blocks a thread. */
    CompletableFuture<Message<T>> receiveAsync() {
        if (closed) {
            // The executor may already be shut down.
            return CompletableFuture.failedFuture(alreadyClosed());
        }
        ReceiveFuture<Message<T>> result = new ReceiveFuture<>();
        executor.execute((CleanupTask) () -> register(result));
        return result;
    }

    /**
     * Receive a message, completing with {@code null} if none arrives within {@code timeout}.
     * The timeout is armed on the client timer; no thread is parked while waiting.
     */
    CompletableFuture<Message<T>> receiveAsync(Duration timeout) {
        if (closed) {
            // The executor may already be shut down.
            return CompletableFuture.failedFuture(alreadyClosed());
        }
        long deadlineNanos = deadlineNanos(timeout);
        ReceiveFuture<Message<T>> result = new ReceiveFuture<>();
        executor.execute((CleanupTask) () -> {
            register(result);
            expireAt(deadlineNanos, result, () -> expireReceive(result));
        });
        return result;
    }

    /**
     * The {@link System#nanoTime()} at which the timeout elapses: now if it is negative, and in 292 years if it is
     * longer than that. The sum may overflow, like the clock itself, so only the difference to the clock counts.
     */
    private static long deadlineNanos(Duration timeout) {
        // Unlike Duration.toNanos(), this conversion doesn't fail if the duration is too long.
        return System.nanoTime() + Math.max(0, TimeUnit.NANOSECONDS.convert(timeout));
    }

    /** Runs on {@code executor}: arrange for a pending receive to expire, unless it has completed already. */
    private void expireAt(long deadlineNanos, ReceiveFuture<?> receive, Runnable expire) {
        if (receive.isClaimed()) {
            return;
        }
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
            expire.run();
            return;
        }
        try {
            Timeout t = timer.newTimeout(ignored -> executor.execute(expire), remainingNanos, TimeUnit.NANOSECONDS);
            // Cancel the timer when the message is handed off (or on close) so it doesn't linger.
            receive.whenComplete((r, e) -> t.cancel());
        } catch (RuntimeException e) {
            // The client is closing. Without a timer, the receive could wait forever.
            pendingReceives.remove(receive);
            hasPendingReceives = !pendingReceives.isEmpty();
            pendingBatches.remove(receive);
            publishPendingBatchSizes();
            // Closed while the callback of an older receive ran on this thread: report that, not the stopped timer.
            receive.completeExceptionally(closed ? alreadyClosed() : e);
        }
    }

    /**
     * Runs on {@code executor}: serve a new receive from the buffer, or park it until the next message arrives.
     * Messages are appended to the buffer without going through the executor, so a message can sit there while an
     * older receive is parked; that receive was registered first and is served first.
     */
    private void register(ReceiveFuture<Message<T>> result) {
        if (closed) {
            result.completeExceptionally(alreadyClosed());
            return;
        }
        if (pendingReceives.isEmpty() && pendingBatches.isEmpty()) {
            Message<T> msg = pollFor(result);
            if (msg != null) {
                handOff(result, msg);
                maybeResumeProducers();
                return;
            }
        }
        if (result.isClaimed()) {
            // Cancelled before we got here.
            return;
        }
        result.order = nextOrder++;
        pendingReceives.add(result);
        hasPendingReceives = true;
        // A producer that appended between our poll and this flag store saw the flag clear and
        // posted no drain, so look again now that the flag is published (both are volatile).
        servePendingReceives();
    }

    /** Runs on {@code executor}: the receive's timeout has elapsed. */
    private void expireReceive(ReceiveFuture<Message<T>> result) {
        if (result.complete(null)) {
            pendingReceives.remove(result);
            hasPendingReceives = !pendingReceives.isEmpty();
        }
    }

    /** Take the next message for the receive, unless the receive has been cancelled or there is no message. */
    private Message<T> pollFor(ReceiveFuture<Message<T>> receive) {
        synchronized (receive.claimLock) {
            if (receive.claimed) {
                return null;
            }
            Message<T> msg = buffer.poll();
            receive.claimed = msg != null;
            return msg;
        }
    }

    /**
     * Take up to {@code max} messages for the batch, unless it has been cancelled or there are fewer than {@code min}.
     * A blocking receive can take some of the messages meanwhile, so the batch may turn out smaller even then.
     */
    private List<Message<T>> pollFor(BatchFuture<T> receive, int min, int max) {
        synchronized (receive.claimLock) {
            if (receive.claimed || buffer.size() < min) {
                return null;
            }
            List<Message<T>> batch = new ArrayList<>();
            buffer.drainTo(batch, max);
            receive.claimed = min == 0 || !batch.isEmpty();
            return receive.claimed ? batch : null;
        }
    }

    private void handOff(ReceiveFuture<Message<T>> receive, Message<T> msg) {
        onHandoff.accept(msg);
        receive.completeClaimed(msg);
    }

    private void handOff(BatchFuture<T> receive, List<Message<T>> batch) {
        // Before the continuations run, for which producers may not see the batch's room any more.
        pendingBatches.remove(receive);
        publishPendingBatchSizes();
        batch.forEach(onHandoff);
        receive.completeClaimed(batch);
    }

    /** Runs on {@code executor}: hand buffered messages to the pending async receives. */
    private void servePendingReceives() {
        servePendingReceives(null);
    }

    /**
     * Runs on {@code executor}: hand buffered messages to the pending async receives, and complete the {@code expired}
     * batch, if any, with what is left for it. Completing a receive runs its continuations inline, and one of them may
     * cancel another receive, so this chooses the next receive anew each time.
     */
    private void servePendingReceives(BatchFuture<T> expired) {
        while (serveNextReceive(expired)) {
            // Look again: there may be messages for more receives.
        }
        pendingBatches.removeIf(ReceiveFuture::isClaimed);
        hasPendingReceives = !pendingReceives.isEmpty();
        publishPendingBatchSizes();
        maybeResumeProducers();
    }

    /**
     * Serve the oldest receive for which there are enough messages. This looks at the number of messages only once: one
     * that arrives meanwhile could otherwise go to a newer receive than the one that has just been passed over for the
     * lack of it. Its arrival makes the producer call for another round.
     *
     * @return whether to look for another one
     */
    private boolean serveNextReceive(BatchFuture<T> expired) {
        int available = buffer.size();
        Runnable hook = beforeReceiveChosenHook;
        if (hook != null) {
            hook.run();
        }
        while (!pendingReceives.isEmpty() && pendingReceives.peek().isClaimed()) {
            pendingReceives.remove();
        }
        ReceiveFuture<Message<T>> single = available > 0 ? pendingReceives.peek() : null;
        BatchFuture<T> batch = expired != null && !expired.isClaimed() ? expired : null;
        for (BatchFuture<T> pending : pendingBatches) {
            if (batch != null && batch.order <= pending.order) {
                break;
            }
            if (pending.maxMessages <= available && !pending.isClaimed()) {
                batch = pending;
                break;
            }
        }
        if (single != null && (batch == null || single.order < batch.order)) {
            Message<T> msg = pollFor(single);
            if (msg != null) {
                pendingReceives.remove(single);
                handOff(single, msg);
            }
            return true;
        }
        if (batch == null) {
            return false;
        }
        List<Message<T>> messages = pollFor(batch, batch == expired ? 0 : batch.maxMessages,
                Math.min(available, batch.maxMessages));
        if (messages != null) {
            handOff(batch, messages);
        }
        // If not, it was cancelled, or a blocking receive took messages: look again at what there is.
        return true;
    }

    private void publishPendingBatchSizes() {
        int smallest = 0;
        int largest = 0;
        for (BatchFuture<T> receive : pendingBatches) {
            smallest = smallest == 0 ? receive.maxMessages : Math.min(smallest, receive.maxMessages);
            largest = Math.max(largest, receive.maxMessages);
        }
        smallestPendingBatch = smallest;
        largestPendingBatch = largest;
    }

    /**
     * Receive up to {@code maxMessages}, waiting (asynchronously) up to {@code timeout} for the batch to fill up.
     * The messages stay in the buffer until then, so another receive can take them first, and a batch receive that
     * is cancelled doesn't take any. Without time to wait, the batch is empty, whatever the buffer holds.
     */
    CompletableFuture<List<Message<T>>> receiveMultiAsync(int maxMessages, Duration timeout) {
        if (maxMessages <= 0 || timeout.isZero() || timeout.isNegative()) {
            // Without the executor, which a continuation that asks for this may be running on.
            return CompletableFuture.completedFuture(new ArrayList<>());
        }
        if (closed) {
            // The executor may already be shut down.
            return CompletableFuture.failedFuture(alreadyClosed());
        }
        long deadlineNanos = deadlineNanos(timeout);
        BatchFuture<T> result = new BatchFuture<>(maxMessages);
        executor.execute((CleanupTask) () -> {
            if (closed) {
                result.completeExceptionally(alreadyClosed());
                return;
            }
            if (result.isClaimed()) {
                // Cancelled before we got here.
                return;
            }
            // However it completes, also if the application does it: stop keeping room for the batch.
            result.whenComplete((r, e) -> executor.execute(this::servePendingReceives));
            result.order = nextOrder++;
            pendingBatches.add(result);
            // Published before looking at the buffer, like the flag of a single receive.
            publishPendingBatchSizes();
            servePendingReceives();
            // An expired batch completes with what there is, unless an older receive is waiting for that.
            expireAt(deadlineNanos, result, () -> servePendingReceives(result));
        });
        return result;
    }

    // --- Blocking views, for the synchronous receive() API. Pull straight from the buffer on the
    // caller's thread; it parks only while the buffer is empty. ---

    Message<T> take() throws PulsarClientException {
        if (closed) {
            throw alreadyClosed();
        }
        Message<T> msg;
        try {
            msg = buffer.takeWithTerminationSignal();
        } catch (InterruptedException e) {
            // Only a real interrupt lands here, even if close() overlapped with it.
            Thread.currentThread().interrupt();
            throw new PulsarClientException("Receive interrupted", e);
        }
        if (msg == null) {
            // close() terminated the buffer, which wakes blocked takers this way.
            throw alreadyClosed();
        }
        afterDirectPoll();
        onHandoff.accept(msg);
        return msg;
    }

    Message<T> poll(Duration timeout) throws PulsarClientException {
        if (closed) {
            throw alreadyClosed();
        }
        Message<T> msg;
        try {
            msg = buffer.poll(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulsarClientException("Receive interrupted", e);
        }
        if (msg == null) {
            if (closed) {
                throw alreadyClosed();
            }
            return null;
        }
        afterDirectPoll();
        onHandoff.accept(msg);
        return msg;
    }

    List<Message<T>> receiveMulti(int maxMessages, Duration timeout) throws PulsarClientException {
        CompletableFuture<List<Message<T>>> receive = receiveMultiAsync(maxMessages, timeout);
        try {
            return receive.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            if (!receive.cancel(false)) {
                // The batch has just been taken from the buffer: return it, or its messages would be lost.
                try {
                    return receive.join();
                } catch (CompletionException ignored) {
                    // Closed meanwhile, so there is no batch.
                }
            }
            throw new PulsarClientException("Receive interrupted", e);
        } catch (ExecutionException e) {
            throw unwrap(e);
        }
    }

    /**
     * Fail any outstanding receives so blocked/awaiting callers wake instead of hanging forever. Does
     * nothing the second time, when the client may have been closed and the executor with it.
     */
    void close() {
        if (closed) {
            return;
        }
        closed = true;
        // Wake blocking receivers parked on the buffer; anything offered from now on is dropped.
        buffer.terminate(null);
        // A CleanupTask, like the ones registering a receive: a client that is closed while the executor
        // is busy discards the other tasks still queued there, and a receive would never complete.
        executor.execute((CleanupTask) () -> {
            CompletableFuture<?> waiter;
            while ((waiter = pendingReceives.poll()) != null) {
                waiter.completeExceptionally(alreadyClosed());
            }
            while ((waiter = pendingBatches.poll()) != null) {
                waiter.completeExceptionally(alreadyClosed());
            }
            hasPendingReceives = false;
            publishPendingBatchSizes();
            // Release any paused producers so their receive loops re-arm and observe the close.
            CompletableFuture<Void> capacity;
            while ((capacity = capacityWaiters.poll()) != null) {
                capacity.complete(null);
            }
            producersPaused = false;
            buffer.clear();
        });
    }

    private static PulsarClientException alreadyClosed() {
        return new PulsarClientException.AlreadyClosedException("Consumer already closed");
    }

    private static PulsarClientException unwrap(ExecutionException e) {
        Throwable cause = e.getCause();
        if (cause instanceof PulsarClientException pce) {
            return pce;
        }
        return new PulsarClientException(cause != null ? cause : e);
    }

    /**
     * The future of a receive, completed once by whoever claims it first: the queue, which claims it together with
     * taking a message from the buffer, or its owner by cancelling it, or completing it in another way such as
     * {@link CompletableFuture#orTimeout}. What completes a future without claiming it would lose the message taken for
     * it, so all of these are overridden.
     */
    private static class ReceiveFuture<R> extends CompletableFuture<R> {
        /** Not the future itself, which the application could lock. Never held while the future is completed. */
        final Object claimLock = new Object();
        boolean claimed;
        /** The place in the order of registration. Touched only on the queue's executor. */
        long order;

        boolean isClaimed() {
            synchronized (claimLock) {
                return claimed;
            }
        }

        private boolean claim() {
            synchronized (claimLock) {
                boolean first = !claimed;
                claimed = true;
                return first;
            }
        }

        /** Complete a future that the queue has claimed. */
        void completeClaimed(R value) {
            super.complete(value);
        }

        @Override
        public boolean complete(R value) {
            return claim() && super.complete(value);
        }

        @Override
        public boolean completeExceptionally(Throwable ex) {
            // Before claiming it: nothing else could complete the future after that.
            Objects.requireNonNull(ex);
            return claim() && super.completeExceptionally(ex);
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            return claim() ? super.cancel(mayInterruptIfRunning) : isCancelled();
        }

        @Override
        public CompletableFuture<R> completeAsync(Supplier<? extends R> supplier) {
            return completeAsync(supplier, defaultExecutor());
        }

        @Override
        public CompletableFuture<R> completeAsync(Supplier<? extends R> supplier, Executor executor) {
            Objects.requireNonNull(supplier);
            executor.execute(() -> {
                if (isDone()) {
                    return;
                }
                try {
                    complete(supplier.get());
                } catch (Throwable ex) {
                    completeExceptionally(FutureUtil.wrapToCompletionException(ex));
                }
            });
            return this;
        }

        @Override
        public void obtrudeValue(R value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void obtrudeException(Throwable ex) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class BatchFuture<T> extends ReceiveFuture<List<Message<T>>> {
        private final int maxMessages;

        BatchFuture(int maxMessages) {
            this.maxMessages = maxMessages;
        }
    }
}
