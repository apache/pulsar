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
package org.apache.pulsar.tests.performance.tools;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Lets an application's callbacks record what they receive until the application takes its results: a client can still
 * call a listener with a message that it had queued after its consumer is closed. Each callback passes the gate with
 * {@link #enter()} and calls {@link #exit()} when it has recorded the message.
 */
final class ReceiptGate {
    private final AtomicInteger inFlight = new AtomicInteger();
    private volatile boolean closed;

    /** Returns whether the callback may record its message; if not, it returns without calling {@link #exit()}. */
    boolean enter() {
        // Counted before the check: close() sees either this callback, or this callback sees that the gate is closed
        inFlight.incrementAndGet();
        if (closed) {
            inFlight.decrementAndGet();
            return false;
        }
        return true;
    }

    void exit() {
        inFlight.decrementAndGet();
    }

    /** Waits until no callback is recording a message, and returns whether that was so within the time. */
    boolean awaitIdle(long timeoutMillis) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (inFlight.get() > 0) {
            if (System.nanoTime() - deadline >= 0) {
                return false;
            }
            Thread.sleep(1);
        }
        return true;
    }

    /** Lets no further callback in, without waiting for those that are recording. */
    void stop() {
        closed = true;
    }

    /**
     * Lets no further callback in and waits for those that are recording, so that nothing is recorded afterwards. An
     * interruption doesn't shorten the wait, since the caller closes what the callbacks use next; it is thrown then.
     */
    void close(long timeoutMillis) throws InterruptedException, TimeoutException {
        stop();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        InterruptedException interruption = null;
        boolean idle = false;
        while (!idle) {
            long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
            try {
                idle = awaitIdle(Math.max(0, remaining));
                if (!idle) {
                    break;
                }
            } catch (InterruptedException e) {
                interruption = e;
            }
        }
        if (interruption != null) {
            throw interruption;
        }
        if (!idle) {
            throw new TimeoutException(inFlight.get() + " message listeners didn't return within " + timeoutMillis
                    + " ms, so that the application's results may change after they are written");
        }
    }

    /** As {@link #close}, without holding up the caller. */
    CompletableFuture<Void> closeAsync(long timeoutMillis) {
        stop();
        if (inFlight.get() == 0) {
            return CompletableFuture.completedFuture(null);
        }
        return CompletableFuture.runAsync(() -> {
            try {
                close(timeoutMillis);
            } catch (InterruptedException | TimeoutException e) {
                throw new CompletionException(e);
            }
        });
    }
}
