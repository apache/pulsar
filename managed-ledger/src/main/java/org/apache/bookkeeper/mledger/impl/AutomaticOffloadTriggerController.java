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

import java.time.Duration;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.common.util.Backoff;

/**
 * Coalesces repeated automatic offload triggers into at most one active run and one follow-up run.
 */
final class AutomaticOffloadTriggerController {
    private enum State { IDLE, RUNNING, PENDING, BACKING_OFF, CLOSED }

    private State state = State.IDLE;
    private Backoff backoff;
    private ScheduledFuture<?> retry;

    synchronized boolean requestRun() {
        if (state == State.IDLE) {
            state = State.RUNNING;
            return true;
        }
        if (state == State.RUNNING) {
            state = State.PENDING;
        }
        return false;
    }

    synchronized boolean completeRun() {
        if (state == State.PENDING) {
            state = State.RUNNING;
            return true;
        }
        if (state == State.RUNNING) {
            state = State.IDLE;
        }
        backoff = null;
        return false;
    }

    /** The delayed scan also serves all triggers received before it starts. */
    synchronized void backOff(ScheduledExecutorService scheduler, Runnable startRun) {
        if (state == State.CLOSED) {
            return;
        }
        if (backoff == null) {
            backoff = Backoff.builder().initialDelay(Duration.ofSeconds(5)).maxBackoff(Duration.ofMinutes(10)).build();
        }
        // The client backoff applies jitter even at the bounds.
        long delay = Math.max(backoff.getInitial().toMillis(),
                Math.min(backoff.getMax().toMillis(), backoff.next().toMillis()));
        state = State.BACKING_OFF;
        try {
            retry = scheduler.schedule(() -> {
                synchronized (this) {
                    if (state != State.BACKING_OFF) {
                        return;
                    }
                    state = State.RUNNING;
                    retry = null;
                }
                startRun.run();
            }, delay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            state = State.IDLE;
            throw e;
        }
    }

    synchronized void resetBackoff() {
        backoff = null;
    }

    synchronized void close() {
        state = State.CLOSED;
        if (retry != null) {
            retry.cancel(false);
            retry = null;
        }
    }
}
