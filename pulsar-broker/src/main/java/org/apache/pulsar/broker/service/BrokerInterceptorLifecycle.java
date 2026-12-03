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
package org.apache.pulsar.broker.service;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;

/**
 * State machine pairing {@code BrokerInterceptor} created/closed callbacks for a {@link Producer} or {@link Consumer}.
 * The state is a single {@code volatile int} field on the entity, updated through a static
 * {@link AtomicIntegerFieldUpdater}.
 *
 * <pre>
 * NEW ──startCreate──▶ CREATING ──finishCreate──▶ CREATED ──claimClose──▶ CLOSED
 *  │                      │ claimClose sets CLOSE_REQUESTED;
 *  │                      │ finishCreate then reports it so the caller delivers the close
 *  └──claimClose (closed before create: the create callback is skipped)──▶ CLOSED
 * </pre>
 */
final class BrokerInterceptorLifecycle {
    static final int NEW = 0;
    static final int CREATING = 1;
    static final int CREATED = 2;
    static final int CLOSED = 3;
    /** Set on CREATING when a close arrives while the create callback is scheduled or running. */
    static final int CLOSE_REQUESTED = 4;

    private BrokerInterceptorLifecycle() {
    }

    /**
     * Sets the created bit for interceptor {@code index} (at least {@link Long#SIZE}) in the overflow words, which
     * hold the bits beyond the entity's {@code long} mask. Allocates or grows the array as needed, so entities pay for
     * it only when more than 64 interceptors are configured.
     *
     * @return the overflow array to store back on the entity
     */
    static long[] setOverflowBit(long[] overflow, int index) {
        int bit = index - Long.SIZE;
        int word = bit / Long.SIZE;
        if (overflow == null) {
            overflow = new long[word + 1];
        } else if (overflow.length <= word) {
            overflow = Arrays.copyOf(overflow, word + 1);
        }
        overflow[word] |= 1L << (bit % Long.SIZE);
        return overflow;
    }

    /** Whether the created bit for interceptor {@code index} is set in the entity's mask or overflow words. */
    static boolean isCreatedBitSet(long mask, long[] overflow, int index) {
        if (index < Long.SIZE) {
            return (mask & (1L << index)) != 0;
        }
        if (overflow == null) {
            return false;
        }
        int bit = index - Long.SIZE;
        int word = bit / Long.SIZE;
        return word < overflow.length && (overflow[word] & (1L << (bit % Long.SIZE))) != 0;
    }

    /** NEW → CREATING. False if the create callback was already scheduled or the entity closed first. */
    static <T> boolean startCreate(AtomicIntegerFieldUpdater<T> updater, T entity) {
        return updater.compareAndSet(entity, NEW, CREATING);
    }

    /**
     * CREATING → CREATED, after the create callback ran (whether or not it succeeded).
     *
     * @return true if a close was requested meanwhile; the caller must then deliver the close
     */
    static <T> boolean finishCreate(AtomicIntegerFieldUpdater<T> updater, T entity) {
        return (updater.getAndSet(entity, CREATED) & CLOSE_REQUESTED) != 0;
    }

    /**
     * Claims the close callback.
     *
     * @return true exactly once, if the create callback already ran; otherwise records the close (deferring it while
     *         CREATING, or moving NEW straight to CLOSED) and returns false
     */
    static <T> boolean claimClose(AtomicIntegerFieldUpdater<T> updater, T entity) {
        while (true) {
            int state = updater.get(entity);
            switch (state) {
                case NEW:
                    if (updater.compareAndSet(entity, NEW, CLOSED)) {
                        return false;
                    }
                    break;
                case CREATING:
                    if (updater.compareAndSet(entity, CREATING, CREATING | CLOSE_REQUESTED)) {
                        return false;
                    }
                    break;
                case CREATED:
                    if (updater.compareAndSet(entity, CREATED, CLOSED)) {
                        return true;
                    }
                    break;
                default:
                    // CLOSED, or a close is already pending on CREATING
                    return false;
            }
        }
    }
}
