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
package org.apache.pulsar.client.impl;

import com.google.common.util.concurrent.Uninterruptibles;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.common.util.ExceptionHandler;

/** Coordinates dequeueing and blocking interruption. Async completion follows CompletableFuture semantics. */
final class ReaderBatchReceiveFuture<T> extends CompletableFuture<Messages<T>> {
    private static final int PENDING = 0;
    private static final int ASSEMBLING = 1;
    private static final int INTERRUPTED = 2;

    private final AtomicInteger delivery = new AtomicInteger(PENDING);

    static <T> ReaderBatchReceiveFuture<T> start(ConsumerBase<T> consumer) {
        ReaderBatchReceiveFuture<T> future = new ReaderBatchReceiveFuture<>();
        consumer.receiveReaderBatch(future);
        return future;
    }

    Messages<T> awaitResult() throws PulsarClientException {
        try {
            try {
                return get();
            } catch (InterruptedException e) {
                if (delivery.compareAndSet(PENDING, INTERRUPTED)) {
                    cancel(false);
                    throw e;
                }
                // Assembly already started. Wait for its result and preserve interruption.
                Thread.currentThread().interrupt();
                return Uninterruptibles.getUninterruptibly(this);
            }
        } catch (InterruptedException | ExecutionException e) {
            ExceptionHandler.handleInterruptedException(e);
            throw PulsarClientException.unwrap(e);
        }
    }

    boolean claimDelivery() {
        return delivery.compareAndSet(PENDING, ASSEMBLING) && !isDone();
    }
}
