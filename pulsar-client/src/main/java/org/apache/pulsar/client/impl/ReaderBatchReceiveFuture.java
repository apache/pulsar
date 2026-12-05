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
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.pulsar.client.api.Messages;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.common.util.ExceptionHandler;

/** Coordinates Reader cancellation and timeout with the consumer's claim before dequeuing a batch. */
final class ReaderBatchReceiveFuture<T> extends CompletableFuture<Messages<T>> {
    private final AtomicBoolean claimed = new AtomicBoolean();
    private final AtomicReference<Runnable> pendingRemoval = new AtomicReference<>();
    // Only the thread that claims the request uses this action.
    private Consumer<Messages<T>> acknowledge;

    private ReaderBatchReceiveFuture(Consumer<Messages<T>> acknowledge) {
        this.acknowledge = acknowledge;
    }

    static <T> ReaderBatchReceiveFuture<T> start(ConsumerBase<T> consumer, Consumer<Messages<T>> acknowledge) {
        ReaderBatchReceiveFuture<T> future = new ReaderBatchReceiveFuture<>(acknowledge);
        consumer.receiveReaderBatch(future);
        return future;
    }

    Messages<T> awaitResult() throws PulsarClientException {
        try {
            try {
                return get();
            } catch (InterruptedException e) {
                if (cancel(false)) {
                    throw e;
                }
                // Delivery already claimed the request. Wait for its result and preserve interruption.
                Thread.currentThread().interrupt();
                return Uninterruptibles.getUninterruptibly(this);
            }
        } catch (InterruptedException | ExecutionException e) {
            ExceptionHandler.handleInterruptedException(e);
            throw PulsarClientException.unwrap(e);
        }
    }

    private boolean tryClaim() {
        return !isDone() && claimed.compareAndSet(false, true);
    }

    boolean claimDelivery() {
        if (!tryClaim()) {
            return false;
        }
        // The delivering executor has already removed the queue entry.
        clearPendingRemoval();
        return true;
    }

    void setPendingRemoval(Runnable remove) {
        pendingRemoval.set(remove);
        if (claimed.get()) {
            removePendingRequest();
        }
    }

    void clearPendingRemoval() {
        pendingRemoval.set(null);
    }

    private void removePendingRequest() {
        Runnable remove = pendingRemoval.getAndSet(null);
        if (remove != null) {
            remove.run();
        }
    }

    private boolean claimPendingRequest() {
        if (!tryClaim()) {
            return false;
        }
        acknowledge = null;
        removePendingRequest();
        return true;
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
        return claimPendingRequest() ? super.cancel(mayInterruptIfRunning) : isCancelled();
    }

    @Override
    public boolean completeExceptionally(Throwable error) {
        // CompletableFuture.orTimeout calls this when the caller's timer expires.
        Objects.requireNonNull(error);
        return claimPendingRequest() && super.completeExceptionally(error);
    }

    @Override
    public boolean complete(Messages<T> messages) {
        return claimPendingRequest() && super.complete(messages);
    }

    void deliver(Messages<T> messages) {
        Consumer<Messages<T>> action = acknowledge;
        acknowledge = null;
        action.accept(messages);
        super.complete(messages);
    }

    void failDelivery(Throwable error) {
        acknowledge = null;
        super.completeExceptionally(error);
    }
}
