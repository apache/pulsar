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
package org.apache.pulsar.metadata.coordination.impl;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import lombok.CustomLog;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.pulsar.common.util.Backoff;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataSerde;
import org.apache.pulsar.metadata.api.MetadataStoreException.BadVersionException;
import org.apache.pulsar.metadata.api.MetadataStoreException.LockBusyException;
import org.apache.pulsar.metadata.api.MetadataStoreException.NotFoundException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.coordination.ResourceLock;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;

@CustomLog
public class ResourceLockImpl<T> implements ResourceLock<T> {

    private final MetadataStoreExtended store;
    private final MetadataSerde<T> serde;
    private final String path;

    private volatile T value;
    private long version;
    private final CompletableFuture<Void> expiredFuture;
    private boolean revalidateAfterReconnection = false;
    private final Backoff backoff;
    private final FutureUtil.Sequencer<Void> sequencer;
    private final ScheduledExecutorService executor;
    private ScheduledFuture<?> revalidateTask;

    private enum State {
        Init,
        Valid,
        Releasing,
        Released,
    }

    private State state;

    ResourceLockImpl(MetadataStoreExtended store, MetadataSerde<T> serde, String path,
                     ScheduledExecutorService executor) {
        this.store = store;
        this.serde = serde;
        this.path = path;
        this.version = -1;
        this.expiredFuture = new CompletableFuture<>();
        this.sequencer = FutureUtil.Sequencer.create();
        this.state = State.Init;
        this.executor = executor;
        this.backoff = Backoff.create();
    }

    @Override
    public synchronized T getValue() {
        return value;
    }

    @Override
    public synchronized CompletableFuture<Void> updateValue(T newValue) {
        // If there is an operation in progress, we're going to let it complete before attempting to
        // update the value
        return sequencer.sequential(() -> {
            synchronized (ResourceLockImpl.this) {
                if (state != State.Valid) {
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("Lock was not in valid state: " + state));
                }

                return acquire(newValue);
            }
        });
    }

    @Override
    public synchronized CompletableFuture<Void> release() {
        if (state == State.Released) {
            return CompletableFuture.completedFuture(null);
        }

        state = State.Releasing;
        if (revalidateTask != null) {
            revalidateTask.cancel(true);
        }

        // Delete after the update or revalidation in flight completes: the store may have applied it already, and
        // the delete has to expect the version it produced.
        return sequencer.sequential(() -> {
            synchronized (ResourceLockImpl.this) {
                if (state == State.Released) {
                    return CompletableFuture.completedFuture(null);
                }
                // The operation that completed may have marked the lock valid again
                state = State.Releasing;
                return deleteLock();
            }
        });
    }

    private CompletableFuture<Void> deleteLock() {
        CompletableFuture<Void> result = new CompletableFuture<>();
        long expectedVersion = version;

        // Only delete the node if it is still ours. If our session expired, the node we created is already gone, and
        // the node at the path, if any, belongs to another session. The version can't tell them apart, because
        // ZooKeeper restarts the versions when a node is created again. That also means that the delete is not safe
        // against a node that is replaced after this read.
        store.get(path)
                .thenCompose(optGetResult -> {
                    if (optGetResult.isEmpty() || !optGetResult.get().getStat().isCreatedBySelf()) {
                        log.debug().attr("path", path).log("The lock to release is not held by this session anymore");
                        return CompletableFuture.completedFuture(null);
                    }
                    return store.delete(path, Optional.of(expectedVersion));
                })
                .thenRun(() -> {
                    synchronized (ResourceLockImpl.this) {
                        state = State.Released;
                    }
                    expiredFuture.complete(null);
                    result.complete(null);
                }).exceptionally(ex -> {
                    if (FutureUtil.unwrapCompletionException(ex) instanceof NotFoundException) {
                        // The lock is not there on release. We can anyway proceed
                        synchronized (ResourceLockImpl.this) {
                            state = State.Released;
                        }
                        expiredFuture.complete(null);
                        result.complete(null);
                    } else {
                        result.completeExceptionally(ex);
                    }
                    return null;
                });

        return result;
    }

    @Override
    public CompletableFuture<Void> getLockExpiredFuture() {
        return expiredFuture;
    }

    @Override
    public String getPath() {
        return path;
    }

    @Override
    public int hashCode() {
        return path.hashCode();
    }

    synchronized CompletableFuture<Void> acquire(T newValue) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        acquireWithNoRevalidation(newValue, false)
                .thenRun(() -> result.complete(null))
                .exceptionally(ex -> {
                    if (FutureUtil.unwrapCompletionException(ex) instanceof LockBusyException) {
                        revalidate(newValue)
                                .thenAccept(__ -> result.complete(null))
                                .exceptionally(ex1 -> {
                                   result.completeExceptionally(ex1);
                                   return null;
                                });
                    } else {
                        result.completeExceptionally(ex);
                    }
                    return null;
                });

        return result;
    }

    // Simple operation of acquiring the lock with no retries, or checking for the lock content. With keepOwnNode, a
    // conflict with the node that this operation itself has created counts as success
    private CompletableFuture<Void> acquireWithNoRevalidation(T newValue, boolean keepOwnNode) {
        log.debug().attr("newValue", newValue).attr("version", version).log("acquireWithNoRevalidation");
        byte[] payload;
        try {
            payload = serde.serialize(path, newValue);
        } catch (Throwable t) {
            return FutureUtils.exception(t);
        }

        CompletableFuture<Void> result = new CompletableFuture<>();
        store.put(path, payload, Optional.of(version), EnumSet.of(CreateOption.Ephemeral))
                .exceptionallyCompose(ex -> keepOwnNode ? findOwnNode(payload, ex)
                        : CompletableFuture.failedFuture(ex))
                .thenAccept(stat -> {
                    synchronized (ResourceLockImpl.this) {
                        state = State.Valid;
                        version = stat.getVersion();
                        value = newValue;
                    }
                    log.info().attr("path", path).log("Acquired resource lock");
                    result.complete(null);
                }).exceptionally(ex -> {
            if (FutureUtil.unwrapCompletionException(ex) instanceof BadVersionException) {
                result.completeExceptionally(
                        new LockBusyException("Resource at " + path + " is already locked"));
            } else {
                result.completeExceptionally(ex);
            }
            return null;
        });

        return result;
    }

    /**
     * Returns the node that a create conflicted with if the same create has made it, and fails with the conflict
     * otherwise. The store sends an operation again when the connection drops before the reply arrives, so a create
     * that was already applied can fail with a conflict. The content is compared as written, because not all lock
     * values implement equals().
     */
    private CompletableFuture<Stat> findOwnNode(byte[] payload, Throwable error) {
        if (!(FutureUtil.unwrapCompletionException(error) instanceof BadVersionException)) {
            return CompletableFuture.failedFuture(error);
        }
        return store.get(path).thenApply(optGetResult -> optGetResult
                .filter(res -> res.getStat().isEphemeral() && res.getStat().isCreatedBySelf()
                        && Arrays.equals(payload, res.getValue()))
                .map(GetResult::getStat)
                .orElseThrow(() -> FutureUtil.wrapToCompletionException(error)));
    }

    synchronized void lockWasInvalidated() {
        log.info().attr("path", path).attr("state", state).log("Lock on resource was invalidated");
        silentRevalidateOnce();
    }

    @Override
    public synchronized CompletableFuture<Void> validate() {
        return sequencer.sequential(this::validateOnce);
    }

    private synchronized CompletableFuture<Void> validateOnce() {
        if (state != State.Valid && state != State.Releasing) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Lock was not in valid state: " + state));
        }
        return store.sync(path).thenCompose(__ -> revalidateAfterSync()).whenComplete((__, error) -> {
            if (error != null) {
                Throwable cause = FutureUtil.unwrapCompletionException(error);
                if (cause instanceof BadVersionException || cause instanceof LockBusyException) {
                    synchronized (ResourceLockImpl.this) {
                        // Expire before the sequencer hands the queue to an update, revalidation or release.
                        // The normal expiry callbacks also remove this instance from the lock manager.
                        log.warn().attr("path", path).exceptionMessage(cause)
                                .log("Failed to revalidate the lock. Marked as expired.");
                        state = State.Released;
                        expiredFuture.complete(null);
                    }
                }
            }
        });
    }

    private synchronized CompletableFuture<Void> revalidateAfterSync() {
        if (state != State.Releasing) {
            return revalidate(value);
        }
        // release() started while this validation was queued or syncing, and its queued delete still expects this
        // handle's version. Only check for another session's lease, so that the handle expires and the delete
        // skips that lease. A lock that is being released is never re-acquired.
        return checkForeignOwnerWhileReleasing(value);
    }

    private CompletableFuture<Void> checkForeignOwnerWhileReleasing(T expectedValue) {
        return store.get(path).thenCompose(optGetResult -> {
            if (optGetResult.isPresent()) {
                GetResult res = optGetResult.get();
                if (!res.getStat().isEphemeral()) {
                    return FutureUtils.exception(
                            new LockBusyException("Path " + path + " is already created as non-ephemeral"));
                }
                if (!res.getStat().isCreatedBySelf()) {
                    T existingValue;
                    try {
                        existingValue = serde.deserialize(path, res.getValue(), res.getStat());
                    } catch (Throwable t) {
                        return FutureUtils.exception(t);
                    }
                    if (!expectedValue.equals(existingValue)) {
                        return FutureUtils.exception(
                                new LockBusyException("Resource at " + path + " is already locked"));
                    }
                }
            }
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Lock was not in valid state: " + State.Releasing));
        });
    }

    synchronized CompletableFuture<Void> revalidateIfNeededAfterReconnection() {
        if (revalidateAfterReconnection) {
            revalidateAfterReconnection = false;
            log.warn().attr("path", path).log("Revalidate lock after reconnection");
            return silentRevalidateOnce();
        } else {
            return CompletableFuture.completedFuture(null);
        }
    }

    /**
     * Revalidate the distributed lock if it is not released.
     * This method is thread-safe and it will perform multiple re-validation operations in turn.
     */
    synchronized CompletableFuture<Void> silentRevalidateOnce() {
        if (state != State.Valid) {
            return CompletableFuture.completedFuture(null);
        }

        return validate()
                .thenRun(() -> {
                    log.info().attr("path", path).log("Successfully revalidated the lock");
                    backoff.reset();
                })
                .exceptionally(ex -> {
                    synchronized (ResourceLockImpl.this) {
                        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                        if (realCause instanceof BadVersionException || realCause instanceof LockBusyException) {
                            // validate() expired the lock before completing its sequenced operation.
                            return null;
                        } else if (state == State.Valid) {
                            // We failed to revalidate the lock due to connectivity issue
                            // Continue assuming we hold the lock, until we can revalidate it, either
                            // on Reconnected or SessionReestablished events.
                            revalidateAfterReconnection = true;

                            long delayMillis = backoff.next().toMillis();
                            log.warn().attr("path", path).exceptionMessage(realCause)
                                    .attr("retryInSeconds", delayMillis / 1000.0)
                                    .log("Failed to revalidate the lock. Retrying.");
                            revalidateTask =
                                    executor.schedule(this::silentRevalidateOnce, delayMillis, TimeUnit.MILLISECONDS);
                        }
                    }
                    return null;
                });
    }

    private synchronized CompletableFuture<Void> revalidate(T newValue) {
        // Since the distributed lock has been expired, we don't need to revalidate it.
        if (state != State.Valid && state != State.Init) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Lock was not in valid state: " + state));
        }
        log.debug().attr("newValue", newValue).attr("version", version).log("doRevalidate");
        return store.get(path)
                .thenCompose(optGetResult -> {
                    if (!optGetResult.isPresent()) {
                        // The lock just disappeared, try to acquire it again
                        // Reset the expectation on the version
                        setVersion(-1L);
                        return acquireWithNoRevalidation(newValue, true)
                                .thenRun(() -> log.info().attr("path", path)
                                        .log("Successfully re-acquired missing lock"));
                    }

                    GetResult res = optGetResult.get();
                    if (!res.getStat().isEphemeral()) {
                        return FutureUtils.exception(
                                new LockBusyException(
                                        "Path " + path + " is already created as non-ephemeral"));
                    }

                    T existingValue;
                    try {
                        existingValue = serde.deserialize(path, res.getValue(), res.getStat());
                    } catch (Throwable t) {
                        return FutureUtils.exception(t);
                    }

                    synchronized (ResourceLockImpl.this) {
                        if (!newValue.equals(existingValue) && !res.getStat().isCreatedBySelf()) {
                            // Another session holds the lock. Report it even if release started, so that a
                            // validation in flight expires this handle before release can delete that lock.
                            return FutureUtils.exception(
                                    new LockBusyException("Resource at " + path + " is already locked"));
                        }
                        if (state != State.Valid && state != State.Init) {
                            // The metadata read may finish after release started. In particular,
                            // recognizing our old session's value must not revive a released lock.
                            return CompletableFuture.failedFuture(
                                    new IllegalStateException("Lock was not in valid state: " + state));
                        }
                        if (newValue.equals(existingValue)) {
                            // The lock value is still the same, that means that we're the
                            // logical "owners" of the lock.

                            if (res.getStat().isCreatedBySelf()) {
                                // If the new lock belongs to the same session, there's no
                                // need to recreate it. A fresh local handle still starts in Init.
                                state = State.Valid;
                                version = res.getStat().getVersion();
                                value = newValue;
                                return CompletableFuture.completedFuture(null);
                            } else {
                                // The lock needs to get recreated since it belong to an earlier
                                // session which maybe expiring soon
                                log.info().attr("path", path).log("Deleting stale lock");
                                return store.delete(path, Optional.of(res.getStat().getVersion()))
                                        .thenRun(() ->
                                            // Reset the expectation that the key is not there anymore
                                            setVersion(-1L)
                                        )
                                        .thenCompose(__ -> acquireWithNoRevalidation(newValue, true))
                                        .thenRun(() -> log.info().attr("path", path)
                                                .log("Successfully re-acquired stale lock"));
                            }
                        }

                        // At this point our session holds the lock with a value different to what we
                        // expect, so we can recreate it.
                        return store.delete(path, Optional.of(res.getStat().getVersion()))
                                .thenRun(() ->
                                    // Reset the expectation that the key is not there anymore
                                    setVersion(-1L)
                                )
                                .thenCompose(__ -> acquireWithNoRevalidation(newValue, true))
                                .thenRun(() -> log.info().attr("path", path).log("Successfully re-acquired lock"));
                    }
                });
    }

    private synchronized void setVersion(long version) {
        this.version = version;
    }
}
