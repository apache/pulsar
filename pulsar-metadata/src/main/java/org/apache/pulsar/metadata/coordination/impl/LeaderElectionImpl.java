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

import com.fasterxml.jackson.databind.type.TypeFactory;
import com.google.common.annotations.VisibleForTesting;
import java.time.Duration;
import java.util.EnumSet;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataSerde;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreException.AlreadyClosedException;
import org.apache.pulsar.metadata.api.MetadataStoreException.BadVersionException;
import org.apache.pulsar.metadata.api.MetadataStoreException.NotFoundException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.coordination.LeaderElection;
import org.apache.pulsar.metadata.api.coordination.LeaderElectionState;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.cache.impl.JSONMetadataSerdeSimpleType;

@CustomLog
class LeaderElectionImpl<T> implements LeaderElection<T> {
    // Dispatches the store notifications and session events to this election while it's not closed
    private final CoordinationServiceImpl coordinationService;
    private final String path;
    private final MetadataSerde<T> serde;
    private final MetadataStoreExtended store;
    private final Consumer<LeaderElectionState> stateChangesListener;

    private LeaderElectionState leaderElectionState;
    private Optional<T> proposedValue;

    // The leader value as known by the election cycle (the leader can only change through an
    // election cycle). Pending while no leader is known — election in progress or the leader node
    // deleted — and completed with the leader value once the election settles. Readers of
    // getLeaderValue() wait on it (bounded by leaderElectionCompletionTimeoutSeconds);
    // getLeaderValueIfPresent() takes a non-blocking snapshot of it.
    private CompletableFuture<Optional<T>> currentLeaderFuture = new CompletableFuture<>();

    private final ScheduledExecutorService executor;
    private final FutureUtil.Sequencer<Void> sequencer;
    // The scheduled retry of a failed election cycle, if any. Once the election settles, a newer session event arrives
    // or the election is closed, the retry is cancelled, and the generation stops one already queued on the sequencer.
    private long electionRetryGeneration;
    private ScheduledFuture<?> electionRetry;
    // Whether a failure was logged since the last cancellation: the failures of the retries are only logged at debug
    private boolean electionFailureLogged;

    private enum InternalState {
        Init, ElectionInProgress, LeaderIsPresent, Closed
    }

    private InternalState internalState;

    // Counts the deletions of the lock this election was notified of. A deletion can be notified before the result of
    // a read or a write of the lock that came before it (Oxia delivers them on different threads), so an election
    // cycle that sees the count change while it reads or writes the lock reads it again instead of settling on what
    // may be gone.
    private long lockDeletions;

    // Whether the election may hold the lock although it doesn't lead: an election cycle took the lock, but a
    // deletion of the lock was notified meanwhile, which may be of an older lock, so the cycle reads the lock again.
    // Until a cycle settles the election, closing it releases the lock if it's still the election's, as when it leads.
    private boolean holdsLockProvisionally;

    private static final int LEADER_ELECTION_RETRY_DELAY_SECONDS = 5;

    // Upper bound for getLeaderValue() waiting on an election that never settles, aligned with the
    // default metadata-store operation timeout (the broker's metadataStoreOperationTimeoutSeconds).
    private volatile int leaderElectionCompletionTimeoutSeconds = 30;

    @VisibleForTesting
    void setLeaderElectionCompletionTimeoutSeconds(int leaderElectionCompletionTimeoutSeconds) {
        this.leaderElectionCompletionTimeoutSeconds = leaderElectionCompletionTimeoutSeconds;
    }

    LeaderElectionImpl(CoordinationServiceImpl coordinationService, MetadataStoreExtended store, Class<T> clazz,
            String path, Consumer<LeaderElectionState> stateChangesListener,
                       ScheduledExecutorService executor) {
        this.coordinationService = coordinationService;
        this.path = path;
        this.serde = new JSONMetadataSerdeSimpleType<>(TypeFactory.defaultInstance().constructSimpleType(clazz, null));
        this.store = store;
        this.leaderElectionState = LeaderElectionState.NoLeader;
        this.internalState = InternalState.Init;
        this.stateChangesListener = stateChangesListener;
        this.executor = executor;
        this.sequencer = FutureUtil.Sequencer.create();
    }

    /**
     * Record the leader value determined by the election cycle, waking up any getLeaderValue()
     * callers waiting for the election to settle.
     */
    private synchronized void leaderKnown(Optional<T> leaderValue) {
        if (currentLeaderFuture.isDone()) {
            currentLeaderFuture = CompletableFuture.completedFuture(leaderValue);
        } else {
            currentLeaderFuture.complete(leaderValue);
        }
    }

    /**
     * Mark the leader as unknown (the leader node was deleted) so getLeaderValue() callers wait for
     * the next election cycle to settle instead of observing a stale value.
     */
    private synchronized void leaderUnknown() {
        if (currentLeaderFuture.isDone()) {
            currentLeaderFuture = new CompletableFuture<>();
        }
    }

    @Override
    public synchronized CompletableFuture<LeaderElectionState> elect(T proposedValue) {
        if (internalState == InternalState.Closed) {
            // Reopened after close() (e.g. the broker's LeaderElectionService is close()d and then
            // start()ed again): reset so a fresh election cycle runs and readers wait for it.
            if (!coordinationService.readdLeaderElection(path, this)) {
                // Both elections would compete for the same lock: the new one keeps the path
                return FutureUtil.failedFuture(new AlreadyClosedException(
                        "The leader election was closed and a new one was created on " + path));
            }
            internalState = InternalState.Init;
            leaderElectionState = LeaderElectionState.NoLeader;
            currentLeaderFuture = new CompletableFuture<>();
        }
        if (leaderElectionState != LeaderElectionState.NoLeader) {
            return CompletableFuture.completedFuture(leaderElectionState);
        }

        this.proposedValue = Optional.of(proposedValue);
        return electWithRetry();
    }

    /**
     * Run an election cycle, and if it fails and leaves the election unsettled, retry it until the election settles or
     * is closed. An unsettled election ignores the notifications, so nothing else would continue it.
     *
     * @return the result of this cycle, without its retries
     */
    private synchronized CompletableFuture<LeaderElectionState> electWithRetry() {
        CompletableFuture<LeaderElectionState> result = FutureUtil.supplySafely(this::elect);
        result.whenComplete((state, ex) -> {
            if (ex != null) {
                scheduleElectionRetry(ex);
            }
        });
        return result;
    }

    private synchronized void scheduleElectionRetry(Throwable ex) {
        // Cycles can overlap, such as a retry and the one of a caller that elects again. What matters is whether the
        // election is left unsettled, not which cycle failed.
        if (internalState != InternalState.ElectionInProgress || electionRetry != null) {
            return;
        }
        if (electionFailureLogged) {
            log.debug().attr("path", path).exception(ex).log("Leader election has failed again, retrying");
        } else {
            log.warn().attr("path", path).exception(ex).log("Leader election has failed, retrying");
            electionFailureLogged = true;
        }
        long generation = electionRetryGeneration;
        electionRetry = executor.schedule(() -> submitElectionTask(() -> retryElection(generation)),
                LEADER_ELECTION_RETRY_DELAY_SECONDS, TimeUnit.SECONDS);
    }

    private synchronized CompletableFuture<Void> retryElection(long generation) {
        if (generation != electionRetryGeneration) {
            return CompletableFuture.completedFuture(null);
        }
        electionRetry = null;
        return resyncLeadership();
    }

    private void cancelElectionRetry() {
        electionRetryGeneration++;
        electionFailureLogged = false;
        if (electionRetry != null) {
            electionRetry.cancel(false);
            electionRetry = null;
        }
    }

    private synchronized CompletableFuture<LeaderElectionState> elect() {
        if (internalState == InternalState.Closed) {
            // Closed while a retry or a revalidation was pending: only elect(T) re-opens the election
            return FutureUtil.failedFuture(new AlreadyClosedException("The leader election was already closed"));
        }
        // First check if there's already a leader elected
        internalState = InternalState.ElectionInProgress;
        long lockDeletionsBeforeRead = lockDeletions;
        return store.get(path).thenCompose(optLock -> {
            if (optLock.isPresent()) {
                return handleExistingLeaderValue(optLock.get(), lockDeletionsBeforeRead);
            } else {
                return tryToBecomeLeader();
            }
        });
    }

    private synchronized CompletableFuture<LeaderElectionState> handleExistingLeaderValue(GetResult res,
            long lockDeletionsBeforeRead) {
        if (internalState == InternalState.Closed) {
            // Closed while the lock was being read: the value read must not bring the election back, nor make it
            // delete the lock
            return FutureUtil.failedFuture(new AlreadyClosedException("The leader election was already closed"));
        }
        if (lockDeletions != lockDeletionsBeforeRead) {
            // The lock may have been deleted after it was read: the leader it names may be gone
            log.debug().attr("path", path)
                    .log("A deletion of the lock was notified while reading it. Reading it again.");
            return elect();
        }
        T existingValue;
        try {
            existingValue = serde.deserialize(path, res.getValue(), res.getStat());
        } catch (Throwable t) {
            return FutureUtils.exception(t);
        }

        T value = proposedValue.orElse(null);
        if (existingValue.equals(value)) {
            // If the value is the same as our proposed value, it means this instance was the leader at some
            // point before. The existing value can either be for this same session or for a previous one.
            if (res.getStat().isCreatedBySelf()) {
                log.info().attr("value", existingValue).attr("path", path).attr("stat", res.getStat())
                        .log("Keeping the existing value as it's from the same session");
                // The value is still valid because it was created in the same session
                leaderKnown(Optional.of(existingValue));
                changeState(LeaderElectionState.Leading);
                return CompletableFuture.completedFuture(LeaderElectionState.Leading);
            } else {
                log.info().attr("value", existingValue).attr("path", path)
                        .attr("stat", res.getStat())
                        .log("Conditionally deleting existing equals value"
                                + " because it's not created in the current session");
                // Since the value was created in a different session, it might be expiring. We need to delete it
                // and try the election again.
                return store.delete(path, Optional.of(res.getStat().getVersion()))
                        .thenCompose(__ -> tryToBecomeLeader());
            }
        } else if (res.getStat().isCreatedBySelf()) {
            log.warn().attr("existingValue", existingValue).attr("path", path).attr("proposedValue", value)
                    .log("Conditionally deleting existing value because it's different from the proposed value."
                            + " This is unexpected since it was created within the same session."
                            + " In tests this could happen because of an invalid shared session id when using mocks.");
            // The existing value is different but was created from the same session
            return store.delete(path, Optional.of(res.getStat().getVersion()))
                    .thenCompose(__ -> tryToBecomeLeader());
        }

        // If the existing value is different, it means there's already another leader
        leaderKnown(Optional.of(existingValue));
        changeState(LeaderElectionState.Following);
        return CompletableFuture.completedFuture(LeaderElectionState.Following);
    }

    private synchronized void changeState(LeaderElectionState les) {
        internalState = InternalState.LeaderIsPresent;
        holdsLockProvisionally = false;
        cancelElectionRetry();
        if (this.leaderElectionState != les) {
            this.leaderElectionState = les;
            try {
                stateChangesListener.accept(leaderElectionState);
            } catch (Throwable t) {
                log.warn().exception(t).log("Exception in state change listener");
            }
        }
    }

    private synchronized CompletableFuture<LeaderElectionState> tryToBecomeLeader() {
        if (internalState == InternalState.Closed) {
            // Closed while the lock was read or deleted: don't take it. A close while the lock is written is
            // handled once the write completes.
            return FutureUtil.failedFuture(new AlreadyClosedException("The leader election was already closed"));
        }
        T value = proposedValue.get();
        byte[] payload;
        try {
            payload = serde.serialize(path, value);
        } catch (Throwable t) {
            return FutureUtils.exception(t);
        }

        CompletableFuture<LeaderElectionState> result = new CompletableFuture<>();
        long lockDeletionsBeforeWrite = lockDeletions;
        store.put(path, payload, Optional.of(-1L), EnumSet.of(CreateOption.Ephemeral))
                .thenAccept(stat -> {
                    synchronized (LeaderElectionImpl.this) {
                        if (internalState == InternalState.ElectionInProgress
                                && lockDeletions != lockDeletionsBeforeWrite) {
                            // The lock may have been deleted once written: read it again rather than lead without it.
                            // The lock may also still be there, if the deletion notified was of an older lock.
                            holdsLockProvisionally = true;
                            log.debug().attr("path", path).attr("value", value)
                                    .log("A deletion of the lock was notified while taking it. Reading it again.");
                            FutureUtil.completeAfter(result, elect());
                        } else if (internalState == InternalState.ElectionInProgress) {
                            log.info().attr("path", path).attr("value", value)
                                    .log("Acquired leadership");
                            internalState = InternalState.LeaderIsPresent;
                            holdsLockProvisionally = false;
                            cancelElectionRetry();
                            leaderKnown(Optional.of(value));
                            if (leaderElectionState != LeaderElectionState.Leading) {
                                leaderElectionState = LeaderElectionState.Leading;
                                try {
                                    stateChangesListener.accept(leaderElectionState);
                                } catch (Throwable t) {
                                    log.warn().exception(t).log("Exception in state change listener");
                                }
                            }
                            result.complete(leaderElectionState);
                        } else if (internalState == InternalState.LeaderIsPresent) {
                            // Another cycle of this election settled it meanwhile, such as a retry that read the
                            // lock written here: the election isn't closed, and it may lead with this very lock
                            result.complete(leaderElectionState);
                        } else {
                            log.info().attr("path", path).attr("value", value).attr("stat", stat)
                                    .log("Leadership was lost. Conditionally deleting entry.");
                            // LeaderElection was closed in between. Release the lock asynchronously
                            store.delete(path, Optional.of(stat.getVersion()))
                                    .thenRun(() -> result.completeExceptionally(
                                            new AlreadyClosedException("The leader election was already closed")))
                                    .exceptionally(ex -> {
                                        result.completeExceptionally(ex);
                                        return null;
                                    });
                        }
                    }
                }).exceptionally(ex -> {
                    if (FutureUtil.unwrapCompletionException(ex) instanceof BadVersionException) {
                        // There was a conflict between 2 participants trying to become leaders at same time. Retry
                        // to fetch info on new leader.
                        log.info().attr("path", path).attr("value", value)
                                .log("There was a conflict between 2 participants"
                                        + " trying to become leaders at the same time."
                                        + " Retrying.");
                        elect()
                            .thenAccept(lse -> result.complete(lse))
                            .exceptionally(ex2 -> {
                                result.completeExceptionally(ex2);
                                return null;
                            });
                    } else {
                        result.completeExceptionally(ex);
                    }
                    return null;
                });

        return result;
    }

    @Override
    public void close() throws Exception {
        try {
            asyncClose().join();
        } catch (CompletionException e) {
            throw MetadataStoreException.unwrap(e);
        }
    }

    @Override
    public synchronized CompletableFuture<Void> asyncClose() {
        if (internalState == InternalState.Closed) {
            return CompletableFuture.completedFuture(null);
        }

        internalState = InternalState.Closed;
        cancelElectionRetry();
        coordinationService.removeLeaderElection(path, this);
        // A closed election reports "no leader" rather than waiting or failing: callers like the
        // extensible load manager's handleNoChannelOwnerError() key off the resulting
        // "no channel owner" condition to restart the election.
        if (!currentLeaderFuture.isDone()) {
            currentLeaderFuture.complete(Optional.empty());
        }

        if (leaderElectionState != LeaderElectionState.Leading && !holdsLockProvisionally) {
            return CompletableFuture.completedFuture(null);
        }
        holdsLockProvisionally = false;

        // Only delete the leader node if it is still ours: if our session expired, the node we
        // created is already gone and the node at the path, if any, belongs to the participant
        // that won the re-election. An unconditional delete would remove that node and make the
        // new leader lose leadership for no reason.
        return store.get(path)
                .thenCompose(optRes -> {
                    if (optRes.isEmpty() || !optRes.get().getStat().isCreatedBySelf()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return store.delete(path, Optional.of(optRes.get().getStat().getVersion()))
                            .exceptionally(ex -> {
                                Throwable t = FutureUtil.unwrapCompletionException(ex);
                                if (t instanceof NotFoundException || t instanceof BadVersionException) {
                                    // A version check detects an in-place update. It does not close the
                                    // delete-and-recreate race for stores that reset versions on recreation
                                    // (ZooKeeper, LocalMemory, and RocksDB); stores such as Oxia assign a
                                    // new version to the recreated record.
                                    return null;
                                }
                                throw FutureUtil.wrapToCompletionException(ex);
                            });
                })
                .thenAccept(__ -> {
                            synchronized (LeaderElectionImpl.this) {
                                leaderElectionState = LeaderElectionState.NoLeader;
                                // Whether or not we deleted the node, a closed instance no longer observes
                                // elections; don't keep reporting ourselves as leader.
                                currentLeaderFuture = CompletableFuture.completedFuture(Optional.empty());
                            }
                        }
                );
    }

    @Override
    public synchronized LeaderElectionState getState() {
        return leaderElectionState;
    }

    @Override
    public CompletableFuture<Optional<T>> getLeaderValue() {
        CompletableFuture<Optional<T>> future;
        synchronized (this) {
            if (internalState == InternalState.Init) {
                // This instance never participated in the election (a pure observer, e.g.
                // BookKeeper's MetadataDrivers helpers querying the current auditor): there is no
                // local election cycle to wait for, so the store content is the authoritative
                // answer.
                return readLeaderValueFromStore();
            }
            future = currentLeaderFuture;
        }
        if (future.isDone()) {
            // Hand out a derived future so callers cannot complete the internal one.
            return future.thenApply(value -> value);
        }
        int timeoutSeconds = leaderElectionCompletionTimeoutSeconds;
        return FutureUtil.addTimeoutHandling(whenLeaderKnown(future),
                Duration.ofSeconds(timeoutSeconds), executor,
                () -> FutureUtil.createTimeoutException(
                        "Leader election on path " + path + " did not complete within "
                                + timeoutSeconds + " seconds",
                        LeaderElectionImpl.class, "getLeaderValue()"));
    }

    private CompletableFuture<Optional<T>> readLeaderValueFromStore() {
        return store.get(path).thenApply(optRes -> optRes.map(res -> {
            try {
                return serde.deserialize(path, res.getValue(), res.getStat());
            } catch (Throwable t) {
                throw new CompletionException(t);
            }
        }));
    }

    // Track the internal future without exposing it: completing/cancelling the returned future
    // (e.g. by the timeout handling) must not complete the election's own future.
    private CompletableFuture<Optional<T>> whenLeaderKnown(CompletableFuture<Optional<T>> future) {
        CompletableFuture<Optional<T>> result = new CompletableFuture<>();
        future.whenComplete((value, ex) -> {
            if (ex != null) {
                result.completeExceptionally(ex);
            } else {
                result.complete(value);
            }
        });
        return result;
    }

    @Override
    public Optional<T> getLeaderValueIfPresent() {
        CompletableFuture<Optional<T>> future;
        synchronized (this) {
            future = currentLeaderFuture;
        }
        return future.isDone() && !future.isCompletedExceptionally() ? future.join() : Optional.empty();
    }

    void handleSessionNotification(SessionEvent event) {
        submitElectionTask(() -> {
            synchronized (LeaderElectionImpl.this) {
                cancelElectionRetry();
                if (!event.isConnected() || internalState == InternalState.Init
                        || internalState == InternalState.Closed) {
                    return CompletableFuture.completedFuture(null);
                }
                log.info().attr("path", path).attr("event", event).log("Revalidating leadership");
                return resyncLeadership();
            }
        });
    }

    private void submitElectionTask(Supplier<CompletableFuture<Void>> task) {
        sequencer.sequential(() -> FutureUtil.composeAsync(task, executor));
    }

    private CompletableFuture<Void> resyncLeadership() {
        return electWithRetry().handle((state, ex) -> {
            if (ex == null) {
                log.info().attr("path", path).attr("state", state).log("Resynced leadership");
            }
            return null;
        });
    }

    // Called for the notifications on the path of this election
    void handlePathNotification(Notification notification) {
        synchronized (this) {
            if (notification.getType() == NotificationType.Deleted) {
                lockDeletions++;
            }
            if (internalState != InternalState.LeaderIsPresent) {
                // Not taking part in the election, or an election cycle is in progress: it checks the deletions once
                // it has read or written the lock
                return;
            }

            if (notification.getType() == NotificationType.Deleted) {
                if (leaderElectionState == LeaderElectionState.Leading) {
                    // We've lost the leadership, switch to follower mode
                    log.warn().attr("path", path).log("Leadership released");
                }

                leaderElectionState = LeaderElectionState.NoLeader;
                // The leader is unknown until the re-election below settles; getLeaderValue()
                // callers wait for it instead of observing the stale value.
                leaderUnknown();

                if (proposedValue.isPresent()) {
                    electWithRetry()
                            .exceptionally(ex -> {
                                synchronized (LeaderElectionImpl.this) {
                                    if (internalState == InternalState.Closed) {
                                        // Closed while re-electing: there's nothing to report
                                        log.debug().attr("path", path)
                                                .log("Leader election closed while re-electing");
                                        return null;
                                    }
                                    try {
                                        stateChangesListener.accept(leaderElectionState);
                                    } catch (Throwable t) {
                                        log.warn().exception(t).log("Exception in state change listener");
                                    }
                                }
                                return null;
                            });
                }
            }
        }
    }

    @VisibleForTesting
    protected ScheduledExecutorService getSchedulerExecutor() {
        return executor;
    }
}
