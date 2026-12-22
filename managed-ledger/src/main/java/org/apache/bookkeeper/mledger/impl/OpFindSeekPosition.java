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

import com.google.common.collect.Range;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Predicate;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ReadEntryCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException.Stage;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerAlreadyClosedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.ManagedLedgerFencedException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.RangeChangedException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.SeekResult;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.State;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.Nullable;

/** A single lower-bound search. Only one probe is outstanding. */
final class OpFindSeekPosition {
    private static final SeekResult.Empty EMPTY = new SeekResult.Empty();

    private final ManagedLedgerImpl ledger;
    private final Range<Position> requested;
    private final SeekPositionRange positions;
    private final Predicate<Entry> atOrAfterTarget;
    private final CompletableFuture<SeekResult> result = new CompletableFuture<>();
    private volatile @Nullable CompletableFuture<?> pending;

    static CompletableFuture<SeekResult> find(ManagedLedgerImpl ledger, Range<Position> range,
                                              Predicate<Entry> atOrAfterTarget) {
        if (range == null || atOrAfterTarget == null) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("range and atOrAfterTarget are required"));
        }
        try {
            OpFindSeekPosition op = new OpFindSeekPosition(ledger, range, atOrAfterTarget);
            FutureUtil.completeAfter(op.result, op.search(0, op.positions.size()));
            return op.result;
        } catch (RangeChangedException changed) {
            // Deletion can fence the ledger and remove the first candidate during range capture.
            ManagedLedgerException failure = lifecycleFailure(ledger);
            return CompletableFuture.failedFuture(failure != null ? failure : changed);
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t);
        }
    }

    private static Range<Position> copyRange(Range<Position> range) {
        // Range is immutable but its endpoints may be recyclable positions.
        Range<Position> copy = Range.all();
        if (range.hasLowerBound()) {
            copy = Range.downTo(PositionFactory.create(range.lowerEndpoint()), range.lowerBoundType());
        }
        if (range.hasUpperBound()) {
            copy = copy.intersection(Range.upTo(PositionFactory.create(range.upperEndpoint()), range.upperBoundType()));
        }
        return copy;
    }

    private OpFindSeekPosition(ManagedLedgerImpl ledger, Range<Position> range, Predicate<Entry> atOrAfterTarget)
            throws RangeChangedException {
        this.ledger = ledger;
        this.requested = copyRange(range);
        this.positions = new SeekPositionRange(ledger, requested);
        this.atOrAfterTarget = atOrAfterTarget;
        FutureUtil.whenCancelledOrTimedOut(result, () -> {
            var current = pending;
            if (current != null) {
                current.cancel(false);
            }
        });
    }

    // A stalled read may outlive the search. Detach its continuation so the shared handle
    // cannot keep the predicate and the captured ledger spans alive after cancellation.
    private void trackPending(CompletableFuture<?> owned) {
        pending = owned;
        if (result.isDone()) {
            // Cancellation raced with publishing this probe.
            owned.cancel(false);
        }
    }

    /**
     * Only [low, high) is undecided. Entries below low precede the target. If high is inside the
     * snapshot it is the earliest known match. Convergence at size means every entry preceded the target.
     */
    private CompletableFuture<SeekResult> search(long low, long high) {
        var stopped = stopIfInvalid(null);
        if (stopped != null) {
            return stopped;
        }
        if (positions.size() == 0) {
            return CompletableFuture.completedFuture(EMPTY);
        }
        if (low == high) {
            if (low < positions.size()) {
                return CompletableFuture.completedFuture(
                        new SeekResult.Matched(positions.positionAt(low), positions.effectiveRange()));
            }
            Position next = positions.successor(ledger);
            stopped = stopIfInvalid(null);
            return stopped != null ? stopped : CompletableFuture.completedFuture(
                    new SeekResult.Exhausted(next, positions.effectiveRange()));
        }
        // Handle targets outside the range with at most two reads, including on offloaded ledgers.
        if (low == 0 && high == positions.size()) {
            return read(low, high, low, positions.positionAt(low));
        }
        if (high == positions.size()) {
            return read(low, high, high - 1, positions.positionAt(high - 1));
        }

        long mid = low + (high - low) / 2;
        Position probe = positions.positionAt(mid);
        long maxShift = (high - low) / 4;
        if (maxShift == 0) {
            return read(low, high, mid, probe);
        }
        var lookup = FutureUtil.supplySafely(() -> ledger.getIndexedEntryIdsAround(probe));
        if (!lookup.isDone()) {
            lookup = lookup.copy();
            trackPending(lookup);
        }
        return lookup.handle((ids, error) -> {
            if (error != null) {
                return failedProbe(low, high, probe, Stage.READ, error);
            }
            var interrupted = stopIfInvalid(null);
            if (interrupted != null) {
                return interrupted;
            }
            if (ids == null) {
                return read(low, high, mid, probe);
            }
            // An indexed probe stays in the middle half and in the same ledger. Its entry-id shift
            // is also the shift of its index in the snapshot. Use the actual index for both bounds.
            long selected = OpFindNewest.selectIndexedEntry(probe.getEntryId(), ids[0], ids[1], maxShift, maxShift);
            long index = mid + (selected - probe.getEntryId());
            Position position = index == mid ? probe : positions.positionAt(index);
            if (position.getLedgerId() != probe.getLedgerId()) {
                return read(low, high, mid, probe);
            }
            return read(low, high, index, position);
        }).thenCompose(Function.identity());
    }

    private CompletableFuture<SeekResult> read(long low, long high, long index, Position position) {
        Probe probe = new Probe();
        try {
            ledger.asyncReadEntry(position, probe, null);
        } catch (Throwable t) {
            // A synchronous cache hit may have completed the probe before the submitter threw.
            probe.completeExceptionally(t);
        }
        if (!probe.isDone()) {
            trackPending(probe);
        }
        return probe.handle((entry, error) -> {
            if (error != null) {
                return failedProbe(low, high, position, Stage.READ, error);
            }
            var stopped = stopIfInvalid(null);
            if (stopped != null) {
                EntryImpl.releaseDiscarded(entry);
                return stopped;
            }
            if (entry == null || !entry.matchesPosition(position)) {
                EntryImpl.releaseDiscarded(entry);
                return failedProbe(low, high, position, Stage.READ,
                        new ManagedLedgerException("Did not receive requested entry " + position));
            }
            boolean matches;
            try {
                matches = evaluate(entry);
            } catch (Throwable t) {
                return failedProbe(low, high, position, Stage.EVALUATE, t);
            }
            return matches ? search(low, index) : search(index + 1, high);
        }).thenCompose(Function.identity());
    }

    private boolean evaluate(Entry entry) {
        try {
            return atOrAfterTarget.test(entry);
        } finally {
            // Cached and coalesced reads share an expected-read count with the consuming cursors.
            EntryImpl.releaseDiscarded(entry);
        }
    }

    private CompletableFuture<SeekResult> failedProbe(long low, long high, Position failedAt,
                                                      Stage stage, Throwable error) {
        if (result.isDone()) {
            return result;
        }
        Throwable cause = FutureUtil.unwrapCompletionException(error);
        if (stage == Stage.READ && cause instanceof ManagedLedgerAlreadyClosedException) {
            // Closing a fenced ledger releases its read handles but leaves the ledger fenced.
            if (lifecycleFailure(ledger) instanceof ManagedLedgerFencedException fenced) {
                fenced.addSuppressed(cause);
                return CompletableFuture.failedFuture(fenced);
            }
            return CompletableFuture.failedFuture(error);
        }
        if (stage == Stage.READ && cause instanceof ManagedLedgerFencedException) {
            return CompletableFuture.failedFuture(error);
        }
        // Include the earliest known match. Excluding it could turn a match into a tail seek.
        Position right = positions.positionAt(Math.min(high, positions.size() - 1));
        Range<Position> remaining = Range.closed(positions.positionAt(low), right);
        var failure = new FindPositionException(stage, failedAt, remaining, cause);
        // Preserve the probe context even when a concurrent change takes precedence.
        var stopped = stopIfInvalid(failure);
        return stopped != null ? stopped : CompletableFuture.failedFuture(failure);
    }

    private static @Nullable ManagedLedgerException lifecycleFailure(ManagedLedgerImpl ledger) {
        State state = ledger.getState();
        if (state == State.Closed) {
            return new ManagedLedgerAlreadyClosedException("Managed ledger is closed");
        }
        return state != null && state.isFenced() ? new ManagedLedgerFencedException() : null;
    }

    // Let the caller release any unread entry before completing the public future.
    private @Nullable CompletableFuture<SeekResult> stopIfInvalid(@Nullable FindPositionException probeFailure) {
        if (result.isDone()) {
            return result;
        }
        // Deletion fences before trimming. Check the state after observing any removal.
        boolean valid = positions.isValid(ledger);
        ManagedLedgerException failure = lifecycleFailure(ledger);
        if (failure != null) {
            if (probeFailure != null) {
                // The probe can fail independently of a concurrent close or fence.
                failure.addSuppressed(probeFailure);
            }
            return CompletableFuture.failedFuture(failure);
        }
        if (!valid) {
            return CompletableFuture.failedFuture(new RangeChangedException(requested, probeFailure));
        }
        return null;
    }

    private static final class Probe extends CompletableFuture<Entry> implements ReadEntryCallback {
        @Override
        public void readEntryComplete(Entry entry, Object ctx) {
            if (!complete(entry)) {
                EntryImpl.releaseDiscarded(entry);
            }
        }

        @Override
        public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
            completeExceptionally(exception);
        }
    }
}
