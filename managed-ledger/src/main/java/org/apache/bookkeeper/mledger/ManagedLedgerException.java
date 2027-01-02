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
package org.apache.bookkeeper.mledger;

import com.google.common.collect.Range;
import org.apache.bookkeeper.common.annotation.InterfaceAudience;
import org.apache.bookkeeper.common.annotation.InterfaceStability;
import org.jspecify.annotations.Nullable;

@InterfaceAudience.LimitedPrivate
@InterfaceStability.Stable
@SuppressWarnings({ "serial", "checkstyle:javadoctype" })
public class ManagedLedgerException extends Exception {
    public ManagedLedgerException(String msg) {
        super(msg);
    }

    public ManagedLedgerException(Throwable e) {
        super(e);
    }

    public ManagedLedgerException(String msg, Throwable e) {
        super(msg, e);
    }

    public static ManagedLedgerException getManagedLedgerException(Throwable e) {
        if (e instanceof ManagedLedgerException) {
            return (ManagedLedgerException) e;
        }
        return new ManagedLedgerException(e);
    }

    // A caller may recycle the endpoints before inspecting the failure or retrying the search.
    private static Range<Position> snapshotRange(Range<Position> range) {
        if (!range.hasLowerBound()) {
            return range.hasUpperBound()
                    ? Range.upTo(PositionFactory.create(range.upperEndpoint()), range.upperBoundType()) : range;
        }
        Position lower = PositionFactory.create(range.lowerEndpoint());
        if (!range.hasUpperBound()) {
            return Range.downTo(lower, range.lowerBoundType());
        }
        Position upper = PositionFactory.create(range.upperEndpoint());
        return lower == range.lowerEndpoint() && upper == range.upperEndpoint()
                ? range : Range.range(lower, range.lowerBoundType(), upper, range.upperBoundType());
    }

    public static class MetaStoreException extends ManagedLedgerException {
        public MetaStoreException(Throwable t) {
            super(t);
        }

        public MetaStoreException(String msg) {
            super(msg);
        }
    }

    public static class BadVersionException extends MetaStoreException {
        public BadVersionException(Exception e) {
            super(e);
        }

        public BadVersionException(String msg) {
            super(msg);
        }
    }

    public static class MetadataNotFoundException extends MetaStoreException {
        public MetadataNotFoundException(Exception e) {
            super(e);
        }

        public MetadataNotFoundException(String msg) {
            super(msg);
        }
    }


    public static class ManagedLedgerFencedException extends ManagedLedgerException {
        public ManagedLedgerFencedException() {
            super(new Exception("Attempted to use a fenced managed ledger"));
        }

        public ManagedLedgerFencedException(String message) {
            super(message);
        }

        public ManagedLedgerFencedException(Exception e) {
            super(e);
        }
    }

    /**
     * The managed ledger was fenced because another client fenced its current ledger after the metadata store's
     * session was lost, such as another broker that took the topic over once the session expired.
     */
    public static class ManagedLedgerFencedByAnotherWriterException extends ManagedLedgerFencedException {
        public ManagedLedgerFencedByAnotherWriterException(String message) {
            super(message);
        }
    }

    public static class ManagedLedgerNotFoundException extends ManagedLedgerException {
        public ManagedLedgerNotFoundException(Exception e) {
            super(e);
        }

        public ManagedLedgerNotFoundException(String message) {
            super(message);
        }
    }

    public static class ManagedLedgerTerminatedException extends ManagedLedgerException {
        public ManagedLedgerTerminatedException(String msg) {
            super(msg);
        }
    }

    public static class NoMoreEntriesToReadException extends ManagedLedgerException {
        public NoMoreEntriesToReadException(String msg) {
            super(msg);
        }
    }

    public static class InvalidCursorPositionException extends ManagedLedgerException {
        public InvalidCursorPositionException(String msg) {
            super(msg);
        }
    }

    public static class ConcurrentFindCursorPositionException extends ManagedLedgerException {
        public ConcurrentFindCursorPositionException(String msg) {
            super(msg);
        }
    }

    /**
     * A probe of {@link ManagedLedger#asyncFindSeekPosition} failed before it could narrow the search.
     * The cause is the read or predicate failure with asynchronous completion wrappers removed.
     * A failed probe never counts as a match or as evidence that earlier entries can be skipped.
     *
     * <p>Decide how to recover from the top-level exception after unwrapping the future. If the
     * range changed during the failure, {@link RangeChangedException} carries this exception as
     * its cause. If the managed ledger closed or was fenced concurrently, the lifecycle exception
     * lists this exception in {@link Throwable#getSuppressed()}. In both cases the probe details
     * describe the old search and its remaining range is for diagnostics only.
     *
     * <p>For example, a caller can retry once if a read handle was closed. This preserves the
     * predicate and searches the entire remaining range, including the failed position.
     * <pre>{@code
     * return ledger.asyncFindSeekPosition(range, reached).exceptionallyCompose(error -> {
     *     Throwable cause = FutureUtil.unwrapCompletionException(error);
     *     if (cause instanceof ManagedLedgerException.FindPositionException failure
     *             && failure.getStage() == ManagedLedgerException.FindPositionException.Stage.READ
     *             && failure.getCause() instanceof ManagedLedgerException.OffloadReadHandleClosedException) {
     *         return ledger.asyncFindSeekPosition(failure.getRemaining(), reached);
     *     }
     *     return CompletableFuture.failedFuture(error);
     * });
     * }</pre>
     *
     * <p>For {@link Stage#EVALUATE}, repeating the same predicate may fail at the same entry. If
     * the cause indicates missing metadata and the application permits skipping such entries, the
     * caller can scan {@link #getRemaining()} in order and apply that policy explicitly. Starting
     * after {@link #getFailedAt()} could skip an earlier, unexamined match.
     */
    public static final class FindPositionException extends ManagedLedgerException {
        /** The operation that failed at the probe position. */
        public enum Stage {
            /** Obtaining a read handle, selecting an indexed entry or reading an entry. */
            READ,
            /** Evaluating the caller's predicate. */
            EVALUATE
        }

        private final Stage stage;
        private final Position failedAt;
        private final Range<Position> remaining;

        public FindPositionException(Stage stage, Position failedAt, Range<Position> remaining, Throwable cause) {
            super("Seek failed at " + failedAt + " during " + stage, cause);
            this.stage = stage;
            this.failedAt = PositionFactory.create(failedAt);
            this.remaining = snapshotRange(remaining);
        }

        /** @return the failed operation */
        public Stage getStage() {
            return stage;
        }

        /**
         * A probe can share a larger read or fail before reading any data. The position alone
         * does not establish that an entry is corrupt or safe to skip.
         *
         * @return the position being probed, even if opening its ledger failed before any entry was read
         */
        public Position getFailedAt() {
            return failedAt;
        }

        /**
         * The lower endpoint follows the last entry proved to precede the target. The upper endpoint
         * includes the earliest known match, since it may still be the answer. With no such observations
         * the respective endpoints are the first and last entries of the captured range.
         *
         * <p>For example, if P1 returned false, P4 returned true and P3 failed, retry P2 through P4,
         * including both endpoints. A retry is an independent search. Reuse this range only while the
         * target, ordering and earlier observations remain valid. It can fail again without making progress.
         * If both endpoints must still be present, compare the retry's {@link SeekResult.Matched#effectiveRange()}
         * or {@link SeekResult.Exhausted#effectiveRange()} with this range. A smaller range or
         * {@link SeekResult.Empty} means the retry no longer covers all the original candidates.
         *
         * @return a closed range of physical positions containing the failed probe
         */
        public Range<Position> getRemaining() {
            return remaining;
        }
    }

    /**
     * Trimming, truncation or a change to the confirmed position invalidated range capture or a seek
     * in progress. There is no reliable narrowed range. If a probe also failed, the cause is a
     * {@link FindPositionException} with the stage, position and underlying error.
     *
     * <p>If searching the currently retained entries is acceptable, start a fresh search with the
     * original bounds. The result may differ because the retained entries have changed. This example
     * propagates a concurrent probe failure so the caller can decide how to handle it.
     * <pre>{@code
     * return ledger.asyncFindSeekPosition(range, reached).exceptionallyCompose(error -> {
     *     Throwable cause = FutureUtil.unwrapCompletionException(error);
     *     if (cause instanceof ManagedLedgerException.RangeChangedException changed
     *             && changed.getCause() == null) {
     *         return ledger.asyncFindSeekPosition(changed.getRange(), reached);
     *     }
     *     return CompletableFuture.failedFuture(error);
     * });
     * }</pre>
     */
    public static final class RangeChangedException extends ManagedLedgerException {
        private final Range<Position> range;

        public RangeChangedException(Range<Position> range, @Nullable Throwable cause) {
            super("Search range is no longer valid for seek in " + range, cause);
            this.range = snapshotRange(range);
        }

        /** @return the requested bounds, including any open or unbounded endpoints */
        public Range<Position> getRange() {
            return range;
        }
    }

    public static class ManagedLedgerAlreadyClosedException extends ManagedLedgerException {
        public ManagedLedgerAlreadyClosedException(String msg) {
            super(msg);
        }
    }

    public static class CursorAlreadyClosedException extends ManagedLedgerException {
        public CursorAlreadyClosedException(String msg) {
            super(msg);
        }
    }

    /** The cursor rejected the ACK before changing any state because a reset is being persisted. */
    public static class CursorResetInProgressException extends ManagedLedgerException {
        public CursorResetInProgressException() {
            super("Cursor reset is being persisted");
        }
    }

    public static class TooManyRequestsException extends ManagedLedgerException {
        public TooManyRequestsException(String msg) {
            super(msg);
        }
    }

    public static class LedgerUnavailableException extends ManagedLedgerException {
        public LedgerUnavailableException(String msg) {
            super(msg);
        }
    }

    public static class NonRecoverableLedgerException extends ManagedLedgerException {
        public NonRecoverableLedgerException(String msg) {
            super(msg);
        }
    }

    public static class LedgerNotExistException extends NonRecoverableLedgerException {
        public LedgerNotExistException(String msg) {
            super(msg);
        }
    }

    public static class InvalidReplayPositionException extends ManagedLedgerException {
        public InvalidReplayPositionException(String msg) {
            super(msg);
        }
    }

    public static class OffloadInProgressException extends ManagedLedgerException {
        public OffloadInProgressException(String msg) {
            super(msg);
        }
    }

    public static class CursorNotFoundException extends ManagedLedgerException {
        public CursorNotFoundException(String msg) {
            super(msg);
        }
    }

    public static class ManagedLedgerInterceptException extends ManagedLedgerException {
        public ManagedLedgerInterceptException(String msg) {
            super(msg);
        }

        public ManagedLedgerInterceptException(Throwable e) {
            super(e);
        }
    }

    public static class ManagedLedgerFactoryClosedException extends ManagedLedgerException {

        public ManagedLedgerFactoryClosedException() {
            super("ManagedLedgerFactory is already closed.");
        }

        public ManagedLedgerFactoryClosedException(Throwable e) {
            super(e);
        }
    }

    public static class ConcurrentWaitCallbackException extends ManagedLedgerException {

        public ConcurrentWaitCallbackException() {
            super("We can only have a single waiting callback");
        }
    }

    public static class OffloadReadHandleClosedException extends ManagedLedgerException {

        public OffloadReadHandleClosedException() {
            super("Offload read handle already closed");
        }
    }

    @Override
    public synchronized Throwable fillInStackTrace() {
        // Disable stack traces to be filled in
        return null;
    }
}
