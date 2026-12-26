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

import static com.google.common.base.Preconditions.checkArgument;
import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import java.util.Optional;
import org.apache.bookkeeper.common.annotation.InterfaceAudience;
import org.apache.bookkeeper.common.annotation.InterfaceStability;

/**
 * The outcome of one successful {@link ManagedLedger#asyncFindSeekPosition} search, at entry granularity.
 * Use {@link Matched} to read a specific entry, {@link Exhausted} to continue beyond the searched entries,
 * or {@link Empty} to keep the existing starting point. A failed search completes exceptionally.
 *
 * <p>For both nonempty outcomes, {@code effectiveRange} is the closed range from the first to the last
 * retained, confirmed entry included in this call. It accounts for the requested bounds and the captured
 * last confirmed position. Even a match on the first probe reports the entire range. Binary search
 * may inspect only a few entries in it. A range can span gaps between ledger IDs, so
 * {@code effectiveRange.contains(p)} alone cannot establish that an entry exists at {@code p}.
 * The search does not pin the entries against future removal.
 *
 * <p>For example, suppose consecutive entries have values 10, 20, 20 and 40. Searching the whole
 * sequence for values at least 21 matches the entry with value 40. Searching only the first two
 * entries has no match and gives the second 20 as the resume point. That entry was outside the
 * search, so a reader must still check it against the target.
 */
@InterfaceAudience.LimitedPrivate
@InterfaceStability.Evolving
public sealed interface SeekResult {
    /**
     * The first entry that satisfied the predicate. Its value may be strictly greater than the target.
     *
     * @param position the matching entry, suitable for a point read via {@link ManagedLedger#asyncReadEntry}
     * @param effectiveRange the inclusive bounds of all candidates in this call
     */
    record Matched(Position position, Range<Position> effectiveRange) implements SeekResult {
        public Matched {
            position = PositionFactory.create(position);
            effectiveRange = snapshotRange(effectiveRange);
            checkArgument(effectiveRange.contains(position), "Match must be in the effective range");
        }
    }

    /**
     * All entries in the effective range preceded the target. The resume position can fall outside
     * the requested range. The entry there may still precede the target or may never be written.
     *
     * <p>For example, suppose no entry matched and the captured range ends at {@code 3:99}. If
     * ledger 3 closed at that entry and the search sees ledger 4, it returns {@code 4:0}, even if
     * ledger 4 is still empty. If ledger 3 received more entries before closing, it returns
     * {@code 3:100} so those entries are not skipped. It also returns {@code 3:100} if no successor
     * ledger is visible yet. A later rollover can leave that coordinate permanently unwritten.
     *
     * @param resumePosition the inclusive starting point immediately after the effective range
     * @param effectiveRange the inclusive bounds of all candidates in this call
     */
    record Exhausted(Position resumePosition, Range<Position> effectiveRange) implements SeekResult {
        public Exhausted {
            resumePosition = PositionFactory.create(resumePosition);
            effectiveRange = snapshotRange(effectiveRange);
            checkArgument(resumePosition.compareTo(effectiveRange.upperEndpoint()) > 0,
                    "Resume position must follow the effective range");
        }
    }

    /** No retained, confirmed entry was in the requested range. There is no new resume position. */
    record Empty() implements SeekResult {
    }

    private static Range<Position> snapshotRange(Range<Position> range) {
        checkArgument(range.hasLowerBound() && range.lowerBoundType() == BoundType.CLOSED
                        && range.hasUpperBound() && range.upperBoundType() == BoundType.CLOSED,
                "The effective range must have two closed bounds");
        // A Range is immutable, but an implementation can supply recyclable endpoints.
        Position lower = PositionFactory.create(range.lowerEndpoint());
        Position upper = PositionFactory.create(range.upperEndpoint());
        return lower == range.lowerEndpoint() && upper == range.upperEndpoint() ? range : Range.closed(lower, upper);
    }

    /**
     * Returns the inclusive starting position for a sequential read or another search.
     * Use this shortcut when both a match and a resume point should move the cursor.
     * <pre>{@code
     * result.seekPosition().ifPresent(cursor::seek);
     * }</pre>
     *
     * <ul>
     *   <li>Pause new reads, cancel any waiting read and let in-flight reads finish before calling
     *       {@link ManagedCursor#seek(Position)}. Otherwise an earlier read can overwrite the new position.
     *       Pass the position directly to {@code seek}. Calling {@link ManagedLedger#getNextValidPosition}
     *       on it can skip the first unread entry. The cursor still respects its mark-delete position
     *       and individual acknowledgments. A sequential read can cross a ledger boundary,
     *       but opening the old ledger can still fail. Subsequent cursor reads follow the cursor's
     *       configured policy for skipping non-recoverable data.</li>
     *   <li>After {@link Exhausted}, continue with the same predicate from the resume position {@code p}.
     *       With no upper bound, use {@code Range.atLeast(p)}. For a bounded request, stop if
     *       {@code !range.contains(p)}. Otherwise use {@code range.intersection(Range.atLeast(p))}
     *       with the original request range to preserve its upper bound. If the next search returns
     *       {@link Empty}, keep {@code p} and wait for more entries before trying again.</li>
     *   <li>For a point read use {@link Matched#position()}. Passing a resume position to
     *       {@link ManagedLedger#asyncReadEntry} requests that exact coordinate and can fail.</li>
     *   <li>In BookKeeper, {@link ManagedLedger#newNonDurableCursor(Position) newNonDurableCursor(p)}
     *       starts after an existing entry at {@code p}. If {@code p} is beyond the confirmed tail,
     *       it starts after that tail and may read {@code p} when it arrives. To include {@code p}
     *       in either case, use {@code ledger.newNonDurableCursor(ledger.getPreviousPosition(p))}.
     *       This does not prevent retention from removing entries.</li>
     *   <li>When converting to a Java Reader or Consumer message ID, use {@code startMessageIdInclusive()}
     *       to include the starting message. A batch may require additional filtering.</li>
     * </ul>
     *
     * @return {@link Matched#position()}, {@link Exhausted#resumePosition()}, or empty for {@link Empty}
     */
    default Optional<Position> seekPosition() {
        return switch (this) {
            case Matched matched -> Optional.of(matched.position());
            case Exhausted exhausted -> Optional.of(exhausted.resumePosition());
            case Empty ignored -> Optional.empty();
        };
    }
}
