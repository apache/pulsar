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

import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import java.util.ArrayList;
import java.util.List;
import java.util.NavigableMap;
import org.apache.bookkeeper.mledger.ManagedLedgerException.RangeChangedException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.jspecify.annotations.Nullable;

/**
 * Physical positions for one seek, in entry order. Capture one span per intersecting ledger so that
 * calculating a probe never walks all earlier ledgers or counts entries appended during the search.
 */
final class SeekPositionRange {
    private record Span(long ledgerId, long firstEntryId, long startIndex) {
        Position positionAt(long index) {
            return PositionFactory.create(ledgerId, firstEntryId + (index - startIndex));
        }
    }

    private final List<Span> spans = new ArrayList<>();
    private final long size;
    private final Position last;

    SeekPositionRange(ManagedLedgerImpl ledger, Range<Position> range) throws RangeChangedException {
        // A failed trim restores its prefix one ledger at a time under this monitor.
        // Both endpoints can be present while an intermediate ledger is still missing.
        synchronized (ledger) {
            size = capture(ledger, range);
        }
        last = spans.isEmpty() ? null : spans.get(spans.size() - 1).positionAt(size - 1);
    }

    private long capture(ManagedLedgerImpl ledger, Range<Position> range) throws RangeChangedException {
        NavigableMap<Long, LedgerInfo> ledgers = ledger.getLedgersInfo();
        // Record the first possible entry before sampling the confirmed tail. Losing any contributing
        // ledger to prefix trimming during the scan must also remove this entry's ledger.
        Position first = firstCandidate(ledgers, range);
        if (first == null || !range.contains(first)) {
            return 0;
        }
        Position confirmed = ledger.getLastConfirmedEntry();
        if (confirmed == null) {
            throw new IllegalStateException("Missing last confirmed position");
        }
        if (first.compareTo(confirmed) > 0) {
            return 0;
        }

        Position upper = range.hasUpperBound() ? range.upperEndpoint() : PositionFactory.LATEST;
        long endLedger = Math.min(upper.getLedgerId(), confirmed.getLedgerId());
        long count = 0;
        for (LedgerInfo info : ledgers.subMap(first.getLedgerId(), true, endLedger, true).values()) {
            long id = info.getLedgerId();
            long start = id == first.getLedgerId() ? first.getEntryId() : 0;
            // Only the captured confirmed position is reliable for the open ledger. Its metadata
            // can lag writes and its write counter can include pending adds.
            long end = id == confirmed.getLedgerId() ? confirmed.getEntryId() : info.getEntries() - 1;
            if (range.hasUpperBound() && id == upper.getLedgerId()) {
                end = Math.min(end, upper.getEntryId());
                if (end >= start && end == upper.getEntryId() && range.upperBoundType() == BoundType.OPEN) {
                    end--;
                }
            }
            if (start <= end) {
                spans.add(new Span(id, start, count));
                count = Math.addExact(count, end - start + 1);
            }
        }
        // An empty scan can also mean that the whole range was truncated after sampling the tail.
        if (!ledgers.containsKey(first.getLedgerId())) {
            throw new RangeChangedException(range, null);
        }
        return count;
    }

    private static @Nullable Position firstCandidate(NavigableMap<Long, LedgerInfo> ledgers, Range<Position> range) {
        Position lower = range.hasLowerBound() ? range.lowerEndpoint() : PositionFactory.EARLIEST;
        var candidate = ledgers.ceilingEntry(lower.getLedgerId());
        if (candidate == null) {
            return null;
        }
        Long id = candidate.getKey();
        if (id > lower.getLedgerId() || lower.getEntryId() < 0) {
            return PositionFactory.create(id, 0);
        }

        long start = lower.getEntryId();
        Long next = ledgers.higherKey(id);
        if (range.lowerBoundType() == BoundType.OPEN) {
            if (start == Long.MAX_VALUE) {
                return next == null ? null : PositionFactory.create(next, 0);
            }
            start++;
        }
        if (next != null) {
            // Refresh the count in case the ledger rolled over after the first lookup. If it was
            // trimmed, only a count already observed can rule it out. Otherwise keep the candidate
            // so capture detects the removal instead of silently skipping to the next ledger.
            LedgerInfo info = ledgers.getOrDefault(id, candidate.getValue());
            if (info.hasEntries() && start >= info.getEntries()) {
                return PositionFactory.create(next, 0);
            }
        }
        return PositionFactory.create(id, start);
    }

    long size() {
        return size;
    }

    /** The bounds of the entire nonempty snapshot, independent of the probes made by the search. */
    Range<Position> effectiveRange() {
        return Range.closed(spans.getFirst().positionAt(0), last);
    }

    boolean isValid(ManagedLedgerImpl ledger) {
        if (size == 0) {
            return true;
        }
        // Retention and truncation remove an ordered prefix. Offloading can replace the ledger metadata
        // without removing entries, and normal appends can advance the confirmed position.
        Position confirmed = ledger.getLastConfirmedEntry();
        NavigableMap<Long, LedgerInfo> ledgers = ledger.getLedgersInfo();
        return confirmed != null && confirmed.compareTo(last) >= 0
                && ledgers.containsKey(spans.get(0).ledgerId())
                && (spans.size() == 1 || ledgers.containsKey(last.getLedgerId()));
    }

    Position positionAt(long index) {
        if (index == size - 1) {
            return last;
        }
        int low = 0;
        int high = spans.size();
        while (low + 1 < high) {
            int mid = (low + high) >>> 1;
            if (spans.get(mid).startIndex() <= index) {
                low = mid;
            } else {
                high = mid;
            }
        }
        return spans.get(low).positionAt(index);
    }

    Position successor(ManagedLedgerImpl ledger) {
        // Anchor the successor to the captured entry. A live "next valid" lookup can fall back
        // to a newer confirmed tail if a replacement ledger is published during the lookup.
        // A partial trim rollback can also hide the immediate successor from higherKey.
        synchronized (ledger) {
            NavigableMap<Long, LedgerInfo> ledgers = ledger.getLedgersInfo();
            Long nextLedger = ledgers.higherKey(last.getLedgerId());
            if (nextLedger != null) {
                // Seeing the next ledger guarantees that the previous ledger's entry count is final.
                // Entries appended there before rollover must still be read first.
                LedgerInfo sealed = ledgers.get(last.getLedgerId());
                if (sealed != null && last.getEntryId() == sealed.getEntries() - 1) {
                    return PositionFactory.create(nextLedger, 0);
                }
            }
        }
        return last.getNext();
    }
}
