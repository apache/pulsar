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

import static org.assertj.core.api.Assertions.assertThat;
import com.google.common.collect.Range;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.testng.annotations.Test;

/** Checks the cursor's range operations against individual acknowledged entries in JDK bit sets. */
public class PositionRangeSetPropertyTest {

    // All entries in these four ledgers are confirmed and retained, including across cursor resets.
    private static final int LEDGER_COUNT = 4;
    private static final int ENTRIES_PER_LEDGER = 130;
    private static final int TOTAL_ENTRIES = LEDGER_COUNT * ENTRIES_PER_LEDGER;
    private static final int[] BOUNDARIES = {0, 1, 63, 64, 65, 127, 128, 129};

    private static int entryId(Random random) {
        return random.nextBoolean() ? random.nextInt(ENTRIES_PER_LEDGER)
                : BOUNDARIES[random.nextInt(BOUNDARIES.length)];
    }

    @Test(dataProvider = "multiEntry", dataProviderClass = PositionRangeSetTest.class)
    public void testMixedOperationsMatchAcknowledgedEntries(boolean enableMultiEntry) {
        for (int seed = 0; seed < 32; seed++) {
            Random random = new Random(seed);
            PositionRangeSet actual = new PositionRangeSet(PositionFactory::create, enableMultiEntry);
            BitSet acknowledged = new BitSet(TOTAL_ENTRIES);
            for (int step = 0; step < 128; step++) {
                try {
                    applyOperation(random, actual, acknowledged);
                    BitSet[] individual = individualAcks(acknowledged);
                    assertRanges(actual, individual);
                    Map<Long, long[]> snapshot = assertSnapshot(actual, individual, actual.size());
                    if (random.nextInt(8) == 0 && !snapshot.isEmpty()) {
                        actual.build(snapshot);
                        assertRanges(actual, individual);
                    }
                    assertQueries(random, actual, individual);
                } catch (AssertionError | RuntimeException failure) {
                    throw new AssertionError("seed=" + seed + ", step=" + step + ", multiEntry=" + enableMultiEntry,
                            failure);
                }
            }
        }
    }

    private static void applyOperation(Random random, PositionRangeSet actual, BitSet acknowledged) {
        int firstUnacked = acknowledged.nextClearBit(0);
        int operation = random.nextInt(12);
        if (operation == 0 || firstUnacked == TOTAL_ENTRIES) {
            // Only reset can move mark-delete backwards. It also discards all individual ACKs.
            int resetIndex = random.nextInt(TOTAL_ENTRIES);
            acknowledged.clear();
            acknowledged.set(0, resetIndex);
            actual.clear();
            return;
        }

        if (operation == 1) {
            int through = random.nextInt(firstUnacked, TOTAL_ENTRIES);
            acknowledged.set(0, through + 1);
        } else {
            // Sometimes close the first gap, potentially joining ACKs across a ledger boundary.
            int index = firstUnacked;
            if (operation != 2) {
                int targetLedger = random.nextInt(firstUnacked / ENTRIES_PER_LEDGER, LEDGER_COUNT);
                index = Math.max(firstUnacked, targetLedger * ENTRIES_PER_LEDGER + entryId(random));
            }
            int ledger = index / ENTRIES_PER_LEDGER;
            int entry = index % ENTRIES_PER_LEDGER;
            if (entry == 0 && ledger > 0 && !acknowledged.get(index)) {
                // Completing a batch at entry zero adds (previous ledger's last entry, this entry].
                actual.addOpenClosed(ledger - 1, ENTRIES_PER_LEDGER - 1, ledger, 0);
            } else {
                assertThat(actual.addIfAbsent(ledger, entry)).as("addIfAbsent(%d, %d)", ledger, entry)
                        .isEqualTo(!acknowledged.get(index));
            }
            assertThat(actual.contains(ledger, entry)).isTrue();
            acknowledged.set(index);
        }

        int nextUnacked = acknowledged.nextClearBit(0);
        if (nextUnacked > firstUnacked) {
            int markDelete = nextUnacked - 1;
            actual.removeAtMost(markDelete / ENTRIES_PER_LEDGER, markDelete % ENTRIES_PER_LEDGER);
        }
    }

    private static BitSet[] individualAcks(BitSet acknowledged) {
        // The contiguous prefix belongs to mark-delete. Only the remaining ACKs belong to the range set.
        BitSet individual = (BitSet) acknowledged.clone();
        individual.clear(0, acknowledged.nextClearBit(0));
        BitSet[] ledgers = new BitSet[LEDGER_COUNT];
        for (int i = 0; i < LEDGER_COUNT; i++) {
            ledgers[i] = individual.get(i * ENTRIES_PER_LEDGER, (i + 1) * ENTRIES_PER_LEDGER);
        }
        return ledgers;
    }

    @Test
    public void testRecoveryIgnoresEmptyBitmapsAndTrailingZeros() {
        PositionRangeSet actual = new PositionRangeSet(PositionFactory::create, true);
        BitSet[] expected = {new BitSet(), new BitSet(), new BitSet()};
        expected[1].set(64);
        actual.build(Map.of(0L, new long[0], 1L, new long[]{0, 1, 0}, 2L, new long[]{0, 0}));
        assertRanges(actual, expected);

        expected[1].clear();
        actual.build(Map.of(1L, new long[]{0, 0}));
        assertRanges(actual, expected);
    }

    private static void assertRanges(PositionRangeSet actual, BitSet[] acknowledged) {
        List<Range<Position>> ranges = new ArrayList<>();
        for (int ledger = 0; ledger < acknowledged.length; ledger++) {
            BitSet entries = acknowledged[ledger];
            int start = entries.nextSetBit(0);
            while (start >= 0) {
                int end = entries.nextClearBit(start);
                ranges.add(Range.openClosed(PositionFactory.create(ledger, start - 1),
                        PositionFactory.create(ledger, end - 1)));
                start = entries.nextSetBit(end);
            }
        }
        assertThat(actual.asRanges()).isEqualTo(ranges);
        assertThat(actual.size()).isEqualTo(ranges.size());
        assertThat(actual.isEmpty()).isEqualTo(ranges.isEmpty());
        assertThat(actual.firstRange()).isEqualTo(ranges.isEmpty() ? null : ranges.getFirst());
        assertThat(actual.lastRange()).isEqualTo(ranges.isEmpty() ? null : ranges.getLast());
        assertThat(actual.span()).isEqualTo(ranges.isEmpty() ? null
                : Range.openClosed(ranges.getFirst().lowerEndpoint(), ranges.getLast().upperEndpoint()));
    }

    private static void assertQueries(Random random, PositionRangeSet actual, BitSet[] acknowledged) {
        int ledger = random.nextInt(acknowledged.length);
        int entry = entryId(random);
        BitSet entries = acknowledged[ledger];
        assertThat(actual.contains(ledger, entry)).isEqualTo(entries.get(entry));
        Range<Position> containing = entries.get(entry)
                ? Range.closed(PositionFactory.create(ledger, entries.previousClearBit(entry) + 1),
                        PositionFactory.create(ledger, entries.nextClearBit(entry) - 1)) : null;
        assertThat(actual.rangeContaining(ledger, entry)).isEqualTo(containing);

        int lastLedger = random.nextInt(ledger, acknowledged.length);
        int lastEntry = lastLedger == ledger ? random.nextInt(entry, ENTRIES_PER_LEDGER) : entryId(random);
        int count = 0;
        for (int i = ledger; i <= lastLedger; i++) {
            int from = i == ledger ? entry : 0;
            int to = i == lastLedger ? lastEntry + 1 : ENTRIES_PER_LEDGER;
            count += acknowledged[i].get(from, to).cardinality();
        }
        assertThat(actual.cardinality(ledger, entry, lastLedger, lastEntry)).isEqualTo(count);
        if (ledger == lastLedger) {
            assertThat(actual.containsAny(ledger, entry, lastEntry)).isEqualTo(count > 0);
        }
    }

    @Test
    public void testRangeVisitorsStopAtEveryPrefix() {
        PositionRangeSet actual = new PositionRangeSet(PositionFactory::create, true);
        List<Range<Position>> ranges = new ArrayList<>();
        for (long ledger : new long[]{1, 5, 9}) {
            for (long start : new long[]{0, 63, 127}) {
                actual.addOpenClosed(ledger, start - 1, ledger, start + 1);
                ranges.add(Range.openClosed(PositionFactory.create(ledger, start - 1),
                        PositionFactory.create(ledger, start + 1)));
            }
        }
        // Stop both within a ledger and at its last range. A false return must stop all later ledgers too.
        for (int count = 1; count <= ranges.size(); count++) {
            List<Range<Position>> prefix = ranges.subList(0, count);
            List<Range<Position>> visited = new ArrayList<>();
            actual.forEachRawRange((lowerLedger, lowerEntry, upperLedger, upperEntry) -> {
                visited.add(Range.openClosed(PositionFactory.create(lowerLedger, lowerEntry),
                        PositionFactory.create(upperLedger, upperEntry)));
                return visited.size() < prefix.size();
            });
            assertThat(visited).as("raw prefix of %d ranges", count).isEqualTo(prefix);
            visited.clear();
            actual.forEach(range -> {
                visited.add(range);
                return visited.size() < prefix.size();
            });
            assertThat(visited).as("position prefix of %d ranges", count).isEqualTo(prefix);
        }
        assertThat(actual.asRanges()).isEqualTo(ranges);
    }

    @Test
    public void testSparseRangesAcrossLargePositionBoundaries() {
        // These ledger IDs share the same low 32 bits. Only the entry IDs are bitmap indexes.
        long first = 1;
        long last = (1L << 32) + first;
        long boundary = 1L << 16;
        long max = Integer.MAX_VALUE;
        PositionRangeSet actual = new PositionRangeSet(PositionFactory::create, true);
        actual.addOpenClosed(last, max - 3, last, max);
        actual.addIfAbsent(first, boundary + 1);
        actual.addOpenClosed(first, boundary - 2, first, boundary);

        assertThat(actual.rangeContaining(first, boundary)).isEqualTo(Range.closed(
                PositionFactory.create(first, boundary - 1), PositionFactory.create(first, boundary + 1)));
        assertThat(actual.rangeContaining(last, max)).isEqualTo(Range.closed(
                PositionFactory.create(last, max - 2), PositionFactory.create(last, max)));
        assertThat(actual.cardinality(first, boundary, last, max)).isEqualTo(5);
        assertThat(actual.contains(first, max)).isFalse();
        assertThat(actual.contains(last, boundary)).isFalse();

        actual.removeAtMost(first, boundary);
        assertThat(actual.firstRange()).isEqualTo(Range.openClosed(
                PositionFactory.create(first, boundary), PositionFactory.create(first, boundary + 1)));
        actual.removeAtMost(last, max - 1);
        assertThat(actual.asRanges()).containsExactly(Range.openClosed(
                PositionFactory.create(last, max - 1), PositionFactory.create(last, max)));
        actual.removeAtMost(last, max);
        assertThat(actual.isEmpty()).isTrue();
    }

    @Test
    public void testFragmentedSnapshotsRoundTripAtRangeLimit() {
        for (int seed = 0; seed < 100; seed++) {
            try {
                checkFragmentedSnapshot(new Random(seed));
            } catch (AssertionError | RuntimeException failure) {
                throw new AssertionError("seed=" + seed, failure);
            }
        }
    }

    private static void checkFragmentedSnapshot(Random random) {
        PositionRangeSet actual = new PositionRangeSet(PositionFactory::create, true);
        BitSet[] acknowledged = new BitSet[random.nextInt(1, 5)];
        int rangeCount = 0;
        for (int ledger = 0; ledger < acknowledged.length; ledger++) {
            acknowledged[ledger] = new BitSet();
            // Short runs separated by short gaps favor bitmap encoding and can straddle word boundaries.
            int runs = random.nextInt(4, 33);
            // Leave the first entry unacknowledged so mark-delete cannot absorb any of these ranges.
            int next = ledger == 0 ? 1 : 0;
            for (int run = 0; run < runs; run++) {
                int start = next + random.nextInt(8);
                int end = start + random.nextInt(1, 9);
                actual.addOpenClosed(ledger, start - 1, ledger, end - 1);
                acknowledged[ledger].set(start, end);
                next = end + 1;
            }
            rangeCount += runs;
        }
        Map<Long, long[]> snapshot = assertSnapshot(actual, acknowledged, rangeCount);
        assertThat(snapshot).as("compact fragmented ranges should use bitmap encoding").isNotEmpty();
        // Recovery must also replace the old ranges, cached size and dirty ledger flags.
        PositionRangeSet restored = new PositionRangeSet(PositionFactory::create, true);
        restored.addOpenClosed(0, ENTRIES_PER_LEDGER - 1, 1, 0);
        assertThat(restored.size()).isOne();
        assertThat(restored.isDirtyLedgers(1)).isTrue();
        restored.build(snapshot);
        assertRanges(restored, acknowledged);
        assertThat(restored.isDirtyLedgers(1)).as("dirty after build").isFalse();
    }

    private static Map<Long, long[]> assertSnapshot(PositionRangeSet actual, BitSet[] acknowledged, int rangeCount) {
        if (rangeCount > 0) {
            assertThat(actual.toRanges(rangeCount - 1)).as("over budget").isEmpty();
        }
        Map<Long, long[]> snapshot = actual.toRanges(rangeCount);
        // Sparse entries can make MessageRanges cheaper. Any nonempty bitmap must cover every ACK.
        if (!snapshot.isEmpty()) {
            int ledgers = 0;
            for (int ledger = 0; ledger < acknowledged.length; ledger++) {
                if (!acknowledged[ledger].isEmpty()) {
                    ledgers++;
                    assertThat(snapshot.get((long) ledger)).as("bitmap for ledger %d", ledger)
                            .isEqualTo(acknowledged[ledger].toLongArray());
                }
            }
            assertThat(snapshot).hasSize(ledgers);
        }
        return snapshot;
    }
}
