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
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.testng.annotations.Test;

/** Checks the cursor's range operations against individual acknowledged entries in JDK bit sets. */
public class PositionRangeSetPropertyTest {

    private static final int ENTRY_COUNT = 130;
    private static final int[] BOUNDARIES = {0, 1, 63, 64, 65, 127, 128, 129};

    private static int entryId(Random random) {
        return random.nextBoolean() ? random.nextInt(ENTRY_COUNT) : BOUNDARIES[random.nextInt(BOUNDARIES.length)];
    }

    private static int endpoint(Random random) {
        return random.nextInt(8) == 0 ? -1 : entryId(random);
    }

    @Test(dataProvider = "multiEntry", dataProviderClass = PositionRangeSetTest.class)
    public void testMixedOperationsMatchAcknowledgedEntries(boolean enableMultiEntry) {
        for (int seed = 0; seed < 32; seed++) {
            Random random = new Random(seed);
            PositionRangeSet actual = new PositionRangeSet(PositionFactory::create, enableMultiEntry);
            BitSet[] acknowledged = {new BitSet(), new BitSet(), new BitSet(), new BitSet()};
            BitSet dirty = new BitSet();
            for (int step = 0; step < 128; step++) {
                try {
                    applyOperation(random, actual, acknowledged, dirty);
                    assertRanges(actual, acknowledged);
                    assertSnapshot(actual, acknowledged, actual.size());
                    assertQueries(random, actual, acknowledged);
                    for (int ledger = 0; ledger < acknowledged.length; ledger++) {
                        assertThat(actual.isDirtyLedgers(ledger)).as("dirty ledger %d", ledger)
                                .isEqualTo(enableMultiEntry && dirty.get(ledger));
                    }
                } catch (AssertionError | RuntimeException failure) {
                    throw new AssertionError("seed=" + seed + ", step=" + step + ", multiEntry=" + enableMultiEntry,
                            failure);
                }
            }
        }
    }

    private static void applyOperation(Random random, PositionRangeSet actual, BitSet[] acknowledged, BitSet dirty) {
        int ledger = random.nextInt(acknowledged.length);
        switch (random.nextInt(16)) {
            case 0 -> {
                actual.clear();
                for (BitSet entries : acknowledged) {
                    entries.clear();
                }
                dirty.clear();
            }
            case 1 -> {
                actual.resetDirtyKeys();
                dirty.clear();
            }
            case 2 -> {
                // Recover from independent bitmap words, including trailing zero padding, then keep mutating.
                Map<Long, long[]> snapshot = new HashMap<>();
                for (int i = 0; i < acknowledged.length; i++) {
                    if (!acknowledged[i].isEmpty()) {
                        long[] words = acknowledged[i].toLongArray();
                        snapshot.put((long) i, Arrays.copyOf(words, words.length + 1));
                    }
                }
                actual.build(snapshot);
                dirty.clear();
            }
            case 3, 4 -> {
                int through = endpoint(random);
                actual.removeAtMost(ledger, through);
                for (int i = 0; i < ledger; i++) {
                    acknowledged[i].clear();
                }
                acknowledged[ledger].clear(0, through + 1);
                dirty.clear(0, ledger + 1);
            }
            case 5, 6 -> {
                int lower = random.nextInt(acknowledged.length - 1);
                int upper = random.nextInt(lower + 1, acknowledged.length);
                int start = entryId(random);
                int through = endpoint(random);
                actual.addOpenClosed(lower, start - 1, upper, through);
                // Only fill gaps up to the last known ACK on the lower ledger. Intervening ledgers
                // are marked dirty but acquire no entries because their lengths are unknown.
                int end = acknowledged[lower].length();
                if (start < end) {
                    acknowledged[lower].set(start, end);
                }
                acknowledged[upper].set(0, through + 1);
                dirty.set(lower + 1, upper + 1);
            }
            case 7, 8, 9, 10 -> {
                int start = entryId(random);
                int through = endpoint(random);
                actual.addOpenClosed(ledger, start - 1, ledger, through);
                if (start <= through) {
                    acknowledged[ledger].set(start, through + 1);
                }
            }
            default -> {
                int entry = entryId(random);
                assertThat(actual.addIfAbsent(ledger, entry)).as("addIfAbsent(%d, %d)", ledger, entry)
                        .isEqualTo(!acknowledged[ledger].get(entry));
                acknowledged[ledger].set(entry);
            }
        }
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
        int lastEntry = lastLedger == ledger ? random.nextInt(entry, ENTRY_COUNT) : entryId(random);
        int count = 0;
        for (int i = ledger; i <= lastLedger; i++) {
            int from = i == ledger ? entry : 0;
            int to = i == lastLedger ? lastEntry + 1 : ENTRY_COUNT;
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
            int next = 0;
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
        restored.addOpenClosed(0, -1, acknowledged.length, 0);
        assertThat(restored.size()).isOne();
        restored.build(snapshot);
        assertRanges(restored, acknowledged);
        assertThat(restored.isDirtyLedgers(acknowledged.length)).as("dirty after build").isFalse();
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
