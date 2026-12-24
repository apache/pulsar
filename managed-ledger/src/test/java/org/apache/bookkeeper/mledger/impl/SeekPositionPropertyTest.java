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

import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import com.google.common.collect.Range;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException.FindPositionException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.SeekResult;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixReadTest.IndexedOffloader;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.policies.data.OffloadedReadPriority;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SeekPositionPropertyTest extends MockedBookKeeperTestCase {
    private static final int ENTRY_COUNT = 61;

    private record Sample(Position position, int value) {}

    @DataProvider
    public Object[][] searchLayouts() {
        return new Object[][] {{509L, 128, false}, {27988L, 3, false}, {28451L, 17, true}};
    }

    @Test(dataProvider = "searchLayouts", timeOut = 60000)
    public void searchAndRetryAgreeWithLinearScan(long seed, int entriesPerLedger, boolean offload) throws Exception {
        Random random = new Random(seed);
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig())
                .setMaxEntriesPerLedger(entriesPerLedger)
                .setRetentionTime(-1, TimeUnit.HOURS)
                .setRetentionSizeInMB(-1);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        @Cleanup
        IndexedOffloader offloader = new IndexedOffloader(5);
        if (offload) {
            offloader.getOffloadPolicies().setManagedLedgerOffloadedReadPriority(
                    OffloadedReadPriority.TIERED_STORAGE_FIRST);
            config.setLedgerOffloader(offloader);
        }
        @Cleanup
        ManagedLedger ledger = factory.open("seek-model-" + seed, config);
        // Allocate a BookKeeper ledger elsewhere so a rollover has to cross a gap in ledger IDs.
        if (entriesPerLedger < ENTRY_COUNT) {
            factory.open("other-ledger-" + seed, initManagedLedgerConfig(defaultConfig())).close();
        }

        // Include duplicates and gaps. Leave the final ledger partially filled in every layout.
        List<Sample> entries = new ArrayList<>();
        int value = 0;
        for (int i = 0; i < ENTRY_COUNT; i++) {
            value += random.nextInt(3);
            entries.add(new Sample(ledger.addEntry(new byte[]{(byte) value}), value));
        }
        if (entriesPerLedger < ENTRY_COUNT) {
            assertThat(entries.get(entriesPerLedger).position().getLedgerId())
                    .isGreaterThan(entries.getFirst().position().getLedgerId() + 1);
        }
        if (offload) {
            ledger.offloadPrefix(entries.getLast().position());
        }

        for (int trial = 0; trial < 160; trial++) {
            Range<Position> range = randomRange(random, entries);
            int target = random.nextInt(value + 3);
            // Probe numbers start at one. Zero or a number beyond the search length lets it finish.
            int failOn = random.nextInt(8);
            String context = "seed=" + seed + ", trial=" + trial + ", range=" + range
                    + ", target=" + target + ", failOn=" + failOn;
            checkSearch(ledger, entries, range, target, failOn, context);
        }
        if (offload) {
            assertThat(offloader.indexLookups.get()).as("indexed probes for seed %d", seed).isPositive();
        }
    }

    private static Range<Position> randomRange(Random random, List<Sample> entries) {
        Position a = endpoint(random, entries);
        Position b = endpoint(random, entries);
        Position lower = a.compareTo(b) <= 0 ? a : b;
        Position upper = a.compareTo(b) <= 0 ? b : a;
        return switch (random.nextInt(10)) {
            case 0 -> Range.all();
            case 1 -> Range.atLeast(a);
            case 2 -> Range.lessThan(a);
            case 3 -> Range.singleton(a);
            case 4 -> Range.closedOpen(a, a);
            case 5 -> Range.closed(lower, upper);
            case 6 -> Range.openClosed(lower, upper);
            case 7 -> lower.equals(upper) ? Range.greaterThan(a) : Range.open(lower, upper);
            default -> Range.closedOpen(lower, upper);
        };
    }

    private static Position endpoint(Random random, List<Sample> entries) {
        Position p = entries.get(random.nextInt(entries.size())).position();
        return switch (random.nextInt(8)) {
            case 0 -> PositionFactory.create(p.getLedgerId(), -1);
            case 1 -> PositionFactory.create(p.getLedgerId(), Long.MAX_VALUE);
            case 2 -> PositionFactory.create(entries.getFirst().position().getLedgerId() + 1, 0);
            default -> p;
        };
    }

    private static void checkSearch(ManagedLedger ledger, List<Sample> entries, Range<Position> range,
                                    int target, int failOn, String context) throws Exception {
        List<Sample> candidates = entries.stream().filter(s -> range.contains(s.position())).toList();
        SeekResult expected = linearScan(entries, candidates, target);
        List<Sample> probes = new ArrayList<>();
        var error = new IllegalArgumentException("Injected predicate failure");
        try {
            SeekResult result = ledger.asyncFindSeekPosition(range, entry -> {
                int value = entry.getData()[0];
                probes.add(new Sample(PositionFactory.create(entry.getPosition()), value));
                if (probes.size() == failOn) {
                    throw error;
                }
                return value >= target;
            }).get(5, TimeUnit.SECONDS);
            if (failOn > 0) {
                assertThat(probes.size()).as(context).isLessThan(failOn);
            }
            assertThat(result).as(context).isEqualTo(expected);
        } catch (ExecutionException e) {
            assertThat(e.getCause()).as(context).isInstanceOf(FindPositionException.class);
            var failure = (FindPositionException) e.getCause();
            assertThat(failure.getCause()).as(context).isSameAs(error);
            assertThat(failure.getStage()).as(context).isEqualTo(FindPositionException.Stage.EVALUATE);
            assertThat(probes).as(context).hasSize(failOn);
            assertThat(failure.getFailedAt()).as(context).isEqualTo(probes.getLast().position());

            List<Sample> remaining = remainingCandidates(candidates, probes.subList(0, probes.size() - 1), target);
            assertThat(failure.getRemaining()).as(context)
                    .isEqualTo(Range.closed(remaining.getFirst().position(), remaining.getLast().position()));
            SeekResult retry = ledger.asyncFindSeekPosition(failure.getRemaining(),
                            entry -> entry.getData()[0] >= target)
                    .get(5, TimeUnit.SECONDS);
            assertThat(retry).as(context).isEqualTo(linearScan(entries, remaining, target));
            assertThat(retry.seekPosition()).as(context).isEqualTo(expected.seekPosition());
        }
        assertThat(probes).as(context).doesNotHaveDuplicates().allMatch(candidates::contains);
    }

    // Only successful classifications can eliminate candidates. A true probe may itself be the answer.
    private static List<Sample> remainingCandidates(List<Sample> candidates, List<Sample> classified, int target) {
        int first = 0;
        int last = candidates.size() - 1;
        for (Sample probe : classified) {
            int index = candidates.indexOf(probe);
            if (probe.value() < target) {
                first = Math.max(first, index + 1);
            } else {
                last = Math.min(last, index);
            }
        }
        return candidates.subList(first, last + 1);
    }

    private static SeekResult linearScan(List<Sample> entries, List<Sample> candidates, int target) {
        if (candidates.isEmpty()) {
            return new SeekResult.Empty();
        }
        Position last = candidates.getLast().position();
        Range<Position> effective = Range.closed(candidates.getFirst().position(), last);
        for (Sample entry : candidates) {
            if (entry.value() >= target) {
                return new SeekResult.Matched(entry.position(), effective);
            }
        }
        int next = entries.indexOf(candidates.getLast()) + 1;
        Position resume = next == entries.size() ? last.getNext() : entries.get(next).position();
        return new SeekResult.Exhausted(resume, effective);
    }
}
