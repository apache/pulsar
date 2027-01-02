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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.google.common.collect.Range;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntPredicate;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.EntryReadCountHandler;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.SeekResult;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.util.FutureUtil;
import org.testng.annotations.Test;

public class SeekPositionTest extends MockedBookKeeperTestCase {

    @Test
    public void seekAcrossLedgersMatchesFirstEntryAtOrAfterTarget() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setMaxEntriesPerLedger(2);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(-1, TimeUnit.HOURS);
        config.setRetentionSizeInMB(-1);
        @Cleanup
        ManagedLedger ledger = factory.open("seek-across-ledgers", config);
        Position first = ledger.addEntry(new byte[]{10});
        Position firstTwenty = ledger.addEntry(new byte[]{20});
        Position secondTwenty = ledger.addEntry(new byte[]{20});
        Position forty = ledger.addEntry(new byte[]{40});
        Position last = ledger.addEntry(new byte[]{50});
        assertThat(firstTwenty.getLedgerId()).isLessThan(secondTwenty.getLedgerId());
        assertThat(forty.getLedgerId()).isLessThan(last.getLedgerId());

        Range<Position> all = Range.closed(first, last);
        assertMatch(ledger, Range.all(), value -> value >= 5, first, all);
        assertMatch(ledger, Range.all(), value -> value >= 20, firstTwenty, all);
        assertMatch(ledger, Range.all(), value -> value > 20, forty, all);
        assertMatch(ledger, Range.all(), value -> value >= 35, forty, all);
        Range<Position> middle = Range.closed(secondTwenty, forty);
        assertMatch(ledger, Range.open(firstTwenty, last), value -> value >= 20, secondTwenty, middle);
        assertMatch(ledger, Range.openClosed(firstTwenty, forty), value -> value >= 40, forty, middle);
        Range<Position> suffix = Range.closed(secondTwenty, last);
        assertMatch(ledger, Range.atLeast(firstTwenty.getNext()), value -> value >= 10, secondTwenty, suffix);
        Position beyondFirstLedger = PositionFactory.create(first.getLedgerId(), Long.MAX_VALUE);
        assertMatch(ledger, Range.greaterThan(beyondFirstLedger), value -> true, secondTwenty, suffix);
        Position beforeSecondLedger = PositionFactory.create(secondTwenty.getLedgerId(), Long.MIN_VALUE);
        Range<Position> prefix = Range.closed(first, firstTwenty);
        assertExhausted(ledger, Range.lessThan(beforeSecondLedger), value -> false, secondTwenty, prefix);
        Range<Position> singleton = Range.singleton(firstTwenty);
        assertMatch(ledger, singleton, value -> value >= 20, firstTwenty, singleton);
        assertExhausted(ledger, Range.closed(first, PositionFactory.LATEST), value -> value > 50, last.getNext(), all);

        // The successor outside the range is never a match, even when its value meets the condition.
        assertExhausted(ledger, singleton, value -> value >= 21, secondTwenty, singleton);
        assertExhausted(ledger, Range.closedOpen(first, secondTwenty), value -> value >= 30, secondTwenty, prefix);
        assertExhausted(ledger, Range.atMost(forty), value -> value >= 50, last, Range.closed(first, forty));
    }

    @Test
    public void findingASeekPositionDoesNotMoveAnExistingCursor() throws Exception {
        @Cleanup
        ManagedLedger ledger = factory.open("seek-cursor", initManagedLedgerConfig(defaultConfig()));
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("reader");
        Position first = ledger.addEntry(new byte[]{10});
        Position second = ledger.addEntry(new byte[]{20});
        Position readPosition = cursor.getReadPosition();
        Position markDeleted = cursor.getMarkDeletedPosition();

        assertMatch(ledger, Range.all(), value -> value >= 20, second, Range.closed(first, second));
        assertExhausted(ledger, Range.all(), value -> value > 20, second.getNext(), Range.closed(first, second));
        assertThat(cursor.getReadPosition()).isEqualTo(readPosition);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(markDeleted);
    }

    @Test
    public void cacheHitLeavesTheExpectedReadForTheCursor() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setCacheEvictionByExpectedReadCount(true);
        @Cleanup
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("seek-cache-reads", config);
        @Cleanup
        ManagedCursor cursor = ledger.openCursor("reader");
        Position position = ledger.addEntry(new byte[]{10});
        assertThat(ledger.entryCache.hasEntry(position)).isTrue();

        AtomicReference<EntryReadCountHandler> count = new AtomicReference<>();
        SeekResult result = ledger.asyncFindSeekPosition(Range.all(), entry -> {
            count.set(entry.getReadCountHandler());
            return true;
        }).get(5, TimeUnit.SECONDS);
        assertThat(result).isEqualTo(new SeekResult.Matched(position, Range.singleton(position)));
        assertThat(count.get()).isNotNull();
        assertThat(count.get().getExpectedReadCount()).as("the cursor has not read the entry yet").isOne();

        List<Entry> entries = cursor.readEntries(1);
        try {
            assertThat(entries).hasSize(1);
            assertThat(entries.getFirst().getReadCountHandler()).isSameAs(count.get());
        } finally {
            entries.forEach(Entry::release);
        }
        assertThat(count.get().getExpectedReadCount()).isZero();
    }

    @Test
    public void resumeAtAnUnwrittenPositionAfterAppend() throws Exception {
        @Cleanup
        ManagedLedger ledger = factory.open("seek-resume", initManagedLedgerConfig(defaultConfig()));
        Position last = ledger.addEntry(new byte[]{10});
        IntPredicate target = value -> value >= 20;
        SeekResult exhausted = seek(ledger, Range.all(), target);
        assertThat(exhausted).isEqualTo(new SeekResult.Exhausted(last.getNext(), Range.singleton(last)));
        assertThat(exhausted.seekPosition()).contains(last.getNext());
        Position resume = exhausted.seekPosition().orElseThrow();
        assertEmpty(ledger, Range.atLeast(resume));

        Position appended = ledger.addEntry(new byte[]{20});
        assertThat(appended).isEqualTo(resume);
        assertMatch(ledger, Range.atLeast(resume), target, appended, Range.singleton(appended));
        assertThat(exhausted).isEqualTo(new SeekResult.Exhausted(last.getNext(), Range.singleton(last)));
    }

    @Test
    public void emptyRangesDoNotProbeVirtualPositions() throws Exception {
        @Cleanup
        ManagedLedger ledger = factory.open("seek-empty-ranges", initManagedLedgerConfig(defaultConfig()));
        Position first = ledger.addEntry(new byte[]{10});
        Position last = ledger.addEntry(new byte[]{20});
        assertEmpty(ledger, Range.closedOpen(first, first));
        assertEmpty(ledger, Range.open(first, last));
        assertEmpty(ledger, Range.lessThan(first));
        assertEmpty(ledger, Range.greaterThan(last));
        assertEmpty(ledger, Range.singleton(last.getNext()));
        assertEmpty(ledger, Range.lessThan(PositionFactory.EARLIEST));
        assertEmpty(ledger, Range.greaterThan(PositionFactory.LATEST));
    }

    @Test
    public void emptyLedgerBeforeAndAfterTermination() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        String name = "seek-empty-terminated";
        ManagedLedger ledger = factory.open(name, config);
        try {
            assertEmpty(ledger, Range.all());
            ledger.terminate();
        } finally {
            ledger.close();
        }
        @Cleanup
        ManagedLedger reopened = factory.open(name, config);
        assertEmpty(reopened, Range.all());
    }

    @Test
    public void reopenedTerminatedLedgerUsesConfirmedEntries() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig());
        config.setRetentionTime(-1, TimeUnit.HOURS);
        config.setRetentionSizeInMB(-1);
        String name = "seek-terminated";
        ManagedLedger ledger = factory.open(name, config);
        Position first;
        Position last;
        try {
            first = ledger.addEntry(new byte[]{10});
            last = ledger.addEntry(new byte[]{20});
            ledger.terminate();
        } finally {
            ledger.close();
        }
        @Cleanup
        ManagedLedger reopened = factory.open(name, config);
        assertMatch(reopened, Range.all(), value -> value >= 20, last, Range.closed(first, last));
        assertExhausted(reopened, Range.all(), value -> value >= 21, last.getNext(), Range.closed(first, last));
    }

    @Test
    public void invalidArgumentsFailAsynchronously() throws Exception {
        @Cleanup
        ManagedLedger ledger = factory.open("seek-invalid", initManagedLedgerConfig(defaultConfig()));
        assertThat(ledger.asyncFindSeekPosition(null, entry -> false)).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().extracting(FutureUtil::unwrapCompletionException)
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(ledger.asyncFindSeekPosition(Range.all(), null)).failsWithin(5, TimeUnit.SECONDS)
                .withThrowableThat().extracting(FutureUtil::unwrapCompletionException)
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void resultsKeepTheirPositionsAfterTheInputsAreRecycled() {
        PositionRecyclable lower = PositionRecyclable.get(3, 0);
        PositionRecyclable upper = PositionRecyclable.get(3, 5);
        PositionRecyclable resume = PositionRecyclable.get(4, 0);
        SeekResult.Matched match;
        SeekResult.Exhausted exhausted;
        try {
            Range<Position> range = Range.closed(lower, upper);
            match = new SeekResult.Matched(upper, range);
            exhausted = new SeekResult.Exhausted(resume, range);
        } finally {
            lower.recycle();
            upper.recycle();
            resume.recycle();
        }

        Range<Position> expected = Range.closed(PositionFactory.create(3, 0), PositionFactory.create(3, 5));
        assertThat(match).isEqualTo(new SeekResult.Matched(expected.upperEndpoint(), expected));
        assertThat(exhausted).isEqualTo(new SeekResult.Exhausted(PositionFactory.create(4, 0), expected));
    }

    @Test
    public void rejectInconsistentSeekResults() {
        Position first = PositionFactory.create(1, 0);
        Position last = first.getNext();
        Range<Position> range = Range.closed(first, last);
        assertThatThrownBy(() -> new SeekResult.Matched(last.getNext(), range))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SeekResult.Exhausted(last, range))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SeekResult.Matched(first, Range.atLeast(first)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SeekResult.Exhausted(last, Range.closedOpen(first, last)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void assertMatch(ManagedLedger ledger, Range<Position> range, IntPredicate target,
                                    Position expected, Range<Position> effectiveRange) throws Exception {
        SeekResult result = seek(ledger, range, target);
        assertThat(result).as("match in %s", range).isEqualTo(new SeekResult.Matched(expected, effectiveRange));
        assertThat(result.seekPosition()).as("seek in %s", range).contains(expected);
    }

    private static void assertExhausted(ManagedLedger ledger, Range<Position> range, IntPredicate target,
                                        Position successor, Range<Position> effectiveRange) throws Exception {
        SeekResult result = seek(ledger, range, target);
        assertThat(result).as("miss in %s", range).isEqualTo(new SeekResult.Exhausted(successor, effectiveRange));
        assertThat(result.seekPosition()).as("seek past %s", range).contains(successor);
    }

    private static SeekResult seek(ManagedLedger ledger, Range<Position> range, IntPredicate target) throws Exception {
        List<Position> probes = new CopyOnWriteArrayList<>();
        SeekResult result = ledger.asyncFindSeekPosition(range, entry -> {
            probes.add(entry.getPosition());
            return target.test(entry.getData()[0]);
        }).get(5, TimeUnit.SECONDS);
        assertThat(probes).as("probes in %s", range).isNotEmpty().doesNotHaveDuplicates().allMatch(range::contains);
        return result;
    }

    private static void assertEmpty(ManagedLedger ledger, Range<Position> range) throws Exception {
        SeekResult result = ledger.asyncFindSeekPosition(range, entry -> {
            throw new AssertionError("Unexpected probe of " + entry.getPosition() + " in " + range);
        }).get(5, TimeUnit.SECONDS);
        assertThat(result).as("no entries in %s", range).isInstanceOf(SeekResult.Empty.class);
        assertThat(result.seekPosition()).as("seek in empty range %s", range).isEmpty();
    }
}
