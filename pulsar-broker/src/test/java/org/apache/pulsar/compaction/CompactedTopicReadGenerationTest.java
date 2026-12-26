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
package org.apache.pulsar.compaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.util.List;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedCursorImpl;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class CompactedTopicReadGenerationTest extends MockedBookKeeperTestCase {

    @DataProvider
    public Object[][] booleanValues() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "booleanValues")
    public void testLateHorizonCannotReadOriginalLedgerAfterSamePositionSeek(boolean wait) throws Exception {
        ManagedLedger ledger = factory.open("compacted-horizon-" + wait);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("reader");
        Position first = ledger.addEntry(new byte[] {1});
        TopicCompactionService service = mock(TopicCompactionService.class);
        CompletableFuture<Position> horizon = new CompletableFuture<>();
        when(service.getLastCompactedPosition()).thenReturn(horizon);
        AtomicReference<Position> reported = new AtomicReference<>();
        var read = CompactedTopicUtils.asyncReadCompactedEntries(service, cursor, 1, 1024, PositionFactory.LATEST,
                false, wait, null, reported::set);

        assertThat(cursor.getReadPosition()).isEqualTo(first);
        cursor.seek(first);
        horizon.complete(null);

        assertThat(read.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(reported.get()).isNull();
        assertThat(cursor.getReadPosition()).isEqualTo(first);
        assertThat(cursor.hasPendingReadRequest()).isFalse();
        // The next generation can still read the first entry via the original-ledger fallback.
        List<Entry> entries = CompactedTopicUtils.asyncReadCompactedEntries(service, cursor, 1, 1024,
                PositionFactory.LATEST, false, wait, null, reported::set).get(5, TimeUnit.SECONDS);
        try {
            assertThat(entries).extracting(Entry::getPosition).containsExactly(first);
            assertThat(reported.get()).isEqualTo(first);
        } finally {
            entries.forEach(Entry::release);
        }
    }

    @Test(dataProvider = "booleanValues")
    public void testRewindBeforeCompactedBatchCompletes(boolean empty) throws Exception {
        ManagedLedger ledger = factory.open("compacted-rewind-" + empty);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("reader");
        Position first = ledger.addEntry(new byte[] {1});
        TopicCompactionService service = mock(TopicCompactionService.class);
        when(service.getLastCompactedPosition()).thenReturn(CompletableFuture.completedFuture(first));
        CompletableFuture<List<Entry>> batch = new CompletableFuture<>();
        when(service.readCompactedEntries(any(), anyInt())).thenReturn(batch);
        AtomicReference<Position> reported = new AtomicReference<>();
        var read = CompactedTopicUtils.asyncReadCompactedEntries(service, cursor, 1, 1024, PositionFactory.LATEST,
                true, false, null, reported::set);
        cursor.rewind();
        Entry entry = mock(Entry.class);
        when(entry.getPosition()).thenReturn(first);
        batch.complete(empty ? List.of() : List.of(entry));

        assertThat(read.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(reported.get()).isNull();
        assertThat(cursor.getReadPosition()).isEqualTo(first);
        if (!empty) {
            verify(entry).release();
        }
    }

    @Test(dataProvider = "booleanValues", timeOut = 30000)
    public void testCompactedBatchCannotOvertakeOriginalReadInSameGeneration(boolean empty) throws Exception {
        ManagedLedger ledger = factory.open("compacted-overlap-" + empty);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("reader");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        TopicCompactionService service = mock(TopicCompactionService.class);
        when(service.getLastCompactedPosition()).thenReturn(CompletableFuture.completedFuture(second));
        CompletableFuture<List<Entry>> batch = new CompletableFuture<>();
        when(service.readCompactedEntries(any(), anyInt())).thenReturn(batch);
        AtomicReference<Position> reported = new AtomicReference<>();
        Object generation = cursor.getReadGeneration();
        var read = CompactedTopicUtils.asyncReadCompactedEntries(service, cursor, 1, 1024, PositionFactory.LATEST,
                false, false, null, reported::set);

        // A normal read advances the input position without invalidating the generation.
        assertThat(positionsAndRelease(cursor.readEntries(1))).containsExactly(first);
        assertThat(cursor.getReadGeneration()).isSameAs(generation);
        assertThat(cursor.getReadPosition()).isEqualTo(second);
        Entry entry = mock(Entry.class);
        when(entry.getPosition()).thenReturn(second);
        batch.complete(empty ? List.of() : List.of(entry));

        assertThat(read.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(reported.get()).isNull();
        assertThat(cursor.getReadPosition()).isEqualTo(second);
        if (!empty) {
            verify(entry).release();
        }
        assertThat(positionsAndRelease(cursor.readEntries(1))).containsExactly(second);
    }

    @Test
    public void testSeekDisplacesOriginalWaitWithoutReportingBoundary() throws Exception {
        ManagedLedger ledger = factory.open("compacted-displaced-wait");
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("reader");
        TopicCompactionService service = mock(TopicCompactionService.class);
        when(service.getLastCompactedPosition()).thenReturn(CompletableFuture.completedFuture(null));
        AtomicReference<Position> reported = new AtomicReference<>();
        var read = CompactedTopicUtils.asyncReadCompactedEntries(service, cursor, 1, 1024, PositionFactory.LATEST,
                false, true, null, reported::set);
        assertThat(cursor.hasPendingReadRequest()).isTrue();

        cursor.seek(cursor.getReadPosition());

        assertThat(read.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(reported.get()).isNull();
        assertThat(cursor.hasPendingReadRequest()).isFalse();
    }

    private static List<Position> positionsAndRelease(List<Entry> entries) {
        try {
            return entries.stream().map(Entry::getPosition).toList();
        } finally {
            entries.forEach(Entry::release);
        }
    }

    /** An old horizon or snapshot must leave a newer original-ledger wait and its wake-up untouched. */
    @Test
    public void testRandomizedCompactedReadAcrossTailWait() throws Exception {
        long seed = Long.getLong("pulsar.cursor.test.seed", 0x5ACFA110L);
        int sequences = Integer.getInteger("pulsar.cursor.test.brokerSequences", 100);
        assertThat(sequences).isPositive();
        SplittableRandom random = new SplittableRandom(seed);
        ManagedLedger ledger = factory.open("compacted-generation-model");
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("reader");
        Position first = ledger.addEntry(new byte[] {1});
        Position tail = first.getNext();
        TopicCompactionService liveService = mock(TopicCompactionService.class);
        when(liveService.getLastCompactedPosition()).thenReturn(CompletableFuture.completedFuture(null));
        for (int round = 0; round < sequences; round++) {
            boolean samePosition = random.nextBoolean();
            boolean holdBatch = random.nextBoolean();
            boolean publishFirst = random.nextBoolean();
            boolean completeLiveFirst = publishFirst && random.nextBoolean();
            boolean wait = random.nextBoolean();
            try {
                cursor.seek(samePosition ? tail : first);
                TopicCompactionService oldService = mock(TopicCompactionService.class);
                CompletableFuture<Position> horizon = new CompletableFuture<>();
                CompletableFuture<List<Entry>> batch = new CompletableFuture<>();
                when(oldService.getLastCompactedPosition()).thenReturn(horizon);
                when(oldService.readCompactedEntries(any(), anyInt())).thenReturn(batch);
                AtomicReference<Position> oldBoundary = new AtomicReference<>();
                var old = CompactedTopicUtils.asyncReadCompactedEntries(oldService, cursor, 1, 1024,
                        PositionFactory.LATEST, samePosition, wait, null, oldBoundary::set)
                        .thenApply(CompactedTopicReadGenerationTest::positionsAndRelease);
                if (holdBatch) {
                    horizon.complete(first);
                }
                cursor.seek(tail);
                AtomicReference<Position> liveBoundary = new AtomicReference<>();
                var live = CompactedTopicUtils.asyncReadCompactedEntries(liveService, cursor, 1, 1024,
                        PositionFactory.LATEST, false, true, null, liveBoundary::set)
                        .thenApply(CompactedTopicReadGenerationTest::positionsAndRelease);
                assertThat(cursor.hasPendingReadRequest()).isTrue();
                Position published = publishFirst ? ledger.addEntry(new byte[] {2}) : null;
                if (completeLiveFirst) {
                    assertThat(live.get(5, TimeUnit.SECONDS)).containsExactly(published);
                }
                if (holdBatch) {
                    Entry entry = mock(Entry.class);
                    when(entry.getPosition()).thenReturn(first);
                    batch.complete(List.of(entry));
                    verify(entry).release();
                } else {
                    horizon.complete(null);
                }
                assertThat(old.get(5, TimeUnit.SECONDS)).isEmpty();
                assertThat(oldBoundary.get()).isNull();
                if (!publishFirst) {
                    assertThat(cursor.hasPendingReadRequest()).isTrue();
                    assertThat(cursor.getReadPosition()).isEqualTo(tail);
                    published = ledger.addEntry(new byte[] {2});
                }
                assertThat(live.get(5, TimeUnit.SECONDS)).containsExactly(published);
                assertThat(liveBoundary.get()).isEqualTo(tail);
                tail = published.getNext();
                assertThat(cursor.getReadPosition()).isEqualTo(tail);
            } catch (AssertionError | Exception failure) {
                throw new AssertionError("seed=" + seed + " round=" + round + " samePosition=" + samePosition
                        + " holdBatch=" + holdBatch + " publishFirst=" + publishFirst
                        + " completeLiveFirst=" + completeLiveFirst + " wait=" + wait, failure);
            }
        }
    }

    @Test
    public void testEarliestCompactedReadMayStartBehindCurrentPosition() throws Exception {
        ManagedLedger ledger = factory.open("compacted-earliest");
        Position first = ledger.addEntry(new byte[] {1});
        Position second = ledger.addEntry(new byte[] {2});
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("reader");
        assertThat(cursor.getReadPosition().compareTo(second)).isPositive();
        TopicCompactionService service = mock(TopicCompactionService.class);
        when(service.getLastCompactedPosition()).thenReturn(CompletableFuture.completedFuture(second));
        Entry entry = mock(Entry.class);
        when(entry.getPosition()).thenReturn(first);
        when(service.readCompactedEntries(any(), anyInt()))
                .thenReturn(CompletableFuture.completedFuture(List.of(entry)));

        List<Entry> entries = CompactedTopicUtils.asyncReadCompactedEntries(service, cursor, 1, 1024,
                PositionFactory.LATEST, true, false).get(5, TimeUnit.SECONDS);
        try {
            assertThat(entries).containsExactly(entry);
            assertThat(cursor.getReadPosition()).isEqualTo(second);
        } finally {
            entries.forEach(Entry::release);
        }
    }

    @Test
    public void testSeekDuringCompactedBatchFilteringPreventsCommit() throws Exception {
        ManagedLedger ledger = factory.open("compacted-before-commit");
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("reader");
        Position first = ledger.addEntry(new byte[] {1});
        TopicCompactionService service = mock(TopicCompactionService.class);
        when(service.getLastCompactedPosition()).thenReturn(CompletableFuture.completedFuture(first));
        Entry entry = mock(Entry.class);
        when(entry.getPosition()).thenReturn(first);
        // Force the generation change after the initial validation, immediately before the position commit.
        doAnswer(invocation -> {
            cursor.seek(first);
            return 1;
        }).when(entry).getLength();
        when(service.readCompactedEntries(any(), anyInt()))
                .thenReturn(CompletableFuture.completedFuture(List.of(entry)));
        AtomicReference<Position> reported = new AtomicReference<>();
        var read = CompactedTopicUtils.asyncReadCompactedEntries(service, cursor, 1, 1024, PositionFactory.LATEST,
                false, false, null, reported::set);

        assertThat(read.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(reported.get()).isNull();
        assertThat(cursor.getReadPosition()).isEqualTo(first);
        verify(entry).release();
    }
}
