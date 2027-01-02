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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import io.netty.buffer.ByteBuf;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import lombok.Cleanup;
import lombok.SneakyThrows;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks.FindEntryCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedCursor.FindPositionConstraint;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixReadTest.IndexedOffloader;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixReadTest.MockLedgerOffloader;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixReadTest.MockOffloadReadHandle;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.policies.data.OffloadedReadPriority;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedCursorSearchTest extends MockedBookKeeperTestCase {

    @DataProvider
    public Object[][] searchPaths() {
        return new Object[][] {{true}, {false}};
    }

    @Test(timeOut = 20000, dataProvider = "searchPaths")
    public void testInclusiveEnd(boolean fromLedger) throws Exception {
        @Cleanup ManagedLedger ledger = factory.open("search-end-" + fromLedger, searchConfig(3));
        @Cleanup ManagedCursor cursor = ledger.openCursor("c", InitialPosition.Earliest);
        List<Position> entries = append(ledger, 4);
        Position start = entries.getFirst();
        var probes = new ConcurrentLinkedQueue<Position>();
        for (Position end : List.of(start, entries.get(1))) {
            probes.clear();
            Position match = find(cursor, start, end, entries.getLast(), fromLedger, probes).get(5, TimeUnit.SECONDS);
            assertThat(probes).allMatch(position -> position.compareTo(end) <= 0);
            assertThat(match).isEqualTo(end);
        }

        probes.clear();
        var firstOnly = find(cursor, start, entries.get(1), start, fromLedger, probes);
        assertThat(firstOnly.get(5, TimeUnit.SECONDS)).isEqualTo(start);
        assertThat(probes).containsExactly(start, entries.get(1));

        // An oversized bound in a closed ledger must not include the next ledger.
        Position tail = entries.get(2);
        var closed = find(cursor, start, tail.getNext(), entries.getLast(), fromLedger, probes);
        assertThat(closed.get(5, TimeUnit.SECONDS)).isEqualTo(tail);
    }

    @Test(timeOut = 20000)
    public void testTrimDuringSearch() throws Exception {
        ManagedLedgerConfig config = searchConfig(5);
        @Cleanup ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("search-trim", config);
        @Cleanup ManagedCursor cursor = ledger.openCursor("c", InitialPosition.Earliest);
        cursor.setInactive();
        List<Position> entries = append(ledger, 7);
        cursor.markDelete(entries.get(4));
        Position start = entries.getFirst();
        Position target = entries.get(5);
        Position end = entries.getLast();
        var probes = new ConcurrentLinkedQueue<Position>();
        CompletableFuture<Void> readingEnd = new CompletableFuture<>();
        CompletableFuture<Void> resume = new CompletableFuture<>();
        bkc.setReadHandleInterceptor((id, first, last, data) -> {
            if (id == end.getLedgerId() && first == end.getEntryId()) {
                readingEnd.complete(null);
                return resume.thenApply(ignored -> data);
            }
            return CompletableFuture.completedFuture(data);
        });
        try {
            var result = find(cursor, start, end, target, true, probes);
            readingEnd.get(5, TimeUnit.SECONDS);
            // The original midpoint now maps to an entry beyond the requested end.
            ledger.addEntry(new byte[1]);
            config.setRetentionTime(0, TimeUnit.MILLISECONDS).setRetentionSizeInMB(0);
            CompletableFuture<Void> trimmed = new CompletableFuture<>();
            ledger.internalTrimConsumedLedgers(trimmed);
            trimmed.get(5, TimeUnit.SECONDS);
            assertThat(ledger.getLedgersInfo()).doesNotContainKey(start.getLedgerId());
            resume.complete(null);
            assertThat(result.get(5, TimeUnit.SECONDS)).isEqualTo(target);
            assertThat(probes).allMatch(position -> position.compareTo(end) <= 0);
        } finally {
            resume.complete(null);
            bkc.setReadHandleInterceptor(null);
        }
    }

    @DataProvider
    public Object[][] missingLedgerSearchSizes() {
        // With seven entries the first midpoint is entry 3 even before the end offset fix.
        // Rejecting it leaves entries 1 and 2 as the only candidates, both in missing ledgers.
        return new Object[][] {{7}, {8}};
    }

    @Test(timeOut = 20000, dataProvider = "missingLedgerSearchSizes")
    public void testConsecutiveMissingLedgers(int entryCount) throws Exception {
        ManagedLedgerConfig config = searchConfig(1);
        config.setAutoSkipNonRecoverableData(true);
        @Cleanup ManagedLedger ledger = factory.open("search-missing-ledgers-" + entryCount, config);
        @Cleanup ManagedCursor cursor = ledger.openCursor("c", InitialPosition.Earliest);
        cursor.setInactive();
        List<Position> entries = append(ledger, entryCount);
        // Retain the metadata so both middle probes can fail with a missing ledger.
        bkc.deleteLedger(entries.get(1).getLedgerId());
        bkc.deleteLedger(entries.get(2).getLedgerId());
        // Stop a retry loop before it floods the test logs. A bounded search never hits this failure.
        bkc.failAfter(2 * entryCount, BKException.Code.ReadException);

        Position first = entries.getFirst();
        var result = find(cursor, first, entries.getLast(), first, true, new ConcurrentLinkedQueue<>());
        assertThat(result.get(5, TimeUnit.SECONDS)).isEqualTo(first);
    }

    @Test(timeOut = 20000)
    public void testSkipMissingLedgerOnlyWithinRange() throws Exception {
        ManagedLedgerConfig config = searchConfig(3);
        config.setAutoSkipNonRecoverableData(true);
        @Cleanup ManagedLedger ledger = factory.open("search-skip-to-open-ledger", config);
        @Cleanup ManagedCursor cursor = ledger.openCursor("c", InitialPosition.Earliest);
        cursor.setInactive();
        List<Position> entries = append(ledger, 8);
        Position missing = entries.get(3);
        bkc.deleteLedger(missing.getLedgerId());
        Position target = entries.get(6);
        var probes = new ConcurrentLinkedQueue<Position>();
        var bounded = find(cursor, missing, entries.get(5), target, true, probes);
        assertThat(bounded.get(5, TimeUnit.SECONDS)).isNull();
        assertThat(probes).isEmpty();
        // The open ledger has confirmed entries even though its persisted entry count is zero.
        var result = find(cursor, entries.getFirst(), entries.getLast(), target, true, probes);
        assertThat(result.get(5, TimeUnit.SECONDS)).isEqualTo(target);
    }

    @Test(timeOut = 30000)
    public void offloadedProbeRespectsStartAfterReopeningTerminatedLedger() throws Exception {
        @Cleanup MockLedgerOffloader offloader = new MockLedgerOffloader() {
            private final ConcurrentLinkedQueue<MockOffloadReadHandle> copies = new ConcurrentLinkedQueue<>();

            @Override
            @SneakyThrows
            public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uuid,
                                                               Map<String, String> offloadDriverMetadata) {
                MockOffloadReadHandle copy = new MockOffloadReadHandle(offloads.get(uuid)) {
                    @Override
                    public long getIndexedEntryIdFloor(long entryId) {
                        return entryId - entryId % 5;
                    }

                    @Override
                    public long getIndexedEntryIdCeiling(long entryId) {
                        long ceiling = entryId + (5 - entryId % 5) % 5;
                        return ceiling <= getLastAddConfirmed() ? ceiling : -1;
                    }
                };
                copies.add(copy);
                return CompletableFuture.completedFuture(copy);
            }

            @Override
            public void close() {
                copies.forEach(handle -> handle.entries.forEach(ByteBuf::release));
                offloads.values().forEach(handle -> ((MockOffloadReadHandle) handle).entries.forEach(ByteBuf::release));
            }
        };
        offloader.getOffloadPolicies()
                .setManagedLedgerOffloadedReadPriority(OffloadedReadPriority.TIERED_STORAGE_FIRST);
        ManagedLedgerConfig config = searchConfig(8).setLedgerOffloader(offloader);
        String name = "indexed-terminated-prefix";
        ManagedLedgerImpl original = (ManagedLedgerImpl) factory.open(name, config);
        List<Position> positions;
        try {
            positions = append(original, 15);
            original.offloadPrefix(positions.getLast());
            assertThat(original.getLedgersInfoAsList()).hasSize(2);
            assertThat(original.getLedgersInfoAsList().getFirst().getOffloadContext().isComplete()).isTrue();
            assertThat(original.terminate()).isEqualTo(positions.getLast());
        } finally {
            original.close();
        }
        @Cleanup ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        @Cleanup ManagedCursor cursor = ledger.openCursor("c", InitialPosition.Earliest);
        // The index entry before the first ledger's last entry precedes the requested start.
        Position start = positions.get(6);
        Position end = positions.getLast();
        Position target = positions.get(7);
        var probes = new ConcurrentLinkedQueue<Position>();
        Position match = find(cursor, start, end, target, true, probes).get(5, TimeUnit.SECONDS);
        assertThat(match).as("probes %s", probes).isEqualTo(target);
        assertThat(probes).as("range [%s, %s], match %s", start, end, match)
                .allMatch(p -> p.compareTo(start) >= 0 && p.compareTo(end) <= 0);
    }

    @DataProvider
    public Object[][] upperIndexBounds() {
        // After trimming the first ledger the next index is either beyond the end or exactly at the end.
        return new Object[][] {{4, 4}, {3, 5}};
    }

    @Test(dataProvider = "upperIndexBounds", timeOut = 30000)
    public void indexedProbeRespectsEndAfterTrim(int firstOffset, int lastOffset) throws Exception {
        @Cleanup IndexedOffloader backing = new IndexedOffloader(5);
        backing.getOffloadPolicies()
                .setManagedLedgerOffloadedReadPriority(OffloadedReadPriority.TIERED_STORAGE_FIRST);
        var opening = new CompletableFuture<Void>();
        var resume = new CompletableFuture<Void>();
        var delayedLedger = new AtomicLong(-1);
        IndexedOffloader offloader = spy(backing);
        // Retain the mock copies so close() can release all of their buffers after the trim.
        doReturn(CompletableFuture.completedFuture(null))
                .when(offloader).deleteOffloaded(anyLong(), any(UUID.class), anyMap());
        doAnswer(invocation -> {
            long id = invocation.getArgument(0);
            UUID uuid = invocation.getArgument(1);
            var handle = backing.readOffloaded(id, uuid, invocation.getArgument(2));
            if (id != delayedLedger.get()) {
                return handle;
            }
            opening.complete(null);
            return resume.thenCompose(ignored -> handle);
        }).when(offloader).readOffloaded(anyLong(), any(UUID.class), anyMap());
        ManagedLedgerConfig config = searchConfig(8).setLedgerOffloader(offloader);
        @Cleanup ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("indexed-trim-" + firstOffset, config);
        @Cleanup ManagedCursor cursor = ledger.openCursor("c", InitialPosition.Earliest);
        cursor.setInactive();
        List<Position> entries = append(ledger, 17);
        ledger.offloadPrefix(entries.getLast());
        cursor.markDelete(entries.get(7));
        Position start = entries.get(firstOffset);
        Position end = entries.get(8 + lastOffset);
        Position target = entries.get(8 + lastOffset - 1);
        delayedLedger.set(end.getLedgerId());
        var probes = new ConcurrentLinkedQueue<Position>();
        try {
            var result = find(cursor, start, end, target, true, probes);
            opening.get(5, TimeUnit.SECONDS);
            config.setRetentionTime(0, TimeUnit.MILLISECONDS).setRetentionSizeInMB(0);
            var trimmed = new CompletableFuture<Void>();
            ledger.internalTrimConsumedLedgers(trimmed);
            trimmed.get(5, TimeUnit.SECONDS);
            assertThat(ledger.getLedgersInfo()).doesNotContainKey(start.getLedgerId());
            resume.complete(null);
            assertThat(result.get(5, TimeUnit.SECONDS)).as("probes %s", probes).isEqualTo(target);
            assertThat(backing.indexLookups.get()).isPositive();
            assertThat(probes).allMatch(position -> position.compareTo(end) <= 0);
            assertThat(probes.stream().filter(end::equals).count()).isOne();
        } finally {
            resume.complete(null);
        }
    }

    private ManagedLedgerConfig searchConfig(int entriesPerLedger) {
        ManagedLedgerConfig config = initManagedLedgerConfig(defaultConfig())
                .setMaxEntriesPerLedger(entriesPerLedger)
                .setRetentionTime(-1, TimeUnit.MILLISECONDS)
                .setRetentionSizeInMB(-1);
        config.setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        return config;
    }

    private static List<Position> append(ManagedLedger ledger, int count) throws Exception {
        List<Position> entries = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            entries.add(ledger.addEntry(new byte[1]));
        }
        return entries;
    }

    private static CompletableFuture<Position> find(ManagedCursor cursor, Position start, Position end,
                                                    Position target, boolean fromLedger,
                                                    ConcurrentLinkedQueue<Position> probes) {
        CompletableFuture<Position> found = new CompletableFuture<>();
        cursor.asyncFindNewestMatching(FindPositionConstraint.SearchAllAvailableEntries, entry -> {
            try {
                Position position = entry.getPosition();
                probes.add(position);
                return position.compareTo(target) <= 0;
            } finally {
                entry.release();
            }
        }, start, end, new FindEntryCallback() {
            @Override
            public void findEntryComplete(Position position, Object ctx) {
                found.complete(position);
            }

            @Override
            public void findEntryFailed(ManagedLedgerException exception, Optional<Position> failed, Object ctx) {
                found.completeExceptionally(exception);
            }
        }, null, fromLedger);
        return found;
    }
}
