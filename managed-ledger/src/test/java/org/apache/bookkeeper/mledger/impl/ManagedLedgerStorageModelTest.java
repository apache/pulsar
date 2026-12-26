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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import io.netty.buffer.ByteBuf;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixReadTest.MockLedgerOffloader;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixReadTest.MockOffloadReadHandle;
import org.apache.bookkeeper.mledger.util.MockClock;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.policies.data.OffloadedReadPriority;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedLedgerStorageModelTest extends MockedBookKeeperTestCase {

    @Override
    protected void initManagedLedgerFactoryConfig(ManagedLedgerFactoryConfig config) {
        super.initManagedLedgerFactoryConfig(config);
        config.setMaxCacheSize(0);
    }

    @DataProvider
    public Object[][] retentionSeeds() {
        return new Object[][]{{0x5EEDL}, {0xBACC10CL}, {0xC0FFEE42L}, {0x1234ABCDL}};
    }

    @Test(dataProvider = "retentionSeeds", timeOut = 30000)
    public void trimRespectsRetentionAndTheSlowestDurableCursor(long seed) throws Exception {
        Random random = new Random(seed);
        int entriesPerLedger = 3 + random.nextInt(3);
        int sealedLedgerCount = 4 + random.nextInt(3);
        int intervalMs = 5 + random.nextInt(16);
        int retentionMs = (sealedLedgerCount - 1) * intervalMs;
        MockClock clock = new MockClock();
        ManagedLedgerConfig config = defaultConfig()
                .setMaxEntriesPerLedger(entriesPerLedger)
                .setRetentionTime(retentionMs, TimeUnit.MILLISECONDS)
                .setRetentionSizeInMB(-1)
                .setClock(clock);
        String name = "storage-retention-" + Long.toHexString(seed);
        ManagedLedger ledger = factory.open(name, config);
        try {
            ManagedCursor fast = ledger.openCursor("fast");
            ManagedCursor slow = ledger.openCursor("slow");
            List<WrittenEntry> written = new ArrayList<>();
            List<ClosedLedger> closed = new ArrayList<>();
            for (int segment = 0; segment < sealedLedgerCount; segment++) {
                if (segment > 0) {
                    clock.advance(intervalMs, TimeUnit.MILLISECONDS);
                }
                for (int entry = 0; entry < entriesPerLedger; entry++) {
                    append(ledger, written, random);
                }
                long closedLedgerId = written.getLast().position().getLedgerId();
                closed.add(new ClosedLedger(closedLedgerId, written.size(), clock.millis()));
            }
            // A successful append to the new ledger also waits for the last rollover to finish.
            append(ledger, written, random);
            long activeLedgerId = written.getLast().position().getLedgerId();
            assertThat(closed).extracting(ClosedLedger::id).doesNotHaveDuplicates().doesNotContain(activeLedgerId);

            // A reader at the beginning that does not pin any of the data for retention.
            ManagedCursor reader = ledger.newNonDurableCursor(PositionFactory.EARLIEST);
            try {
                int partiallyAcknowledgedLedger = 1 + random.nextInt(sealedLedgerCount - 2);
                int slowMarkDelete = partiallyAcknowledgedLedger * entriesPerLedger
                        + random.nextInt(entriesPerLedger - 2);
                int individuallyDeleted = (partiallyAcknowledgedLedger + 1) * entriesPerLedger - 1;
                fast.markDelete(written.getLast().position());
                slow.markDelete(written.get(slowMarkDelete).position());
                slow.delete(written.get(individuallyDeleted).position());

                for (int phase = 0; phase <= sealedLedgerCount; phase++) {
                    String context = "seed=" + Long.toHexString(seed) + ", phase=" + phase;
                    List<ClosedLedger> expired = closed.stream().takeWhile(segment ->
                            segment.endExclusive() <= slowMarkDelete + 1
                                    && segment.closedAt() < clock.millis() - retentionMs).toList();
                    trim(ledger);
                    assertRetained(ledger, written, closed, expired, activeLedgerId, context);
                    clock.advance(phase == 0 ? 1 : intervalMs, TimeUnit.MILLISECONDS);
                }

                List<WrittenEntry> remaining = new ArrayList<>(written.subList(slowMarkDelete + 1, written.size()));
                remaining.remove(written.get(individuallyDeleted));
                assertThat(slow.getNumberOfEntriesInBacklog(true)).isEqualTo(remaining.size());
                assertThat(fast.getNumberOfEntriesInBacklog(true)).isZero();
                assertReadContents(slow, remaining, random);
            } finally {
                reader.close();
            }
        } finally {
            ledger.close();
        }
    }

    @DataProvider
    public Object[][] retentionBoundaries() {
        List<Object[]> cases = new ArrayList<>();
        for (long seed : new long[]{0x5EEDL, 0xBACC10CL}) {
            for (int byteOffset = -1; byteOffset <= 1; byteOffset++) {
                for (int ageOffset = -1; ageOffset <= 1; ageOffset++) {
                    cases.add(new Object[]{seed, byteOffset, ageOffset});
                }
            }
        }
        return cases.toArray(Object[][]::new);
    }

    @Test(dataProvider = "retentionBoundaries", timeOut = 30000)
    public void trimRespectsByteAndTimeBoundariesAsSlowCursorCrossesLedgerEnd(long seed, int byteOffset, int ageOffset)
            throws Exception {
        Random random = new Random(seed);
        int quotaBytes = 1024 * 1024;
        int retentionMs = random.nextInt(20, 100);
        int entriesPerLedger = random.nextInt(3, 8);
        int targetIndex = random.nextInt(1, 5);
        int suffixStart = (targetIndex + 1) * entriesPerLedger;
        // A sealed ledger and a partially filled active ledger remain after the target.
        int totalEntries = suffixStart + entriesPerLedger + random.nextInt(1, entriesPerLedger);
        MockClock clock = new MockClock();
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(entriesPerLedger)
                .setRetentionTime(retentionMs, TimeUnit.MILLISECONDS).setRetentionSizeInMB(1).setClock(clock);
        String name = "retention-boundary-" + seed + "-" + byteOffset + "-" + ageOffset;
        ManagedLedger ledger = factory.open(name, config);
        try {
            ManagedCursor slow = ledger.openCursor("slow");
            ManagedCursor fast = ledger.openCursor("fast");
            List<WrittenEntry> written = new ArrayList<>();
            List<ClosedLedger> sealed = new ArrayList<>();
            int suffixBytesLeft = quotaBytes + byteOffset;
            for (int i = 0; i < totalEntries; i++) {
                int size;
                if (i < suffixStart) {
                    size = random.nextInt(64, 8192);
                } else {
                    int left = totalEntries - i;
                    size = left == 1 ? suffixBytesLeft : suffixBytesLeft / left + random.nextInt(-4096, 4097);
                    suffixBytesLeft -= size;
                }
                String prefix = "entry-" + i + "-";
                String payload = prefix + "x".repeat(size - prefix.length());
                Position position = ledger.addEntry(payload.getBytes(UTF_8));
                written.add(new WrittenEntry(position, payload));
                if ((i + 1) % entriesPerLedger == 0) {
                    sealed.add(new ClosedLedger(position.getLedgerId(), i + 1, clock.millis()));
                }
            }
            long activeId = written.getLast().position().getLedgerId();
            assertThat(sealed).extracting(ClosedLedger::id).doesNotHaveDuplicates().doesNotContain(activeId);
            assertThat(written.subList(suffixStart, totalEntries).stream().mapToInt(e -> e.payload().length()).sum())
                    .as("ASCII payload bytes retained after deleting the target").isEqualTo(quotaBytes + byteOffset);

            int slowAck = suffixStart - entriesPerLedger + random.nextInt(entriesPerLedger - 1);
            int fastAck = suffixStart + random.nextInt(entriesPerLedger - 1);
            clock.advance(retentionMs + ageOffset, TimeUnit.MILLISECONDS);
            assertThat(clock.millis() - sealed.get(targetIndex).closedAt()).isEqualTo(retentionMs + ageOffset);
            fast.markDelete(written.get(fastAck).position());
            slow.markDelete(written.get(slowAck).position());
            trim(ledger);
            // The target remains pinned even when its age and the suffix size would both allow deletion.
            assertRetained(ledger, written, sealed, sealed.subList(0, targetIndex), activeId, name + " partial ACK");

            slow.markDelete(written.get(suffixStart - 1).position());
            trim(ledger);
            boolean targetRemoved = byteOffset >= 0 || ageOffset > 0;
            int removedCount = targetIndex + (targetRemoved ? 1 : 0);
            assertRetained(ledger, written, sealed, sealed.subList(0, removedCount), activeId, name + " full ACK");

            ledger.close();
            ledger = factory.open(name, config);
            int firstRetained = removedCount * entriesPerLedger;
            assertReadFromBeginning(ledger, written.subList(firstRetained, totalEntries), random);
            slow = ledger.openCursor("slow");
            fast = ledger.openCursor("fast");
            assertThat(slow.getNumberOfEntriesInBacklog(true)).isEqualTo(totalEntries - suffixStart);
            assertThat(fast.getNumberOfEntriesInBacklog(true)).isEqualTo(totalEntries - fastAck - 1);
            assertReadContents(slow, written.subList(suffixStart, totalEntries), random);
            assertReadContents(fast, written.subList(fastAck + 1, totalEntries), random);
        } finally {
            ledger.close();
        }
    }

    @DataProvider
    public Object[][] handoffCases() {
        List<Object[]> cases = new ArrayList<>();
        for (Object[] seed : retentionSeeds()) {
            cases.add(new Object[]{seed[0], false});
            cases.add(new Object[]{seed[0], true});
        }
        return cases.toArray(Object[][]::new);
    }

    @Test(dataProvider = "handoffCases", timeOut = 30000)
    public void trimmingFollowsTheSurvivingDurableCursorsAcrossDeletion(long seed, boolean failFirstDelete)
            throws Exception {
        Random random = new Random(seed);
        int entriesPerLedger = random.nextInt(4, 10);
        int sealedCount = random.nextInt(7, 10);
        int retentionMillis = random.nextInt(10, 100);
        MockClock clock = new MockClock();
        ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(entriesPerLedger)
                .setRetentionTime(retentionMillis, TimeUnit.MILLISECONDS).setRetentionSizeInMB(-1).setClock(clock);
        String name = "retention-handoff-" + Long.toHexString(seed) + "-" + failFirstDelete;
        String closingName = random.nextBoolean() ? "tied-first" : "tied-second";
        String otherName = closingName.equals("tied-first") ? "tied-second" : "tied-first";
        String cursorPath = "/managed-ledgers/" + name + "/" + closingName;
        FaultInjectionMetadataStore gatedStore = spy(metadataStore);
        CompletableFuture<Void> removalStarted = new CompletableFuture<>();
        CompletableFuture<Void> allowRemoval = new CompletableFuture<>();
        doAnswer(invocation -> {
            Optional<Long> version = invocation.getArgument(1);
            if (removalStarted.complete(null)) {
                return allowRemoval.thenCompose(ignored -> metadataStore.delete(cursorPath, version));
            }
            return metadataStore.delete(cursorPath, version);
        }).when(gatedStore).delete(eq(cursorPath), any());

        ManagedLedgerFactoryConfig factoryConfig = new ManagedLedgerFactoryConfig();
        initManagedLedgerFactoryConfig(factoryConfig);
        ManagedLedgerFactoryImpl gatedFactory = new ManagedLedgerFactoryImpl(gatedStore, bkc, factoryConfig);
        ManagedLedger ledger = null;
        try {
            ledger = gatedFactory.open(name, config);
            ManagedCursor closing = ledger.openCursor(closingName);
            ManagedCursor other = ledger.openCursor(otherName);
            ManagedCursor next = ledger.openCursor("next");
            ManagedCursor later = ledger.openCursor("later");
            List<WrittenEntry> written = new ArrayList<>();
            List<ClosedLedger> sealed = new ArrayList<>();
            for (int segment = 0; segment < sealedCount; segment++) {
                for (int entry = 0; entry < entriesPerLedger; entry++) {
                    append(ledger, written, random);
                }
                long sealedId = written.getLast().position().getLedgerId();
                sealed.add(new ClosedLedger(sealedId, written.size(), clock.millis()));
            }
            append(ledger, written, random);

            int tiedAck = entriesPerLedger + random.nextInt(entriesPerLedger - 2);
            int nextAck = random.nextInt(2, 4) * entriesPerLedger + random.nextInt(entriesPerLedger - 2);
            int laterAck = 4 * entriesPerLedger + random.nextInt(entriesPerLedger - 2);
            CursorCheckpoint nextCheckpoint = new CursorCheckpoint(nextAck, 6 * entriesPerLedger - 1);
            Map<String, CursorCheckpoint> live = new HashMap<>();
            live.put(closingName, new CursorCheckpoint(tiedAck, tiedAck + 2));
            live.put(otherName, new CursorCheckpoint(tiedAck, tiedAck + 3));
            live.put(next.getName(), nextCheckpoint);
            live.put(later.getName(), new CursorCheckpoint(laterAck, laterAck + 2));
            acknowledge(closing, live.get(closingName), written);
            acknowledge(other, live.get(otherName), written);
            acknowledge(next, nextCheckpoint, written);
            acknowledge(later, live.get(later.getName()), written);

            clock.advance(retentionMillis + 1, TimeUnit.MILLISECONDS);
            assertHandoff(ledger, written, sealed, live, name + " both tied");
            closing.close();
            ledger.deleteCursor(otherName);
            live.remove(otherName);
            assertHandoff(ledger, written, sealed, live, name + " closed cursor still pins");

            CompletableFuture<Void> deletion = deleteCursorAsync(ledger, closingName);
            removalStarted.get(5, TimeUnit.SECONDS);
            assertThat(deletion).isNotDone();
            assertThat(metadataStore.exists(cursorPath).get(5, TimeUnit.SECONDS)).isTrue();
            assertHandoff(ledger, written, sealed, live, name + " before metadata commit");

            if (failFirstDelete) {
                allowRemoval.completeExceptionally(new MetadataStoreException("Injected cursor deletion failure"));
                assertThat(deletion).failsWithin(Duration.ofSeconds(5)).withThrowableOfType(ExecutionException.class)
                        .withCauseInstanceOf(MetaStoreException.class);
                assertThat(metadataStore.exists(cursorPath).get(5, TimeUnit.SECONDS)).isTrue();
                assertHandoff(ledger, written, sealed, live, name + " after metadata failure");
                deletion = deleteCursorAsync(ledger, closingName);
            } else {
                allowRemoval.complete(null);
            }
            deletion.get(5, TimeUnit.SECONDS);
            live.remove(closingName);
            assertThat(metadataStore.exists(cursorPath).get(5, TimeUnit.SECONDS)).isFalse();
            assertHandoff(ledger, written, sealed, live, name + " next cursor takes over");

            int advanceNext = 5 * entriesPerLedger + random.nextInt(entriesPerLedger - 2);
            next.markDelete(written.get(advanceNext).position());
            live.put(next.getName(), new CursorCheckpoint(advanceNext, nextCheckpoint.sparseAck()));
            assertHandoff(ledger, written, sealed, live, name + " later cursor takes over");

            ledger.close();
            ledger = gatedFactory.open(name, config);
            for (Map.Entry<String, CursorCheckpoint> survivor : live.entrySet()) {
                ManagedCursor recovered = ledger.openCursor(survivor.getKey());
                List<WrittenEntry> expected = survivor.getValue().unread(written);
                assertThat(recovered.getNumberOfEntriesInBacklog(true)).as(survivor.getKey())
                        .isEqualTo(expected.size());
                assertReadContents(recovered, expected, random);
            }
            assertThat(ledger.getCursors()).extracting(ManagedCursor::getName)
                    .containsExactlyInAnyOrderElementsOf(live.keySet());
        } finally {
            allowRemoval.complete(null);
            try {
                if (ledger != null) {
                    ledger.close();
                }
            } finally {
                gatedFactory.shutdown();
            }
        }
    }

    @DataProvider
    public Object[][] readPriorities() {
        return new Object[][]{{OffloadedReadPriority.BOOKKEEPER_FIRST}, {OffloadedReadPriority.TIERED_STORAGE_FIRST}};
    }

    @Test(dataProvider = "readPriorities", timeOut = 30000)
    public void readsMatchAcrossOffloadBookKeeperDeletionAndReopen(OffloadedReadPriority priority) throws Exception {
        MockClock clock = new MockClock();
        try (StorageOffloader offloader = new StorageOffloader()) {
            offloader.getOffloadPolicies().setManagedLedgerOffloadedReadPriority(priority);
            offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(10L);
            ManagedLedgerConfig config = defaultConfig()
                    .setMaxEntriesPerLedger(3)
                    .setRetentionTime(-1, TimeUnit.MILLISECONDS)
                    .setRetentionSizeInMB(-1)
                    .setLedgerOffloader(offloader)
                    .setClock(clock);
            String name = "storage-offload-" + priority.name();
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
            try {
                ledger.openCursor("pin-retained-data");
                List<WrittenEntry> written = new ArrayList<>();
                Random random = new Random(0x0FF10ADL);
                for (int i = 0; i < 7; i++) {
                    append(ledger, written, random);
                }
                Position activePosition = written.getLast().position();
                List<Long> offloadedIds = written.subList(0, 6).stream()
                        .map(entry -> entry.position().getLedgerId()).distinct().toList();
                assertThat(offloadedIds).hasSize(2).doesNotContain(activePosition.getLedgerId());

                assertReadFromBeginning(ledger, written, random);
                assertThat(ledger.offloadPrefix(activePosition)).isEqualTo(activePosition);
                assertThat(offloader.offloadedLedgers()).containsExactlyInAnyOrderElementsOf(offloadedIds);
                assertReadFromBeginning(ledger, written, random);
                for (long offloadedId : offloadedIds) {
                    assertThat(ledger.isReadFromOffloadedLedgerHandle(offloadedId))
                            .isEqualTo(priority == OffloadedReadPriority.TIERED_STORAGE_FIRST);
                }

                clock.advance(10, TimeUnit.MILLISECONDS);
                trim(ledger);
                assertThat(bkc.getLedgers()).containsAll(offloadedIds);
                clock.advance(1, TimeUnit.MILLISECONDS);
                trim(ledger);
                Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                        assertThat(bkc.getLedgers()).doesNotContainAnyElementsOf(offloadedIds));
                assertThat(bkc.getLedgers()).contains(activePosition.getLedgerId());
                assertReadFromBeginning(ledger, written, random);

                ledger.close();
                ledger = (ManagedLedgerImpl) factory.open(name, config);
                assertReadFromBeginning(ledger, written, random);
            } finally {
                ledger.close();
            }
        }
    }

    @DataProvider
    public Object[][] offloadLifecycleCases() {
        List<Object[]> cases = new ArrayList<>();
        for (Object[] seed : retentionSeeds()) {
            for (OffloadedReadPriority priority : OffloadedReadPriority.values()) {
                cases.add(new Object[]{seed[0], priority});
            }
        }
        return cases.toArray(Object[][]::new);
    }

    @Test(dataProvider = "offloadLifecycleCases", timeOut = 30000)
    public void durableCursorsReadAcrossOffloadBookKeeperDeletionAndTrim(long seed, OffloadedReadPriority priority)
            throws Exception {
        Random random = new Random(seed);
        int entriesPerLedger = random.nextInt(5, 10);
        int sealedLedgerCount = random.nextInt(3, 6);
        long deletionLagMs = random.nextLong(5, 30);
        int retentionMs = (int) deletionLagMs + random.nextInt(10, 30);
        String name = "storage-offload-" + priority.name() + "-" + Long.toHexString(seed);
        MockClock clock = new MockClock();
        try (StorageOffloader offloader = new StorageOffloader()) {
            offloader.getOffloadPolicies().setManagedLedgerOffloadedReadPriority(priority);
            offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(deletionLagMs);
            ManagedLedgerConfig config = defaultConfig()
                    .setMaxEntriesPerLedger(entriesPerLedger)
                    .setRetentionTime(retentionMs, TimeUnit.MILLISECONDS)
                    .setRetentionSizeInMB(-1)
                    .setLedgerOffloader(offloader)
                    .setClock(clock);
            ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
            try {
                ManagedCursor slow = ledger.openCursor("slow");
                ManagedCursor fast = ledger.openCursor("fast");
                List<WrittenEntry> written = new ArrayList<>();
                int sealedEntries = entriesPerLedger * sealedLedgerCount;
                for (int i = 0; i <= sealedEntries; i++) {
                    append(ledger, written, random);
                }
                Position activePosition = written.getLast().position();
                List<Long> writtenIds = written.stream()
                        .map(entry -> entry.position().getLedgerId()).distinct().toList();
                assertThat(writtenIds).hasSize(sealedLedgerCount + 1);
                List<Long> sealedIds = writtenIds.subList(0, sealedLedgerCount);
                List<Long> unoffloadedIds = List.of(activePosition.getLedgerId());

                CursorCheckpoint slowCheckpoint = new CursorCheckpoint(random.nextInt(entriesPerLedger - 2),
                        entriesPerLedger + random.nextInt(1, entriesPerLedger));
                CursorCheckpoint fastCheckpoint = new CursorCheckpoint(
                        entriesPerLedger + random.nextInt(entriesPerLedger - 2),
                        2 * entriesPerLedger + random.nextInt(entriesPerLedger));
                acknowledge(slow, slowCheckpoint, written);
                acknowledge(fast, fastCheckpoint, written);
                assertUnread(slow, slowCheckpoint, written, random);
                assertUnread(fast, fastCheckpoint, written, random);

                slow.rewind();
                fast.rewind();
                assertThat(ledger.offloadPrefix(activePosition)).isEqualTo(activePosition);
                assertUnread(slow, slowCheckpoint, written, random);
                assertUnread(fast, fastCheckpoint, written, random);
                for (long offloadedId : sealedIds) {
                    assertThat(ledger.isReadFromOffloadedLedgerHandle(offloadedId))
                            .isEqualTo(priority == OffloadedReadPriority.TIERED_STORAGE_FIRST);
                }

                clock.advance(deletionLagMs, TimeUnit.MILLISECONDS);
                trim(ledger);
                assertCopies(ledger, offloader, writtenIds, writtenIds, sealedIds, "at deletion lag");
                clock.advance(1, TimeUnit.MILLISECONDS);
                trim(ledger);
                assertCopies(ledger, offloader, writtenIds, unoffloadedIds, sealedIds, "after BookKeeper deletion");
                slow.rewind();
                fast.rewind();
                assertUnread(slow, slowCheckpoint, written, random);
                assertUnread(fast, fastCheckpoint, written, random);

                // Expired retention alone cannot remove the oldest ledger while the slow cursor still needs it.
                clock.advance(retentionMs - deletionLagMs, TimeUnit.MILLISECONDS);
                trim(ledger);
                assertCopies(ledger, offloader, writtenIds, unoffloadedIds, sealedIds, "expired with a durable cursor");

                slowCheckpoint = new CursorCheckpoint(entriesPerLedger - 1, slowCheckpoint.sparseAck());
                slow.markDelete(written.get(slowCheckpoint.cumulativeAck()).position());
                List<Long> retainedTieredIds = sealedIds.subList(1, sealedIds.size());
                trim(ledger);
                assertCopies(ledger, offloader, writtenIds, unoffloadedIds, retainedTieredIds, "after the last ACK");
                slow.rewind();
                fast.rewind();
                assertUnread(slow, slowCheckpoint, written, random);
                assertUnread(fast, fastCheckpoint, written, random);

                ledger.close();
                ledger = (ManagedLedgerImpl) factory.open(name, config);
                assertCopies(ledger, offloader, writtenIds, unoffloadedIds, retainedTieredIds, "after reopen");
                assertUnread(ledger.openCursor("slow"), slowCheckpoint, written, random);
                assertUnread(ledger.openCursor("fast"), fastCheckpoint, written, random);
            } catch (Exception | AssertionError e) {
                throw new AssertionError(name, e);
            } finally {
                ledger.close();
            }
        }
    }

    private void assertCopies(ManagedLedgerImpl ledger, StorageOffloader offloader, List<Long> writtenIds,
                              List<Long> bookKeeperIds, List<Long> tieredIds, String phase) {
        List<Long> retainedIds = writtenIds.stream().filter(id -> bookKeeperIds.contains(id) || tieredIds.contains(id))
                .toList();
        // Reopening creates a new empty write ledger. Compare inventory for the data ledgers written by the test.
        var inventory = ledger.getLedgersInfo();
        assertThat(inventory.keySet().stream().filter(writtenIds::contains).toList()).as(phase)
                .containsExactlyElementsOf(retainedIds);
        for (long id : retainedIds) {
            var context = inventory.get(id).getOffloadContext();
            assertThat(context.isComplete()).as("%s offload complete for %s", phase, id)
                    .isEqualTo(tieredIds.contains(id));
            assertThat(context.isBookkeeperDeleted()).as("%s BookKeeper deleted for %s", phase, id)
                    .isEqualTo(!bookKeeperIds.contains(id));
        }
        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            assertThat(bkc.getLedgers().stream().filter(writtenIds::contains).toList()).as("%s BK copies", phase)
                    .containsExactlyInAnyOrderElementsOf(bookKeeperIds);
            assertThat(offloader.offloadedLedgers()).as("%s tiered copies", phase)
                    .containsExactlyInAnyOrderElementsOf(tieredIds);
        });
    }

    private void assertHandoff(ManagedLedger ledger, List<WrittenEntry> written, List<ClosedLedger> sealed,
                               Map<String, CursorCheckpoint> live, String context) throws Exception {
        int minimumAck = live.values().stream().mapToInt(CursorCheckpoint::cumulativeAck).min().orElseThrow();
        List<ClosedLedger> expectedTrim = sealed.stream().takeWhile(segment -> segment.endExclusive() <= minimumAck + 1)
                .toList();
        trim(ledger);
        assertThat(ledger.getCursors()).as(context).extracting(ManagedCursor::getName)
                .containsExactlyInAnyOrderElementsOf(live.keySet());
        assertRetained(ledger, written, sealed, expectedTrim, written.getLast().position().getLedgerId(), context);
    }

    private static void acknowledge(ManagedCursor cursor, CursorCheckpoint checkpoint, List<WrittenEntry> written)
            throws Exception {
        cursor.markDelete(written.get(checkpoint.cumulativeAck()).position());
        cursor.delete(written.get(checkpoint.sparseAck()).position());
    }

    private static CompletableFuture<Void> deleteCursorAsync(ManagedLedger ledger, String cursorName) {
        CompletableFuture<Void> deleted = new CompletableFuture<>();
        ledger.asyncDeleteCursor(cursorName, new DeleteCursorCallback() {
            @Override
            public void deleteCursorComplete(Object ctx) {
                deleted.complete(null);
            }

            @Override
            public void deleteCursorFailed(ManagedLedgerException exception, Object ctx) {
                deleted.completeExceptionally(exception);
            }
        }, null);
        return deleted;
    }

    private record CursorCheckpoint(int cumulativeAck, int sparseAck) {
        List<WrittenEntry> unread(List<WrittenEntry> log) {
            List<WrittenEntry> result = new ArrayList<>(log.subList(cumulativeAck + 1, log.size()));
            result.remove(sparseAck - cumulativeAck - 1);
            return result;
        }
    }

    private void assertRetained(ManagedLedger ledger, List<WrittenEntry> written, List<ClosedLedger> closed,
                                List<ClosedLedger> expired, long activeLedgerId, String context) {
        List<Long> expiredIds = expired.stream().map(ClosedLedger::id).toList();
        List<Long> retainedIds = new ArrayList<>();
        closed.subList(expired.size(), closed.size()).forEach(segment -> retainedIds.add(segment.id()));
        retainedIds.add(activeLedgerId);
        int trimmedEntries = expired.isEmpty() ? 0 : expired.getLast().endExclusive();
        long retainedBytes = written.subList(trimmedEntries, written.size()).stream()
                .mapToLong(entry -> entry.payload().getBytes(UTF_8).length).sum();
        assertThat(ledger.getLedgersInfo().keySet()).as(context).containsExactlyElementsOf(retainedIds);
        assertThat(ledger.getNumberOfEntries()).as(context).isEqualTo(written.size() - trimmedEntries);
        assertThat(ledger.getTotalSize()).as(context).isEqualTo(retainedBytes);

        // The trim future reports the metadata update. BookKeeper deletion can complete later.
        Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(bkc.getLedgers()).as(context).noneMatch(expiredIds::contains));
        assertThat(bkc.getLedgers()).as(context).containsAll(retainedIds);
    }

    private static void append(ManagedLedger ledger, List<WrittenEntry> written, Random random) throws Exception {
        String payload = "entry-" + written.size() + "-" + "x".repeat(random.nextInt(40));
        Position position = ledger.addEntry(payload.getBytes(UTF_8));
        written.add(new WrittenEntry(position, payload));
    }

    private static void trim(ManagedLedger ledger) throws Exception {
        CompletableFuture<Void> trimmed = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(trimmed);
        trimmed.get(5, TimeUnit.SECONDS);
    }

    private static void assertReadFromBeginning(ManagedLedger ledger, List<WrittenEntry> expected, Random random)
            throws Exception {
        ManagedCursor cursor = ledger.newNonDurableCursor(PositionFactory.EARLIEST);
        try {
            assertReadContents(cursor, expected, random);
        } finally {
            cursor.close();
        }
    }

    private static void assertUnread(ManagedCursor cursor, CursorCheckpoint checkpoint, List<WrittenEntry> written,
                                     Random random)
            throws Exception {
        List<WrittenEntry> expected = checkpoint.unread(written);
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).as("%s unread entries", cursor.getName())
                .isEqualTo(expected.size());
        assertReadContents(cursor, expected, random);
    }

    private static void assertReadContents(ManagedCursor cursor, List<WrittenEntry> expected, Random random)
            throws Exception {
        List<WrittenEntry> actual = new ArrayList<>();
        while (actual.size() < expected.size()) {
            List<Entry> batch = cursor.readEntries(1 + random.nextInt(7));
            try {
                assertThat(batch).isNotEmpty();
                for (Entry entry : batch) {
                    actual.add(new WrittenEntry(entry.getPosition(), new String(entry.getData(), UTF_8)));
                }
            } finally {
                batch.forEach(Entry::release);
            }
        }
        assertThat(actual).containsExactlyElementsOf(expected);
        List<Entry> tail = cursor.readEntries(1);
        try {
            assertThat(tail).isEmpty();
        } finally {
            tail.forEach(Entry::release);
        }
    }

    private record ClosedLedger(long id, int endExclusive, long closedAt) {
    }

    private record WrittenEntry(Position position, String payload) {
    }

    private static final class StorageOffloader extends MockLedgerOffloader implements AutoCloseable {
        @Override
        public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uuid, Map<String, String> metadata) {
            try {
                return CompletableFuture.completedFuture(new MockOffloadReadHandle(offloads.get(uuid)) {
                    @Override
                    public synchronized CompletableFuture<Void> closeAsync() {
                        releaseEntries(this);
                        return super.closeAsync();
                    }
                });
            } catch (Exception e) {
                return CompletableFuture.failedFuture(e);
            }
        }

        @Override
        public CompletableFuture<Void> deleteOffloaded(long ledgerId, UUID uuid, Map<String, String> metadata) {
            if (offloads.remove(uuid) instanceof MockOffloadReadHandle handle) {
                releaseEntries(handle);
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
            for (ReadHandle handle : offloads.values()) {
                releaseEntries((MockOffloadReadHandle) handle);
            }
            offloads.clear();
        }

        private static void releaseEntries(MockOffloadReadHandle handle) {
            handle.entries.forEach(ByteBuf::release);
            handle.entries.clear();
        }
    }
}
