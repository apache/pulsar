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
import io.netty.buffer.ByteBuf;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixReadTest.MockLedgerOffloader;
import org.apache.bookkeeper.mledger.impl.OffloadPrefixReadTest.MockOffloadReadHandle;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.util.MockClock;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.policies.data.OffloadedReadPriority;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedLedgerTrimResponseModelTest extends MockedBookKeeperTestCase {

    @Override
    protected void initManagedLedgerFactoryConfig(ManagedLedgerFactoryConfig config) {
        super.initManagedLedgerFactoryConfig(config);
        config.setMaxCacheSize(0);
    }

    @DataProvider
    public Object[][] trimSeeds() {
        return new Object[][]{{0x5EEDL}, {0xC0FFEE42L}};
    }

    @Test(dataProvider = "trimSeeds", timeOut = 30000)
    public void committedTrimConvergesWhenTheMetadataResponseArrives(long seed) throws Exception {
        Random random = new Random(seed);
        int entriesPerLedger = random.nextInt(5, 9);
        int retentionMs = random.nextInt(15, 30);
        long deletionLagMs = random.nextLong(15, 30);
        String name = "trim-response-" + Long.toHexString(seed);
        String path = "/managed-ledgers/" + name;
        MockClock clock = new MockClock();
        TrimResponseStore trimStore = new TrimResponseStore(metadataStore, path);
        try (TrimOffloader offloader = new TrimOffloader()) {
            offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(deletionLagMs);
            offloader.getOffloadPolicies()
                    .setManagedLedgerOffloadedReadPriority(OffloadedReadPriority.BOOKKEEPER_FIRST);
            ManagedLedgerConfig config = defaultConfig().setMaxEntriesPerLedger(entriesPerLedger)
                    .setRetentionTime(retentionMs, TimeUnit.MILLISECONDS).setRetentionSizeInMB(-1)
                    .setLedgerOffloader(offloader).setClock(clock);
            ManagedLedgerFactoryConfig trimFactoryConfig = new ManagedLedgerFactoryConfig();
            initManagedLedgerFactoryConfig(trimFactoryConfig);
            ManagedLedgerFactoryImpl trimFactory = new ManagedLedgerFactoryImpl(trimStore, bkc, trimFactoryConfig);
            try {
                runTrimScenario(trimFactory, trimStore, config, offloader, name, path, clock,
                        Math.max(retentionMs, deletionLagMs), entriesPerLedger, random);
            } finally {
                trimFactory.shutdown();
            }
        }
    }

    private void runTrimScenario(ManagedLedgerFactoryImpl trimFactory, TrimResponseStore trimStore,
                                 ManagedLedgerConfig config, TrimOffloader offloader, String name, String path,
                                 MockClock clock, long expirationMs, int entriesPerLedger, Random random)
            throws Exception {
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) trimFactory.open(name, config);
        List<WrittenEntry> written;
        List<LedgerLocation> retained;
        List<Long> dataLedgerIds;
        CursorCheckpoint slowCheckpoint;
        CursorCheckpoint fastCheckpoint;
        long committedVersion;
        long offloadedLedgerId;
        long activeLedgerId;
        try {
            ManagedCursor slow = ledger.openCursor("slow");
            ManagedCursor fast = ledger.openCursor("fast");
            written = append(ledger, 2 * entriesPerLedger + 2, random);
            dataLedgerIds = written.stream().map(entry -> entry.position().getLedgerId()).distinct().toList();
            assertThat(dataLedgerIds).hasSize(3);
            long consumedLedgerId = dataLedgerIds.getFirst();
            offloadedLedgerId = dataLedgerIds.get(1);
            activeLedgerId = dataLedgerIds.getLast();
            assertThat(written.subList(0, entriesPerLedger))
                    .allMatch(e -> e.position().getLedgerId() == consumedLedgerId);
            assertThat(written.subList(entriesPerLedger, 2 * entriesPerLedger))
                    .allMatch(e -> e.position().getLedgerId() == offloadedLedgerId);
            assertThat(written.subList(2 * entriesPerLedger, written.size()))
                    .allMatch(e -> e.position().getLedgerId() == activeLedgerId);

            slowCheckpoint = new CursorCheckpoint(entriesPerLedger - 1,
                    entriesPerLedger + random.nextInt(2, entriesPerLedger));
            fastCheckpoint = new CursorCheckpoint(entriesPerLedger + random.nextInt(entriesPerLedger - 1),
                    written.size() - 1);
            slowCheckpoint.apply(slow, written);
            fastCheckpoint.apply(fast, written);
            assertThat(ledger.getSlowestConsumer()).isSameAs(slow);

            Position startOfActiveLedger = written.get(2 * entriesPerLedger).position();
            assertThat(ledger.offloadPrefix(startOfActiveLedger)).isEqualTo(startOfActiveLedger);
            trim(ledger).get(5, TimeUnit.SECONDS);
            Map<Long, UUID> originalTieredCopies = offloader.copies();
            assertThat(originalTieredCopies).containsOnlyKeys(consumedLedgerId, offloadedLedgerId);
            assertThat(bookKeeperDataIds(dataLedgerIds)).containsExactlyElementsOf(dataLedgerIds);
            LedgerLocation active = new LedgerLocation(activeLedgerId, null, false, false);
            Manifest before = readManifest(path, dataLedgerIds);
            assertThat(before.ledgers()).containsExactly(
                    new LedgerLocation(consumedLedgerId, originalTieredCopies.get(consumedLedgerId), true, false),
                    new LedgerLocation(offloadedLedgerId, originalTieredCopies.get(offloadedLedgerId), true, false),
                    active);
            retained = List.of(
                    new LedgerLocation(offloadedLedgerId, originalTieredCopies.get(offloadedLedgerId), true, true),
                    active);

            trimStore.expectedVersion.set(before.version());
            clock.advance(expirationMs + 1, TimeUnit.MILLISECONDS);
            CompletableFuture<Void> initialTrim = trim(ledger);
            committedVersion = trimStore.committed.get(5, TimeUnit.SECONDS).getVersion();
            assertThat(committedVersion).isEqualTo(before.version() + 1);
            assertThat(readManifest(path, dataLedgerIds)).as("metadata committed while the response is held")
                    .isEqualTo(new Manifest(committedVersion, retained));
            trimStore.deliverResponse();
            initialTrim.get(5, TimeUnit.SECONDS);
            trim(ledger).get(5, TimeUnit.SECONDS);
        } finally {
            trimStore.deliverResponse();
            ledger.close();
        }

        // The unwrapped factory recovers the published state and permits another trim without the injection.
        ManagedLedgerImpl reopened = (ManagedLedgerImpl) factory.open(name, config);
        try {
            trim(reopened).get(5, TimeUnit.SECONDS);
            Manifest recovered = readManifest(path, dataLedgerIds);
            assertThat(recovered.version()).isGreaterThanOrEqualTo(committedVersion);
            assertThat(recovered.ledgers()).containsExactlyElementsOf(retained);
            assertThat(reopened.getLedgersInfo().keySet().stream().filter(dataLedgerIds::contains).toList())
                    .containsExactly(offloadedLedgerId, activeLedgerId);
            List<WrittenEntry> retainedEntries = written.subList(entriesPerLedger, written.size());
            assertThat(reopened.getNumberOfEntries()).isEqualTo(retainedEntries.size());
            assertThat(reopened.getTotalSize()).isEqualTo(retainedEntries.stream()
                    .mapToLong(entry -> entry.payload().getBytes(UTF_8).length).sum());
            assertUnread(reopened.openCursor("slow"), slowCheckpoint.unread(written), random);
            assertUnread(reopened.openCursor("fast"), fastCheckpoint.unread(written), random);
            assertThat(reopened.isReadFromOffloadedLedgerHandle(offloadedLedgerId)).isTrue();

            // A trim's metadata update and physical cleanup finish independently.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(bookKeeperDataIds(dataLedgerIds)).as("physical BookKeeper data after recovery")
                        .containsExactly(activeLedgerId);
                softly.assertThat(offloader.copies()).as("physical tiered objects after recovery")
                        .containsExactlyEntriesOf(Map.of(offloadedLedgerId, retained.getFirst().offloadId()));
            }));
        } finally {
            reopened.close();
        }
    }

    private Manifest readManifest(String path, List<Long> dataLedgerIds) throws Exception {
        GetResult result = metadataStore.get(path).get(5, TimeUnit.SECONDS).orElseThrow();
        ManagedLedgerInfo info = new ManagedLedgerInfo();
        info.parseFrom(result.getValue());
        return new Manifest(result.getStat().getVersion(), info.getLedgerInfosList().stream()
                .filter(ledger -> dataLedgerIds.contains(ledger.getLedgerId())).map(LedgerLocation::from)
                .sorted(Comparator.comparingLong(LedgerLocation::id)).toList());
    }

    private List<Long> bookKeeperDataIds(List<Long> dataLedgerIds) {
        Set<Long> physicalIds = bkc.getLedgers();
        return dataLedgerIds.stream().filter(physicalIds::contains).toList();
    }

    private static CompletableFuture<Void> trim(ManagedLedgerImpl ledger) {
        CompletableFuture<Void> trimmed = new CompletableFuture<>();
        ledger.trimConsumedLedgersInBackground(trimmed);
        return trimmed;
    }

    private static List<WrittenEntry> append(ManagedLedgerImpl ledger, int entryCount, Random random)
            throws Exception {
        List<WrittenEntry> written = new ArrayList<>(entryCount);
        for (int index = 0; index < entryCount; index++) {
            String payload = "entry-" + index + "-" + "x".repeat(random.nextInt(48));
            written.add(new WrittenEntry(ledger.addEntry(payload.getBytes(UTF_8)), payload));
        }
        return written;
    }

    private static void assertUnread(ManagedCursor cursor, List<WrittenEntry> expected, Random random)
            throws Exception {
        assertThat(cursor.getNumberOfEntriesInBacklog(true)).as("%s backlog", cursor.getName())
                .isEqualTo(expected.size());
        List<WrittenEntry> actual = new ArrayList<>();
        while (actual.size() < expected.size()) {
            List<Entry> batch = cursor.readEntries(random.nextInt(1, 6));
            try {
                assertThat(batch).as("read more entries for %s", cursor.getName()).isNotEmpty();
                for (Entry entry : batch) {
                    actual.add(new WrittenEntry(entry.getPosition(), new String(entry.getData(), UTF_8)));
                }
            } finally {
                batch.forEach(Entry::release);
            }
        }
        assertThat(actual).as("%s unread positions and payloads", cursor.getName()).containsExactlyElementsOf(expected);
        List<Entry> tail = cursor.readEntries(1);
        try {
            assertThat(tail).as("end of %s backlog", cursor.getName()).isEmpty();
        } finally {
            tail.forEach(Entry::release);
        }
    }

    private record CursorCheckpoint(int cumulativeAck, int individualAck) {
        void apply(ManagedCursor cursor, List<WrittenEntry> log) throws Exception {
            cursor.markDelete(log.get(cumulativeAck).position());
            cursor.delete(log.get(individualAck).position());
        }

        List<WrittenEntry> unread(List<WrittenEntry> log) {
            List<WrittenEntry> result = new ArrayList<>(log.subList(cumulativeAck + 1, log.size()));
            result.remove(individualAck - cumulativeAck - 1);
            return result;
        }
    }

    private record WrittenEntry(Position position, String payload) {
    }

    private record Manifest(long version, List<LedgerLocation> ledgers) {
    }

    private record LedgerLocation(long id, UUID offloadId, boolean complete, boolean bookKeeperDeleted) {
        static LedgerLocation from(LedgerInfo info) {
            var context = info.getOffloadContext();
            UUID uuid = context.hasUidMsb() ? new UUID(context.getUidMsb(), context.getUidLsb()) : null;
            return new LedgerLocation(info.getLedgerId(), uuid, context.isComplete(), context.isBookkeeperDeleted());
        }
    }

    private static final class TrimResponseStore extends FaultInjectionMetadataStore {
        private final String trimPath;
        private final AtomicReference<Long> expectedVersion = new AtomicReference<>();
        private final CompletableFuture<Stat> committed = new CompletableFuture<>();
        private final CompletableFuture<Stat> response = new CompletableFuture<>();

        private TrimResponseStore(FaultInjectionMetadataStore delegate, String trimPath) {
            super(delegate);
            this.trimPath = trimPath;
        }

        @Override
        public CompletableFuture<Stat> put(String path, byte[] value, Optional<Long> version, Set<Option> options) {
            Long armedVersion = expectedVersion.get();
            if (trimPath.equals(path) && armedVersion != null && version.equals(Optional.of(armedVersion))
                    && expectedVersion.compareAndSet(armedVersion, null)) {
                return super.put(path, value, version, options).thenCompose(stat -> {
                    committed.complete(stat);
                    return response;
                });
            }
            return super.put(path, value, version, options);
        }

        void deliverResponse() {
            committed.thenAccept(response::complete);
        }
    }

    private static final class TrimOffloader extends MockLedgerOffloader implements AutoCloseable {
        Map<Long, UUID> copies() {
            return offloads.entrySet().stream().collect(Collectors.toMap(
                    entry -> entry.getValue().getId(), Map.Entry::getKey));
        }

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
            } catch (Exception error) {
                return CompletableFuture.failedFuture(error);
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
            for (UUID id : offloads.keySet()) {
                if (offloads.remove(id) instanceof MockOffloadReadHandle handle) {
                    releaseEntries(handle);
                }
            }
        }

        private static void releaseEntries(MockOffloadReadHandle handle) {
            handle.entries.forEach(ByteBuf::release);
            handle.entries.clear();
        }
    }
}
