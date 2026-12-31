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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import io.netty.buffer.ByteBuf;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.client.api.OpenBuilder;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ScanOutcome;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.util.ManagedLedgerUtils;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class ShadowManagedLedgerImplTest extends MockedBookKeeperTestCase {

    private ShadowManagedLedgerImpl openShadowManagedLedger(String name, String sourceName)
            throws ManagedLedgerException, InterruptedException {
        return openShadowManagedLedger(name, sourceName, defaultConfig());
    }

    private ShadowManagedLedgerImpl openShadowManagedLedger(String name, String sourceName, ManagedLedgerConfig config)
            throws ManagedLedgerException, InterruptedException {
        config.setShadowSourceName(sourceName);
        Map<String, String> properties = new HashMap<>();
        properties.put(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY, "source_topic");
        config.setProperties(properties);
        ManagedLedger shadowML = factory.open(name, config);
        assertTrue(shadowML instanceof ShadowManagedLedgerImpl);
        return (ShadowManagedLedgerImpl) shadowML;
    }

    @Test
    public void testMigrationDoesNotUpdateShadowLedgerProperties() throws Exception {
        factory.open("source_migration");
        String shadowName = "shadow_migration";
        ShadowManagedLedgerImpl shadowLedger = openShadowManagedLedger(shadowName, "source_migration");
        var originalInfo = factory.getManagedLedgerInfo(shadowName);

        assertThatThrownBy(() -> shadowLedger.asyncMigrate().get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(ManagedLedgerException.class);
        assertFalse(shadowLedger.isMigrated());
        assertEquals(shadowLedger.getProperties(), originalInfo.properties);
        assertEquals(factory.getManagedLedgerInfo(shadowName).version, originalInfo.version);
    }

    @Test(timeOut = 20000)
    public void testLateCursorLedgerIsDeletedAfterCreationTimeout() throws Exception {
        ManagedLedgerImpl sourceLedger = (ManagedLedgerImpl) factory.open("source_late_cursor");
        sourceLedger.addEntry(new byte[1]);
        ShadowManagedLedgerImpl shadowLedger = openShadowManagedLedger("shadow_late_cursor", "source_late_cursor",
                defaultConfig().setMetadataOperationsTimeoutSeconds(1));
        ManagedCursorImpl cursor = (ManagedCursorImpl) shadowLedger.openCursor("cursor");
        assertTrue(cursorLedgerIds().isEmpty());

        // Hold the creation of the cursor ledger until the cursor has given up on it.
        CompletableFuture<Void> createGate = bkc.promiseAfter(0);
        cursor.startCreatingNewMetadataLedger();
        Awaitility.await().untilAsserted(() -> assertEquals(cursor.state, ManagedCursorImpl.State.NoLedger));
        assertTrue(cursorLedgerIds().isEmpty());

        // Hold the next BookKeeper operation (the expected deletion), so the late ledger can be observed.
        CompletableFuture<Void> deleteGate = bkc.promiseAfter(0);
        createGate.complete(null);
        Awaitility.await().untilAsserted(() -> assertEquals(cursorLedgerIds().size(), 1));
        deleteGate.complete(null);

        Awaitility.await().untilAsserted(() -> assertEquals(cursorLedgerIds(), List.of(),
                "late cursor ledger must be deleted"));
        assertLedgersRemainInBookKeeper(ledgerIds(sourceLedger));
    }

    private List<Long> cursorLedgerIds() {
        return bkc.getLedgerMap().entrySet().stream()
                .filter(e -> e.getValue().getLedgerMetadata().getCustomMetadata().containsKey("pulsar/cursor"))
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    @Test
    public void testForceRecoveryDoesNotSkipTheLastLedgerOfTheSource() throws Exception {
        ManagedLedger sourceML = factory.open("source_force_recovery", defaultConfig());
        sourceML.addEntry("entry".getBytes());

        ManagedLedgerConfig config = defaultConfig();
        config.setLedgerForceRecovery(true);
        // Opening the source's last ledger for the shadow succeeds, opening it again in
        // ManagedLedgerImpl#initialize fails
        bkc.failAfter(1, BKException.Code.LedgerRecoveryException);
        assertThatThrownBy(() -> openShadowManagedLedger("shadow_force_recovery", "source_force_recovery", config))
                .isInstanceOf(ManagedLedgerException.class);
    }

    @Test(timeOut = 30000)
    public void testRewindWhileInstallingShadowLedger() throws Exception {
        @Cleanup
        ManagedLedger source = factory.open("source_roll", defaultConfig().setMaxEntriesPerLedger(2)
                .setRetentionTime(-1, TimeUnit.SECONDS).setRetentionSizeInMB(-1));
        source.addEntry(new byte[] {0});
        PulsarMockBookKeeper shadowBookKeeper = spy(bkc);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl shadowFactory = new ManagedLedgerFactoryImpl(metadataStore, shadowBookKeeper);
        ManagedLedgerConfig config = defaultConfig();
        config.setShadowSourceName(source.getName());
        config.setProperties(Map.of(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY, "source_topic"));
        ShadowManagedLedgerImpl shadow = (ShadowManagedLedgerImpl) shadowFactory.open("shadow_roll", config);
        ManagedCursor cursor = shadow.openCursor("cursor");
        // Rewind after the new handle is installed, while the shadow still sees the previous LAC.
        CompletableFuture<Position> rewound = new CompletableFuture<>();
        OpenBuilder open = spy(bkc.newOpenLedgerOp());
        doAnswer(invocation -> {
            CompletableFuture<?> handle = (CompletableFuture<?>) invocation.callRealMethod();
            return handle.thenApply(result -> {
                LedgerHandle next = spy((LedgerHandle) result);
                doAnswer(lac -> {
                    if (shadow.getCurrentLedger() == next && !rewound.isDone()) {
                        cursor.rewind();
                        rewound.complete(cursor.getReadPosition());
                    }
                    return lac.callRealMethod();
                }).when(next).getLastAddConfirmed();
                return next;
            });
        }).when(open).execute();
        doReturn(open).doCallRealMethod().when(shadowBookKeeper).newOpenLedgerOp();
        Position tail = source.addEntry(new byte[] {1});
        Position during = rewound.get(5, TimeUnit.SECONDS);
        Awaitility.await().until(() -> tail.equals(shadow.getLastConfirmedEntry()));
        List<Entry> entries = cursor.readEntries(1);
        try {
            assertThat(entries).extracting(Entry::getPosition).containsExactly(tail);
            assertThat(during).isEqualTo(tail);
        } finally {
            entries.forEach(Entry::release);
        }
    }

    private CompletableFuture<Void> pauseShadowLedgerOpen(PulsarMockBookKeeper shadowBookKeeper) {
        CompletableFuture<Void> resume = new CompletableFuture<>();
        OpenBuilder open = spy(bkc.newOpenLedgerOp());
        doAnswer(invocation -> {
            CompletableFuture<?> handle = (CompletableFuture<?>) invocation.callRealMethod();
            return handle.thenCombine(resume, (result, ignored) -> result);
        }).when(open).execute();
        doReturn(open).when(shadowBookKeeper).newOpenLedgerOp();
        return resume;
    }

    @Test(timeOut = 30000)
    public void testResetToSourceTailWhileOpeningNextLedger() throws Exception {
        @Cleanup
        ManagedLedger source = factory.open("source_reset", defaultConfig().setMaxEntriesPerLedger(3)
                .setRetentionTime(-1, TimeUnit.SECONDS).setRetentionSizeInMB(-1));
        Position first = source.addEntry(new byte[] {0});
        PulsarMockBookKeeper shadowBookKeeper = spy(bkc);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl shadowFactory = new ManagedLedgerFactoryImpl(metadataStore, shadowBookKeeper);
        ManagedLedgerConfig config = defaultConfig();
        config.setShadowSourceName(source.getName());
        config.setProperties(Map.of(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY, "source_topic"));
        ShadowManagedLedgerImpl shadow = (ShadowManagedLedgerImpl) shadowFactory.open("shadow_reset", config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) shadow.openCursor("cursor");

        Position second = source.addEntry(new byte[] {1});
        CompletableFuture<Void> resume = pauseShadowLedgerOpen(shadowBookKeeper);
        Position tail;
        try {
            tail = source.addEntry(new byte[] {2});
            Awaitility.await().until(() -> shadow.getNextValidLedger(first.getLedgerId()) != null);
            assertThat(shadow.getLastConfirmedEntry()).isEqualTo(first);
            // The source has published the final count, but the shadow still has the old handle and LAC.
            assertThat(shadow.isValidReadPosition(tail)).isTrue();
            assertThat(shadow.isConfirmedEntry(tail)).isFalse();
            long nextLedgerId = shadow.getNextValidLedger(first.getLedgerId());
            Position next = PositionFactory.create(nextLedgerId, 0);
            assertThat(shadow.getLastDispatchablePosition(entry -> true, next)
                    .get(5, TimeUnit.SECONDS)).isEqualTo(first);
            cursor.resetCursor(next);
            assertThat(cursor.getReadPosition()).isEqualTo(next);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(tail);
            assertThat(cursor.getEstimatedSizeSinceMarkDeletePosition()).isZero();
            assertThat(cursor.getNumberOfEntriesInStorage()).isZero();

            cursor.markDelete(tail);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(PositionFactory.create(nextLedgerId, -1));
            assertThat(cursor.getEstimatedSizeSinceMarkDeletePosition()).isZero();
            assertThat(cursor.getNumberOfEntriesInStorage()).isZero();

            cursor.resetCursor(tail);
            assertThat(cursor.getReadPosition()).isEqualTo(tail);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(second);
            assertThat(cursor.getEstimatedSizeSinceMarkDeletePosition()).isZero();
            assertThat(cursor.getNumberOfEntriesInStorage()).isZero();
        } finally {
            resume.complete(null);
        }
        Awaitility.await().until(() -> tail.equals(shadow.getLastConfirmedEntry()));
        assertThat(shadow.isConfirmedEntry(tail)).isTrue();
        List<Entry> entries = cursor.readEntries(1);
        try {
            assertThat(entries).extracting(Entry::getPosition).containsExactly(tail);
        } finally {
            entries.forEach(Entry::release);
        }
    }

    @Test(timeOut = 30000)
    public void testReadAndSkipWhileOpeningReplacementLedger() throws Exception {
        @Cleanup
        ManagedLedger source = factory.open("source_replacement", defaultConfig());
        PulsarMockBookKeeper shadowBookKeeper = spy(bkc);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl shadowFactory = new ManagedLedgerFactoryImpl(metadataStore, shadowBookKeeper);
        ManagedLedgerConfig config = defaultConfig();
        config.setShadowSourceName(source.getName());
        config.setProperties(Map.of(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY, "source_topic"));
        ShadowManagedLedgerImpl shadow = (ShadowManagedLedgerImpl) shadowFactory.open("shadow_replacement", config);
        ManagedCursor cursor = shadow.openCursor("cursor");
        long emptyLedger = shadow.getCurrentLedger().getId();

        // The source retries the failed first write on a new ledger. Let its metadata reach the shadow,
        // but keep the new read handle in flight while the cursor polls and skips.
        CompletableFuture<Void> resume = pauseShadowLedgerOpen(shadowBookKeeper);
        Position first;
        try {
            bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);
            first = source.addEntry(new byte[] {1});
            Awaitility.await().until(() -> shadow.ledgerExists(first.getLedgerId())
                    && !shadow.ledgerExists(emptyLedger));
            assertThat(shadow.getCurrentLedger().getId()).isEqualTo(emptyLedger);
            cursor.rewind();
            assertThat(cursor.getReadPosition()).isEqualTo(first);
            List<Entry> poll = cursor.readEntries(1);
            try {
                assertThat(poll).isEmpty();
            } finally {
                poll.forEach(Entry::release);
            }

            // With no confirmed entries, skip must finish without waiting for the new handle.
            // Run it on another thread so the finally block can release the open even on timeout.
            Position markDeleted = cursor.getMarkDeletedPosition();
            cachedExecutor.submit(() -> {
                cursor.skipEntries(1, ManagedCursor.IndividualDeletedEntries.Exclude);
                return null;
            }).get(5, TimeUnit.SECONDS);
            assertThat(cursor.getMarkDeletedPosition()).isEqualTo(markDeleted);
            assertThat(cursor.getReadPosition()).isEqualTo(first);
        } finally {
            resume.complete(null);
        }
        Awaitility.await().until(() -> first.equals(shadow.getLastConfirmedEntry()));
        List<Entry> entries = cursor.readEntries(1);
        try {
            assertThat(entries).extracting(Entry::getPosition).containsExactly(first);
        } finally {
            entries.forEach(Entry::release);
        }
        // The same skip must now count the newly confirmed entry.
        cursor.skipEntries(1, ManagedCursor.IndividualDeletedEntries.Exclude);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(first);
    }

    private ShadowManagedLedgerImpl openShadowWithFailingSubsequentOpens(ManagedLedger source,
            ManagedLedgerFactoryImpl shadowFactory, PulsarMockBookKeeper shadowBookKeeper) throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setShadowSourceName(source.getName());
        config.setProperties(Map.of(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY, "source_topic"));
        ShadowManagedLedgerImpl shadow = (ShadowManagedLedgerImpl) shadowFactory.open("shadow_terminated", config);
        // Keep the original shadow handle while source metadata updates continue to arrive.
        OpenBuilder failedOpen = mock(OpenBuilder.class, RETURNS_SELF);
        doReturn(CompletableFuture.failedFuture(BKException.create(BKException.Code.ReadException)))
                .when(failedOpen).execute();
        doReturn(failedOpen).when(shadowBookKeeper).newOpenLedgerOp();
        return shadow;
    }

    private static CompletableFuture<List<Position>> readOne(ManagedCursor cursor, Position limit) {
        return readPositions(cursor, 1, limit);
    }

    private static CompletableFuture<List<Position>> readPositions(ManagedCursor cursor, int count, Position limit) {
        return ManagedLedgerUtils.readEntries(cursor, count, limit).thenApply(entries -> {
            try {
                return entries.stream().map(Entry::getPosition).toList();
            } finally {
                entries.forEach(Entry::release);
            }
        });
    }

    @Test(timeOut = 30000)
    public void testReadPastEmptyLedgerWhenShadowHandleLagsTermination() throws Exception {
        @Cleanup
        ManagedLedger source = factory.open("source_terminated", defaultConfig().setMaxEntriesPerLedger(2)
                .setRetentionTime(-1, TimeUnit.SECONDS).setRetentionSizeInMB(-1));
        Position first = source.addEntry(new byte[] {0});
        PulsarMockBookKeeper shadowBookKeeper = spy(bkc);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl shadowFactory = new ManagedLedgerFactoryImpl(metadataStore, shadowBookKeeper);
        ShadowManagedLedgerImpl shadow = openShadowWithFailingSubsequentOpens(source, shadowFactory, shadowBookKeeper);
        ManagedCursor cursor = shadow.openCursor("cursor");

        Position tail = source.addEntry(new byte[] {1});
        Awaitility.await().until(() -> shadow.getNextValidLedger(tail.getLedgerId()) != null);
        long emptyLedger = shadow.getNextValidLedger(tail.getLedgerId());
        cursor.markDelete(tail);
        cursor.rewind();
        Position start = PositionFactory.create(emptyLedger, 0);
        assertThat(cursor.getReadPosition()).isEqualTo(start);
        bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);
        Position replacement = source.addEntry(new byte[] {2});
        assertThat(replacement.getLedgerId()).isGreaterThan(emptyLedger);
        source.terminate();
        Awaitility.await().until(() -> replacement.equals(shadow.getLastConfirmedEntry()));
        // Finish processing the termination notification before allowing on-demand opens for reads.
        CompletableFuture.runAsync(() -> { }, shadow.getExecutor()).get(5, TimeUnit.SECONDS);
        doCallRealMethod().when(shadowBookKeeper).newOpenLedgerOp();
        assertThat(shadow.getCurrentLedger().getId()).isEqualTo(first.getLedgerId());
        assertThat(cursor.getReadPosition()).isEqualTo(start);
        assertThat(cursor.hasMoreEntries()).isTrue();

        // Bound the read so a stuck cursor fails the assertion instead of continually rescheduling.
        assertThat(readOne(cursor, start).get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.getReadPosition()).isGreaterThan(start);
        assertThat(readOne(cursor, PositionFactory.LATEST).get(5, TimeUnit.SECONDS)).containsExactly(replacement);

        // A new search from the ACK boundary must not probe entry zero of the discarded ledger.
        assertThat(cursor.findNewestMatching(entry -> {
            entry.release();
            return true;
        })).isEqualTo(replacement);
    }

    @Test(timeOut = 30000)
    public void testShadowReadDuringCombinedRolloverAndTermination() throws Exception {
        @Cleanup
        ManagedLedgerImpl source = (ManagedLedgerImpl) factory.open("source_combined", defaultConfig()
                .setMaxEntriesPerLedger(2).setRetentionTime(-1, TimeUnit.SECONDS).setRetentionSizeInMB(-1));
        source.addEntry(new byte[] {0});
        PulsarMockBookKeeper shadowBookKeeper = spy(bkc);
        // A real read-only BookKeeper handle can keep the LAC from open even after the source closes it.
        OpenBuilder open = spy(bkc.newOpenLedgerOp());
        doAnswer(invocation -> {
            CompletableFuture<?> handle = (CompletableFuture<?>) invocation.callRealMethod();
            return handle.thenApply(result -> {
                LedgerHandle original = spy((LedgerHandle) result);
                doReturn(0L).when(original).getLastAddConfirmed();
                return original;
            });
        }).when(open).execute();
        doReturn(open).when(shadowBookKeeper).newOpenLedgerOp();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl shadowFactory = new ManagedLedgerFactoryImpl(metadataStore, shadowBookKeeper);
        ShadowManagedLedgerImpl shadow = openShadowWithFailingSubsequentOpens(source, shadowFactory, shadowBookKeeper);
        ManagedCursor cursor = shadow.openCursor("cursor");
        Position tail = source.addEntry(new byte[] {1});
        Awaitility.await().until(() -> shadow.getNextValidLedger(tail.getLedgerId()) != null);

        // A single metadata notification can cover both closing the next ledger and terminating its successor.
        var updates = shadow.getSourceManagedLedgerInfoCallback();
        shadowFactory.getMetaStore().unwatchManagedLedgerInfo(source.getName(), updates);
        Position first = source.addEntry(new byte[] {2});
        source.addEntry(new byte[] {3});
        Position end = source.addEntry(new byte[] {4});
        source.terminate();
        cursor.seek(first);
        assertThat(shadow.getLedgersInfo().get(first.getLedgerId()).getEntries()).isZero();

        // Poll just before the shadow processes the closed ledger counts. It must keep the first entry.
        ManagedLedgerInfo latest = spy(source.getManagedLedgerInfo());
        CompletableFuture<Void> beforeCounts = new CompletableFuture<>();
        CompletableFuture<List<Position>> poll = beforeCounts.thenCompose(__ -> readOne(cursor, first));
        doAnswer(invocation -> {
            beforeCounts.complete(null);
            return invocation.callRealMethod();
        }).doCallRealMethod().when(latest).getLedgerInfosCount();
        updates.onUpdate(latest, source.ledgersStat);
        assertThat(poll.get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.getReadPosition()).isEqualTo(first);
        Awaitility.await().until(() -> end.equals(shadow.getLastConfirmedEntry()));
        CompletableFuture.runAsync(() -> { }, shadow.getExecutor()).get(5, TimeUnit.SECONDS);
        doCallRealMethod().when(shadowBookKeeper).newOpenLedgerOp();
        assertThat(readOne(cursor, PositionFactory.LATEST).get(5, TimeUnit.SECONDS)).containsExactly(first);

        // The original handle still points at the first ledger, but both tail and first are confirmed.
        assertThat(shadow.getCurrentLedger().getId()).isEqualTo(tail.getLedgerId());
        assertThat(shadow.getCurrentLedger().getLastAddConfirmed()).isZero();
        cursor.rewind();
        assertThat(cursor.getReadPosition()).isEqualTo(tail);
        // Bound each read so a failure to advance cannot keep rescheduling the same read.
        assertThat(readOne(cursor, tail).get(5, TimeUnit.SECONDS)).containsExactly(tail);
        assertThat(readOne(cursor, tail.getNext()).get(5, TimeUnit.SECONDS)).isEmpty();
        assertThat(cursor.getReadPosition()).isEqualTo(first);

        cursor.rewind();
        assertThat(readPositions(cursor, 2, end).get(5, TimeUnit.SECONDS)).containsExactly(tail, first);
        cursor.rewind();
        List<Position> scanned = new ArrayList<>();
        assertThat(cursor.scan(Optional.empty(), entry -> scanned.add(entry.getPosition()), 2, 10, 5000)
                .get(5, TimeUnit.SECONDS)).isEqualTo(ScanOutcome.COMPLETED);
        assertThat(scanned).containsExactly(tail, first, first.getNext(), end);

        cursor.skipEntries(2, ManagedCursor.IndividualDeletedEntries.Exclude);
        assertThat(cursor.getMarkDeletedPosition()).isEqualTo(first);
        cursor.rewind();
        assertThat(readOne(cursor, end).get(5, TimeUnit.SECONDS)).containsExactly(first.getNext());
    }

    @DataProvider
    public Object[][] shadowNavigationSeeds() {
        Object[][] seeds = new Object[3][1];
        for (int i = 0; i < seeds.length; i++) {
            seeds[i][0] = 0x5A0000L + i * 104729L;
        }
        return seeds;
    }

    @Test(dataProvider = "shadowNavigationSeeds", timeOut = 30000)
    public void testRandomizedShadowNavigation(long seed) throws Exception {
        Random random = new Random(seed);
        int capacity = random.nextInt(2, 6);
        @Cleanup
        ManagedLedgerImpl source = (ManagedLedgerImpl) factory.open("source_navigation", defaultConfig()
                .setMaxEntriesPerLedger(capacity).setRetentionTime(-1, TimeUnit.SECONDS).setRetentionSizeInMB(-1));
        List<Position> written = new ArrayList<>();
        written.add(source.addEntry(new byte[] {0}));
        PulsarMockBookKeeper shadowBookKeeper = spy(bkc);
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl shadowFactory = new ManagedLedgerFactoryImpl(metadataStore, shadowBookKeeper);
        ShadowManagedLedgerImpl shadow = openShadowWithFailingSubsequentOpens(source, shadowFactory, shadowBookKeeper);
        ManagedCursor cursor = shadow.openCursor("cursor");
        for (int i = 1; i < capacity; i++) {
            written.add(source.addEntry(new byte[] {(byte) i}));
        }
        long original = written.getFirst().getLedgerId();
        Awaitility.await().until(() -> shadow.getNextValidLedger(original) != null);
        long discarded = shadow.getNextValidLedger(original);

        // The shadow sees the empty successor, then receives all later rollovers and termination together.
        var updates = shadow.getSourceManagedLedgerInfoCallback();
        shadowFactory.getMetaStore().unwatchManagedLedgerInfo(source.getName(), updates);
        int fullLedgers = random.nextInt(3, 9);
        int count = capacity * fullLedgers + random.nextInt(1, capacity);
        for (int i = capacity; i < count; i++) {
            if (i % capacity == 0 && (i == capacity || random.nextBoolean())) {
                bkc.addEntryFailAfter(0, BKException.Code.BookieHandleNotAvailableException);
            }
            written.add(source.addEntry(new byte[] {(byte) i}));
        }
        assertThat(written.get(capacity).getLedgerId()).isGreaterThan(discarded);
        assertThat(source.terminate()).isEqualTo(written.getLast());
        updates.onUpdate(source.getManagedLedgerInfo(), source.ledgersStat);
        awaitExecutorTasks(shadow);
        doCallRealMethod().when(shadowBookKeeper).newOpenLedgerOp();
        assertThat(shadow.getCurrentLedger().getId()).isEqualTo(original);
        assertThat(shadow.getLastConfirmedEntry()).isEqualTo(written.getLast());
        assertThat(shadow.getNextValidPosition(written.get(capacity - 1))).isEqualTo(written.get(capacity));

        // Skip from the original handle into later ledgers. Only read entries from the new ledgers.
        int start = 1;
        for (int ledger = 1; ledger < fullLedgers; ledger++) {
            int next = ledger * capacity + random.nextInt(capacity);
            String context = "seed=" + seed + ", start=" + start + ", next=" + next + ", written=" + written;
            cursor.skipEntries(next - start, ManagedCursor.IndividualDeletedEntries.Exclude);
            Position markDelete = cursor.getMarkDeletedPosition();
            assertThat(written.stream().filter(p -> p.compareTo(markDelete) <= 0).count()).as(context).isEqualTo(next);
            cursor.rewind();
            assertThat(cursor.getReadPosition()).as(context).isEqualTo(written.get(next));
            assertThat(cursor.getNumberOfEntriesInBacklog(true)).as(context).isEqualTo(count - next);

            // Search only the unacknowledged suffix, including a threshold just before it.
            for (int index : new int[] {next - 1, next, random.nextInt(next, count), count - 1}) {
                Position threshold = written.get(index);
                Position match = cursor.findNewestMatching(entry -> {
                    try {
                        return entry.getPosition().compareTo(threshold) <= 0;
                    } finally {
                        entry.release();
                    }
                });
                assertThat(match).as(context).isEqualTo(index < next ? null : threshold);
            }
            int limit = random.nextInt(next, count - 1);
            assertThat(readPositions(cursor, count, written.get(limit)).get(5, TimeUnit.SECONDS))
                    .as(context).isEqualTo(written.subList(next, limit + 1));
            // Widen without rewinding so a skipped boundary entry cannot be recovered by the test itself.
            assertThat(readPositions(cursor, count, PositionFactory.LATEST).get(5, TimeUnit.SECONDS))
                    .as(context).isEqualTo(written.subList(limit + 1, count));
            start = next;
        }
    }

    @Test
    public void testShadowWrites() throws Exception {
        ManagedLedgerImpl sourceML = (ManagedLedgerImpl) factory.open("source_ML", defaultConfig()
                .setMaxEntriesPerLedger(2)
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1));
        byte[] data = new byte[10];
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            Position pos = sourceML.addEntry(data);
            log.info().attr("position", pos).log("Added entry");
            positions.add(pos);
        }
        log.info().attr("currentLedgerId", sourceML.currentLedger.getId()).log("Current ledger");
        assertEquals(sourceML.ledgers.size(), 3);

        ShadowManagedLedgerImpl shadowML = openShadowManagedLedger("shadow_ML", "source_ML");
        //After init, the state should be the same.
        assertEquals(shadowML.ledgers.size(), 3);
        assertEquals(sourceML.currentLedger.getId(), shadowML.currentLedger.getId());
        assertEquals(sourceML.lastConfirmedEntry, shadowML.lastConfirmedEntry);

        //Add new data to source ML
        Position newPos = sourceML.addEntry(data);

        //Add new data to source ML, and a new ledger rolled
        Awaitility.await().untilAsserted(() -> {
            assertEquals(sourceML.ledgers.size(), 4);
            assertEquals(shadowML.ledgers.size(), 4);
            assertEquals(sourceML.lastConfirmedEntry, shadowML.lastConfirmedEntry);
        });
        log.info().attr("sourceLCE", sourceML.lastConfirmedEntry)
                .attr("shadowLCE", shadowML.lastConfirmedEntry).log("Last confirmed entries");

        {// test write entry with ledgerId < currentLedger
            CompletableFuture<Position> future = new CompletableFuture<>();
            shadowML.asyncAddEntry(data, new AsyncCallbacks.AddEntryCallback() {
                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    future.complete(position);
                }

                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                    future.completeExceptionally(exception);
                }
            }, positions.get(2));
            assertEquals(future.get(), positions.get(2));
            // LCE is not updated.
            log.info().attr("sourceLCE", sourceML.lastConfirmedEntry)
                    .attr("shadowLCE", shadowML.lastConfirmedEntry)
                    .log("Last confirmed entries after write to old ledger");
            assertNotEquals(sourceML.lastConfirmedEntry, shadowML.lastConfirmedEntry);
        }

        {// test write entry with ledgerId == currentLedger
            newPos = sourceML.addEntry(data);
            assertEquals(sourceML.ledgers.size(), 4);
            assertNotEquals(sourceML.lastConfirmedEntry, shadowML.lastConfirmedEntry);

            CompletableFuture<Position> future = new CompletableFuture<>();
            shadowML.asyncAddEntry(data, new AsyncCallbacks.AddEntryCallback() {
                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    future.complete(position);
                }

                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                    future.completeExceptionally(exception);
                }
            }, newPos);
            assertEquals(future.get(), newPos);
            // LCE should be updated.
            log.info().attr("sourceLCE", sourceML.lastConfirmedEntry)
                    .attr("shadowLCE", shadowML.lastConfirmedEntry)
                    .log("Last confirmed entries after write to current ledger");
            assertEquals(sourceML.lastConfirmedEntry, shadowML.lastConfirmedEntry);
        }

        {// test write entry with ledgerId > currentLedger
            Position fakePos = PositionFactory.create(newPos.getLedgerId() + 1, newPos.getEntryId());

            CompletableFuture<Position> future = new CompletableFuture<>();
            shadowML.asyncAddEntry(data, new AsyncCallbacks.AddEntryCallback() {
                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    future.complete(position);
                }

                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                    future.completeExceptionally(exception);
                }
            }, fakePos);
            //This write will be queued unit new ledger is rolled in source.

            sourceML.addEntry(data); // new ledger rolled.
            sourceML.addEntry(data);
            Awaitility.await().untilAsserted(() -> {
                assertEquals(shadowML.ledgers.size(), 5);
                assertEquals(shadowML.currentLedgerEntries, 0);
            });
            assertEquals(future.get(), fakePos);
            // LCE should be updated.
            log.info().attr("sourceLCE", sourceML.lastConfirmedEntry)
                    .attr("shadowLCE", shadowML.lastConfirmedEntry)
                    .log("Last confirmed entries after write to future ledger");
            assertEquals(sourceML.lastConfirmedEntry, shadowML.lastConfirmedEntry);
        }
    }

    private ManagedLedgerImpl openSourceManagedLedgerWithClosedLedgers(String name) throws Exception {
        ManagedLedgerImpl sourceML = (ManagedLedgerImpl) factory.open(name, defaultConfig()
                .setMaxEntriesPerLedger(2)
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1));
        byte[] data = new byte[10];
        for (int i = 0; i < 5; i++) {
            sourceML.addEntry(data);
        }
        assertEquals(sourceML.ledgers.size(), 3);
        return sourceML;
    }

    private static Set<Long> ledgerIds(ManagedLedgerImpl ml) {
        return ml.ledgers.values().stream().map(LedgerInfo::getLedgerId).collect(Collectors.toSet());
    }

    private void assertLedgersRemainInBookKeeper(Set<Long> ledgerIds) {
        Awaitility.await().during(1, TimeUnit.SECONDS).atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                assertTrue(bkc.getLedgers().containsAll(ledgerIds),
                        "Ledgers " + ledgerIds + " should remain in " + bkc.getLedgers()));
    }

    @Test
    public void testShadowTrimmingKeepsSourceLedgers() throws Exception {
        ManagedLedgerImpl sourceML = openSourceManagedLedgerWithClosedLedgers("source_ML_trim");
        Set<Long> sourceLedgerIds = ledgerIds(sourceML);

        // The shadow uses the default zero retention and has no cursors, so its closed ledgers are trimmable.
        ShadowManagedLedgerImpl shadowML = openShadowManagedLedger("shadow_ML_trim", "source_ML_trim");
        assertEquals(ledgerIds(shadowML), sourceLedgerIds);

        CompletableFuture<Void> promise = new CompletableFuture<>();
        shadowML.trimConsumedLedgersInBackground(promise);
        promise.get(10, TimeUnit.SECONDS);
        assertEquals(shadowML.ledgers.size(), 1);

        assertLedgersRemainInBookKeeper(sourceLedgerIds);
        assertEquals(ledgerIds(sourceML), sourceLedgerIds);
    }

    @Test(timeOut = 20000)
    public void testShadowTrimDoesNotTrustTheOpenLedgerEntryCount() throws Exception {
        ManagedLedgerImpl source = openSourceManagedLedgerWithClosedLedgers("source_trim_count");
        ShadowManagedLedgerImpl shadow = openShadowManagedLedger("shadow_trim_count", source.getName());
        // The shadow missed the source's close notification before receiving the removal.
        for (long count : List.of(0L, 1L)) {
            long id = shadow.ledgers.firstKey();
            shadow.doDeleteLedgers(List.of(new LedgerInfo().setLedgerId(id).setEntries(count)));
            assertEquals(shadow.getLastTrimmedPosition(), PositionFactory.create(id, Long.MAX_VALUE));
        }
    }

    @Test(timeOut = 20000)
    public void testShadowTrimSkipsMissingCandidates() throws Exception {
        ManagedLedgerImpl source = openSourceManagedLedgerWithClosedLedgers("source_trim_missing");
        ShadowManagedLedgerImpl shadow = spy(openShadowManagedLedger("shadow_trim_missing", source.getName()));
        long missingRegularId = shadow.ledgers.firstKey();
        long missingOffloadedId = shadow.ledgers.higherKey(missingRegularId);
        shadow.ledgers.get(missingOffloadedId)
                .setTimestamp(shadow.getClock().millis()).setOffloadContext().setComplete(true);

        OffloadPrefixTest.MockLedgerOffloader offloader = new OffloadPrefixTest.MockLedgerOffloader();
        offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(0L);
        shadow.getConfig().setLedgerOffloader(offloader).setRetentionTime(1, TimeUnit.DAYS).setRetentionSizeInMB(-1);
        doAnswer(inv -> {
            boolean needsDelete = (boolean) inv.callRealMethod();
            if (needsDelete) {
                shadow.ledgers.remove(missingRegularId);
                shadow.ledgers.remove(missingOffloadedId);
            }
            return needsDelete;
        }).when(shadow).isOffloadedNeedsDelete(any(), any());

        CompletableFuture<Void> trim = new CompletableFuture<>();
        shadow.internalTrimLedgers(false, trim);
        trim.get(5, TimeUnit.SECONDS);
        assertFalse(shadow.ledgers.containsKey(missingRegularId));
        assertFalse(shadow.ledgers.containsKey(missingOffloadedId));
    }

    @Test(timeOut = 20000)
    public void testFailedShadowDeleteTruncateDoesNotRestoreLedgersDeletedBySource() throws Exception {
        ManagedLedgerImpl source = openSourceManagedLedgerWithClosedLedgers("source_delete_trim_failure");
        long lastLedger = source.ledgers.lastKey();
        var store = spy(metadataStore);
        @Cleanup("shutdown") ManagedLedgerFactoryImpl shadowFactory = new ManagedLedgerFactoryImpl(store, bkc);
        ManagedLedgerConfig config = defaultConfig();
        config.setShadowSourceName(source.getName());
        config.setProperties(Map.of(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY, "source_topic"));
        ShadowManagedLedgerImpl shadow =
                (ShadowManagedLedgerImpl) shadowFactory.open("shadow_delete_trim_failure", config);

        CompletableFuture<Stat> write = new CompletableFuture<>();
        doReturn(write).doCallRealMethod().when(store)
                .put(eq("/managed-ledgers/" + shadow.getName()), any(byte[].class), any());

        CompletableFuture<Void> shadowDelete = new CompletableFuture<>();
        shadow.asyncDelete(new AsyncCallbacks.DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                shadowDelete.complete(null);
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                shadowDelete.completeExceptionally(exception);
            }
        }, null);
        try {
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> ledgerIds(shadow).equals(Set.of(lastLedger)));
            source.asyncTruncate().get(5, TimeUnit.SECONDS);
            source.addEntry(new byte[10]);
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() ->
                    shadow.ledgers.lastKey() > lastLedger && ledgerIds(shadow).equals(ledgerIds(source)));
        } finally {
            write.completeExceptionally(new MetadataStoreException("shadow delete truncate failed"));
        }
        assertThatThrownBy(() -> shadowDelete.get(5, TimeUnit.SECONDS)).isInstanceOf(ExecutionException.class);
        assertEquals(ledgerIds(shadow), ledgerIds(source));
    }

    @Test
    public void testShadowDeletionKeepsSourceLedgers() throws Exception {
        ManagedLedgerImpl sourceML = openSourceManagedLedgerWithClosedLedgers("source_ML_delete");
        Set<Long> sourceLedgerIds = ledgerIds(sourceML);

        ShadowManagedLedgerImpl shadowML = openShadowManagedLedger("shadow_ML_delete", "source_ML_delete");
        assertEquals(ledgerIds(shadowML), sourceLedgerIds);

        shadowML.delete();

        assertLedgersRemainInBookKeeper(sourceLedgerIds);
        assertEquals(ledgerIds(sourceML), sourceLedgerIds);
    }

    @Test
    public void testClosedShadowDeletionKeepsSourceLedgers() throws Exception {
        OffloadPrefixTest.MockLedgerOffloader offloader = new OffloadPrefixTest.MockLedgerOffloader();
        ManagedLedgerImpl sourceML = (ManagedLedgerImpl) factory.open("source_ML_closed_delete", defaultConfig()
                .setMaxEntriesPerLedger(2)
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1)
                .setLedgerOffloader(offloader));
        byte[] data = new byte[10];
        for (int i = 0; i < 5; i++) {
            sourceML.addEntry(data);
        }
        Set<Long> sourceLedgerIds = ledgerIds(sourceML);
        sourceML.offloadPrefix(sourceML.getLastConfirmedEntry());
        Set<Long> offloadedLedgerIds = Set.copyOf(offloader.offloadedLedgers());
        assertEquals(offloadedLedgerIds.size(), 2);

        ManagedLedgerConfig shadowConfig = defaultConfig().setLedgerOffloader(offloader);
        ShadowManagedLedgerImpl shadowML =
                openShadowManagedLedger("shadow_ML_closed_delete", "source_ML_closed_delete", shadowConfig);
        assertEquals(ledgerIds(shadowML), sourceLedgerIds);
        shadowML.close();

        // The shadow is no longer open, so the factory deletes it based on its stored metadata.
        CompletableFuture<Void> deleteFuture = new CompletableFuture<>();
        factory.asyncDelete("shadow_ML_closed_delete", CompletableFuture.completedFuture(shadowConfig),
                new AsyncCallbacks.DeleteLedgerCallback() {
                    @Override
                    public void deleteLedgerComplete(Object ctx) {
                        deleteFuture.complete(null);
                    }

                    @Override
                    public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                        deleteFuture.completeExceptionally(exception);
                    }
                }, null);
        deleteFuture.get(10, TimeUnit.SECONDS);
        assertThrows(ManagedLedgerException.class, () -> factory.getManagedLedgerInfo("shadow_ML_closed_delete"));

        assertLedgersRemainInBookKeeper(sourceLedgerIds);
        assertEquals(offloader.offloadedLedgers(), offloadedLedgerIds);
        assertTrue(offloader.deletedOffloads().isEmpty(), "Deleted offloads: " + offloader.deletedOffloads());
        assertEquals(ledgerIds(sourceML), sourceLedgerIds);
    }

    @Test
    public void testShadowReopenedWithoutSourceKeepsSourceLedgers() throws Exception {
        ManagedLedgerImpl sourceML = openSourceManagedLedgerWithClosedLedgers("source_ML_reopen");
        Set<Long> sourceLedgerIds = ledgerIds(sourceML);

        ShadowManagedLedgerImpl shadowML = openShadowManagedLedger("shadow_ML_reopen", "source_ML_reopen");
        assertEquals(ledgerIds(shadowML), sourceLedgerIds);
        shadowML.close();

        // Open the stored shadow metadata without a shadow source, as happens when the source property is no
        // longer part of the topic properties.
        ManagedLedgerImpl reopenedML = (ManagedLedgerImpl) factory.open("shadow_ML_reopen", defaultConfig());
        assertFalse(reopenedML instanceof ShadowManagedLedgerImpl);
        assertTrue(reopenedML.getProperties().containsKey(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY));

        CompletableFuture<Void> promise = new CompletableFuture<>();
        reopenedML.trimConsumedLedgersInBackground(promise);
        promise.get(10, TimeUnit.SECONDS);
        assertLedgersRemainInBookKeeper(sourceLedgerIds);

        reopenedML.delete();
        assertLedgersRemainInBookKeeper(sourceLedgerIds);
        assertEquals(ledgerIds(sourceML), sourceLedgerIds);
    }

    @DataProvider
    public Object[][] storedEntryCounts() {
        return new Object[][]{{0}, {1}};
    }

    @Test(timeOut = 20000, dataProvider = "storedEntryCounts")
    public void testReopenedShadowReadsUnacknowledgedEntries(int storedEntries) throws Exception {
        ManagedLedgerImpl source = (ManagedLedgerImpl) factory.open("source_reopen_read", defaultConfig()
                .setMaxEntriesPerLedger(3)
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1));
        byte[] data = new byte[10];
        List<Position> positions = new ArrayList<>();
        while (positions.size() < storedEntries) {
            positions.add(source.addEntry(data));
        }

        // The shadow stores the ledger with its current entry count while the source is still writing to it
        ShadowManagedLedgerImpl shadow = openShadowManagedLedger("shadow_reopen_read", source.getName());
        assertEquals(factory.getManagedLedgerInfo(shadow.getName()).ledgers.get(0).entries, storedEntries);
        ManagedCursor cursor = shadow.openCursor("cursor", InitialPosition.Earliest);
        if (storedEntries > 0) {
            // All the entries that the stored entry count includes are acknowledged
            cursor.markDelete(positions.get(storedEntries - 1));
        }

        // The source fills the ledger and rolls over to a new one
        while (positions.size() < 4) {
            positions.add(source.addEntry(data));
        }
        Awaitility.await().until(() -> shadow.currentLedger.getId() == source.currentLedger.getId());
        shadow.close();

        ShadowManagedLedgerImpl reopenedShadow = openShadowManagedLedger(shadow.getName(), source.getName());
        ManagedCursor reopenedCursor = reopenedShadow.openCursor("cursor");
        List<Position> readPositions = new ArrayList<>();
        while (reopenedCursor.hasMoreEntries()) {
            for (Entry entry : reopenedCursor.readEntries(10)) {
                readPositions.add(entry.getPosition());
                entry.release();
            }
        }
        assertEquals(readPositions, positions.subList(storedEntries, positions.size()));
    }

    @Test
    public void testShadowSourcePropertyCannotBeRemoved() throws Exception {
        openSourceManagedLedgerWithClosedLedgers("source_ML_property");
        ShadowManagedLedgerImpl shadowML = openShadowManagedLedger("shadow_ML_property", "source_ML_property");
        assertThrows(ManagedLedgerException.class,
                () -> shadowML.deleteProperty(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY));
        assertTrue(shadowML.getProperties().containsKey(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY));
    }

    @Test
    public void testInactiveShadowDoesNotRollOver() throws Exception {
        ManagedLedgerImpl sourceML = (ManagedLedgerImpl) factory.open("source_inactive", defaultConfig());
        byte[] data = new byte[10];
        sourceML.addEntry(data);
        ManagedLedgerConfig shadowConfig = defaultConfig();
        shadowConfig.setInactiveLedgerRollOverTime(1, TimeUnit.MILLISECONDS);
        ShadowManagedLedgerImpl shadowML =
                openShadowManagedLedger("shadow_inactive", "source_inactive", shadowConfig);

        Position position = sourceML.addEntry(data);
        CompletableFuture<Position> future = new CompletableFuture<>();
        shadowML.asyncAddEntry(data, new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position pos, ByteBuf entryData, Object ctx) {
                future.complete(pos);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, position);
        assertEquals(future.get(5, TimeUnit.SECONDS), position);

        // The current ledger has entries and is inactive for longer than the rollover time.
        assertThat(shadowML.currentLedgerEntries).isPositive();
        Awaitility.await().until(() -> System.currentTimeMillis()
                > shadowML.getLastAddEntryTime() + shadowConfig.getInactiveLedgerRollOverTimeMs());

        assertThat(shadowML.checkInactiveLedgerAndRollOver())
                .as("the shadow must leave the rollover to its source").isFalse();
        assertThat(shadowML.getState()).isEqualTo(ManagedLedgerImpl.State.LedgerOpened);
        assertThat(shadowML.currentLedger.getId()).isEqualTo(sourceML.currentLedger.getId());
        assertThat(ledgerIds(shadowML)).isEqualTo(ledgerIds(sourceML));
    }

    @Test
    public void testShadowOffloadKeepsSourceOffloadedData() throws Exception {
        // The offload of the source never completes, so its ledger metadata keeps an offload id that is in use.
        OffloadPrefixTest.MockLedgerOffloader offloader = new OffloadPrefixTest.MockLedgerOffloader() {
            @Override
            public CompletableFuture<Void> offload(ReadHandle ledger, UUID uuid, Map<String, String> extraMetadata) {
                offloads.putIfAbsent(ledger.getId(), uuid);
                return new CompletableFuture<>();
            }
        };
        ManagedLedgerImpl sourceML = (ManagedLedgerImpl) factory.open("source_ML_offload", defaultConfig()
                .setMaxEntriesPerLedger(2)
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1)
                .setLedgerOffloader(offloader));
        byte[] data = new byte[10];
        for (int i = 0; i < 5; i++) {
            sourceML.addEntry(data);
        }
        long firstLedgerId = sourceML.ledgers.firstKey();
        sourceML.asyncOffloadPrefix(sourceML.getLastConfirmedEntry(), new AsyncCallbacks.OffloadCallback() {
            @Override
            public void offloadComplete(Position pos, Object ctx) {
            }

            @Override
            public void offloadFailed(ManagedLedgerException exception, Object ctx) {
            }
        }, null);
        Awaitility.await().untilAsserted(() -> {
            assertTrue(offloader.offloadedLedgers().contains(firstLedgerId));
            assertTrue(sourceML.ledgers.get(firstLedgerId).getOffloadContext().hasUidMsb());
        });
        UUID sourceOffloadId = offloader.offloads.get(firstLedgerId);

        ShadowManagedLedgerImpl shadowML = openShadowManagedLedger("shadow_ML_offload", "source_ML_offload",
                defaultConfig().setLedgerOffloader(offloader));
        assertTrue(shadowML.ledgers.get(firstLedgerId).getOffloadContext().hasUidMsb());

        CompletableFuture<Position> shadowOffload = new CompletableFuture<>();
        shadowML.asyncOffloadPrefix(shadowML.getLastConfirmedEntry(), new AsyncCallbacks.OffloadCallback() {
            @Override
            public void offloadComplete(Position pos, Object ctx) {
                shadowOffload.complete(pos);
            }

            @Override
            public void offloadFailed(ManagedLedgerException exception, Object ctx) {
                shadowOffload.completeExceptionally(exception);
            }
        }, null);

        Awaitility.await().during(1, TimeUnit.SECONDS).atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertTrue(offloader.deletedOffloads().isEmpty(), "Deleted offloads: " + offloader.deletedOffloads());
            assertEquals(offloader.offloads.get(firstLedgerId), sourceOffloadId);
        });
        assertTrue(shadowOffload.isCompletedExceptionally());
    }

    @Test
    public void testShadowAutomaticOffloadAndOffloadLagTrimmingKeepSourceData() throws Exception {
        // The source offloads its first ledger and keeps the BookKeeper copy of it.
        OffloadPrefixTest.MockLedgerOffloader sourceOffloader = new OffloadPrefixTest.MockLedgerOffloader();
        sourceOffloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(TimeUnit.HOURS.toMillis(1));
        ManagedLedgerImpl sourceML = (ManagedLedgerImpl) factory.open("source_ML_auto_offload", defaultConfig()
                .setMaxEntriesPerLedger(2)
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1)
                .setLedgerOffloader(sourceOffloader));
        byte[] data = new byte[10];
        for (int i = 0; i < 5; i++) {
            sourceML.addEntry(data);
        }
        Set<Long> sourceLedgerIds = ledgerIds(sourceML);
        long firstLedgerId = sourceML.ledgers.firstKey();
        long secondLedgerId = sourceML.ledgers.higherKey(firstLedgerId);
        sourceML.offloadPrefix(PositionFactory.create(secondLedgerId, 0));
        assertTrue(sourceML.ledgers.get(firstLedgerId).getOffloadContext().isComplete());
        assertEquals(sourceOffloader.offloadedLedgers(), Set.of(firstLedgerId));
        UUID sourceOffloadId = sourceOffloader.offloads.get(firstLedgerId);

        // The shadow offloads everything automatically and removes offloaded ledgers from BookKeeper at once.
        // Its clock is ahead of the offload timestamp of the source, so the deletion lag has already passed.
        OffloadPrefixTest.MockLedgerOffloader shadowOffloader = new OffloadPrefixTest.MockLedgerOffloader();
        shadowOffloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(0L);
        shadowOffloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(0L);
        Clock shadowClock = Clock.offset(Clock.systemUTC(), Duration.ofMinutes(1));
        ShadowManagedLedgerImpl shadowML = openShadowManagedLedger("shadow_ML_auto_offload",
                "source_ML_auto_offload", defaultConfig()
                        .setRetentionTime(-1, TimeUnit.DAYS)
                        .setRetentionSizeInMB(-1)
                        .setLedgerOffloader(shadowOffloader)
                        .setClock(shadowClock));
        assertEquals(ledgerIds(shadowML), sourceLedgerIds);
        assertTrue(shadowML.ledgers.get(firstLedgerId).getOffloadContext().isComplete());

        shadowML.maybeOffloadInBackground(ManagedLedgerImpl.AUTOMATIC_OFFLOAD_TRIGGER);
        awaitExecutorTasks(shadowML);
        CompletableFuture<Void> trimPromise = new CompletableFuture<>();
        shadowML.trimConsumedLedgersInBackground(trimPromise);
        trimPromise.get(10, TimeUnit.SECONDS);
        shadowML.maybeOffloadInBackground(ManagedLedgerImpl.AUTOMATIC_OFFLOAD_TRIGGER);
        awaitExecutorTasks(shadowML);

        assertLedgersRemainInBookKeeper(sourceLedgerIds);
        assertTrue(shadowOffloader.offloadedLedgers().isEmpty(),
                "Offloaded by the shadow: " + shadowOffloader.offloadedLedgers());
        assertTrue(shadowOffloader.deletedOffloads().isEmpty(),
                "Deleted by the shadow: " + shadowOffloader.deletedOffloads());
        assertTrue(sourceOffloader.deletedOffloads().isEmpty(),
                "Deleted offloads: " + sourceOffloader.deletedOffloads());
        assertEquals(sourceOffloader.offloads.get(firstLedgerId), sourceOffloadId);
        assertEquals(ledgerIds(sourceML), sourceLedgerIds);
        assertTrue(sourceML.ledgers.get(firstLedgerId).getOffloadContext().isComplete());
        assertFalse(sourceML.ledgers.get(firstLedgerId).getOffloadContext().isBookkeeperDeleted());
    }

    /**
     * Waits until the tasks submitted so far to the executor of the managed ledger have run. Offload requests of
     * a managed ledger run on its executor, so this waits for them to be processed.
     */
    private static void awaitExecutorTasks(ManagedLedgerImpl ml) throws Exception {
        CompletableFuture<Void> barrier = new CompletableFuture<>();
        ml.executor.execute(() -> barrier.complete(null));
        barrier.get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testAddTimeoutCheckKeepsShadowOnSourceLedgers() throws Exception {
        ManagedLedgerImpl sourceML = (ManagedLedgerImpl) factory.open("source_ML_add_timeout", defaultConfig()
                .setMaxEntriesPerLedger(2)
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1));
        byte[] data = new byte[10];
        sourceML.addEntry(data);
        ShadowManagedLedgerImpl shadowML = openShadowManagedLedger("shadow_ML_add_timeout", "source_ML_add_timeout",
                defaultConfig()
                        .setAddEntryTimeoutSeconds(30)
                        .setRetentionTime(-1, TimeUnit.DAYS)
                        .setRetentionSizeInMB(-1));

        // The first entry of the source's next ledger is replicated before the shadow has opened that ledger.
        Position position = PositionFactory.create(sourceML.currentLedger.getId() + 1, 0);
        CompletableFuture<Position> future = new CompletableFuture<>();
        shadowML.asyncAddEntry(data, new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position pos, ByteBuf entryData, Object ctx) {
                future.complete(pos);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, position);
        awaitExecutorTasks(shadowML);
        OpAddEntry waitingAdd = shadowML.pendingAddEntries.peek();
        assertThat(waitingAdd).isNotNull();
        // Make the add older than the timeout.
        waitingAdd.lastInitTime = System.nanoTime() - TimeUnit.HOURS.toNanos(2);
        shadowML.scheduleAddTimeoutCheck();
        awaitExecutorTasks(shadowML);

        // The source rolls over to the ledger that the add waits for.
        sourceML.addEntry(data);
        assertThat(sourceML.addEntry(data)).isEqualTo(position);

        assertThat(future.get(10, TimeUnit.SECONDS)).isEqualTo(position);
        assertThat(ledgerIds(shadowML)).as("ledgers of the shadow").isEqualTo(ledgerIds(sourceML));
        assertThat(shadowML.currentLedger.getId()).isEqualTo(position.getLedgerId());
    }

    private String storedShadowSource(String name) throws Exception {
        Map<String, String> properties = factory.getManagedLedgerInfo(name).properties;
        return properties == null ? null : properties.get(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY);
    }

    private void deleteThroughFactory(String name, ManagedLedgerConfig config) throws Exception {
        CompletableFuture<Void> deleteFuture = new CompletableFuture<>();
        factory.asyncDelete(name, CompletableFuture.completedFuture(config),
                new AsyncCallbacks.DeleteLedgerCallback() {
                    @Override
                    public void deleteLedgerComplete(Object ctx) {
                        deleteFuture.complete(null);
                    }

                    @Override
                    public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                        deleteFuture.completeExceptionally(exception);
                    }
                }, null);
        deleteFuture.get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testExistingManagedLedgerOpenedAsShadowStoresSourceProperty() throws Exception {
        ManagedLedgerImpl sourceML = openSourceManagedLedgerWithClosedLedgers("source_ML_converted");
        Set<Long> sourceLedgerIds = ledgerIds(sourceML);

        // An existing managed ledger is created without properties, as for a partition of a partitioned topic
        // whose shadow source is later set in the partitioned topic metadata.
        ManagedLedger existingML = factory.open("shadow_ML_converted", defaultConfig());
        existingML.close();
        assertEquals(storedShadowSource("shadow_ML_converted"), null);

        ShadowManagedLedgerImpl shadowML = openShadowManagedLedger("shadow_ML_converted", "source_ML_converted");
        assertEquals(ledgerIds(shadowML), sourceLedgerIds);
        shadowML.close();

        assertEquals(storedShadowSource("shadow_ML_converted"), "source_topic");

        // Deleting it without the shadow source in the config keeps the ledgers of the source.
        deleteThroughFactory("shadow_ML_converted", null);
        assertLedgersRemainInBookKeeper(sourceLedgerIds);
        assertEquals(ledgerIds(sourceML), sourceLedgerIds);
    }

    @Test
    public void testShadowWithoutStoredSourcePropertyDeletionKeepsSourceLedgers() throws Exception {
        ManagedLedgerImpl sourceML = openSourceManagedLedgerWithClosedLedgers("source_ML_unmarked");
        Set<Long> sourceLedgerIds = ledgerIds(sourceML);

        ShadowManagedLedgerImpl shadowML = openShadowManagedLedger("shadow_ML_unmarked", "source_ML_unmarked");
        assertEquals(ledgerIds(shadowML), sourceLedgerIds);
        shadowML.close();

        // Store the metadata as written by earlier versions: the source ledgers without the shadow source property.
        MetaStore store = factory.getMetaStore();
        CompletableFuture<Void> updateFuture = new CompletableFuture<>();
        store.getManagedLedgerInfo("shadow_ML_unmarked", false, new MetaStore.MetaStoreCallback<>() {
            @Override
            public void operationComplete(ManagedLedgerInfo mlInfo, Stat stat) {
                ManagedLedgerInfo unmarkedInfo = new ManagedLedgerInfo();
                unmarkedInfo.addAllLedgerInfos(mlInfo.getLedgerInfosList());
                store.asyncUpdateLedgerIds("shadow_ML_unmarked", unmarkedInfo, stat,
                        new MetaStore.MetaStoreCallback<>() {
                            @Override
                            public void operationComplete(Void result, Stat stat) {
                                updateFuture.complete(null);
                            }

                            @Override
                            public void operationFailed(ManagedLedgerException.MetaStoreException e) {
                                updateFuture.completeExceptionally(e);
                            }
                        });
            }

            @Override
            public void operationFailed(ManagedLedgerException.MetaStoreException e) {
                updateFuture.completeExceptionally(e);
            }
        });
        updateFuture.get(10, TimeUnit.SECONDS);
        assertEquals(storedShadowSource("shadow_ML_unmarked"), null);
        assertEquals(factory.getManagedLedgerInfo("shadow_ML_unmarked").ledgers.stream()
                .map(li -> li.ledgerId).collect(Collectors.toSet()), sourceLedgerIds);

        // The shadow source is supplied through the config used for the deletion.
        ManagedLedgerConfig deleteConfig = defaultConfig();
        deleteConfig.setProperties(Map.of(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY, "source_topic"));
        deleteThroughFactory("shadow_ML_unmarked", deleteConfig);
        assertThrows(ManagedLedgerException.class, () -> factory.getManagedLedgerInfo("shadow_ML_unmarked"));

        assertLedgersRemainInBookKeeper(sourceLedgerIds);
        assertEquals(ledgerIds(sourceML), sourceLedgerIds);
    }

    private record SourceInfo(ManagedLedgerInfo info, Stat stat) {
    }

    private SourceInfo readSourceInfo(String name) throws Exception {
        CompletableFuture<SourceInfo> sourceInfo = new CompletableFuture<>();
        factory.getMetaStore().getManagedLedgerInfo(name, false, new MetaStore.MetaStoreCallback<>() {
            @Override
            public void operationComplete(ManagedLedgerInfo mlInfo, Stat stat) {
                sourceInfo.complete(new SourceInfo(mlInfo, stat));
            }

            @Override
            public void operationFailed(ManagedLedgerException.MetaStoreException e) {
                sourceInfo.completeExceptionally(e);
            }
        });
        return sourceInfo.get(5, TimeUnit.SECONDS);
    }

    @DataProvider
    public Object[][] firstReadHasSourceUpdate() {
        return new Object[][]{{false}, {true}};
    }

    @Test(timeOut = 30000, dataProvider = "firstReadHasSourceUpdate")
    public void testOpenWhenSourceUpdateArrivesBeforeFirstRead(boolean firstReadHasSourceUpdate) throws Exception {
        String sourceName = "source_update_before_read_" + firstReadHasSourceUpdate;
        ManagedLedgerImpl source = (ManagedLedgerImpl) factory.open(sourceName, defaultConfig()
                .setMaxEntriesPerLedger(2)
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1));
        source.addEntry(new byte[10]);
        SourceInfo beforeUpdate = readSourceInfo(sourceName);

        // Hold the first read of the source's ledger list
        MetaStore store = spy(factory.getMetaStore());
        CompletableFuture<MetaStore.MetaStoreCallback<ManagedLedgerInfo>> firstRead = new CompletableFuture<>();
        doAnswer(invocation -> firstRead.complete(invocation.getArgument(3))).when(store)
                .getManagedLedgerInfo(eq(sourceName), eq(false), isNull(), any());

        ManagedLedgerConfig config = defaultConfig();
        config.setShadowSourceName(sourceName);
        config.setProperties(Map.of(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY, "source_topic"));
        @Cleanup ShadowManagedLedgerImpl shadow = new ShadowManagedLedgerImpl(factory, bkc, store, config,
                factory.scheduledExecutor, "shadow_update_before_read_" + firstReadHasSourceUpdate, null);
        CompletableFuture<Void> initialized = new CompletableFuture<>();
        shadow.initialize(new ManagedLedgerImpl.ManagedLedgerInitializeLedgerCallback() {
            @Override
            public void initializeComplete() {
                initialized.complete(null);
            }

            @Override
            public void initializeFailed(ManagedLedgerException e) {
                initialized.completeExceptionally(e);
            }
        }, null);
        MetaStore.MetaStoreCallback<ManagedLedgerInfo> firstReadCallback = firstRead.get(5, TimeUnit.SECONDS);
        ArgumentCaptor<MetaStore.UpdateCallback<ManagedLedgerInfo>> updateCallback = ArgumentCaptor.captor();
        verify(store).watchManagedLedgerInfo(eq(sourceName), updateCallback.capture());

        // The source rolls over. The watch reports that at some point too, but the update has to be processed before
        // the first read completes.
        source.addEntry(new byte[10]);
        source.addEntry(new byte[10]);
        SourceInfo afterUpdate = readSourceInfo(sourceName);
        assertEquals(afterUpdate.info().getLedgerInfosCount(), 2);
        updateCallback.getValue().onUpdate(afterUpdate.info(), afterUpdate.stat());
        awaitExecutorTasks(shadow);

        SourceInfo read = firstReadHasSourceUpdate ? afterUpdate : beforeUpdate;
        firstReadCallback.operationComplete(read.info(), read.stat());
        initialized.get(10, TimeUnit.SECONDS);
        assertEquals(ledgerIds(shadow), ledgerIds(source));
        assertEquals(shadow.currentLedger.getId(), source.currentLedger.getId());
        assertEquals(shadow.getLastConfirmedEntry(), source.getLastConfirmedEntry());
        assertEquals(shadow.getNumberOfEntries(), 3);

        // Later updates of the source are still applied
        source.addEntry(new byte[10]);
        source.addEntry(new byte[10]);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(ledgerIds(shadow), ledgerIds(source));
            assertEquals(shadow.currentLedger.getId(), source.currentLedger.getId());
        });
    }

    private ManagedLedgerImpl openSourceWithTwoEntriesPerLedger(String name) throws Exception {
        return (ManagedLedgerImpl) factory.open(name, defaultConfig()
                .setMaxEntriesPerLedger(2)
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1));
    }

    private static CompletableFuture<Position> replicate(ShadowManagedLedgerImpl shadow, byte[] data,
                                                         Position position) {
        CompletableFuture<Position> added = new CompletableFuture<>();
        shadow.asyncAddEntry(data, new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                added.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                added.completeExceptionally(exception);
            }
        }, position);
        return added;
    }

    /**
     * The load of a shadow that is waiting for its first open of a source ledger.
     */
    private final class ShadowLoad {
        private final String sourceName;
        private final ShadowManagedLedgerImpl shadow;
        private final CompletableFuture<ReadHandle> firstOpen = new CompletableFuture<>();
        private final CompletableFuture<MetaStore.UpdateCallback<ManagedLedgerInfo>> sourceWatch =
                new CompletableFuture<>();
        private final CompletableFuture<Void> loaded = new CompletableFuture<>();

        /**
         * @param completeOtherOpens whether other opens complete, at once, while the first one is in progress
         */
        ShadowLoad(String name, String sourceName, boolean completeOtherOpens) {
            this.sourceName = sourceName;
            BookKeeper bookKeeper = spy(bkc);
            AtomicInteger opens = new AtomicInteger();
            doAnswer(newOpen -> {
                OpenBuilder builder = spy((OpenBuilder) newOpen.callRealMethod());
                if (opens.getAndIncrement() == 0) {
                    doReturn(firstOpen).when(builder).execute();
                } else if (!firstOpen.isDone()) {
                    doAnswer(execute -> {
                        CompletableFuture<?> open = (CompletableFuture<?>) execute.callRealMethod();
                        open.get(5, TimeUnit.SECONDS);
                        return completeOtherOpens ? open : new CompletableFuture<>();
                    }).when(builder).execute();
                }
                return builder;
            }).when(bookKeeper).newOpenLedgerOp();
            // The test passes the updates of the source to the shadow
            MetaStore store = spy(factory.getMetaStore());
            doAnswer(watch -> sourceWatch.complete(watch.getArgument(1))).when(store)
                    .watchManagedLedgerInfo(eq(sourceName), any());

            ManagedLedgerConfig config = defaultConfig();
            config.setShadowSourceName(sourceName);
            config.setProperties(Map.of(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY, "source_topic"));
            shadow = new ShadowManagedLedgerImpl(factory, bookKeeper, store, config, factory.scheduledExecutor, name,
                    null);
            shadow.initialize(new ManagedLedgerImpl.ManagedLedgerInitializeLedgerCallback() {
                @Override
                public void initializeComplete() {
                    loaded.complete(null);
                }

                @Override
                public void initializeFailed(ManagedLedgerException e) {
                    loaded.completeExceptionally(e);
                }
            }, null);
            verify(bookKeeper, timeout(5000)).newOpenLedgerOp();
        }

        void updateSource() throws Exception {
            SourceInfo source = readSourceInfo(sourceName);
            sourceWatch.get(5, TimeUnit.SECONDS).onUpdate(source.info(), source.stat());
            // Wait for the update, and then for the callback of an open that it started
            awaitExecutorTasks(shadow);
            awaitExecutorTasks(shadow);
        }

        void completeFirstOpen(long ledgerId) {
            bkc.newOpenLedgerOp()
                    .withRecovery(false)
                    .withLedgerId(ledgerId)
                    .withDigestType(shadow.getConfig().getDigestType())
                    .withPassword(shadow.getConfig().getPassword())
                    .execute()
                    .whenComplete((handle, ex) -> {
                        if (ex != null) {
                            firstOpen.completeExceptionally(ex);
                        } else {
                            firstOpen.complete(handle);
                        }
                    });
        }
    }

    @Test(timeOut = 30000)
    public void testSourceRollsOverDuringShadowLoad() throws Exception {
        ManagedLedgerImpl source = openSourceWithTwoEntriesPerLedger("source_rollover_during_load");
        byte[] data = new byte[10];
        long firstLedgerId = source.addEntry(data).getLedgerId();
        ShadowLoad load = new ShadowLoad("shadow_rollover_during_load", source.getName(), true);
        @Cleanup ShadowManagedLedgerImpl shadow = load.shadow;

        source.addEntry(data);
        Position position = source.addEntry(data);
        assertThat(position.getLedgerId()).isGreaterThan(firstLedgerId);
        load.updateSource();
        load.completeFirstOpen(firstLedgerId);
        assertThat(load.loaded).succeedsWithin(Duration.ofSeconds(10));

        // No other update of the source follows
        assertThat(replicate(shadow, data, position)).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(position);
        assertEquals(shadow.currentLedger.getId(), position.getLedgerId());
        assertEquals(shadow.getLastConfirmedEntry(), position);
        assertEquals(ledgerIds(shadow), ledgerIds(source));
    }

    @DataProvider
    public Object[][] updateArrivesDuringLoad() {
        return new Object[][]{{true}, {false}};
    }

    @Test(timeOut = 30000, dataProvider = "updateArrivesDuringLoad")
    public void testSourceDeletesLastLedgerDuringShadowLoad(boolean updateArrivesDuringLoad) throws Exception {
        String sourceName = "source_delete_during_load_" + updateArrivesDuringLoad;
        String shadowName = "shadow_delete_during_load_" + updateArrivesDuringLoad;
        byte[] data = new byte[10];
        ManagedLedgerImpl source = openSourceWithTwoEntriesPerLedger(sourceName);
        long firstLedgerId = source.addEntry(data).getLedgerId();
        // The shadow has been loaded before and has a cursor
        ShadowManagedLedgerImpl earlierShadow = openShadowManagedLedger(shadowName, sourceName);
        earlierShadow.openCursor("cursor");
        earlierShadow.close();
        ShadowLoad load = new ShadowLoad(shadowName, sourceName, false);
        @Cleanup ShadowManagedLedgerImpl shadow = load.shadow;

        // A reload of the source creates an empty ledger, so that the first ledger can be deleted
        source.close();
        source = openSourceWithTwoEntriesPerLedger(sourceName);
        source.asyncTruncate().get(10, TimeUnit.SECONDS);
        Awaitility.await().until(() -> !bkc.getLedgers().contains(firstLedgerId));
        if (updateArrivesDuringLoad) {
            load.updateSource();
        }
        load.completeFirstOpen(firstLedgerId);
        assertThat(load.loaded).succeedsWithin(Duration.ofSeconds(10));

        assertEquals(shadow.currentLedger.getId(), source.currentLedger.getId());
        Position position = source.addEntry(data);
        assertThat(replicate(shadow, data, position)).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(position);
        assertEquals(shadow.getLastConfirmedEntry(), position);
    }
}
