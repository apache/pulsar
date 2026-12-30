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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import io.netty.buffer.ByteBuf;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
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
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.assertj.core.api.SoftAssertions;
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
                assertEquals(shadowML.currentLedgerEntries, 1);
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

    private static void replicate(ShadowManagedLedgerImpl shadow, Position position, int size) throws Exception {
        CompletableFuture<Position> future = new CompletableFuture<>();
        shadow.asyncAddEntry(new byte[size], new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                future.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, position);
        assertEquals(future.get(5, TimeUnit.SECONDS), position);
    }

    private static void assertCounters(ShadowManagedLedgerImpl shadow, long currentEntries, long currentSize,
                                       long totalEntries, long totalSize) {
        SoftAssertions.assertSoftly(softly -> {
            softly.assertThat(shadow.getCurrentLedgerEntries()).as("current ledger entries").isEqualTo(currentEntries);
            softly.assertThat(shadow.getCurrentLedgerSize()).as("current ledger size").isEqualTo(currentSize);
            softly.assertThat(shadow.getNumberOfEntries()).as("total entries").isEqualTo(totalEntries);
            softly.assertThat(shadow.getTotalSize()).as("total size").isEqualTo(totalSize);
        });
    }

    @Test(timeOut = 30000)
    public void testShadowCountsEntriesOfCurrentLedger() throws Exception {
        ManagedLedgerConfig sourceConfig = defaultConfig()
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1);
        ManagedLedgerConfig shadowConfig = defaultConfig()
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1);
        // A closed ledger with three 1-byte entries, then an open ledger with five 10-byte entries
        ManagedLedger source = factory.open("source_counters", sourceConfig);
        Position closedLedgerEntry = source.addEntry(new byte[1]);
        source.addEntry(new byte[1]);
        source.addEntry(new byte[1]);
        source.close();
        source = factory.open("source_counters", sourceConfig);
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            positions.add(source.addEntry(new byte[10]));
        }

        ShadowManagedLedgerImpl shadow = openShadowManagedLedger("shadow_counters", "source_counters", shadowConfig);
        assertEquals(shadow.currentLedger.getId(), positions.get(0).getLedgerId());
        assertCounters(shadow, 5, 50, 8, 53);
        assertEquals(shadow.getEstimatedBacklogSize(positions.get(1)), 30);

        ManagedCursor cursor = shadow.openCursor("cursor", InitialPosition.Earliest);
        cursor.skipEntries(6, ManagedCursor.IndividualDeletedEntries.Exclude);
        assertEquals(cursor.getMarkDeletedPosition(), positions.get(2));
        assertEquals(cursor.getNumberOfEntriesInBacklog(true), 2);
        assertEquals(shadow.getEstimatedBacklogSize(), 20);

        Position newEntry = source.addEntry(new byte[10]);
        replicate(shadow, newEntry, 10);
        assertCounters(shadow, 6, 60, 9, 63);
        assertEquals(shadow.getEstimatedBacklogSize(positions.get(1)), 40);
        assertEquals(shadow.getEstimatedBacklogSize(), 30);

        // A lagging replicator sends entries that the shadow already counted when it was opened
        replicate(shadow, closedLedgerEntry, 1);
        replicate(shadow, positions.get(4), 10);
        assertCounters(shadow, 6, 60, 9, 63);

        replicate(shadow, newEntry, 10);
        cursor.markDelete(newEntry);
        assertEquals(shadow.getEstimatedBacklogSize(), 0);
    }

    /**
     * Makes the reads of the managed ledger's metadata wait for the returned future. They then return the latest value.
     */
    private CompletableFuture<Void> holdMetadataReads(MetadataStoreExtended store, String name) {
        CompletableFuture<Void> release = new CompletableFuture<>();
        String path = "/managed-ledgers/" + name;
        doAnswer(invocation -> release.thenCompose(__ -> metadataStore.get(path))).when(store).get(path);
        return release;
    }

    private static ManagedLedgerConfig shadowConfig(String sourceName) {
        ManagedLedgerConfig config = defaultConfig();
        config.setShadowSourceName(sourceName);
        config.setProperties(Map.of(ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY, "source_topic"));
        return config;
    }

    private ManagedLedgerImpl openSourceManagedLedgerWithOneEntry(String name) throws Exception {
        ManagedLedgerImpl source = (ManagedLedgerImpl) factory.open(name, defaultConfig()
                .setMaxEntriesPerLedger(3)
                .setRetentionTime(-1, TimeUnit.DAYS)
                .setRetentionSizeInMB(-1));
        source.addEntry(new byte[10]);
        return source;
    }

    @Test(timeOut = 30000)
    public void testShadowCountsEntriesOfNewSourceLedger() throws Exception {
        ManagedLedgerImpl source = openSourceManagedLedgerWithOneEntry("source_new_ledger");
        List<Position> positions = new ArrayList<>();
        positions.add(source.getLastConfirmedEntry());
        var store = spy(metadataStore);
        @Cleanup("shutdown") ManagedLedgerFactoryImpl shadowFactory = new ManagedLedgerFactoryImpl(store, bkc);
        ShadowManagedLedgerImpl shadow = (ShadowManagedLedgerImpl)
                shadowFactory.open("shadow_new_ledger", shadowConfig(source.getName()));
        assertCounters(shadow, 1, 10, 1, 10);

        // The shadow gets the source update only when the new ledger of the source already has entries
        CompletableFuture<Void> deliverUpdates = holdMetadataReads(store, source.getName());
        for (int i = 0; i < 4; i++) {
            positions.add(source.addEntry(new byte[10]));
        }
        Position firstOfNewLedger = positions.get(3);
        assertEquals(firstOfNewLedger.getEntryId(), 0);
        assertNotEquals(shadow.currentLedger.getId(), firstOfNewLedger.getLedgerId());
        deliverUpdates.complete(null);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(shadow.currentLedger.getId(), firstOfNewLedger.getLedgerId());
            assertCounters(shadow, 2, 20, 5, 50);
        });
        assertEquals(shadow.getEstimatedBacklogSize(firstOfNewLedger), 10);

        for (Position position : positions) {
            replicate(shadow, position, 10);
        }
        assertCounters(shadow, 2, 20, 5, 50);

        source.asyncTruncate().get(5, TimeUnit.SECONDS);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertCounters(shadow, 2, 20, 2, 20));
    }

    @Test(timeOut = 30000)
    public void testShadowCountsSourceUpdateReceivedWhileOpening() throws Exception {
        ManagedLedgerImpl source = openSourceManagedLedgerWithOneEntry("source_update_opening");
        var store = spy(metadataStore);
        PulsarMockBookKeeper shadowBk = spy(bkc);
        @Cleanup("shutdown") ManagedLedgerFactoryImpl shadowFactory = new ManagedLedgerFactoryImpl(store, shadowBk);
        CompletableFuture<Void> continueOpening = holdMetadataReads(store, "shadow_update_opening");
        CompletableFuture<ManagedLedger> open = new CompletableFuture<>();
        shadowFactory.asyncOpen("shadow_update_opening", shadowConfig(source.getName()),
                new AsyncCallbacks.OpenLedgerCallback() {
                    @Override
                    public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                        open.complete(ledger);
                    }

                    @Override
                    public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                        open.completeExceptionally(exception);
                    }
                }, null, null);
        verify(store, timeout(5000)).get("/managed-ledgers/shadow_update_opening");

        for (int i = 0; i < 4; i++) {
            source.addEntry(new byte[10]);
        }
        // The shadow opens the new ledger of the source once it has handled the source update
        verify(shadowBk, timeout(5000).times(2)).newOpenLedgerOp();
        continueOpening.complete(null);
        ShadowManagedLedgerImpl shadow = (ShadowManagedLedgerImpl) open.get(5, TimeUnit.SECONDS);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertCounters(shadow, 2, 20, 5, 50));
    }

    @Test(timeOut = 30000)
    public void testShadowDoesNotCountMissingSourceLedger() throws Exception {
        ManagedLedgerImpl source = openSourceManagedLedgerWithOneEntry("source_missing_ledger");
        var store = spy(metadataStore);
        @Cleanup("shutdown") ManagedLedgerFactoryImpl shadowFactory = new ManagedLedgerFactoryImpl(store, bkc);
        ShadowManagedLedgerImpl shadow = (ShadowManagedLedgerImpl)
                shadowFactory.open("shadow_missing_ledger", shadowConfig(source.getName()));
        long firstLedgerId = shadow.currentLedger.getId();

        // The last ledger is closed with entries, but no longer in BookKeeper when the shadow gets the source update
        CompletableFuture<Void> deliverUpdates = holdMetadataReads(store, source.getName());
        for (int i = 0; i < 4; i++) {
            source.addEntry(new byte[10]);
        }
        long lastLedgerId = source.terminate().getLedgerId();
        assertNotEquals(lastLedgerId, firstLedgerId);
        bkc.deleteLedger(lastLedgerId);
        deliverUpdates.complete(null);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(ledgerIds(shadow), Set.of(firstLedgerId));
            assertCounters(shadow, 3, 30, 3, 30);
        });
    }

    @Test(timeOut = 30000)
    public void testShadowCountsTrimmedLedgersListedAgainBySource() throws Exception {
        ManagedLedgerImpl source = openSourceManagedLedgerWithClosedLedgers("source_listed_again");
        ShadowManagedLedgerImpl shadow = openShadowManagedLedger("shadow_listed_again", source.getName());
        assertCounters(shadow, 1, 10, 5, 50);

        CompletableFuture<Void> trim = new CompletableFuture<>();
        shadow.trimConsumedLedgersInBackground(trim);
        trim.get(5, TimeUnit.SECONDS);
        assertCounters(shadow, 1, 10, 1, 10);

        // A lagging replicator sends an entry of a ledger that the shadow has trimmed
        replicate(shadow, PositionFactory.create(source.ledgers.firstKey(), 0), 10);
        assertCounters(shadow, 1, 10, 1, 10);

        // The next source update still lists the ledgers that only the shadow has trimmed
        source.addEntry(new byte[10]);
        source.addEntry(new byte[10]);
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            assertEquals(ledgerIds(shadow), ledgerIds(source));
            assertCounters(shadow, 1, 10, 7, 70);
        });
    }

    /**
     * An open of a source ledger by the shadow. It stays in progress until the test completes it.
     */
    private record HeldOpen(LedgerHandle handle, CompletableFuture<ReadHandle> result) {
        /**
         * Completes the open with a handle that reports the given number of 10-byte entries. The last add confirmed of
         * a handle that is opened without recovery can be behind the entries of the ledger.
         */
        void complete(int entries) {
            doReturn(entries - 1L).when(handle).getLastAddConfirmed();
            doReturn(entries * 10L).when(handle).getLength();
            result.complete(handle);
        }
    }

    private static BlockingQueue<HeldOpen> holdLedgerOpens(PulsarMockBookKeeper spiedBookKeeper) {
        BlockingQueue<HeldOpen> opens = new LinkedBlockingQueue<>();
        doAnswer(newOpen -> {
            OpenBuilder builder = spy((OpenBuilder) newOpen.callRealMethod());
            doAnswer(execute -> ((CompletableFuture<?>) execute.callRealMethod()).thenCompose(handle -> {
                HeldOpen open = new HeldOpen(spy((LedgerHandle) handle), new CompletableFuture<>());
                opens.add(open);
                return open.result();
            })).when(builder).execute();
            return builder;
        }).when(spiedBookKeeper).newOpenLedgerOp();
        return opens;
    }

    private static HeldOpen nextOpen(BlockingQueue<HeldOpen> opens, long ledgerId) throws Exception {
        HeldOpen open = opens.poll(5, TimeUnit.SECONDS);
        assertNotNull(open);
        assertEquals(open.handle().getId(), ledgerId);
        return open;
    }

    @Test(timeOut = 30000)
    public void testShadowCountsSourceLedgerOpenedSeveralTimes() throws Exception {
        ManagedLedgerImpl source = openSourceManagedLedgerWithOneEntry("source_opened_again");
        PulsarMockBookKeeper shadowBk = spy(bkc);
        @Cleanup("shutdown") ManagedLedgerFactoryImpl shadowFactory =
                new ManagedLedgerFactoryImpl(metadataStore, shadowBk);
        ShadowManagedLedgerImpl shadow = (ShadowManagedLedgerImpl)
                shadowFactory.open("shadow_opened_again", shadowConfig(source.getName()));
        BlockingQueue<HeldOpen> opens = holdLedgerOpens(shadowBk);

        // Every source update that the shadow gets before it has opened the new ledger opens that ledger again
        source.addEntry(new byte[10]);
        source.addEntry(new byte[10]);
        Position firstOfNewLedger = source.addEntry(new byte[10]);
        assertEquals(firstOfNewLedger.getEntryId(), 0);
        HeldOpen firstOpen = nextOpen(opens, firstOfNewLedger.getLedgerId());
        source.setProperty("update", "1");
        HeldOpen secondOpen = nextOpen(opens, firstOfNewLedger.getLedgerId());
        source.setProperty("update", "2");
        HeldOpen thirdOpen = nextOpen(opens, firstOfNewLedger.getLedgerId());

        firstOpen.complete(0);
        awaitExecutorTasks(shadow);
        assertSame(shadow.currentLedger, firstOpen.handle());
        assertCounters(shadow, 0, 0, 3, 30);
        replicate(shadow, firstOfNewLedger, 10);
        assertCounters(shadow, 1, 10, 4, 40);

        // This handle doesn't include the replicated entry yet
        secondOpen.complete(0);
        awaitExecutorTasks(shadow);
        assertCounters(shadow, 1, 10, 4, 40);
        assertEquals(shadow.getLastConfirmedEntry(), firstOfNewLedger);
        assertSame(shadow.currentLedger, firstOpen.handle());
        verify(secondOpen.handle()).closeAsync();

        // This handle includes an entry that is not replicated yet
        Position secondOfNewLedger = source.addEntry(new byte[10]);
        thirdOpen.complete(2);
        awaitExecutorTasks(shadow);
        assertCounters(shadow, 2, 20, 5, 50);
        assertEquals(shadow.getLastConfirmedEntry(), secondOfNewLedger);
        replicate(shadow, secondOfNewLedger, 10);
        assertCounters(shadow, 2, 20, 5, 50);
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
}
