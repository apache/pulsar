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
package org.apache.pulsar.metadata.bookkeeper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import lombok.Cleanup;
import org.apache.bookkeeper.bookie.CompactableLedgerStorage;
import org.apache.bookkeeper.bookie.ScanAndCompareGarbageCollector;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.LedgerMetadataBuilder;
import org.apache.bookkeeper.client.api.DigestType;
import org.apache.bookkeeper.conf.ServerConfiguration;
import org.apache.bookkeeper.meta.LedgerManager;
import org.apache.bookkeeper.meta.LedgerManager.LedgerRangeIterator;
import org.apache.bookkeeper.net.BookieId;
import org.apache.bookkeeper.stats.NullStatsLogger;
import org.apache.bookkeeper.versioning.Version;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.BaseMetadataStoreTest;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The garbage collection of a bookie must not delete ledgers because the bookie has missed the end of a metadata
 * migration.
 */
public class MigrationGarbageCollectionTest extends BaseMetadataStoreTest {
    private static final String BOOKIE = "bookie";

    private String zkUrl;
    private String oxiaUrl;
    private Source source;
    private DualMetadataStore store;
    private PulsarMetadataBookieDriver driver;
    private LedgerManager ledgers;
    private ServerConfiguration conf;

    /** ZooKeeper as a bookie sees it that can miss changes of the migration state. */
    private static class Source extends ZKMetadataStore {
        private volatile boolean missChanges;
        private volatile boolean failSync;
        private volatile boolean failRead;
        private volatile boolean replaceSession;
        private volatile long replacedSessions;
        private final AtomicInteger syncs = new AtomicInteger();
        private final AtomicInteger reads = new AtomicInteger();

        private Source(String url) throws MetadataStoreException {
            super(url, MetadataStoreConfig.builder().build(), true);
        }

        @Override
        public Runnable registerCancellableListener(Consumer<Notification> listener) {
            return super.registerCancellableListener(notification -> {
                if (!missChanges || !notification.getPath().equals(MigrationState.MIGRATION_FLAG_PATH)) {
                    listener.accept(notification);
                }
            });
        }

        @Override
        public long getZkSessionId() {
            return super.getZkSessionId() + replacedSessions;
        }

        @Override
        public CompletableFuture<Void> sync(String path) {
            if (path.equals(MigrationState.MIGRATION_FLAG_PATH)) {
                syncs.incrementAndGet();
                if (failSync) {
                    return CompletableFuture.failedFuture(new MetadataStoreException("Injected failure of sync"));
                }
            }
            if (replaceSession) {
                replacedSessions++;
            }
            return super.sync(path);
        }

        @Override
        public CompletableFuture<Optional<GetResult>> get(String path, Set<Option> options) {
            if (path.equals(MigrationState.MIGRATION_FLAG_PATH)) {
                reads.incrementAndGet();
                if (failRead) {
                    return CompletableFuture.failedFuture(new MetadataStoreException("Injected failure of the read"));
                }
            }
            return super.get(path, options);
        }
    }

    @BeforeMethod(alwaysRun = true)
    @Override
    public void setup() throws Exception {
        super.setup();
        zkUrl = "zk:" + zks.getConnectionString();
        oxiaUrl = "oxia://" + getOxiaServerConnectString();
        // The ledgers of an earlier test would be taken for the cluster's
        try (MetadataStoreExtended target = open(oxiaUrl)) {
            target.deleteRecursive("/ledgers").get();
        }
        startBookie();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    public void cleanup() throws Exception {
        stopBookie();
        super.cleanup();
    }

    @DataProvider
    public Object[][] phasesOnSource() {
        return new Object[][]{{null}, {MigrationPhase.COPYING}, {MigrationPhase.FAILED}};
    }

    @Test(timeOut = 60_000)
    public void testMissedEnd() throws Exception {
        create(ledgers, 1);
        create(ledgers, 3);
        migrateUnnoticed();
        createIn(oxiaUrl, 2);

        assertThat(collect(1, 2, 3)).as("Ledger 2 only exists in the new metadata store").isEmpty();
        assertThat(collect(1, 2, 3)).as("Later passes").isEmpty();

        try (MetadataStoreExtended target = open(oxiaUrl)) {
            new PulsarLedgerManager(target, "/ledgers").removeLedgerMetadata(3, Version.ANY).get();
        }
        stopBookie();
        startBookie();
        assertThat(collect(1, 2, 3)).as("After a restart").containsExactly(3L);
    }

    @Test(timeOut = 60_000)
    public void testNoticedEnd() throws Exception {
        create(ledgers, 1);
        assertThat(collect(1, 3)).containsExactly(3L);
        migrate();
        Awaitility.await().until(() -> store.getMigrationPhase() == MigrationPhase.COMPLETED);
        createIn(oxiaUrl, 2);
        assertThat(collect(1, 2, 3)).containsExactly(3L);

        conf.setGcOverreplicatedLedgerWaitTime(1, TimeUnit.MILLISECONDS);
        createClosed(ledgers, 4, "other");
        assertThat(collect(1, 2, 4)).as("Over-replicated ledger").containsExactly(4L);
    }

    @Test(timeOut = 60_000)
    public void testStateChangesWhileTargetIsListed() throws Exception {
        create(ledgers, 1);
        create(ledgers, 20_000);
        migrate();
        Awaitility.await().until(() -> store.getMigrationPhase() == MigrationPhase.COMPLETED);
        LedgerRangeIterator ranges = ledgers.getLedgerRanges(0);
        ranges.next();
        setPhase(MigrationPhase.FAILED, oxiaUrl);
        assertThatThrownBy(() -> readAll(ranges)).isInstanceOf(IOException.class).hasMessageContaining("FAILED");
    }

    @DataProvider
    public Object[][] startedAfterTheEnd() {
        return new Object[][]{{false}, {true}};
    }

    /** The coordinator can do this if the answer to its write of COMPLETED is lost. */
    @Test(dataProvider = "startedAfterTheEnd", timeOut = 60_000)
    public void testFailedWrittenOverCompleted(boolean startedAfterTheEnd) throws Exception {
        create(ledgers, 1);
        migrate();
        Awaitility.await().until(() -> store.getMigrationPhase() == MigrationPhase.COMPLETED);
        if (startedAfterTheEnd) {
            stopBookie();
            startBookie();
        }
        createIn(oxiaUrl, 2);
        setPhase(MigrationPhase.FAILED, oxiaUrl);

        assertThat(collect(1, 2)).as("Ledger 2 is live in the target store").isEmpty();
        assertThatThrownBy(() -> ledgers.readLedgerMetadata(3).get()).hasCauseInstanceOf(BKException.ZKException.class);
        assertThatThrownBy(() -> readAll(ledgers.getLedgerRanges(0))).isInstanceOf(IOException.class)
                .hasMessageContaining("had completed");
    }

    /** A ledger manager that is created afterwards reads single ledgers from ZooKeeper too. */
    @Test(timeOut = 60_000)
    public void testMetadataAfterFailedWrittenOverCompleted() throws Exception {
        migrate();
        Awaitility.await().until(() -> store.getMigrationPhase() == MigrationPhase.COMPLETED);
        createIn(oxiaUrl, 2);
        setPhase(MigrationPhase.FAILED, oxiaUrl);
        @Cleanup
        LedgerManager created = driver.getLedgerManagerFactory().newLedgerManager();
        assertThatThrownBy(() -> created.readLedgerMetadata(2).get())
                .hasCauseInstanceOf(BKException.ZKException.class);

        setPhase(MigrationPhase.COMPLETED, oxiaUrl);
        Awaitility.await().untilAsserted(() -> assertThat(collect(2, 3)).as("The state was set back")
                .containsExactly(3L));
    }

    /** The bookie has a target store after a failed migration, but ZooKeeper is still the right one. */
    @Test(timeOut = 60_000)
    public void testFailedMigrationAndSecondAttempt() throws Exception {
        create(ledgers, 1);
        setPhase(MigrationPhase.PREPARATION, oxiaUrl);
        Awaitility.await().until(() ->
                source.getChildrenFromStore(MigrationState.PARTICIPANTS_PATH).get().isEmpty());
        setPhase(MigrationPhase.FAILED, oxiaUrl);
        assertThat(collect(1, 3)).as("After the failed migration").containsExactly(3L);

        migrate();
        Awaitility.await().until(() -> store.getMigrationPhase() == MigrationPhase.COMPLETED);
        createIn(oxiaUrl, 2);
        assertThat(collect(1, 2, 3)).as("After the second attempt").containsExactly(3L);
    }

    /** Without the state, the bookie reads from ZooKeeper again. */
    @Test(timeOut = 60_000)
    public void testStateIsDeletedAfterMigration() throws Exception {
        create(ledgers, 1);
        migrate();
        Awaitility.await().until(() -> store.getMigrationPhase() == MigrationPhase.COMPLETED);
        createIn(oxiaUrl, 2);
        source.delete(MigrationState.MIGRATION_FLAG_PATH, Optional.empty()).get();
        Awaitility.await().until(() -> store.getMigrationPhase() == MigrationPhase.NOT_STARTED);
        assertThatThrownBy(() -> readAll(ledgers.getLedgerRanges(0))).isInstanceOf(IOException.class)
                .hasMessageContaining("was deleted");
        assertThat(collect(1, 2)).isEmpty();
    }

    /** The iterator may have moved on when it failed. */
    @Test(timeOut = 60_000)
    public void testFailureOfListIsRemembered() throws Exception {
        LedgerRangeIterator failing = mock(LedgerRangeIterator.class);
        when(failing.hasNext()).thenReturn(true);
        when(failing.next()).thenThrow(new IOException("Injected failure"))
                .thenReturn(new LedgerManager.LedgerRange(new TreeSet<>(Set.of(1L))));
        LedgerRangeIterator ranges = new CurrentLedgerRangeIterator(failing, store);
        assertThatThrownBy(ranges::next).isInstanceOf(IOException.class).hasMessage("Injected failure");
        assertThatThrownBy(ranges::next).isInstanceOf(IOException.class);
        assertThatThrownBy(ranges::hasNext).isInstanceOf(IOException.class);
    }

    @Test(dataProvider = "phasesOnSource", timeOut = 60_000)
    public void testLedgersAreDeletedBeforeTheEnd(MigrationPhase phase) throws Exception {
        create(ledgers, 1);
        create(ledgers, 20_000);
        if (phase != null) {
            setPhase(phase, oxiaUrl);
        }
        assertThat(collect(1, 3, 10_000, 20_000, 30_000)).containsExactly(3L, 10_000L, 30_000L);
    }

    @Test(timeOut = 60_000)
    public void testUnreadableState() throws Exception {
        create(ledgers, 1);
        // The store itself doesn't notice the state
        source.missChanges = true;
        source.put(MigrationState.MIGRATION_FLAG_PATH, "{".getBytes(), Optional.empty()).get();
        assertThat(collect(1, 3)).isEmpty();
        source.put(MigrationState.MIGRATION_FLAG_PATH, "{}".getBytes(), Optional.empty()).get();
        assertThat(collect(1, 3)).isEmpty();
        source.delete(MigrationState.MIGRATION_FLAG_PATH, Optional.empty()).get();
        assertThat(collect(1, 3)).containsExactly(3L);
    }

    @Test(timeOut = 60_000)
    public void testFailedReadOfState() throws Exception {
        conf.setGcOverreplicatedLedgerWaitTime(1, TimeUnit.MILLISECONDS);
        createClosed(ledgers, 1, "other");
        source.failRead = true;
        assertThat(collect(1, 3)).as("First pass").isEmpty();
        assertThat(source.reads.get()).isPositive();
        source.failRead = false;
        source.failSync = true;
        assertThat(collect(1, 3)).isEmpty();
        source.failSync = false;
        source.replaceSession = true;
        assertThat(collect(1, 3)).as("The read can be older than the sync").isEmpty();
        source.replaceSession = false;
        assertThat(collect(1, 3)).containsExactly(1L, 3L);
    }

    @Test(timeOut = 60_000)
    public void testEndBetweenRanges() throws Exception {
        create(ledgers, 1);
        create(ledgers, 20_000);
        LedgerRangeIterator ranges = ledgers.getLedgerRanges(0);
        assertThat(ranges.hasNext()).isTrue();
        assertThat(ranges.next().getLedgers()).containsExactly(1L);
        migrateUnnoticed();
        createIn(oxiaUrl, 10_000);
        assertThatThrownBy(() -> readAll(ranges)).isInstanceOf(IOException.class)
                .hasMessageContaining("restart");
        source.delete(MigrationState.MIGRATION_FLAG_PATH, Optional.empty()).get();
        assertThatThrownBy(() -> readAll(ranges)).as("The range must not be skipped").isInstanceOf(IOException.class);
    }

    @Test(timeOut = 60_000)
    public void testEndAfterLastRange() throws Exception {
        create(ledgers, 1);
        LedgerRangeIterator ranges = ledgers.getLedgerRanges(0);
        ranges.next();
        migrateUnnoticed();
        createIn(oxiaUrl, 10_000);
        assertThatThrownBy(ranges::hasNext).isInstanceOf(IOException.class);
    }

    /** The rest is read from the new store, but the list of the parent nodes is still from the old one. */
    @Test(timeOut = 60_000)
    public void testSwitchBetweenRanges() throws Exception {
        create(ledgers, 1);
        create(ledgers, 20_000);
        LedgerRangeIterator ranges = ledgers.getLedgerRanges(0);
        ranges.next();
        migrate();
        Awaitility.await().until(() -> store.getMigrationPhase() == MigrationPhase.COMPLETED);
        createIn(oxiaUrl, 10_000);
        assertThatThrownBy(() -> readAll(ranges)).isInstanceOf(IOException.class);
        assertThat(readAll(ledgers.getLedgerRanges(0))).containsExactly(1L, 10_000L, 20_000L);
    }

    /** The bookie got a copy of the ledger by replication after the migration that it has missed. */
    @Test(timeOut = 60_000)
    public void testMissedEndAndReplicatedLedger() throws Exception {
        conf.setGcOverreplicatedLedgerWaitTime(1, TimeUnit.MILLISECONDS);
        createClosed(ledgers, 1, "other");
        migrateUnnoticed();
        try (MetadataStoreExtended target = open(oxiaUrl);
             LedgerManager targetLedgers = new PulsarLedgerManager(target, "/ledgers")) {
            targetLedgers.removeLedgerMetadata(1, Version.ANY).get();
            createClosed(targetLedgers, 1, BOOKIE);
        }
        assertThat(collect(1)).isEmpty();
    }

    /** The migration ends after the first of the two reads, which the bookie makes before and after it has a lock. */
    @Test(timeOut = 60_000)
    public void testEndBetweenReadsOfReplicatedLedger() throws Exception {
        conf.setGcOverreplicatedLedgerWaitTime(1, TimeUnit.MILLISECONDS);
        createClosed(ledgers, 1, "other");
        AtomicInteger reads = new AtomicInteger();
        LedgerManager manager = mock(LedgerManager.class, delegatesTo(ledgers));
        doAnswer(invocation -> {
            if (reads.incrementAndGet() == 2) {
                source.missChanges = true;
                source.put(MigrationState.MIGRATION_FLAG_PATH, ObjectMapperFactory.getMapper().writer()
                        .writeValueAsBytes(new MigrationState(MigrationPhase.COMPLETED, oxiaUrl)),
                        Optional.empty()).get();
            }
            return ledgers.readLedgerMetadata(1);
        }).when(manager).readLedgerMetadata(1);
        assertThat(collect(manager, 1)).isEmpty();
        assertThat(reads).hasValue(2);
    }

    @DataProvider
    public Object[][] sharedStore() {
        return new Object[][]{{false}, {true}};
    }

    /** With a shared store, the lock is released on the same store that the ledgers are checked with. */
    @Test(dataProvider = "sharedStore", timeOut = 20_000)
    public void testOverReplicatedLedgerIsDeleted(boolean shared) throws Exception {
        if (shared) {
            conf.setProperty(AbstractMetadataDriver.METADATA_STORE_INSTANCE, store);
        }
        conf.setGcOverreplicatedLedgerWaitTime(1, TimeUnit.MILLISECONDS);
        createClosed(ledgers, 1, "other");
        createClosed(ledgers, 2, BOOKIE);
        assertThat(collect(1, 2)).containsExactly(1L);
    }

    /** Only the metadata that a ledger can be deleted for is checked, so usually no request is added. */
    @Test(timeOut = 60_000)
    public void testCheckedMetadata() throws Exception {
        for (int i = 0; i < 20; i++) {
            createClosed(ledgers, i, i < 18 ? BOOKIE : "other");
        }
        source.syncs.set(0);
        source.reads.set(0);
        for (int i = 0; i < 20; i++) {
            assertThat(ledgers.readLedgerMetadata(i).get().getValue().getLedgerId()).isEqualTo(i);
        }
        // BookKeeper checks the type of the exception in a callback, so it must not be wrapped
        assertThat(ledgers.readLedgerMetadata(20).handle((metadata, error) -> error).get())
                .isInstanceOf(BKException.BKNoSuchLedgerExistsOnMetadataServerException.class);
        assertThat(source.syncs).hasValue(3);
        assertThat(source.reads).hasValue(3);

        source.failRead = true;
        assertThat(ledgers.readLedgerMetadata(0).get().getValue().getLedgerId()).isZero();
        for (long ledger : List.of(18L, 20L)) {
            assertThatThrownBy(() -> ledgers.readLedgerMetadata(ledger).get())
                    .as("It isn't known whether the ledger exists").hasCauseInstanceOf(BKException.ZKException.class);
        }
    }

    /** With verifyMetadataOnGC, a bookie deletes a ledger if its metadata doesn't exist. */
    @Test(timeOut = 60_000)
    public void testMissedEndWithVerifiedMetadata() throws Exception {
        conf.setVerifyMetadataOnGc(true);
        create(ledgers, 1);
        assertThat(collect(1, 3)).as("Without a migration").containsExactly(3L);
        migrateUnnoticed();
        createIn(oxiaUrl, 2);

        assertThatThrownBy(() -> ledgers.readLedgerMetadata(2).get())
                .as("The ledger exists in the new metadata store")
                .hasCauseInstanceOf(BKException.ZKException.class);
        assertThat(collect(1, 2, 3)).isEmpty();
        conf.setGcOverreplicatedLedgerWaitTime(1, TimeUnit.MILLISECONDS);
        assertThat(collect(1, 2, 3)).isEmpty();

        // The metadata of a ledger protects it even if the list itself is outdated
        LedgerManager outdatedList = mock(LedgerManager.class, delegatesTo(ledgers));
        doReturn(new LedgerRangeIterator() {
            @Override
            public boolean hasNext() {
                return false;
            }

            @Override
            public LedgerManager.LedgerRange next() {
                throw new NoSuchElementException();
            }
        }).when(outdatedList).getLedgerRanges(anyLong());
        assertThat(collect(outdatedList, 1, 2, 3)).isEmpty();
    }

    /** The target store of a failed attempt is kept when another attempt uses a different one. */
    @Test(timeOut = 60_000)
    public void testOtherTargetInSecondAttempt() throws Exception {
        String firstUrl = "memory:" + UUID.randomUUID();
        String secondUrl = "memory:" + UUID.randomUUID();
        @Cleanup
        MetadataStoreExtended first = open(firstUrl);
        @Cleanup
        MetadataStoreExtended second = open(secondUrl);
        for (String url : List.of(firstUrl, secondUrl)) {
            setPhase(MigrationPhase.PREPARATION, url);
            Awaitility.await().until(() -> store.getMigrationPhase() == MigrationPhase.PREPARATION
                    && source.getChildrenFromStore(MigrationState.PARTICIPANTS_PATH).get().isEmpty());
            setPhase(url.equals(firstUrl) ? MigrationPhase.FAILED : MigrationPhase.COMPLETED, url);
        }
        Awaitility.await().until(() -> store.getMigrationPhase() == MigrationPhase.COMPLETED);
        createClosed(new PulsarLedgerManager(first, "/ledgers"), 1, "other");
        createClosed(new PulsarLedgerManager(second, "/ledgers"), 1, BOOKIE);
        createClosed(new PulsarLedgerManager(second, "/ledgers"), 2, BOOKIE);
        assertThat(collect(1, 2)).isEmpty();
        for (long ledger : List.of(1L, 2L)) {
            assertThatThrownBy(() -> ledgers.readLedgerMetadata(ledger).get())
                    .hasCauseInstanceOf(BKException.ZKException.class);
        }
    }

    /** Each range costs one more sync and read, and so does the end of the list. */
    @Test(timeOut = 60_000)
    public void testNumberOfRequests() throws Exception {
        for (int i = 0; i < 5; i++) {
            create(ledgers, i * 10_000L);
            create(ledgers, i * 10_000L + 1);
        }
        source.syncs.set(0);
        source.reads.set(0);
        LedgerRangeIterator ranges = ledgers.getLedgerRanges(0);
        assertThat(readAll(ranges)).hasSize(10);
        assertThat(ranges.hasNext()).as("Asked again").isFalse();
        assertThat(source.syncs).hasValue(6);
        assertThat(source.reads).hasValue(6);

        migrate();
        Awaitility.await().until(() -> store.getMigrationPhase() == MigrationPhase.COMPLETED);
        source.syncs.set(0);
        source.reads.set(0);
        assertThat(readAll(ledgers.getLedgerRanges(0))).hasSize(10);
        assertThat(source.syncs).hasValue(0);
        assertThat(source.reads).hasValue(0);
    }

    /** Without a store that can be migrated, nothing changes. */
    @Test(timeOut = 60_000)
    public void testOtherStores() throws Exception {
        for (String url : List.of(oxiaUrl, "memory:" + UUID.randomUUID())) {
            stopBookie();
            conf = bookieConf(url);
            driver = new PulsarMetadataBookieDriver();
            driver.initialize(conf, NullStatsLogger.INSTANCE);
            ledgers = driver.getLedgerManagerFactory().newLedgerManager();
            create(ledgers, 1);
            // Such a node has no meaning there
            try (MetadataStoreExtended other = open(url)) {
                other.put(MigrationState.MIGRATION_FLAG_PATH, "{".getBytes(), Optional.empty()).get();
                assertThat(ledgers.getLedgerRanges(0)).isExactlyInstanceOf(CombinedLedgerRangeIterator.class);
                assertThat(collect(1, 3)).containsExactly(3L);
                assertThat(ledgers.readLedgerMetadata(1).get().getValue().getLedgerId()).isEqualTo(1);
                other.delete(MigrationState.MIGRATION_FLAG_PATH, Optional.empty()).get();
            }
        }
    }

    private static MetadataStoreExtended open(String url) throws MetadataStoreException {
        return MetadataStoreExtended.create(url, MetadataStoreConfig.builder().build());
    }

    private static ServerConfiguration bookieConf(String url) {
        ServerConfiguration conf = new ServerConfiguration();
        conf.setBookieId(BOOKIE);
        conf.setMetadataServiceUri("metadata-store:" + url);
        return conf;
    }

    private void startBookie() throws Exception {
        PulsarMetadataBookieDriver.init();
        source = new Source(zkUrl);
        store = new DualMetadataStore(source, MetadataStoreConfig.builder().build());
        conf = bookieConf(zkUrl);
        ServerConfiguration driverConf = new ServerConfiguration(conf);
        driverConf.setProperty(AbstractMetadataDriver.METADATA_STORE_INSTANCE, store);
        driver = new PulsarMetadataBookieDriver();
        driver.initialize(driverConf, NullStatsLogger.INSTANCE);
        ledgers = driver.getLedgerManagerFactory().newLedgerManager();
    }

    private void stopBookie() throws Exception {
        if (ledgers != null) {
            ledgers.close();
            ledgers = null;
        }
        if (driver != null) {
            driver.close();
            driver = null;
        }
        if (store != null) {
            store.close();
            store = null;
        }
    }

    private void migrate() throws Exception {
        @Cleanup
        MetadataStoreExtended broker = open(zkUrl);
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(broker, oxiaUrl);
        coordinator.startMigration();
    }

    /** Migrates to Oxia. The bookie takes part in the preparation, and then misses everything. */
    private void migrateUnnoticed() throws Exception {
        Runnable cancel = store.registerCancellableSessionListener(event -> source.missChanges = true);
        migrate();
        cancel.run();
        assertThat(store.getMigrationPhase()).isEqualTo(MigrationPhase.PREPARATION);
    }

    private void setPhase(MigrationPhase phase, String targetUrl) throws Exception {
        source.put(MigrationState.MIGRATION_FLAG_PATH, ObjectMapperFactory.getMapper().writer()
                .writeValueAsBytes(new MigrationState(phase, targetUrl)), Optional.empty()).get();
        Awaitility.await().until(() -> store.getMigrationPhase() == phase);
    }

    private static void create(LedgerManager manager, long ledger) throws Exception {
        manager.createLedgerMetadata(ledger, builder(ledger, BOOKIE).build()).get();
    }

    private static void createClosed(LedgerManager manager, long ledger, String bookie) throws Exception {
        manager.createLedgerMetadata(ledger, builder(ledger, bookie).withClosedState().withLastEntryId(0)
                .withLength(1).build()).get();
    }

    private static LedgerMetadataBuilder builder(long ledger, String bookie) {
        return LedgerMetadataBuilder.create().withId(ledger).withEnsembleSize(1).withWriteQuorumSize(1)
                .withAckQuorumSize(1).withPassword(new byte[0]).withDigestType(DigestType.CRC32C)
                .newEnsembleEntry(0L, List.of(BookieId.parse(bookie)));
    }

    private static void createIn(String url, long ledger) throws Exception {
        try (MetadataStoreExtended target = open(url);
             LedgerManager manager = new PulsarLedgerManager(target, "/ledgers")) {
            create(manager, ledger);
        }
    }

    private static Set<Long> readAll(LedgerRangeIterator ranges) throws IOException {
        Set<Long> result = new TreeSet<>();
        while (ranges.hasNext()) {
            result.addAll(ranges.next().getLedgers());
        }
        return result;
    }

    /** Runs the garbage collection of a bookie that has these ledgers, and returns the ones that it deletes. */
    private Set<Long> collect(long... ledgersOnBookie) throws Exception {
        return collect(ledgers, ledgersOnBookie);
    }

    private Set<Long> collect(LedgerManager manager, long... ledgersOnBookie) throws Exception {
        CompactableLedgerStorage storage = mock(CompactableLedgerStorage.class);
        when(storage.getActiveLedgersInRange(anyLong(), anyLong()))
                .thenReturn(Arrays.stream(ledgersOnBookie).boxed().toList());
        Set<Long> deleted = new TreeSet<>();
        var collector = new ScanAndCompareGarbageCollector(manager, storage, conf, NullStatsLogger.INSTANCE);
        Thread.sleep(5);
        collector.gc(deleted::add);
        return deleted;
    }
}
