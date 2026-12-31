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
package org.apache.pulsar.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.coordination.CoordinationService;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.bookkeeper.PulsarLedgerIdGenerator;
import org.apache.pulsar.metadata.coordination.impl.CoordinationServiceImpl;
import org.apache.pulsar.metadata.coordination.impl.MigrationCoordinator;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class MigrationCoordinatorTest extends BaseMetadataStoreTest {

    protected String getOxiaServerConnectString() {
        return "oxia://" + super.getOxiaServerConnectString();
    }

    @BeforeMethod(alwaysRun = true)
    @Override
    public void setup() throws Exception {
        super.setup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    public void cleanup() throws Exception {
        super.cleanup();
    }

    @Test
    public void testPersistentDataCopy() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStoreExtended sourceStore =
                (MetadataStoreExtended) MetadataStoreFactory.create(zks.getConnectionString(),
                        MetadataStoreConfig.builder().build());

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl, MetadataStoreConfig.builder().build());

        // Create persistent nodes
        String key1 = prefix + "/persistent/key1";
        String key2 = prefix + "/persistent/key2";
        String key3 = prefix + "/persistent/nested/key3";

        sourceStore.put(key1, "value1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        sourceStore.put(key2, "value2".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        sourceStore.put(key3, "value3".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        // Create ephemeral node (should NOT be copied)
        String ephemeralKey = prefix + "/ephemeral/key";
        sourceStore.put(ephemeralKey, "ephemeral-value".getBytes(StandardCharsets.UTF_8),
                Optional.empty(), EnumSet.of(CreateOption.Ephemeral)).join();

        // Start migration
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        // Verify persistent nodes were copied
        Optional<GetResult> target1 = targetStore.get(key1).join();
        assertTrue(target1.isPresent());
        assertEquals(new String(target1.get().getValue(), StandardCharsets.UTF_8), "value1");

        Optional<GetResult> target2 = targetStore.get(key2).join();
        assertTrue(target2.isPresent());
        assertEquals(new String(target2.get().getValue(), StandardCharsets.UTF_8), "value2");

        Optional<GetResult> target3 = targetStore.get(key3).join();
        assertTrue(target3.isPresent());
        assertEquals(new String(target3.get().getValue(), StandardCharsets.UTF_8), "value3");

        // Verify ephemeral node is in the target store
        Optional<GetResult> targetEphemeral = targetStore.get(ephemeralKey).join();
        assertTrue(targetEphemeral.isPresent());
        assertEquals(new String(targetEphemeral.get().getValue(), StandardCharsets.UTF_8), "ephemeral-value");
    }

    @Test
    public void testCacheWritesSecondaryIndexesAfterMigration() throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create("zk:" + zks.getConnectionString(),
                MetadataStoreConfig.builder().build());
        MetadataCache<String> cache = store.getMetadataCache(String.class);
        CountDownLatch switched = new CountDownLatch(1);
        store.registerCancellableSessionListener(event -> {
            if (event == SessionEvent.SessionReestablished) {
                switched.countDown();
            }
        });
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(store, getOxiaServerConnectString());
        coordinator.startMigration();
        assertTrue(switched.await(10, TimeUnit.SECONDS));

        String prefix = newKey();
        String path = prefix + "/record";
        cache.create(path, "red", value -> Map.of("color", value)).join();
        List<GetResult> created = new ArrayList<>();
        store.scanByIndex(prefix, "color", "red", "red", r -> false, ScanConsumer.collectInto(created)).join();

        cache.readModifyUpdate(path, old -> "blue", value -> Map.of("color", value)).join();
        List<GetResult> updated = new ArrayList<>();
        store.scanByIndex(prefix, "color", "blue", "blue", r -> false, ScanConsumer.collectInto(updated)).join();
        assertSoftly(softly -> {
            softly.assertThat(created).as("create").extracting(r -> r.getStat().getPath()).containsExactly(path);
            softly.assertThat(updated).as("readModifyUpdate").extracting(r -> r.getStat().getPath())
                    .containsExactly(path);
        });
    }

    @Test
    public void testVersionPreservation() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl,
                MetadataStoreConfig.builder().build());

        // Create a node and update it multiple times to get a specific version
        String key = prefix + "/versioned-key";
        sourceStore.put(key, "v1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        sourceStore.put(key, "v2".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        sourceStore.put(key, "v3".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        // Get the version from source
        Optional<GetResult> sourceResult = sourceStore.get(key).join();
        assertTrue(sourceResult.isPresent());
        long sourceVersion = sourceResult.get().getStat().getVersion();

        // Start migration
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        // Verify version and modification count were preserved in target
        Optional<GetResult> targetResult = targetStore.get(key).join();
        assertTrue(targetResult.isPresent());
        assertEquals(targetResult.get().getStat().getVersion(), sourceVersion);
        assertEquals(new String(targetResult.get().getValue(), StandardCharsets.UTF_8), "v3");
    }

    @Test
    public void testEmptyMetadataMigration() throws Exception {
        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().build());

        String targetUrl = getOxiaServerConnectString();

        // Start migration with empty metadata
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);
    }

    @Test
    public void testLargeDatasetMigration() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl,
                MetadataStoreConfig.builder().build());

        // Create a larger dataset (100 nodes)
        int nodeCount = 100;
        for (int i = 0; i < nodeCount; i++) {
            String key = prefix + "/data/node-" + i;
            String value = "value-" + i;
            sourceStore.put(key, value.getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        }

        long startTime = System.currentTimeMillis();

        // Start migration
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        long duration = System.currentTimeMillis() - startTime;
        log.info().attr("nodeCount", nodeCount).attr("durationMs", duration).log("Migration completed");

        // Verify all nodes were copied
        for (int i = 0; i < nodeCount; i++) {
            String key = prefix + "/data/node-" + i;
            Optional<GetResult> targetResult = targetStore.get(key).join();
            assertTrue(targetResult.isPresent(), "Node " + key + " should exist in target");
            assertEquals(new String(targetResult.get().getValue(), StandardCharsets.UTF_8),
                    "value-" + i);
        }
    }

    @Test
    public void testNestedPathMigration() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl,
                MetadataStoreConfig.builder().build());

        // Create nested paths
        sourceStore.put(prefix + "/level1/key1", "value1".getBytes(StandardCharsets.UTF_8),
                Optional.empty()).join();
        sourceStore.put(prefix + "/level1/level2/key2", "value2".getBytes(StandardCharsets.UTF_8),
                Optional.empty()).join();
        sourceStore.put(prefix + "/level1/level2/level3/key3",
                "value3".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        // Start migration
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        // Verify all nested paths were copied
        Optional<GetResult> target1 = targetStore.get(prefix + "/level1/key1").join();
        assertTrue(target1.isPresent());
        assertEquals(new String(target1.get().getValue(), StandardCharsets.UTF_8), "value1");

        Optional<GetResult> target2 = targetStore.get(prefix + "/level1/level2/key2").join();
        assertTrue(target2.isPresent());
        assertEquals(new String(target2.get().getValue(), StandardCharsets.UTF_8), "value2");

        Optional<GetResult> target3 = targetStore.get(prefix + "/level1/level2/level3/key3").join();
        assertTrue(target3.isPresent());
        assertEquals(new String(target3.get().getValue(), StandardCharsets.UTF_8), "value3");
    }

    @Test
    public void testStatusReportsCompletedAfterMigration() throws Exception {
        String prefix = newKey();

        @Cleanup
        DualMetadataStore sourceStore = (DualMetadataStore) MetadataStoreFactory.create(
                "zk:" + zks.getConnectionString(), MetadataStoreConfig.builder().build());

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl, MetadataStoreConfig.builder().build());

        String key = prefix + "/key1";
        sourceStore.put(key, "value1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        // Run the migration through the DualMetadataStore, like the broker admin endpoint does
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        // The source store holds the authoritative migration state. This is what the status
        // endpoint reports, since reads through the DualMetadataStore are routed to the target
        // store once the migration is completed.
        Optional<GetResult> result = sourceStore.getSourceStore().get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        // Regular data was copied
        assertTrue(targetStore.get(key).join().isPresent());

        // The migration coordination state was not copied: a copied flag would permanently
        // report the stale phase (COPYING) it had at copy time
        assertFalse(targetStore.get(MigrationState.MIGRATION_FLAG_PATH).join().isPresent());
        assertFalse(targetStore.exists(MigrationState.COORDINATOR_PATH).join());
    }

    @Test
    public void testMigrationStateStructure() throws Exception {
        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String targetUrl = getOxiaServerConnectString();

        // Start migration
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        // Verify migration state structure
        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());

        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);

        assertNotNull(state.getPhase());
        assertNotNull(state.getTargetUrl());
        assertEquals(state.getTargetUrl(), targetUrl);

        // Phase should be PREPARATION or COPYING or COMPLETED
        assertTrue(state.getPhase() == MigrationPhase.PREPARATION
                || state.getPhase() == MigrationPhase.COPYING
                || state.getPhase() == MigrationPhase.COMPLETED);
    }

    @Test
    public void testRetryAfterFailedMigration() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStoreExtended sourceStore =
                (MetadataStoreExtended) MetadataStoreFactory.create(zks.getConnectionString(),
                        MetadataStoreConfig.builder().build());

        // Raw store handle for writing/reading the migration flag deterministically, bypassing the
        // DualMetadataStore phase-based routing
        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zks.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl, MetadataStoreConfig.builder().build());

        String key1 = prefix + "/persistent/key1";
        sourceStore.put(key1, "value1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        // Simulate a previously failed migration attempt
        rawStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer()
                        .writeValueAsBytes(new MigrationState(MigrationPhase.FAILED, targetUrl)),
                Optional.empty()).join();

        // Re-running the migration must overwrite the leftover FAILED flag and complete
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        Optional<GetResult> result = rawStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.COMPLETED);

        // Verify the data was copied to the target store
        Optional<GetResult> target1 = targetStore.get(key1).join();
        assertTrue(target1.isPresent());
        assertEquals(new String(target1.get().getValue(), StandardCharsets.UTF_8), "value1");
    }

    @Test
    public void testStartRejectedWhileMigrationInProgress() throws Exception {
        @Cleanup
        MetadataStore sourceStore = new ZKMetadataStore(zks.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);

        String targetUrl = getOxiaServerConnectString();

        for (MigrationPhase phase : List.of(MigrationPhase.PREPARATION, MigrationPhase.COPYING,
                MigrationPhase.COMPLETED)) {
            sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                    ObjectMapperFactory.getMapper().writer()
                            .writeValueAsBytes(new MigrationState(phase, targetUrl)),
                    Optional.empty()).join();

            @Cleanup
            MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
            expectThrows(MetadataStoreException.class, coordinator::startMigration);

            // The existing migration flag must be left untouched (in particular, not marked FAILED)
            Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
            assertTrue(result.isPresent());
            MigrationState state = ObjectMapperFactory.getMapper().reader()
                    .readValue(result.get().getValue(), MigrationState.class);
            assertEquals(state.getPhase(), phase);
        }
    }

    @Test
    public void testPreparationTimeoutFailsMigration() throws Exception {
        @Cleanup
        MetadataStore sourceStore = new ZKMetadataStore(zks.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);

        // Simulate a participant that never acknowledges the preparation
        sourceStore.put(MigrationState.PARTICIPANTS_PATH + "/id-0000000001", new byte[0],
                Optional.empty()).join();

        String targetUrl = getOxiaServerConnectString();

        @Cleanup
        MigrationCoordinator coordinator =
                new MigrationCoordinator(sourceStore, targetUrl, Duration.ofSeconds(2));
        expectThrows(MetadataStoreException.class, coordinator::startMigration);

        // The migration must have transitioned to FAILED
        Optional<GetResult> result = sourceStore.get(MigrationState.MIGRATION_FLAG_PATH).join();
        assertTrue(result.isPresent());
        MigrationState state = ObjectMapperFactory.getMapper().reader()
                .readValue(result.get().getValue(), MigrationState.class);
        assertEquals(state.getPhase(), MigrationPhase.FAILED);
    }

    @DataProvider
    public Object[][] sourceStores() {
        return new Object[][]{{"ZooKeeper"}, {"Memory"}};
    }

    @Test(dataProvider = "sourceStores")
    public void testCopyOfNodeCreatedAfterChildrenOfRootWereCached(String source) throws Exception {
        String sourceUrl = source.equals("ZooKeeper") ? zks.getConnectionString() : "memory:" + UUID.randomUUID();
        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(sourceUrl, MetadataStoreConfig.builder().build());
        String targetUrl = getOxiaServerConnectString();
        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl, MetadataStoreConfig.builder().build());
        String key = newKey() + "/key";

        // An earlier migration that failed during the copy leaves the children of the root in the cache
        sourceStore.getChildren("/").join();
        sourceStore.put(key, "value".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(sourceStore, targetUrl);
        coordinator.startMigration();

        assertThat(targetStore.get(key).join()).hasValueSatisfying(result ->
                assertThat(result.getValue()).asString(StandardCharsets.UTF_8).isEqualTo("value"));
    }

    /**
     * Ledger IDs and counter values are numbers of sequential nodes. The ones that are generated after a migration
     * have to follow those that were generated before it.
     */
    @Test(timeOut = 60_000)
    public void testSequenceNumbersContinueAfterMigration() throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create("zk:" + zks.getConnectionString(),
                MetadataStoreConfig.builder().build());
        String ledgers = newKey() + "/ledgers";
        String longLedgers = newKey() + "/ledgers";
        store.put(longLedgers + "/idgen-long", new byte[0], Optional.of(-1L)).join();
        @Cleanup
        PulsarLedgerIdGenerator generator = new PulsarLedgerIdGenerator(store, ledgers);
        @Cleanup
        PulsarLedgerIdGenerator longGenerator = new PulsarLedgerIdGenerator(store, longLedgers);
        @Cleanup
        CoordinationService coordination = new CoordinationServiceImpl(store);
        String counter = newKey() + "/counter";

        long ledgerId = 0;
        long longLedgerId = 0;
        long counterValue = 0;
        // a different count for each, so that the numbers can't be mixed up
        for (int i = 0; i < 3; i++) {
            ledgerId = generate(generator);
        }
        for (int i = 0; i < 5; i++) {
            longLedgerId = generate(longGenerator);
        }
        for (int i = 0; i < 2; i++) {
            counterValue = coordination.getNextCounterValue(counter).join();
        }

        CountDownLatch switched = new CountDownLatch(1);
        store.registerCancellableSessionListener(event -> {
            if (event == SessionEvent.SessionReestablished) {
                switched.countDown();
            }
        });
        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(store, getOxiaServerConnectString());
        coordinator.startMigration();
        assertTrue(switched.await(10, TimeUnit.SECONDS));

        // Oxia's first number is one above the number that ZooKeeper would have used next
        long newLedgerId = generate(generator);
        long newLongLedgerId = generate(longGenerator);
        long newCounterValue = coordination.getNextCounterValue(counter).join();
        long previousLedgerId = ledgerId;
        long previousLongLedgerId = longLedgerId;
        long previousCounterValue = counterValue;
        assertSoftly(softly -> {
            softly.assertThat(newLedgerId).as("ledger ID").isEqualTo(previousLedgerId + 2);
            softly.assertThat(newLongLedgerId).as("long ledger ID").isEqualTo(previousLongLedgerId + 2);
            softly.assertThat(newCounterValue).as("counter").isEqualTo(previousCounterValue + 2);
        });
    }

    /**
     * Oxia announces a node whose modification count the copy has raised as modified rather than created. A process
     * that takes part in the migration reads from the target store only after the copy, so it can't be left with an
     * earlier answer that the node is absent.
     */
    @Test(timeOut = 60_000)
    public void testParticipantSeesCopiedParentNodeAfterMigration() throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create("zk:" + zks.getConnectionString(),
                MetadataStoreConfig.builder().build());
        String grandParent = newKey();
        String parent = grandParent + "/parent";
        CountDownLatch switched = new CountDownLatch(1);
        store.registerCancellableSessionListener(event -> {
            if (event == SessionEvent.SessionReestablished) {
                switched.countDown();
            }
        });
        MetadataCache<String> cache = store.getMetadataCache(String.class);
        // a store that reads the target directly gets the notifications of the copy
        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(getOxiaServerConnectString(),
                MetadataStoreConfig.builder().build());
        MetadataCache<String> targetCache = targetStore.getMetadataCache(String.class);
        assertEquals(targetStore.getChildren(grandParent).join(), List.of());
        assertEquals(targetCache.get(parent).join(), Optional.empty());
        // the absence is looked up, and cached, before the node is created
        assertFalse(store.exists(parent).join());
        assertEquals(store.getChildren(grandParent).join(), List.of());
        assertEquals(cache.get(parent).join(), Optional.empty());
        cache.create(parent, "value").join();
        store.put(parent + "/child", new byte[0], Optional.of(-1L)).join();
        // the ephemeral node is created again in the target during the preparation, which creates its parent there
        // before the copy does
        String ephemeralParent = grandParent + "/ephemeral-parent";
        store.put(ephemeralParent, "value".getBytes(StandardCharsets.UTF_8), Optional.of(-1L)).join();
        store.put(ephemeralParent + "/ephemeral", new byte[0], Optional.of(-1L),
                EnumSet.of(CreateOption.Ephemeral)).join();
        assertTrue(store.exists(ephemeralParent).join());

        @Cleanup
        MigrationCoordinator coordinator = new MigrationCoordinator(store, getOxiaServerConnectString());
        coordinator.startMigration();
        assertTrue(switched.await(10, TimeUnit.SECONDS));

        assertTrue(store.exists(parent).join());
        assertEquals(store.getChildren(grandParent).join(), List.of("ephemeral-parent", "parent"));
        assertEquals(cache.get(parent).join(), Optional.of("value"));
        assertTrue(store.exists(ephemeralParent).join());
        assertEquals(store.get(ephemeralParent).join().orElseThrow().getValue(),
                "value".getBytes(StandardCharsets.UTF_8));
        assertTrue(store.exists(ephemeralParent + "/ephemeral").join());
        Awaitility.await().untilAsserted(() -> {
            assertEquals(targetStore.getChildren(grandParent).join(), List.of("ephemeral-parent", "parent"));
            assertEquals(targetCache.get(parent).join(), Optional.of("value"));
        });
    }

    private static long generate(PulsarLedgerIdGenerator generator) {
        CompletableFuture<Long> ledgerId = new CompletableFuture<>();
        generator.generateLedgerId((rc, result) -> {
            if (rc == BKException.Code.OK) {
                ledgerId.complete(result);
            } else {
                ledgerId.completeExceptionally(BKException.create(rc));
            }
        });
        return ledgerId.join();
    }
}

