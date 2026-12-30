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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.common.migration.MigrationPhase;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@CustomLog
public class DualMetadataStoreTest extends BaseMetadataStoreTest {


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
    public void testNotStartedPhaseRoutesToSource() throws Exception {
        String prefix = newKey();
        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        @Cleanup
        DualMetadataStore dualStore = new DualMetadataStore(sourceStore,
                MetadataStoreConfig.builder().build());

        // Write should go to source store
        String path = prefix + "/test-key";
        byte[] data = "test-data".getBytes(StandardCharsets.UTF_8);
        dualStore.put(path, data, Optional.empty()).join();

        // Verify data in source store
        Optional<GetResult> result = sourceStore.get(path).join();
        assertTrue(result.isPresent());
        assertEquals(new String(result.get().getValue(), StandardCharsets.UTF_8), "test-data");

        // Read should come from source store
        Optional<GetResult> readResult = dualStore.get(path).join();
        assertTrue(readResult.isPresent());
        assertEquals(new String(readResult.get().getValue(), StandardCharsets.UTF_8), "test-data");
    }

    @Test
    public void testPreparationPhaseBlocksWrites() throws Exception {
        String prefix = newKey();
        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        @Cleanup
        DualMetadataStore dualStore = new DualMetadataStore(sourceStore,
                MetadataStoreConfig.builder().build());

        // Set migration state to PREPARATION
        MigrationState preparationState = new MigrationState(MigrationPhase.PREPARATION,
                "memory:" + UUID.randomUUID());
        sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(preparationState),
                Optional.empty()).join();

        // Wait for dual store to detect migration
        Thread.sleep(500);

        // Writes should be blocked
        String path = prefix + "/test-key";
        byte[] data = "test-data".getBytes(StandardCharsets.UTF_8);
        try {
            dualStore.put(path, data, Optional.empty()).join();
            fail("Should have thrown IllegalStateException");
        } catch (CompletionException e) {
            assertTrue(e.getCause() instanceof IllegalStateException);
            assertTrue(e.getCause().getMessage().contains("Write operations not allowed during migrations"));
        }

        // Reads should still work
        Optional<GetResult> result = dualStore.get(path).join();
        assertFalse(result.isPresent());
    }

    @Test
    public void testCopyingPhaseBlocksWrites() throws Exception {
        String prefix = newKey();
        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        @Cleanup
        DualMetadataStore dualStore = new DualMetadataStore(sourceStore,
                MetadataStoreConfig.builder().build());

        // Set migration state to COPYING
        MigrationState copyingState = new MigrationState(MigrationPhase.COPYING,
                "memory:" + UUID.randomUUID());
        sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(copyingState),
                Optional.empty()).join();

        // Wait for dual store to detect migration
        Thread.sleep(500);

        // Writes should be blocked
        String path = prefix + "/test-key";
        byte[] data = "test-data".getBytes(StandardCharsets.UTF_8);
        try {
            dualStore.put(path, data, Optional.empty()).join();
            fail("Should have thrown IllegalStateException");
        } catch (CompletionException e) {
            assertTrue(e.getCause() instanceof IllegalStateException);
            assertTrue(e.getCause().getMessage().contains("Write operations not allowed during migration"));
        }
    }

    @Test
    public void testCompletedPhaseRoutesToTarget() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStore store =
                MetadataStoreFactory.create(zks.getConnectionString(), MetadataStoreConfig.builder().build());

        String oxiaService = "oxia://" + getOxiaServerConnectString();

        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(oxiaService,
                MetadataStoreConfig.builder().fsyncEnable(false).build());


        // Set migration state to PREPARATION
        MigrationState preparationState = new MigrationState(MigrationPhase.PREPARATION, oxiaService);
        store.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(preparationState),
                Optional.empty()).join();

        // Set migration state to COMPLETED
        MigrationState completedState = new MigrationState(MigrationPhase.COMPLETED, oxiaService);
        store.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(completedState),
                Optional.empty()).join();

        // Wait for dual store to detect migration and initialize target
        Thread.sleep(1000);

        // Write should go to target store
        String path = prefix + "/test-key";
        byte[] data = "test-data".getBytes(StandardCharsets.UTF_8);
        store.put(path, data, Optional.empty()).join();

        // Verify data in target store
        Optional<GetResult> targetResult = targetStore.get(path).join();
        assertTrue(targetResult.isPresent());
        assertEquals(new String(targetResult.get().getValue(), StandardCharsets.UTF_8), "test-data");

        // Read should come from target store
        Optional<GetResult> readResult = store.get(path).join();
        assertTrue(readResult.isPresent());
        assertEquals(new String(readResult.get().getValue(), StandardCharsets.UTF_8), "test-data");
    }

    @Test
    public void testFailedPhaseRoutesToSource() throws Exception {
        String prefix = newKey();
        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        @Cleanup
        DualMetadataStore dualStore = new DualMetadataStore(sourceStore,
                MetadataStoreConfig.builder().build());

        // Set migration state to FAILED
        MigrationState failedState = new MigrationState(MigrationPhase.FAILED,
                "memory:" + UUID.randomUUID());
        sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(failedState),
                Optional.empty()).join();

        // Wait for dual store to detect migration
        Thread.sleep(500);

        // Write should go to source store (migration failed)
        String path = prefix + "/test-key";
        byte[] data = "test-data".getBytes(StandardCharsets.UTF_8);
        dualStore.put(path, data, Optional.empty()).join();

        // Verify data in source store
        Optional<GetResult> result = sourceStore.get(path).join();
        assertTrue(result.isPresent());
        assertEquals(new String(result.get().getValue(), StandardCharsets.UTF_8), "test-data");
    }

    @Test
    public void testSessionLostEventDuringPreparation() throws Exception {
        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        @Cleanup
        DualMetadataStore dualStore = new DualMetadataStore(sourceStore,
                MetadataStoreConfig.builder().build());

        CountDownLatch sessionLostLatch = new CountDownLatch(1);
        AtomicReference<SessionEvent> receivedEvent = new AtomicReference<>();

        dualStore.registerCancellableSessionListener(event -> {
            receivedEvent.set(event);
            if (event == SessionEvent.SessionLost) {
                sessionLostLatch.countDown();
            }
        });

        // Set migration state to PREPARATION to trigger SessionLost
        MigrationState preparationState = new MigrationState(MigrationPhase.PREPARATION,
                "memory:" + UUID.randomUUID());
        sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(preparationState),
                Optional.empty()).join();

        // Wait for SessionLost event
        assertTrue(sessionLostLatch.await(5, TimeUnit.SECONDS));
        assertEquals(receivedEvent.get(), SessionEvent.SessionLost);
    }

    @Test
    public void testSessionReestablishedEventOnCompletion() throws Exception {
        @Cleanup
        MetadataStore sourceStore =
                new ZKMetadataStore(zks.getConnectionString(), MetadataStoreConfig.builder().build(), true);

        String targetUrl = "memory:" + UUID.randomUUID();

        @Cleanup
        DualMetadataStore dualStore = new DualMetadataStore(sourceStore,
                MetadataStoreConfig.builder().build());

        CountDownLatch sessionReestablishedLatch = new CountDownLatch(1);
        List<SessionEvent> receivedEvents = new ArrayList<>();

        dualStore.registerCancellableSessionListener(event -> {
            receivedEvents.add(event);
            if (event == SessionEvent.SessionReestablished) {
                sessionReestablishedLatch.countDown();
            }
        });

        // First trigger PREPARATION (SessionLost)
        MigrationState preparationState = new MigrationState(MigrationPhase.PREPARATION, targetUrl);
        sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(preparationState),
                Optional.empty()).join();

        Thread.sleep(500);

        // Then trigger COMPLETED (SessionReestablished)
        MigrationState completedState = new MigrationState(MigrationPhase.COMPLETED, targetUrl);
        sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(completedState),
                Optional.empty()).join();

        // Wait for SessionReestablished event
        assertTrue(sessionReestablishedLatch.await(5, TimeUnit.SECONDS));
        assertTrue(receivedEvents.contains(SessionEvent.SessionLost));
        assertTrue(receivedEvents.contains(SessionEvent.SessionReestablished));
    }

    @Test
    public void testListenerCancelledAfterCompletionIsUnregisteredFromTarget() throws Exception {
        @Cleanup
        MetadataStore sourceStore =
                new ZKMetadataStore(zks.getConnectionString(), MetadataStoreConfig.builder().build(), true);

        String targetUrl = "memory:" + UUID.randomUUID();

        @Cleanup
        DualMetadataStore dualStore = new DualMetadataStore(sourceStore,
                MetadataStoreConfig.builder().build());

        BlockingQueue<Notification> notifications = new LinkedBlockingQueue<>();
        Runnable cancelListener = dualStore.registerCancellableListener(notifications::add);
        CountDownLatch sessionReestablishedLatch = new CountDownLatch(1);
        dualStore.registerCancellableSessionListener(event -> {
            if (event == SessionEvent.SessionReestablished) {
                sessionReestablishedLatch.countDown();
            }
        });

        MigrationState preparationState = new MigrationState(MigrationPhase.PREPARATION, targetUrl);
        sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(preparationState),
                Optional.empty()).join();
        Awaitility.await().until(() -> dualStore.getMigrationPhase() == MigrationPhase.PREPARATION);
        MigrationState completedState = new MigrationState(MigrationPhase.COMPLETED, targetUrl);
        sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(completedState),
                Optional.empty()).join();
        // The listeners are registered with the target store before the session is reestablished
        assertTrue(sessionReestablishedLatch.await(10, TimeUnit.SECONDS));

        String path = newKey();
        dualStore.put(path, new byte[0], Optional.empty()).join();
        Awaitility.await().untilAsserted(() ->
                assertTrue(notifications.stream().anyMatch(n -> n.getPath().equals(path))));

        cancelListener.run();
        // Registered with the target store directly, since the migration has completed
        BlockingQueue<Notification> laterListenerNotifications = new LinkedBlockingQueue<>();
        dualStore.registerCancellableListener(laterListenerNotifications::add);
        String otherPath = newKey();
        dualStore.put(otherPath, new byte[0], Optional.empty()).join();
        Awaitility.await().untilAsserted(() ->
                assertTrue(laterListenerNotifications.stream().anyMatch(n -> n.getPath().equals(otherPath))));
        assertFalse(notifications.stream().anyMatch(n -> n.getPath().equals(otherPath)));
    }

    @Test
    public void testSessionReestablishedEventOnFailure() throws Exception {
        MetadataStore zkStore =
                new ZKMetadataStore(zks.getConnectionString(), MetadataStoreConfig.builder().build(), true);

        @Cleanup
        MetadataStoreExtended dualStore = new DualMetadataStore(zkStore, MetadataStoreConfig.builder().build());

        CountDownLatch sessionReestablishedLatch = new CountDownLatch(1);
        List<SessionEvent> receivedEvents = new ArrayList<>();

        dualStore.registerCancellableSessionListener(event -> {
            receivedEvents.add(event);
            if (event == SessionEvent.SessionReestablished) {
                sessionReestablishedLatch.countDown();
            }
        });

        // First trigger PREPARATION (SessionLost)
        MigrationState preparationState = new MigrationState(MigrationPhase.PREPARATION,
                "memory:" + UUID.randomUUID());
        zkStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(preparationState),
                Optional.empty()).join();

        Thread.sleep(500);

        // Then trigger FAILED (SessionReestablished)
        MigrationState failedState = new MigrationState(MigrationPhase.FAILED,
                "memory:" + UUID.randomUUID());
        zkStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(failedState),
                Optional.empty()).join();

        // Wait for SessionReestablished event
        assertTrue(sessionReestablishedLatch.await(5, TimeUnit.SECONDS));
        assertTrue(receivedEvents.contains(SessionEvent.SessionLost));
        assertTrue(receivedEvents.contains(SessionEvent.SessionReestablished));
    }

    @Test
    public void testParticipantRegistration() throws Exception {
        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        // Verify participant registration node exists
        List<String> participants = sourceStore.getChildren(MigrationState.PARTICIPANTS_PATH).join();
        log.info().attr("participants", participants).log("participants");
        assertEquals(participants.size(), 1);
        assertTrue(participants.get(0).startsWith("id-"));
    }

    @Test
    public void testDeleteOperationRouting() throws Exception {
        String prefix = newKey();
        @Cleanup
        MetadataStore dualStore = MetadataStoreFactory.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        assertEquals(dualStore.getClass(), DualMetadataStore.class);

        // Create a key in NOT_STARTED phase
        String path = prefix + "/test-key";
        byte[] data = "test-data".getBytes(StandardCharsets.UTF_8);
        dualStore.put(path, data, Optional.empty()).join();

        // Delete should work in NOT_STARTED phase
        dualStore.delete(path, Optional.empty()).join();
        assertFalse(dualStore.exists(path).join());
    }

    @Test
    public void testParticipantRegistrationWithChroot() throws Exception {
        // Test with chroot path to ensure participant registration works
        String chrootPath = "/test-chroot-" + UUID.randomUUID().toString().substring(0, 8);
        String zkConnectString = zks.getConnectionString() + chrootPath;

        @Cleanup
        MetadataStore sourceStore = MetadataStoreFactory.create(zkConnectString,
                MetadataStoreConfig.builder().build());

        // Verify participant registration node exists under chroot
        List<String> participants = sourceStore.getChildren(MigrationState.PARTICIPANTS_PATH).join();
        log.info().attr("chrootPath", chrootPath).attr("participants", participants).log("Participants in chroot");
        assertEquals(participants.size(), 1);
        assertTrue(participants.get(0).startsWith("id-"));

        // Verify the parent path was created
        assertTrue(sourceStore.exists(MigrationState.PARTICIPANTS_PATH).join());
    }

    /** Each participant deletes its own registration once it has prepared for the migration. */
    @Test(timeOut = 60_000)
    public void testParticipantsWithChrootPrepareForMigration() throws Exception {
        String zkConnectString = zks.getConnectionString() + "/test-chroot-" + UUID.randomUUID();
        // the second participant registers below a node that exists, which takes another way than the first one
        @Cleanup
        MetadataStore first = MetadataStoreFactory.create(zkConnectString, MetadataStoreConfig.builder().build());
        @Cleanup
        MetadataStore second = MetadataStoreFactory.create(zkConnectString, MetadataStoreConfig.builder().build());
        assertEquals(first.getChildren(MigrationState.PARTICIPANTS_PATH).join().size(), 2);

        MigrationState state = new MigrationState(MigrationPhase.PREPARATION, "memory:" + UUID.randomUUID());
        first.put(MigrationState.MIGRATION_FLAG_PATH, ObjectMapperFactory.getMapper().writer()
                .writeValueAsBytes(state), Optional.empty()).join();

        Awaitility.await().untilAsserted(() ->
                assertEquals(first.getChildren(MigrationState.PARTICIPANTS_PATH).join(), List.of()));
    }

    @Test
    public void testExistsOperationRouting() throws Exception {
        String prefix = newKey();
        @Cleanup
        MetadataStore sourceStore = new ZKMetadataStore(zks.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);

        String targetUrl = "memory:" + UUID.randomUUID();
        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl,
                MetadataStoreConfig.builder().build());

        @Cleanup
        DualMetadataStore dualStore = new DualMetadataStore(sourceStore,
                MetadataStoreConfig.builder().build());

        String path = prefix + "/test-key";
        byte[] data = "test-data".getBytes(StandardCharsets.UTF_8);

        // Create in source
        sourceStore.put(path, data, Optional.empty()).join();

        // Exists should check source in NOT_STARTED phase
        assertTrue(dualStore.exists(path).join());

        // First trigger PREPARATION (SessionLost)
        MigrationState preparationState = new MigrationState(MigrationPhase.PREPARATION, targetUrl);
        sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(preparationState),
                Optional.empty()).join();

        // Switch to COMPLETED phase
        MigrationState completedState = new MigrationState(MigrationPhase.COMPLETED, targetUrl);
        sourceStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(completedState),
                Optional.empty()).join();

        Thread.sleep(1000);

        // Create in target
        String targetPath = prefix + "/target-key";
        targetStore.put(targetPath, data, Optional.empty()).join();

        // Exists should check target in COMPLETED phase
        assertTrue(dualStore.exists(targetPath).join());
    }

    @Test
    public void testStoreCreatedDuringMigration() throws Exception {
        String prefix = newKey();

        @Cleanup
        MetadataStore rawStore = new ZKMetadataStore(zks.getConnectionString(),
                MetadataStoreConfig.builder().build(), false);

        String targetUrl = "memory:" + UUID.randomUUID();
        @Cleanup
        MetadataStore targetStore = MetadataStoreFactory.create(targetUrl,
                MetadataStoreConfig.builder().build());

        // The migration is already in PREPARATION phase before the store gets created
        MigrationState preparationState = new MigrationState(MigrationPhase.PREPARATION, targetUrl);
        rawStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(preparationState),
                Optional.empty()).join();

        @Cleanup
        DualMetadataStore dualStore = new DualMetadataStore(
                new ZKMetadataStore(zks.getConnectionString(), MetadataStoreConfig.builder().build(), true),
                MetadataStoreConfig.builder().build());

        // Writes must be blocked while the migration is in progress
        String path = prefix + "/test-key";
        byte[] data = "test-data".getBytes(StandardCharsets.UTF_8);
        try {
            dualStore.put(path, data, Optional.empty()).join();
            fail("Should have thrown IllegalStateException");
        } catch (CompletionException e) {
            assertTrue(e.getCause() instanceof IllegalStateException);
        }

        // Even though it missed the PREPARATION notification, the store must acknowledge the
        // preparation (delete its participant node), so that the coordinator is not stalled
        Awaitility.await().untilAsserted(() ->
                assertTrue(rawStore.getChildren(MigrationState.PARTICIPANTS_PATH).join().isEmpty()));

        // Complete the migration
        MigrationState completedState = new MigrationState(MigrationPhase.COMPLETED, targetUrl);
        rawStore.put(MigrationState.MIGRATION_FLAG_PATH,
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes(completedState),
                Optional.empty()).join();

        // Once the store has processed the completion, writes must succeed and land in the target store
        Awaitility.await().ignoreExceptions().untilAsserted(() -> {
            dualStore.put(path, data, Optional.empty()).join();
            assertTrue(targetStore.get(path).join().isPresent());
        });

        Optional<GetResult> targetResult = targetStore.get(path).join();
        assertTrue(targetResult.isPresent());
        assertEquals(new String(targetResult.get().getValue(), StandardCharsets.UTF_8), "test-data");

        // Reads now come from the target store as well
        assertTrue(dualStore.get(path).join().isPresent());

        // The key must not have been written to the source store
        assertFalse(rawStore.get(path).join().isPresent());
    }
}
