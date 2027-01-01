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
package org.apache.pulsar.metadata.impl;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import lombok.Cleanup;
import org.apache.pulsar.common.migration.MigrationState;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataEvent;
import org.apache.pulsar.metadata.api.MetadataEventSynchronizer;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.Option;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

public class MetadataEventSynchronizerTest {

    @Test
    public void testPrivateInstance() throws Exception {
        @Cleanup
        MetadataStore store1 = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().build());

        @Cleanup
        MetadataStore store2 = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().build());

        store1.put("/test", "value".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        assertTrue(store1.exists("/test").join());
        assertFalse(store2.exists("/test").join());
    }

    @Test
    public void testSharedInstance() throws Exception {
        String url = "memory:" + UUID.randomUUID();

        @Cleanup
        MetadataStore store1 = MetadataStoreFactory.create(url,
                MetadataStoreConfig.builder().build());

        @Cleanup
        MetadataStore store2 = MetadataStoreFactory.create(url,
                MetadataStoreConfig.builder().build());

        store1.put("/test", "value".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        assertTrue(store1.exists("/test").join());
        assertTrue(store2.exists("/test").join());

        store2.delete("/test", Optional.empty()).join();

        assertFalse(store2.exists("/test").join());

        // The exists will be updated based on the cache invalidation in store1
        Awaitility.await().untilAsserted(() -> {
            assertFalse(store1.exists("/test").join());
        });
    }

    @Test
    public void testHandleMetadataEventCompletesWhenGetFails() throws Exception {
        @Cleanup
        LocalMemoryMetadataStore store = new LocalMemoryMetadataStore("memory:local",
                MetadataStoreConfig.builder().build()) {
            @Override
            public CompletableFuture<Optional<GetResult>> storeGet(String path, Set<Option> opts) {
                return CompletableFuture.failedFuture(
                        new MetadataStoreException("injected storeGet failure"));
            }
        };

        MetadataEvent event = new MetadataEvent("/test", "value".getBytes(StandardCharsets.UTF_8),
                new HashSet<>(), null, System.currentTimeMillis(), "test-cluster", NotificationType.Modified);

        CompletableFuture<Void> result = store.handleMetadataEvent(event);
        // The future must not hang when the initial get() fails: it should complete exceptionally
        ExecutionException ex = expectThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        assertTrue(ex.getCause() instanceof MetadataStoreException,
                "expected MetadataStoreException cause but got: " + ex.getCause());
    }

    @Test
    public void testMigrationStateIsNotPublished() throws Exception {
        Queue<String> publishedPaths = new ConcurrentLinkedQueue<>();
        MetadataEventSynchronizer synchronizer = new MetadataEventSynchronizer() {
            @Override
            public CompletableFuture<Void> notify(MetadataEvent event) {
                publishedPaths.add(event.getPath());
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public void registerSyncListener(Function<MetadataEvent, CompletableFuture<Void>> listener) {
                // Nothing is received in this test
            }

            @Override
            public String getClusterName() {
                return "test-cluster";
            }

            @Override
            public CompletableFuture<Void> closeAsync() {
                return CompletableFuture.completedFuture(null);
            }
        };
        MetadataStoreConfig config = MetadataStoreConfig.builder().synchronizer(synchronizer).build();
        LocalMemoryMetadataStore source = new LocalMemoryMetadataStore("memory:local", config);
        // Registers itself as a participant in migrations
        @Cleanup
        DualMetadataStore store = new DualMetadataStore(source, config);

        List<String> participants = source.getChildren(MigrationState.PARTICIPANTS_PATH).get();
        assertEquals(participants.size(), 1);
        source.delete(MigrationState.PARTICIPANTS_PATH + "/" + participants.get(0), Optional.empty()).get();
        source.put(MigrationState.MIGRATION_FLAG_PATH, ObjectMapperFactory.getMapper().writer()
                .writeValueAsBytes(MigrationState.NOT_STARTED), Optional.empty()).get();
        source.put(MigrationState.COORDINATOR_PATH, new byte[0], Optional.empty()).get();
        assertTrue(publishedPaths.isEmpty(), "Unexpected events: " + publishedPaths);

        String similarPath = MigrationState.COORDINATOR_PATH + "-other";
        store.put(similarPath, new byte[0], Optional.empty()).get();
        store.delete(similarPath, Optional.empty()).get();
        assertEquals(List.copyOf(publishedPaths), List.of(similarPath, similarPath));
    }

    @Test
    public void testPathValid() {
        assertFalse(AbstractMetadataStore.isValidPath(null));
        assertFalse(AbstractMetadataStore.isValidPath(""));
        assertFalse(AbstractMetadataStore.isValidPath(" "));
        assertTrue(AbstractMetadataStore.isValidPath("/"));
        assertTrue(AbstractMetadataStore.isValidPath("/test"));
        assertFalse(AbstractMetadataStore.isValidPath("/test/"));
        assertTrue(AbstractMetadataStore.isValidPath("/test/ABC"));
    }
}
