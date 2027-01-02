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

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import com.google.common.collect.Sets;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import lombok.Cleanup;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataEvent;
import org.apache.pulsar.metadata.api.MetadataEventSynchronizer;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.tableview.impl.MetadataStoreTableViewImpl;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class LocalMemoryMetadataStoreTest {

    HashSet<CreateOption> emptySet = new HashSet<>();

    @DataProvider
    public Object[][] cacheStoreWrappers() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "cacheStoreWrappers")
    public void testTableViewCloseUnregistersMetadataCache(boolean useFaultInjectionStore) throws Exception {
        try (var store = new LocalMemoryMetadataStore("memory:local", MetadataStoreConfig.builder().build())) {
            int baseline = store.getMetadataCacheCount();
            for (int i = 0; i < 3; i++) {
                var tableView = MetadataStoreTableViewImpl.<Integer>builder()
                        .name("cache-lifecycle")
                        .clazz(Integer.class)
                        .store(useFaultInjectionStore ? new FaultInjectionMetadataStore(store) : store)
                        .pathPrefix("/table-view")
                        .listenPathValidator(path -> path.startsWith("/table-view/"))
                        .conflictResolver((oldValue, newValue) -> true)
                        .timeoutInMillis(10_000)
                        .build();
                try {
                    tableView.start();
                    tableView.put("key", i).get(10, TimeUnit.SECONDS);
                    assertThat(store.getMetadataCacheCount()).isEqualTo(baseline + 1);
                } finally {
                    tableView.close();
                }
                assertThat(store.getMetadataCacheCount())
                        .as("closing a table view must release its cache from the shared store")
                        .isEqualTo(baseline);
            }
        }
    }

    @Test
    public void testCancelledSessionListenerIsNotNotified() throws Exception {
        @Cleanup
        LocalMemoryMetadataStore store =
                new LocalMemoryMetadataStore("memory:local", MetadataStoreConfig.builder().build());
        List<SessionEvent> cancelledListenerEvents = new CopyOnWriteArrayList<>();
        Runnable cancelSessionListener = store.registerCancellableSessionListener(cancelledListenerEvents::add);
        BlockingQueue<SessionEvent> events = new LinkedBlockingQueue<>();
        store.registerCancellableSessionListener(events::add);

        cancelSessionListener.run();
        cancelSessionListener.run();
        store.receivedSessionEvent(SessionEvent.SessionLost);

        assertEquals(events.poll(10, TimeUnit.SECONDS), SessionEvent.SessionLost);
        assertTrue(cancelledListenerEvents.isEmpty());
        assertEquals(store.getSessionListenerCount(), 1);
    }

    @Test
    public void testClosedStoreIsUnregisteredFromSharedStores() throws Exception {
        String url = "memory:" + UUID.randomUUID();
        @Cleanup
        LocalMemoryMetadataStore store1 = new LocalMemoryMetadataStore(url, MetadataStoreConfig.builder().build());
        int listenerCountWithoutSharedStores = store1.getListenerCount();
        @Cleanup
        LocalMemoryMetadataStore store2 = new LocalMemoryMetadataStore(url, MetadataStoreConfig.builder().build());
        @Cleanup
        LocalMemoryMetadataStore store3 = new LocalMemoryMetadataStore(url, MetadataStoreConfig.builder().build());
        assertEquals(store1.getListenerCount(), listenerCountWithoutSharedStores + 2);
        assertEquals(store2.getListenerCount(), listenerCountWithoutSharedStores + 2);

        // Closing the store that registered the listeners of both directions, and the one that didn't
        store2.close();
        store1.close();

        assertEquals(store3.getListenerCount(), listenerCountWithoutSharedStores);
        // The stores created later are still linked with the open ones
        @Cleanup
        LocalMemoryMetadataStore store4 = new LocalMemoryMetadataStore(url, MetadataStoreConfig.builder().build());
        assertEquals(store3.getListenerCount(), listenerCountWithoutSharedStores + 1);
        assertEquals(store4.getListenerCount(), listenerCountWithoutSharedStores + 1);
    }
    @Test
    public void testNotifyEvent() throws Exception {
        TestMetadataEventSynchronizer sync = new TestMetadataEventSynchronizer();
        @Cleanup
        MetadataStore store1 = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().synchronizer(sync).build());

        String path = "/test";
        byte[] value = "value".getBytes(StandardCharsets.UTF_8);
        store1.put(path, value, Optional.empty()).join();

        assertTrue(store1.exists(path).join());
        MetadataEvent event = sync.notifiedEvents.get(path);
        Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> event != null);
        assertNotNull(event);
        assertEquals(event.getPath(), path);
        assertEquals(event.getValue(), value);
        assertEquals(event.getOptions(), emptySet);
        assertEquals(event.getType(), NotificationType.Modified);
        assertEquals(event.getSourceCluster(), sync.clusterName);
        assertNull(event.getExpectedVersion());

        // (2) with expected version
        long exptectedVersion = 0L;
        for (; exptectedVersion < 4; exptectedVersion++) {
            sync.notifiedEvents.remove(path);
            store1.put(path, value, Optional.of(exptectedVersion)).join();
            MetadataEvent event2 = sync.notifiedEvents.get(path);
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> event2 != null);
            assertNotNull(event2);
            assertEquals(event2.getPath(), path);
            assertEquals((long) event2.getExpectedVersion(), exptectedVersion);
            assertEquals(event2.getType(), NotificationType.Modified);
        }

        // (3) delete node
        sync.notifiedEvents.remove(path);
        store1.delete(path, Optional.of(exptectedVersion)).join();
        MetadataEvent event2 = sync.notifiedEvents.get(path);
        Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> event2 != null);
        assertNotNull(event2);
        assertEquals(event2.getPath(), path);
        assertEquals((long) event2.getExpectedVersion(), exptectedVersion);
        assertEquals(event2.getType(), NotificationType.Deleted);
        assertEquals(event2.getSourceCluster(), sync.clusterName);
        assertEquals(event2.getOptions(), emptySet);
    }

    @Test
    public void testIsIgnoreEvent() throws Exception {

        TestMetadataEventSynchronizer sync = new TestMetadataEventSynchronizer();
        @Cleanup
        AbstractMetadataStore store1 = (AbstractMetadataStore) MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().synchronizer(sync).build());

        String path = "/test";
        byte[] value1 = "value1".getBytes(StandardCharsets.UTF_8);
        byte[] value2 = "value2".getBytes(StandardCharsets.UTF_8);
        store1.put(path, value1, Optional.empty()).join();

        long time1 = Instant.now().toEpochMilli();
        long time2 = time1 - 5;
        Stat stats = new Stat(path, 0, time2, time2, false, false);
        GetResult eixistingData = new GetResult(value1, stats);
        // (1) ignore due to Ephemeral node
        MetadataEvent event = new MetadataEvent(path, value1, Sets.newHashSet(CreateOption.Ephemeral), 0L,
                time1, sync.getClusterName(), NotificationType.Modified);
        assertTrue(store1.shouldIgnoreEvent(event, eixistingData));
        // (2) ignore due to invalid expected version
        event = new MetadataEvent(path, value1, emptySet, 10L/*invalid-version*/,
                time1, sync.getClusterName(), NotificationType.Modified);
        assertTrue(store1.shouldIgnoreEvent(event, eixistingData));
        // (3) accept with valid conditions
        event = new MetadataEvent(path, value1, emptySet, 0L,
                time1, sync.getClusterName(), NotificationType.Modified);
        assertFalse(store1.shouldIgnoreEvent(event, eixistingData));
        // (4) Ignore due to invalid cluster name
        event = new MetadataEvent(path, value1, emptySet, 0L,
                time1, null, NotificationType.Modified);
        assertTrue(store1.shouldIgnoreEvent(event, eixistingData));
        // (5) consider due to same timestamp and correct expected version on the same cluster
        event = new MetadataEvent(path, value1, emptySet, 0L,
                time2, sync.getClusterName(), NotificationType.Modified);
        assertFalse(store1.shouldIgnoreEvent(event, eixistingData));
        // (6) Ignore due to same timestamp but different expected version on the same cluster
        event = new MetadataEvent(path, value1, emptySet, 10L,
                time2, sync.getClusterName(), NotificationType.Modified);
        assertTrue(store1.shouldIgnoreEvent(event, eixistingData));
        // (7) consider due to same timestamp but expected version=-1 on the same cluster
        event = new MetadataEvent(path, value1, emptySet, null,
                time2, sync.getClusterName(), NotificationType.Modified);
        assertFalse(store1.shouldIgnoreEvent(event, eixistingData));
        // (8) Ignore due to less timestamp on the same cluster
        event = new MetadataEvent(path, value1, emptySet, 0L,
                time2 - 5, sync.getClusterName(), NotificationType.Modified);
        assertTrue(store1.shouldIgnoreEvent(event, eixistingData));
        // (9) consider "uest" > "test" and same timestamp
        event = new MetadataEvent(path, value1, emptySet, 0L,
                time2, "uest", NotificationType.Modified);
        assertFalse(store1.shouldIgnoreEvent(event, eixistingData));
        // (10) ignore "uest" > "test" and less timestamp
        event = new MetadataEvent(path, value1, emptySet, 0L,
                time2 - 5, "uest", NotificationType.Modified);
        assertTrue(store1.shouldIgnoreEvent(event, eixistingData));
        // (11) ignore "rest" < "test" and same timestamp
        event = new MetadataEvent(path, value1, emptySet, 0L,
                time2, "rest", NotificationType.Modified);
        assertTrue(store1.shouldIgnoreEvent(event, eixistingData));
    }

    @Test
    public void testSyncListener() throws Exception {
        TestMetadataEventSynchronizer sync = new TestMetadataEventSynchronizer();
        @Cleanup
        MetadataStore store1 = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().synchronizer(sync).build());

        String path = "/test";
        byte[] value1 = "value1".getBytes(StandardCharsets.UTF_8);
        byte[] value2 = "value2".getBytes(StandardCharsets.UTF_8);
        store1.put(path, value1, Optional.empty()).join();

        assertTrue(store1.exists(path).join());

        Stat stats = store1.get(path).get().get().getStat();
        MetadataEvent event = new MetadataEvent(path, value2, emptySet, stats.getVersion(),
                stats.getModificationTimestamp() + 1, sync.clusterName, NotificationType.Modified);
        sync.listener.apply(event).get();
        assertEquals(store1.get(path).get().get().getValue(), value2);
    }

    @Test
    public void testSyncListenerAcceptsAlreadyDeletedPath() throws Exception {
        TestMetadataEventSynchronizer sync = new TestMetadataEventSynchronizer();
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().synchronizer(sync).build());

        String path = "/test";
        store.put(path, new byte[0], Optional.empty()).get(5, TimeUnit.SECONDS);
        store.delete(path, Optional.empty()).get(5, TimeUnit.SECONDS);

        MetadataEvent event = sync.notifiedEvents.get(path);
        assertThat(event.getType()).isEqualTo(NotificationType.Deleted);
        assertThat(sync.listener.apply(event)).succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test
    public void testSyncListenerIgnoresWrappedVersionConflict() throws Exception {
        var synchronizer = new TestMetadataEventSynchronizer();
        var capturedWriteFailure = new AtomicReference<Throwable>();
        @Cleanup
        MetadataStore metadataStore = new LocalMemoryMetadataStore("memory:local",
                MetadataStoreConfig.builder().synchronizer(synchronizer).build()) {
            @Override
            public CompletableFuture<Stat> storePut(String nodePath, byte[] nodeValue, Optional<Long> expectedVersion,
                                                    Set<Option> options) {
                // The extra wrapper puts BadVersionException two levels deep in handleMetadataEvent.
                return super.storePut(nodePath, nodeValue, expectedVersion, options)
                        .exceptionallyCompose(writeFailure -> {
                            capturedWriteFailure.set(writeFailure);
                            return CompletableFuture.failedFuture(new ExecutionException(writeFailure));
                        });
            }
        };

        String path = "/test";
        byte[] originalValue = "original".getBytes(StandardCharsets.UTF_8);
        byte[] currentValue = "current".getBytes(StandardCharsets.UTF_8);
        Stat originalEntry = metadataStore.put(path, originalValue, Optional.empty()).get(5, TimeUnit.SECONDS);
        Stat currentEntry = metadataStore.put(path, currentValue, Optional.empty()).get(5, TimeUnit.SECONDS);

        // A later timestamp keeps the listener from filtering out the event before the write.
        MetadataEvent staleEvent = new MetadataEvent(path, originalValue, emptySet, originalEntry.getVersion(),
                currentEntry.getModificationTimestamp() + 1, "remote-cluster", NotificationType.Modified);
        synchronizer.listener.apply(staleEvent).get(5, TimeUnit.SECONDS);
        assertThat(capturedWriteFailure.get()).isInstanceOf(MetadataStoreException.BadVersionException.class);
        assertThat(metadataStore.get(path).get(5, TimeUnit.SECONDS).orElseThrow().getValue()).isEqualTo(currentValue);
    }

    @Test
    public void putWithSequenceKeysPreservesCounterWriteFailure() throws Exception {
        String sequencePrefix = "/events";
        String counterPath = AbstractMetadataStore.sequenceCounterPath(sequencePrefix);
        // The counter retry check must preserve the async wrapper on non-conflict failures.
        var counterWriteFailure = new CompletionException(new MetadataStoreException("counter write failed"));
        try (var metadataStore = new LocalMemoryMetadataStore("memory:local", MetadataStoreConfig.builder().build()) {
            @Override
            public CompletableFuture<Stat> storePut(String nodePath, byte[] nodeValue, Optional<Long> expectedVersion,
                                                    Set<Option> options) {
                // Let the data write succeed if the sequence counter is accidentally skipped.
                if (counterPath.equals(nodePath)) {
                    return CompletableFuture.failedFuture(counterWriteFailure);
                }
                return super.storePut(nodePath, nodeValue, expectedVersion, options);
            }
        }) {
            var sequenceWriteFuture = metadataStore.put(sequencePrefix, new byte[0], Optional.empty(),
                    Set.of(new Option.SequenceKeysDeltas(List.of(1L))));
            assertThat(sequenceWriteFuture.handle((ignored, error) -> error).get(5, TimeUnit.SECONDS))
                    .isSameAs(counterWriteFailure);
        }
    }

    static class TestMetadataEventSynchronizer implements MetadataEventSynchronizer {
        public Map<String, MetadataEvent> notifiedEvents = new ConcurrentHashMap<>();
        public String clusterName = "test";
        public volatile Function<MetadataEvent, CompletableFuture<Void>> listener;

        @Override
        public CompletableFuture<Void> notify(MetadataEvent event) {
            notifiedEvents.put(event.getPath(), event);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void registerSyncListener(Function<MetadataEvent, CompletableFuture<Void>> fun) {
            this.listener = fun;
        }

        @Override
        public String getClusterName() {
            return clusterName;
        }

        @Override
        public CompletableFuture<Void> closeAsync() {
            return CompletableFuture.completedFuture(null);
        }

    }
}
