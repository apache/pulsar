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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.oxia.client.ClientConfig;
import io.oxia.client.api.AsyncOxiaClient;
import io.oxia.client.session.SessionManager;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.Cleanup;
import lombok.CustomLog;
import lombok.SneakyThrows;
import org.apache.bookkeeper.zookeeper.BoundExponentialBackoffRetryPolicy;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreException.BadVersionException;
import org.apache.pulsar.metadata.api.MetadataStoreException.NotFoundException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.impl.AbstractMetadataStore;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.PulsarZooKeeperClient;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.apache.pulsar.metadata.impl.oxia.OxiaMetadataStore;
import org.apache.zookeeper.AddWatchMode;
import org.apache.zookeeper.AsyncCallback.VoidCallback;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;
import org.assertj.core.util.Lists;
import org.awaitility.Awaitility;
import org.awaitility.reflect.WhiteboxImpl;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class MetadataStoreTest extends BaseMetadataStoreTest {

    @Test
    public void testDeleteIfExistsPreservesWrappedFailure() throws Exception {
        MetadataStore store = mock(MetadataStore.class, CALLS_REAL_METHODS);
        String path = newKey();
        // Rewrapping the same cause would lose the stack trace from delete().
        var failure = new CompletionException(new MetadataStoreException("delete failed"));
        doReturn(CompletableFuture.failedFuture(failure)).when(store).delete(path, Optional.empty(), Set.of());

        Throwable error = store.deleteIfExists(path, Optional.empty())
                .handle((ignored, ex) -> ex).get(5, TimeUnit.SECONDS);
        assertThat(error).isSameAs(failure);
    }

    @Test(dataProvider = "impl")
    public void testDeleteIfExistsPreservesVersionConflict(String provider, Supplier<String> urlSupplier)
            throws Exception {
        try (MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build())) {
            String path = newKey();
            Stat stat = store.put(path, new byte[0], Optional.of(-1L)).get(5, TimeUnit.SECONDS);

            assertThat(store.deleteIfExists(path, Optional.of(stat.getVersion() + 1)))
                    .as("a version conflict preserves the metadata exception type")
                    .failsWithin(Duration.ofSeconds(5))
                    .withThrowableOfType(ExecutionException.class)
                    .havingCause().isInstanceOf(BadVersionException.class);
        }
    }

    @Test(dataProvider = "impl")
    public void emptyStoreTest(String provider, Supplier<String> urlSupplier) throws Exception {
        String prefix = newKey();
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        assertFalse(store.exists(prefix + "/non-existing-key").join());
        assertFalse(store.exists(prefix + "/non-existing-key/child").join());
        assertFalse(store.get(prefix + "/non-existing-key").join().isPresent());
        assertFalse(store.get(prefix + "/non-existing-key/child").join().isPresent());

        assertEquals(store.getChildren(prefix + "/non-existing-key").join(), Collections.emptyList());
        assertEquals(store.getChildren(prefix + "/non-existing-key/child").join(), Collections.emptyList());

        try {
            store.delete(prefix + "/non-existing-key", Optional.empty()).join();
            fail("Should have failed");
        } catch (CompletionException e) {
            assertException(e, NotFoundException.class);
        }

        try {
            store.delete(prefix + "/non-existing-key", Optional.of(1L)).join();
            fail("Should have failed");
        } catch (CompletionException e) {
            assertTrue(NotFoundException.class.isInstance(e.getCause()) || BadVersionException.class.isInstance(
                    e.getCause()));
        }
    }

    @Test(dataProvider = "impl")
    public void concurrentPutTest(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String data = "data";
        String path = "/concurrentPutTest";
        int concurrent = 50;
        List<CompletableFuture<Stat>> futureList = new ArrayList<>();
        for (int i = 0; i < concurrent; i++) {
            futureList.add(store.put(path, data.getBytes(), Optional.empty()).exceptionally(ex -> {
                fail("fail to execute concurrent put", ex);
                return null;
            }));
        }
        FutureUtil.waitForAll(futureList).join();

        assertEquals(store.get(path).join().get().getValue(), data.getBytes());
    }

    @Test(dataProvider = "impl")
    public void insertionTestWithExpectedVersion(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String key1 = newKey();

        try {
            store.put(key1, "value-1".getBytes(), Optional.of(0L)).join();
            fail("Should have failed");
        } catch (CompletionException e) {
            assertException(e, BadVersionException.class);
        }

        try {
            store.put(key1, "value-1".getBytes(), Optional.of(1L)).join();
            fail("Should have failed");
        } catch (CompletionException e) {
            assertException(e, BadVersionException.class);
        }

        var putRes = store.put(key1, "value-1".getBytes(), Optional.of(-1L)).join();
        long putVersion = putRes.getVersion();
        assertTrue(putVersion >= 0);
        assertTrue(putRes.isFirstVersion());

        assertTrue(store.exists(key1).join());
        Optional<GetResult> optRes = store.get(key1).join();
        assertTrue(optRes.isPresent());
        assertEquals(optRes.get().getValue(), "value-1".getBytes());
        assertEquals(optRes.get().getStat().getVersion(), putVersion);

        try {
            store.put(key1, "value-2".getBytes(), Optional.of(-1L)).join();
            fail("Should have failed");
        } catch (CompletionException e) {
            assertException(e, BadVersionException.class);
        }

        try {
            store.put(key1, "value-2".getBytes(), Optional.of(putVersion + 1)).join();
            fail("Should have failed");
        } catch (CompletionException e) {
            assertException(e, BadVersionException.class);
        }

        assertTrue(store.exists(key1).join());
        optRes = store.get(key1).join();
        assertTrue(optRes.isPresent());
        assertEquals(optRes.get().getValue(), "value-1".getBytes());
        assertEquals(optRes.get().getStat().getVersion(), putVersion);

        putRes = store.put(key1, "value-2".getBytes(), Optional.of(putVersion)).join();
        assertTrue(putRes.getVersion() > putVersion);

        assertTrue(store.exists(key1).join());
        optRes = store.get(key1).join();
        assertTrue(optRes.isPresent());
        assertEquals(optRes.get().getValue(), "value-2".getBytes());
        assertEquals(optRes.get().getStat().getVersion(), putRes.getVersion());
    }

    @Test(dataProvider = "impl")
    public void getChildrenTest(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String key = newKey();
        int n = 10;
        List<String> expectedChildren = new ArrayList<>();

        assertEquals(store.getChildren(key).join(), Collections.emptyList());

        for (int i = 0; i < n; i++) {
            store.put(key + "/c-" + i, new byte[0], Optional.empty()).join();

            expectedChildren.add("c-" + i);
        }

        assertEquals(store.getChildren(key).join(), expectedChildren);

        // Nested children
        for (int i = 0; i < n; i++) {
            store.put(key + "/c-0/cc-" + i, new byte[0], Optional.empty()).join();
        }

        assertEquals(store.getChildren(key).join(), expectedChildren);

        for (int i = 0; i < n; i++) {
            store.deleteRecursive(key + "/c-" + i).join();
        }

        assertEquals(store.getChildren(key).join(), Collections.emptyList());
    }

    @Test(dataProvider = "impl")
    public void getChildrenOfPathWithRegexMetacharactersTest(String provider, Supplier<String> urlSupplier)
            throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String key = newKey();
        for (String parent : List.of("a+b", "x(1)", "p$q", "s*t", "[r]", "d.e", "u\\v")) {
            String parentPath = key + "/" + parent;
            store.put(parentPath + "/c-0", new byte[0], Optional.empty()).join();
            store.put(parentPath + "/c-1/cc-0", new byte[0], Optional.empty()).join();

            assertEquals(store.getChildren(parentPath).join(), List.of("c-0", "c-1"), parent);
        }
    }

    @Test(dataProvider = "impl")
    public void navigateChildrenTest(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(), MetadataStoreConfig.builder().build());

        String key = newKey();

        // Nested children
        store.put(key + "/c-0/cc-1", new byte[0], Optional.empty()).join();
        store.put(key + "/c-0/cc-2/ccc-1", new byte[0], Optional.empty()).join();

        assertEquals(store.getChildren(key).join(), Collections.singletonList("c-0"));
        assertEquals(store.getChildren(key + "/c-0").join(),
                Lists.newArrayList("cc-1", "cc-2"));
        assertEquals(store.getChildren(key + "/c-0/cc-2").join(),
                Lists.newArrayList("ccc-1"));
    }

    @Test(dataProvider = "impl")
    public void deletionTest(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String key = newKey();
        int n = 10;
        List<String> expectedChildren = new ArrayList<>();

        for (int i = 0; i < n; i++) {
            store.put(key + "/c-" + i, new byte[0], Optional.empty()).join();

            expectedChildren.add("c-" + i);
        }

        try {
            store.delete(key, Optional.empty()).join();
            fail("The key has children");
        } catch (CompletionException e) {
            assertException(e, MetadataStoreException.class);
        }

        for (int i = 0; i < n; i++) {
            try {
                store.delete(key + "/c-" + i, Optional.of(1L)).join();
                fail("The key has children");
            } catch (CompletionException e) {
                assertException(e, BadVersionException.class);
            }

            store.delete(key + "/c-" + i, Optional.empty()).join();
        }
    }

    @Test(dataProvider = "impl")
    public void emptyKeyTest(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        try {
            store.delete("", Optional.empty()).join();
            fail("The key cannot be empty");
        } catch (CompletionException e) {
            assertException(e, MetadataStoreException.class);
        }

        try {
            store.getChildren("").join();
            fail("The key cannot be empty");
        } catch (CompletionException e) {
            assertException(e, MetadataStoreException.class);
        }

        try {
            store.get("").join();
            fail("The key cannot be empty");
        } catch (CompletionException e) {
            assertException(e, MetadataStoreException.class);
        }

        try {
            store.exists("").join();
            fail("The key cannot be empty");
        } catch (CompletionException e) {
            assertException(e, MetadataStoreException.class);
        }

        try {
            store.put("", new byte[0], Optional.empty()).join();
            fail("The key cannot be empty");
        } catch (CompletionException e) {
            assertException(e, MetadataStoreException.class);
        }
    }

    @Test(dataProvider = "impl")
    public void notificationListeners(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        waitForNotificationStream(store);

        BlockingQueue<Notification> notifications = new LinkedBlockingDeque<>();
        store.registerCancellableListener(n -> {
            notifications.add(n);
        });

        String key1 = newKey();

        assertFalse(store.get(key1).join().isPresent());

        // Trigger created notification
        Stat stat = store.put(key1, "value-1".getBytes(), Optional.empty()).join();
        assertTrue(store.get(key1).join().isPresent());
        assertEquals(store.getChildren(key1).join(), Collections.emptyList());
        assertTrue(stat.getVersion() >= 0);
        assertTrue(stat.isFirstVersion());

        Notification n = notifications.poll(3, TimeUnit.SECONDS);
        assertNotNull(n);
        assertEquals(n.getType(), NotificationType.Created);
        assertEquals(n.getPath(), key1);
        var firstVersion = stat.getVersion();

        // Trigger modified notification
        stat = store.put(key1, "value-2".getBytes(), Optional.empty()).join();
        n = notifications.poll(3, TimeUnit.SECONDS);
        assertNotNull(n);
        assertEquals(n.getType(), NotificationType.Modified);
        assertEquals(n.getPath(), key1);
        assertTrue(stat.getVersion() > firstVersion);

        // Trigger modified notification on the parent
        String key1Child = key1 + "/xx";

        assertFalse(store.get(key1Child).join().isPresent());

        store.put(key1Child, "value-2".getBytes(), Optional.empty()).join();
        n = notifications.poll(3, TimeUnit.SECONDS);
        assertNotNull(n);
        assertEquals(n.getType(), NotificationType.Created);
        assertEquals(n.getPath(), key1Child);

        n = notifications.poll(3, TimeUnit.SECONDS);
        assertNotNull(n);
        assertEquals(n.getType(), NotificationType.ChildrenChanged);
        assertEquals(n.getPath(), key1);

        assertTrue(store.exists(key1Child).join());
        assertEquals(store.getChildren(key1).join(), Collections.singletonList("xx"));

        store.delete(key1Child, Optional.empty()).join();

        n = notifications.poll(3, TimeUnit.SECONDS);
        assertNotNull(n);
        assertEquals(n.getType(), NotificationType.Deleted);
        assertEquals(n.getPath(), key1Child);

        // Parent should be notified of the deletion
        n = notifications.poll(3, TimeUnit.SECONDS);
        assertNotNull(n);
        assertEquals(n.getType(), NotificationType.ChildrenChanged);
        assertEquals(n.getPath(), key1);
    }

    @Test(dataProvider = "impl")
    public void cancelledListenersAreNotNotified(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        waitForNotificationStream(store);
        String key = newKey();

        List<Notification> cancelledListenerNotifications = new CopyOnWriteArrayList<>();
        Runnable cancelListener = store.registerCancellableListener(cancelledListenerNotifications::add);
        // A listener instance registered twice keeps one registration when the other one is cancelled, even if the
        // callback of the cancelled one runs more than once
        List<Notification> twiceRegisteredListenerNotifications = new CopyOnWriteArrayList<>();
        Consumer<Notification> twiceRegisteredListener = twiceRegisteredListenerNotifications::add;
        store.registerCancellableListener(twiceRegisteredListener);
        Runnable cancelSecondRegistration = store.registerCancellableListener(twiceRegisteredListener);
        // Registered last: the store calls the listeners in registration order, so when this one is notified, the
        // others have been
        BlockingQueue<Notification> notifications = new LinkedBlockingDeque<>();
        store.registerCancellableListener(notifications::add);

        cancelListener.run();
        cancelSecondRegistration.run();
        cancelSecondRegistration.run();

        store.put(key, "value".getBytes(), Optional.empty()).join();
        Awaitility.await().untilAsserted(() -> assertThat(notifications)
                .anyMatch(n -> n.getPath().equals(key) && n.getType() == NotificationType.Created));

        assertThat(cancelledListenerNotifications).noneMatch(n -> n.getPath().equals(key));
        assertThat(twiceRegisteredListenerNotifications).filteredOn(n -> n.getPath().equals(key))
                .extracting(Notification::getType).containsExactly(NotificationType.Created);

        // The tests that list the root of a shared store don't expect it
        store.delete(key, Optional.empty()).join();
    }

    /**
     * Waits until an {@link OxiaMetadataStore}'s notification stream is confirmed by the server. In oxia-client 0.10.4,
     * {@code AsyncOxiaClient#notifications} returns before the server opens the stream, so a write right after store
     * creation can commit first and never emit a notification.
     */
    private static void waitForNotificationStream(MetadataStore store) throws Exception {
        if (!(store instanceof OxiaMetadataStore)) {
            return;
        }
        String probeKey = "/notification-probe-" + UUID.randomUUID();
        CountDownLatch notified = new CountDownLatch(1);
        CountDownLatch deleted = new CountDownLatch(1);
        Runnable cancel = store.registerCancellableListener(n -> {
            if (n.getPath().equals(probeKey)) {
                if (n.getType() == NotificationType.Deleted) {
                    deleted.countDown();
                } else {
                    notified.countDown();
                }
            }
        });
        boolean probeDeleted = false;
        try {
            Awaitility.await()
                    .pollDelay(Duration.ZERO)
                    .pollInterval(Duration.ofMillis(50))
                    .until(() -> {
                        if (notified.getCount() == 0) {
                            return true;
                        }
                        store.put(probeKey, new byte[0], Optional.empty()).join();
                        return notified.await(100, TimeUnit.MILLISECONDS);
                    });
            store.delete(probeKey, Optional.empty()).join();
            probeDeleted = true;
            assertThat(deleted.await(10, TimeUnit.SECONDS))
                    .as("probe key deletion notification should arrive before returning")
                    .isTrue();
        } finally {
            cancel.run();
            if (!probeDeleted) {
                try {
                    store.deleteIfExists(probeKey, Optional.empty()).join();
                } catch (Exception e) {
                    log.warn().attr("path", probeKey).exception(e)
                            .log("Failed to clean up notification probe key");
                }
            }
        }
    }

    @Test(dataProvider = "impl")
    public void testDeleteRecursive(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String prefix = newKey();

        String key1 = newKey();
        store.put(prefix + key1, "value-1".getBytes(), Optional.of(-1L)).join();

        store.put(prefix + key1 + "/c1", "value".getBytes(), Optional.of(-1L)).join();
        store.put(prefix + key1 + "/c2", "value".getBytes(), Optional.of(-1L)).join();
        store.put(prefix + key1 + "/c1/x1", "value".getBytes(), Optional.of(-1L)).join();
        store.put(prefix + key1 + "/c1/x2", "value".getBytes(), Optional.of(-1L)).join();
        store.put(prefix + key1 + "/c2/y2", "value".getBytes(), Optional.of(-1L)).join();
        store.put(prefix + key1 + "/c3", "value".getBytes(), Optional.of(-1L)).join();

        String key2 = newKey();
        store.put(prefix + key2, "value-2".getBytes(), Optional.of(-1L)).join();

        store.deleteRecursive(prefix + key1).join();

        assertEquals(store.getChildren(prefix).join(), Collections.singletonList(key2.substring(1)));
    }

    @Test(dataProvider = "impl")
    public void testDeleteUnusedDirectories(String provider, Supplier<String> urlSupplier) throws Exception {
        if (provider.equals("Oxia") || provider.equals("MockZooKeeper")) {
            throw new SkipException("Oxia and MockZooKeeper do not support deleteUnusedDirectories");
        }

        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String prefix = newKey();

        store.put(prefix + "/a1/b1/c1", "value".getBytes(), Optional.of(-1L)).join();
        store.put(prefix + "/a1/b1/c2", "value".getBytes(), Optional.of(-1L)).join();
        store.put(prefix + "/a1/b2/c1", "value".getBytes(), Optional.of(-1L)).join();

        store.delete(prefix + "/a1/b1/c1", Optional.empty()).join();
        store.delete(prefix + "/a1/b1/c2", Optional.empty()).join();

        maybeTriggerDeletingEmptyContainers(provider);
        assertFalse(store.exists(prefix + "/a1/b1").join());

        store.delete(prefix + "/a1/b2/c1", Optional.empty()).join();

        maybeTriggerDeletingEmptyContainers(provider);
        assertFalse(store.exists(prefix + "/a1/b2").join());

        maybeTriggerDeletingEmptyContainers(provider);
        assertFalse(store.exists(prefix + "/a1").join());

        maybeTriggerDeletingEmptyContainers(provider);
        assertFalse(store.exists(prefix).join());
    }

    @DataProvider(name = "conditionOfSwitchThread")
    public Object[][] conditionOfSwitchThread(){
        return new Object[][]{
            {false, false},
            {false, true},
            {true, false},
            {true, true}
        };
    }

    @Test(dataProvider = "conditionOfSwitchThread")
    public void testThreadSwitchOfZkMetadataStore(boolean hasSynchronizer, boolean enabledBatch) throws Exception {
        final String prefix = newKey();
        final String metadataStoreName = UUID.randomUUID().toString().replaceAll("-", "");
        MetadataStoreConfig.MetadataStoreConfigBuilder builder =
                MetadataStoreConfig.builder().metadataStoreName(metadataStoreName);
        builder.fsyncEnable(false);
        builder.batchingEnabled(enabledBatch);
        if (!hasSynchronizer) {
            builder.synchronizer(null);
        }
        MetadataStoreConfig config = builder.build();
        @Cleanup
        DualMetadataStore store = (DualMetadataStore) MetadataStoreFactory.create(zks.getConnectionString(), config);
        AbstractMetadataStore sourceStore = (AbstractMetadataStore) store.getSourceStore();
        ZooKeeper zkClient = ((ZKMetadataStore) sourceStore).getZkClient();
        assertTrue(zkClient.getClientConfig().isSaslClientEnabled());
        ExecutorService executor = sourceStore.getEventExecutor();
        String threadName = CompletableFuture.supplyAsync(() -> Thread.currentThread().getName(), executor).get();
        assertThat(threadName).startsWith(metadataStoreName);

        // put with node which has parent(but the parent node is not exists).
        assertNull(completeOnEventThread(executor,
                () -> store.put(prefix + "/a1/b1/c1", "value".getBytes(), Optional.of(-1L))));
        // put.
        assertNull(completeOnEventThread(executor,
                () -> store.put(prefix + "/b1", "value".getBytes(), Optional.of(-1L))));
        // get.
        assertNull(completeOnEventThread(executor, () -> store.get(prefix + "/b1")));
        // get the node which is not exists.
        assertNull(completeOnEventThread(executor, () -> store.get(prefix + "/non")));
        // delete.
        assertNull(completeOnEventThread(executor,
                () -> store.delete(prefix + "/b1", Optional.empty())));
        // delete the node which is not exists.
        Throwable failure = completeOnEventThread(executor,
                () -> store.delete(prefix + "/non", Optional.empty()));
        assertTrue(FutureUtil.unwrapCompletionException(failure) instanceof NotFoundException);
    }

    /**
     * Runs the operation and checks that the store completes it on the thread of its event executor. A callback runs on
     * the thread that completes the future only if it was added before. So the executor's only thread is held until
     * then: a callback on another thread means that the store didn't switch to it.
     *
     * @return the operation's failure, or null
     */
    private static Throwable completeOnEventThread(ExecutorService eventExecutor,
                                                   Supplier<CompletableFuture<?>> operation) throws Exception {
        CountDownLatch callbackAdded = new CountDownLatch(1);
        CompletableFuture<Thread> eventThread = new CompletableFuture<>();
        eventExecutor.execute(() -> {
            eventThread.complete(Thread.currentThread());
            try {
                callbackAdded.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        CompletableFuture<Thread> completedOn = new CompletableFuture<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        try {
            operation.get().whenComplete((ignore, ex) -> {
                failure.set(ex);
                completedOn.complete(Thread.currentThread());
            });
        } finally {
            callbackAdded.countDown();
        }
        assertThat(completedOn.get(30, TimeUnit.SECONDS)).isSameAs(eventThread.get());
        return failure.get();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testZkLoadConfigFromFile() throws Exception {
        final String metadataStoreName = UUID.randomUUID().toString().replaceAll("-", "");
        MetadataStoreConfig.MetadataStoreConfigBuilder builder =
                MetadataStoreConfig.builder().metadataStoreName(metadataStoreName);
        builder.fsyncEnable(false);
        builder.batchingEnabled(true);
        builder.configFilePath("src/test/resources/zk_client_disabled_sasl.conf");
        MetadataStoreConfig config = builder.build();
        @Cleanup
        DualMetadataStore store = (DualMetadataStore) MetadataStoreFactory.create(zks.getConnectionString(), config);
        PulsarZooKeeperClient zkClient =
                (PulsarZooKeeperClient) ((ZKMetadataStore) store.getSourceStore()).getZkClient();
        assertFalse(zkClient.getClientConfig().isSaslClientEnabled());

        zkClient.process(new WatchedEvent(Watcher.Event.EventType.None, Watcher.Event.KeeperState.Expired, null));

        var zooKeeperRef = (AtomicReference<ZooKeeper>) WhiteboxImpl.getInternalState(zkClient, "zk");
        var zooKeeper = Awaitility.await().until(zooKeeperRef::get, Objects::nonNull);
        assertFalse(zooKeeper.getClientConfig().isSaslClientEnabled());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testAsyncAddWatchRetriesWithWrapperCallback() throws Exception {
        String path = newKey();
        @Cleanup
        PulsarZooKeeperClient zkClient = PulsarZooKeeperClient.newBuilder()
                .connectString(zks.getConnectionString())
                .sessionTimeoutMs(3000)
                .operationRetryPolicy(new BoundExponentialBackoffRetryPolicy(0, 0, 3))
                .build();

        ZooKeeper mockZk = mock(ZooKeeper.class);
        AtomicInteger attempts = new AtomicInteger();
        doAnswer(invocation -> {
            // The wrapper callback should consume this recoverable failure and retry the addWatch operation.
            int rc = attempts.incrementAndGet() == 1
                    ? KeeperException.Code.CONNECTIONLOSS.intValue()
                    : KeeperException.Code.OK.intValue();
            String callbackPath = invocation.getArgument(0);
            VoidCallback callback = invocation.getArgument(3);
            Object callbackContext = invocation.getArgument(4);
            callback.processResult(rc, callbackPath, callbackContext);
            return null;
        }).when(mockZk).addWatch(eq(path), any(Watcher.class), eq(AddWatchMode.PERSISTENT_RECURSIVE),
                any(VoidCallback.class), any());

        // Force the Pulsar wrapper to delegate the async addWatch call to our controlled ZooKeeper instance.
        var zooKeeperRef = (AtomicReference<ZooKeeper>) WhiteboxImpl.getInternalState(zkClient, "zk");
        zooKeeperRef.set(mockZk);

        CountDownLatch callbackCalled = new CountDownLatch(1);
        AtomicInteger callbackRc = new AtomicInteger(Integer.MIN_VALUE);
        zkClient.addWatch(path, event -> {
        }, AddWatchMode.PERSISTENT_RECURSIVE, (rc, callbackPath, ctx) -> {
            callbackRc.set(rc);
            callbackCalled.countDown();
        }, null);

        assertTrue(callbackCalled.await(5, TimeUnit.SECONDS));

        // The caller should only see the final successful result after the retry, not the first CONNECTIONLOSS.
        assertEquals(callbackRc.get(), KeeperException.Code.OK.intValue());
        assertEquals(attempts.get(), 2);
        verify(mockZk, times(2)).addWatch(eq(path), any(Watcher.class), eq(AddWatchMode.PERSISTENT_RECURSIVE),
                any(VoidCallback.class), any());
    }

    @Test
    public void testOxiaLoadConfigFromFile() throws Exception {
        final String metadataStoreName = UUID.randomUUID().toString().replaceAll("-", "");
        String oxia = "oxia://" + getOxiaServerConnectString();
        MetadataStoreConfig.MetadataStoreConfigBuilder builder =
                MetadataStoreConfig.builder().metadataStoreName(metadataStoreName);
        builder.fsyncEnable(false);
        builder.batchingEnabled(true);
        builder.sessionTimeoutMillis(30000);
        builder.configFilePath("src/test/resources/oxia_client.conf");
        MetadataStoreConfig config = builder.build();

        @Cleanup
        OxiaMetadataStore store = (OxiaMetadataStore) MetadataStoreFactory.create(oxia, config);
        var client = (AsyncOxiaClient) WhiteboxImpl.getInternalState(store, "client");
        var sessionManager = (SessionManager) WhiteboxImpl.getInternalState(client, "sessionManager");
        var clientConfig = (ClientConfig) WhiteboxImpl.getInternalState(sessionManager, "clientConfig");
        var sessionTimeout = clientConfig.sessionTimeout();
        assertEquals(sessionTimeout, Duration.ofSeconds(60));
    }

    @Test(dataProvider = "impl")
    public void testPersistent(String provider, Supplier<String> urlSupplier) throws Exception {
        String metadataUrl = urlSupplier.get();
        MetadataStore store =
                MetadataStoreFactory.create(metadataUrl, MetadataStoreConfig.builder().fsyncEnable(false).build());
        byte[] data = "testPersistent".getBytes(StandardCharsets.UTF_8);

        String key = newKey() + "/a/b/c";
        store.put(key, data, Optional.of(-1L)).join();
        store.close();

        store = MetadataStoreFactory.create(metadataUrl, MetadataStoreConfig.builder().build());
        Optional<GetResult> result = store.get(key).get();
        assertTrue(result.isPresent());
        assertEquals(result.get().getValue(), data);
        store.close();
    }

    @Test(dataProvider = "impl")
    public void testConcurrentPutGetOneKey(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        byte[] data = new byte[]{0};
        String path = newKey();
        int maxValue = 100;
        store.put(path, data, Optional.of(-1L)).join();

        AtomicInteger successWrites = new AtomicInteger(0);
        Runnable task = new Runnable() {
            @SneakyThrows
            @Override
            public void run() {
                byte value;
                while (true) {
                    GetResult readResult = store.get(path).get().get();
                    value = (byte) (readResult.getValue()[0] + 1);
                    if (value <= maxValue) {
                        CompletableFuture<Void> putResult =
                                store.put(path, new byte[]{value}, Optional.of(readResult.getStat().getVersion()))
                                        .thenRun(successWrites::incrementAndGet);
                        try {
                            putResult.get();
                        } catch (Exception ignore) {
                        }
                        log.info().attr("value", value)
                                .attr("success", !putResult.isCompletedExceptionally())
                                .log("Put value result");
                    } else {
                        break;
                    }
                }
            }
        };
        // The tasks block, so they run on threads of their own, and not on the common pool
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CompletableFuture<Void> t1 = CompletableFuture.runAsync(task, executor);
        CompletableFuture<Void> t2 = CompletableFuture.runAsync(task, executor);
        task.run();
        t1.join();
        t2.join();
        assertFalse(t1.isCompletedExceptionally());
        assertFalse(t2.isCompletedExceptionally());

        assertEquals(successWrites.get(), maxValue);
        assertEquals(store.get(path).get().get().getValue()[0], maxValue);
    }

    @Test(dataProvider = "impl")
    public void testConcurrentPut(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String k = newKey();
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CompletableFuture<Void> f1 =
                CompletableFuture.runAsync(() -> store.put(k, new byte[0], Optional.of(-1L)).join(), executor);
        CompletableFuture<Void> f2 =
                CompletableFuture.runAsync(() -> store.put(k, new byte[0], Optional.of(-1L)).join(), executor);
        Awaitility.await().until(() -> f1.isDone() && f2.isDone());
        assertTrue(f1.isCompletedExceptionally() && !f2.isCompletedExceptionally()
                || !f1.isCompletedExceptionally() && f2.isCompletedExceptionally());
    }

    @Test(dataProvider = "impl")
    public void testConcurrentDelete(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String k = newKey();
        store.put(k, new byte[0], Optional.of(-1L)).join();
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CompletableFuture<Void> f1 =
                CompletableFuture.runAsync(() -> store.delete(k, Optional.empty()).join(), executor);
        CompletableFuture<Void> f2 =
                CompletableFuture.runAsync(() -> store.delete(k, Optional.empty()).join(), executor);
        Awaitility.await().until(() -> f1.isDone() && f2.isDone());
        assertTrue(f1.isCompletedExceptionally() && !f2.isCompletedExceptionally()
                || !f1.isCompletedExceptionally() && f2.isCompletedExceptionally());
    }

    @Test(dataProvider = "impl")
    public void testGetChildren(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        String prefix = newKey();
        store.put(prefix + "/a/a-1", "value1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        store.put(prefix + "/a/a-2", "value1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        store.put(prefix + "/b/c/b/1", "value1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();

        assertThat(store.getChildren("/").get()).contains(prefix.substring(1));
        assertThat(store.getChildren(prefix).get()).containsExactlyInAnyOrder("a", "b");
        assertThat(store.getChildren(prefix + "/a").get()).containsExactlyInAnyOrder("a-1", "a-2");
        assertThat(store.getChildren(prefix + "/b").get()).containsExactly("c");
    }

    @Test(dataProvider = "impl")
    public void testClosedMetadataStore(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        store.close();
        try {
            store.get("/a").get();
            fail();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof MetadataStoreException.AlreadyClosedException);
        }
        try {
            store.put("/a", new byte[0], Optional.empty()).get();
            fail();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof MetadataStoreException.AlreadyClosedException);
        }
        try {
            store.delete("/a", Optional.empty()).get();
            fail();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof MetadataStoreException.AlreadyClosedException);
        }
        try {
            store.deleteRecursive("/a").get();
            fail();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof MetadataStoreException.AlreadyClosedException);
        }
        try {
            store.getChildren("/a").get();
            fail();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof MetadataStoreException.AlreadyClosedException);
        }
        try {
            store.exists("/a").get();
            fail();
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof MetadataStoreException.AlreadyClosedException);
        }
    }

    @Test(dataProvider = "distributedImpl")
    public void testGetChildrenDistributed(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store1 = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        @Cleanup
        MetadataStore store2 = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        waitForNotificationStream(store1);

        String parent = newKey();
        byte[] value = "value1".getBytes(StandardCharsets.UTF_8);
        store1.put(parent, value, Optional.empty()).get();
        store1.put(parent + "/a", value, Optional.empty()).get();
        assertEquals(store1.getChildren(parent).get(), List.of("a"));
        store1.delete(parent + "/a", Optional.empty()).get();
        assertEquals(store1.getChildren(parent).get(), Collections.emptyList());
        store1.delete(parent, Optional.empty()).get();
        assertEquals(store1.getChildren(parent).get(), Collections.emptyList());
        store2.put(parent + "/b", value, Optional.empty()).get();
        // There is a chance watcher event is not triggered before the store1.getChildren() call.
        Awaitility.await().atMost(3, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertEquals(store1.getChildren(parent).get(), List.of("b")));
        store2.put(parent + "/c", value, Optional.empty()).get();
        Awaitility.await().atMost(3, TimeUnit.SECONDS)
                .pollInterval(100, TimeUnit.MILLISECONDS)
                .untilAsserted(() -> assertEquals(store1.getChildren(parent).get(), List.of("b", "c")));
    }

    @Test(dataProvider = "distributedImpl")
    public void testExistsDistributed(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStore store1 = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        @Cleanup
        MetadataStore store2 = MetadataStoreFactory.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        waitForNotificationStream(store1);

        String parent = newKey();
        byte[] value = "value1".getBytes(StandardCharsets.UTF_8);
        assertFalse(store1.exists(parent).get());
        store1.put(parent, value, Optional.empty()).get();
        assertTrue(store1.exists(parent).get());
        assertFalse(store1.exists(parent + "/a").get());
        store2.put(parent + "/a", value, Optional.empty()).get();

        Awaitility.await()
                .untilAsserted(() -> assertTrue(store1.exists(parent + "/a").get()));

        // There is a chance watcher event is not triggered before the store1.exists() call.
        assertFalse(store1.exists(parent + "/b").get());
    }

    @Test(timeOut = 30_000)
    public void testCreatedPathsDontStartWithThePathOfTheZkConnectString() throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(zks.getConnectionString() + "/" + UUID.randomUUID(),
                MetadataStoreConfig.builder().build());
        String parent = newKey();

        // the first create makes the parent node too, the ones after it don't
        for (int i = 0; i < 2; i++) {
            String key = parent + "/key-" + i;
            assertEquals(store.put(key, new byte[0], Optional.of(-1L)).get().getPath(), key);

            String path = store.put(parent + "/id-", new byte[0], Optional.of(-1L),
                    EnumSet.of(CreateOption.Sequential, CreateOption.Ephemeral)).get().getPath();
            assertThat(path).matches(parent + "/id-\\d{10}");
            assertTrue(store.exists(path).get());
            store.delete(path, Optional.empty()).get();
            assertFalse(store.exists(path).get());
        }
    }
}
