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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mockConstruction;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import lombok.Cleanup;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.coordination.CoordinationService;
import org.apache.pulsar.metadata.api.coordination.LeaderElection;
import org.apache.pulsar.metadata.api.coordination.LeaderElectionState;
import org.apache.pulsar.metadata.api.coordination.LockManager;
import org.apache.pulsar.metadata.api.coordination.ResourceLock;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.coordination.impl.CoordinationServiceImpl;
import org.apache.pulsar.metadata.impl.DualMetadataStore;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.apache.pulsar.metadata.impl.batching.ZKMetadataStoreBatchStrategy;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test
public class ZKSessionTest extends BaseMetadataStoreTest {

    @Test
    public void testDisconnection() throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(zks.getConnectionString(),
                MetadataStoreConfig.builder()
                        .sessionTimeoutMillis(300_000)
                        .build());

        BlockingQueue<SessionEvent> sessionEvents = new LinkedBlockingQueue<>();
        store.registerCancellableSessionListener(sessionEvents::add);

        zks.stop();

        SessionEvent e = sessionEvents.poll(5, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.ConnectionLost);

        zks.start();
        e = sessionEvents.poll(20, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.Reconnected);

        e = sessionEvents.poll(5, TimeUnit.SECONDS);
        assertNull(e);
    }

    @Test
    public void testSessionLost() throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(zks.getConnectionString(),
                MetadataStoreConfig.builder()
                        .sessionTimeoutMillis(5_000)
                        .build());

        BlockingQueue<SessionEvent> sessionEvents = new LinkedBlockingQueue<>();
        store.registerCancellableSessionListener(sessionEvents::add);

        zks.stop();

        SessionEvent e = sessionEvents.poll(5, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.ConnectionLost);

        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.SessionLost);

        zks.start();
        boolean zkServerReady = TestZKServer.waitForServerUp(zks.getConnectionString(), 30_000);
        assertTrue(zkServerReady);
        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.Reconnected);
        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.SessionReestablished);

        e = sessionEvents.poll(1, TimeUnit.SECONDS);
        assertNull(e);
    }

    @Test
    public void testNoDuplicateWatcherRegistrationAfterSessionReestablished() throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(zks.getConnectionString(),
                MetadataStoreConfig.builder()
                        .sessionTimeoutMillis(2_000)
                        .build());

        BlockingQueue<SessionEvent> sessionEvents = new LinkedBlockingQueue<>();
        store.registerCancellableSessionListener(sessionEvents::add);

        BlockingQueue<Notification> notifications = new LinkedBlockingQueue<>();
        store.registerCancellableListener(notifications::add);

        zks.stop();

        SessionEvent e = sessionEvents.poll(5, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.ConnectionLost);

        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.SessionLost);

        zks.start();
        boolean zkServerReady = TestZKServer.waitForServerUp(zks.getConnectionString(), 30_000);
        assertTrue(zkServerReady);
        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.Reconnected);
        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.SessionReestablished);

        // perform a put operation to trigger watch notification
        String path = "/a";
        store.put(path, "value-a".getBytes(), Optional.of(-1L));

        // receive creation notification
        Notification n = notifications.poll(5, TimeUnit.SECONDS);
        assertNotNull(n);
        assertEquals(n.getPath(), path);
        assertEquals(n.getType(), NotificationType.Created);

        // no duplicate notification is received
        n = notifications.poll(1, TimeUnit.SECONDS);
        assertNull(n);
    }

    @Test
    public void testReacquireLocksAfterSessionLost() throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(zks.getConnectionString(),
                MetadataStoreConfig.builder()
                        .sessionTimeoutMillis(2_000)
                        .build());

        BlockingQueue<SessionEvent> sessionEvents = new LinkedBlockingQueue<>();
        store.registerCancellableSessionListener(sessionEvents::add);

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);
        @Cleanup
        LockManager<String> lm1 = coordinationService.getLockManager(String.class);

        String path = newKey();

        ResourceLock<String> lock = lm1.acquireLock(path, "value-1").join();

        var zkStore = (ZKMetadataStore) ((DualMetadataStore) store).getSourceStore();
        zks.expireSession(zkStore.getZkSessionId());

        SessionEvent e = sessionEvents.poll(5, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.ConnectionLost);

        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.SessionLost);

        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.Reconnected);
        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.SessionReestablished);

        Awaitility.await().untilAsserted(() -> assertTrue(store.get(path).join().isPresent()));
        assertFalse(lock.getLockExpiredFuture().isDone());
    }

    @Test(timeOut = 60_000)
    public void testReleaseAfterSessionLostKeepsLockOfNewOwner() throws Exception {
        MetadataStoreConfig config = MetadataStoreConfig.builder()
                .sessionTimeoutMillis(6_000)
                .build();
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(zks.getConnectionString(), config);
        @Cleanup
        MetadataStoreExtended otherStore = MetadataStoreExtended.create(zks.getConnectionString(), config);

        String path = newKey();
        byte[] newOwner = "\"new-owner\"".getBytes(StandardCharsets.UTF_8);
        AtomicReference<ResourceLock<String>> lock = new AtomicReference<>();
        CompletableFuture<Void> released = new CompletableFuture<>();
        // Another client takes the lock while the session is lost, and the lock is released before it is revalidated.
        // This listener is registered before the one of the lock manager, which revalidates the locks, and it blocks
        // until the release has started.
        store.registerCancellableSessionListener(event -> {
            if (event == SessionEvent.Reconnected) {
                try {
                    otherStore.put(path, newOwner, Optional.of(-1L), EnumSet.of(CreateOption.Ephemeral)).join();
                    FutureUtil.completeAfter(released, lock.get().release());
                } catch (Throwable t) {
                    released.completeExceptionally(t);
                }
            }
        });

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);
        @Cleanup
        LockManager<String> lockManager = coordinationService.getLockManager(String.class);
        lock.set(lockManager.acquireLock(path, "old-owner").get(10, TimeUnit.SECONDS));

        zks.expireSession(((ZKMetadataStore) ((DualMetadataStore) store).getSourceStore()).getZkSessionId());
        released.get(30, TimeUnit.SECONDS);

        assertTrue(lock.get().getLockExpiredFuture().isDone());
        Optional<GetResult> node = otherStore.get(path).get(10, TimeUnit.SECONDS);
        assertTrue(node.isPresent(), "the lock of the new owner was deleted");
        assertEquals(node.get().getValue(), newOwner);
    }

    @Test(timeOut = 60_000)
    public void testLockKeptWhenReplyIsLostWhileReacquiringAfterSessionLost() throws Exception {
        @Cleanup
        ZKMetadataStore store = new ZKMetadataStore(zks.getConnectionString(),
                MetadataStoreConfig.builder()
                        .sessionTimeoutMillis(6_000)
                        .build(), true);

        AtomicBoolean loseReply = new AtomicBoolean();
        CompletableFuture<Void> resent = new CompletableFuture<>();
        MetadataStoreExtended lossyStore = new FaultInjectionMetadataStore(store) {
            @Override
            public CompletableFuture<Stat> put(String path, byte[] value, Optional<Long> expectedVersion,
                                               Set<Option> options) {
                CompletableFuture<Stat> put = super.put(path, value, expectedVersion, options);
                if (!loseReply.compareAndSet(true, false)) {
                    return put;
                }
                // ZKMetadataStore sends an operation again when the connection drops before the reply arrives
                CompletableFuture<Stat> retry = put.thenCompose(
                        __ -> super.put(path, value, expectedVersion, options));
                retry.whenComplete((__, ___) -> resent.complete(null));
                return retry;
            }
        };

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(lossyStore);
        @Cleanup
        LockManager<String> lockManager = coordinationService.getLockManager(String.class);

        String path = newKey();
        ResourceLock<String> lock = lockManager.acquireLock(path, "value-1").get(10, TimeUnit.SECONDS);

        loseReply.set(true);
        zks.expireSession(store.getZkSessionId());
        resent.get(30, TimeUnit.SECONDS);
        // Queued behind the revalidation that is in flight, so this returns once that one is done
        lock.validate().handle((__, ___) -> null).get(10, TimeUnit.SECONDS);

        GetResult node = store.get(path).get(10, TimeUnit.SECONDS).orElseThrow();
        assertTrue(node.getStat().isCreatedBySelf(), "the lock node was created by the current session");
        assertFalse(lock.getLockExpiredFuture().isDone(), "the lock held by the current session was expired");
    }

    @Test
    public void testReacquireLeadershipAfterSessionLost() throws Exception {
        //  ---  init
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(zks.getConnectionString(),
                MetadataStoreConfig.builder()
                        .sessionTimeoutMillis(2_000)
                        .build());

        BlockingQueue<SessionEvent> sessionEvents = new LinkedBlockingQueue<>();
        store.registerCancellableSessionListener(sessionEvents::add);
        BlockingQueue<LeaderElectionState> leaderElectionEvents = new LinkedBlockingQueue<>();
        String path = newKey();

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);
        @Cleanup
        LeaderElection<String> le1 = coordinationService.getLeaderElection(String.class, path,
                leaderElectionEvents::add);
        // --- test manual elect
        le1.elect("value-1").join();
        assertEquals(le1.getState(), LeaderElectionState.Leading);

        LeaderElectionState les = leaderElectionEvents.poll(5, TimeUnit.SECONDS);
        assertEquals(les, LeaderElectionState.Leading);
        // --- expire session
        var zkStore = (ZKMetadataStore) ((DualMetadataStore) store).getSourceStore();
        zks.expireSession(zkStore.getZkSessionId());

        SessionEvent e = sessionEvents.poll(5, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.ConnectionLost);

        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.SessionLost);
        // --- test  le1 can be leader
        Awaitility.await().atMost(Duration.ofSeconds(15))
                .untilAsserted(()-> assertEquals(le1.getState(), LeaderElectionState.Leading)); // reacquire leadership
        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.Reconnected);
        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.SessionReestablished);
        Awaitility.await().atMost(Duration.ofSeconds(15))
                .untilAsserted(()-> assertEquals(le1.getState(), LeaderElectionState.Leading));
        assertTrue(store.get(path).join().isPresent());
    }


    @Test
    public void testElectAfterReconnected() throws Exception {
        //  ---  init
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(zks.getConnectionString(),
                MetadataStoreConfig.builder()
                        .sessionTimeoutMillis(2_000)
                        .build());


        BlockingQueue<SessionEvent> sessionEvents = new LinkedBlockingQueue<>();
        store.registerCancellableSessionListener(sessionEvents::add);
        BlockingQueue<LeaderElectionState> leaderElectionEvents = new LinkedBlockingQueue<>();
        String path = newKey();

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);
        @Cleanup
        LeaderElection<String> le1 = coordinationService.getLeaderElection(String.class, path,
                leaderElectionEvents::add);

        // --- test manual elect
        String proposed = "value-1";
        le1.elect(proposed).join();
        assertEquals(le1.getState(), LeaderElectionState.Leading);
        LeaderElectionState les = leaderElectionEvents.poll(5, TimeUnit.SECONDS);
        assertEquals(les, LeaderElectionState.Leading);


        // simulate no leader state
        FieldUtils.writeDeclaredField(le1, "leaderElectionState", LeaderElectionState.NoLeader, true);

        // reconnect
        zks.stop();

        SessionEvent e = sessionEvents.poll(5, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.ConnectionLost);

        zks.start();


        // --- test  le1 can be leader
        e = sessionEvents.poll(10, TimeUnit.SECONDS);
        assertEquals(e, SessionEvent.Reconnected);
        Awaitility.await().atMost(Duration.ofSeconds(15))
                .untilAsserted(()-> {
                    assertEquals(le1.getState(), LeaderElectionState.Leading);
                }); // reacquire leadership


        assertTrue(store.get(path).join().isPresent());
    }

    @DataProvider
    public Object[][] withSessionEvents() {
        return new Object[][]{{true}, {false}};
    }

    /**
     * The notifications and the caches have to work again after an expired session, also in a store that is created
     * without asking for session events, such as the broker's separate configuration store.
     */
    @Test(dataProvider = "withSessionEvents")
    public void testNotificationsAndCacheAfterExpiredSession(boolean withSessionEvents) throws Exception {
        MetadataStoreConfig config = MetadataStoreConfig.builder().build();
        @Cleanup
        MetadataStore store = withSessionEvents ? MetadataStoreExtended.create(zks.getConnectionString(), config)
                : MetadataStoreFactory.create(zks.getConnectionString(), config);
        @Cleanup
        MetadataStore otherStore = new ZKMetadataStore(zks.getConnectionString(), config, false);
        String path = newKey();
        BlockingQueue<Notification> notifications = new LinkedBlockingQueue<>();
        store.registerCancellableListener(notification -> {
            if (notification.getPath().equals(path)) {
                notifications.add(notification);
            }
        });
        MetadataCache<Integer> cache = store.getMetadataCache(Integer.class);
        AtomicInteger value = new AtomicInteger();
        Runnable write = () -> otherStore.put(path, Integer.toString(value.incrementAndGet()).getBytes(
                StandardCharsets.UTF_8), Optional.empty()).join();

        write.run();
        assertNotNull(notifications.poll(10, TimeUnit.SECONDS));
        assertEquals(cache.get(path).join(), Optional.of(1));
        write.run();
        assertNotNull(notifications.poll(10, TimeUnit.SECONDS));
        Awaitility.await().untilAsserted(() -> assertEquals(cache.get(path).join(), Optional.of(2)));

        // A value that changes while there is no watch, and isn't written again later
        String unwatchedPath = newKey();
        CountDownLatch created = new CountDownLatch(1);
        store.registerCancellableListener(notification -> {
            if (notification.getPath().equals(unwatchedPath)) {
                created.countDown();
            }
        });
        otherStore.put(unwatchedPath, "1".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        // Otherwise this notification could refresh the cache after the next change
        assertTrue(created.await(10, TimeUnit.SECONDS));
        assertEquals(cache.get(unwatchedPath).join(), Optional.of(1));
        ZKMetadataStore source = (ZKMetadataStore) ((DualMetadataStore) store).getSourceStore();
        source.getZkClient().removeAllWatches("/", Watcher.WatcherType.Any, false);
        otherStore.put(unwatchedPath, "2".getBytes(StandardCharsets.UTF_8), Optional.empty()).join();
        write.run();
        assertNull(notifications.poll(1, TimeUnit.SECONDS));
        assertEquals(cache.get(unwatchedPath).join(), Optional.of(1));

        long sessionId = source.getZkSessionId();
        zks.expireSession(sessionId);
        Awaitility.await().atMost(Duration.ofSeconds(30)).ignoreExceptions().until(() ->
                source.getZkSessionId() != sessionId && store.get(path).join().isPresent());
        cache.get(path).join();

        // The watch is installed again some time after the new session, so write until a notification arrives
        notifications.clear();
        Awaitility.await().atMost(Duration.ofSeconds(20)).until(() -> {
            write.run();
            return notifications.poll(1, TimeUnit.SECONDS) != null;
        });
        Awaitility.await().untilAsserted(() -> assertEquals(cache.get(path).join(), Optional.of(value.get())));
        Awaitility.await().untilAsserted(() -> assertEquals(cache.get(unwatchedPath).join(), Optional.of(2)));
    }

    @Test
    public void testFailedStartClosesClientAndSessionWatcher() {
        Set<Thread> threadsBefore = sessionWatcherThreads();
        AtomicReference<ZooKeeper> client = new AtomicReference<>();
        // This is constructed last, after the session watcher was started
        try (var ignored = mockConstruction(ZKMetadataStoreBatchStrategy.class, (strategy, context) -> {
            client.set((ZooKeeper) context.arguments().get(3));
            assertFalse(threadsBefore.containsAll(sessionWatcherThreads()));
            throw new IllegalStateException("Injected failure");
        })) {
            assertThatThrownBy(() -> MetadataStoreFactory.create(zks.getConnectionString(),
                    MetadataStoreConfig.builder().build())).hasRootCauseMessage("Injected failure");
        }
        assertFalse(client.get().getState().isAlive());
        Awaitility.await().untilAsserted(() -> assertTrue(threadsBefore.containsAll(sessionWatcherThreads())));
    }

    private static Set<Thread> sessionWatcherThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("metadata-store-zk-session-watcher"))
                .collect(Collectors.toSet());
    }
}
