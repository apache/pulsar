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
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import lombok.Cleanup;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException.LockBusyException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.coordination.CoordinationService;
import org.apache.pulsar.metadata.api.coordination.LockManager;
import org.apache.pulsar.metadata.api.coordination.ResourceLock;
import org.apache.pulsar.metadata.api.extended.CreateOption;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.coordination.impl.CoordinationServiceImpl;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.apache.pulsar.policies.data.loadbalancer.LoadReport;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

public class LockManagerTest extends BaseMetadataStoreTest {

    @Test(dataProvider = "impl")
    public void acquireLocks(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);

        @Cleanup
        LockManager<String> lockManager = coordinationService.getLockManager(String.class);

        String key = newKey();

        assertEquals(lockManager.listLocks(key).join(), Collections.emptyList());
        assertEquals(lockManager.readLock(key + "/1").join(), Optional.empty());

        ResourceLock<String> lock1 = lockManager.acquireLock(key + "/1", "lock-1").join();
        assertEquals(lockManager.listLocks(key).join(), Collections.singletonList("1"));
        assertEquals(lockManager.readLock(key + "/1").join(), Optional.of("lock-1"));
        assertEquals(lock1.getPath(), key + "/1");
        assertEquals(lock1.getValue(), "lock-1");

        CountDownLatch latchLock1 = new CountDownLatch(1);
        lock1.getLockExpiredFuture().thenRun(() -> {
            latchLock1.countDown();
        });
        assertEquals(latchLock1.getCount(), 1);

        assertEquals(lockManager.listLocks(key).join(), Collections.singletonList("1"));
        assertEquals(lockManager.readLock(key + "/1").join(), Optional.of("lock-1"));

        assertEquals(latchLock1.getCount(), 1);

        lock1.release().join();
        assertEquals(lockManager.listLocks(key).join(), Collections.emptyList());
        assertEquals(lockManager.readLock(key + "/1").join(), Optional.empty());

        // The future should have been triggered before the release is complete
        latchLock1.await(0, TimeUnit.SECONDS);

        // Double release shoud be a no-op
        lock1.release().join();

        ResourceLock<String> lock2 = lockManager.acquireLock(key + "/1", "lock-1").join();
        assertEquals(lockManager.listLocks(key).join(), Collections.singletonList("1"));
        assertEquals(lockManager.readLock(key + "/1").join(), Optional.of("lock-1"));
        assertEquals(lock2.getPath(), key + "/1");
        assertEquals(lock2.getValue(), "lock-1");
    }

    @Test(dataProvider = "impl")
    public void cleanupOnClose(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);

        LockManager<String> lockManager = coordinationService.getLockManager(String.class);

        String key = newKey();
        assertEquals(lockManager.listLocks(key).join(), Collections.emptyList());
        assertEquals(lockManager.readLock(key + "/1").join(), Optional.empty());

        lockManager.acquireLock(key + "/1", "lock-1").join();
        assertEquals(lockManager.listLocks(key).join(), Collections.singletonList("1"));
        assertEquals(lockManager.readLock(key + "/1").join(), Optional.of("lock-1"));

        lockManager.acquireLock(key + "/2", "lock-2").join();
        assertEquals(lockManager.listLocks(key + "").join(), new ArrayList<>(Arrays.asList("1", "2")));
        assertEquals(lockManager.readLock(key + "/2").join(), Optional.of("lock-2"));

        lockManager.close();

        lockManager = coordinationService.getLockManager(String.class);
        assertEquals(lockManager.listLocks(key).join(), Collections.emptyList());
        assertEquals(lockManager.readLock(key + "/1").join(), Optional.empty());
        assertEquals(lockManager.readLock(key + "/2").join(), Optional.empty());
    }

    @Test(dataProvider = "impl")
    public void updateValue(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        MetadataCache<String> cache = store.getMetadataCache(String.class);

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);

        @Cleanup
        LockManager<String> lockManager = coordinationService.getLockManager(String.class);

        String key = newKey();
        ResourceLock<String> lock = lockManager.acquireLock(key + "/1", "lock-1").join();
        assertEquals(lock.getValue(), "lock-1");
        assertEquals(cache.get(key + "/1").join().get(), "lock-1");

        lock.updateValue("value-2").join();
        assertEquals(lock.getValue(), "value-2");
        assertEquals(cache.get(key + "/1").join().get(), "value-2");
    }

    @Test(dataProvider = "impl")
    public void updateValueWhenVersionIsOutOfSync(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        MetadataCache<String> cache = store.getMetadataCache(String.class);

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);

        @Cleanup
        LockManager<String> lockManager = coordinationService.getLockManager(String.class);

        String key = newKey();
        ResourceLock<String> lock = lockManager.acquireLock(key + "/1", "lock-1").join();
        assertEquals(lock.getValue(), "lock-1");
        assertEquals(cache.get(key + "/1").join().get(), "lock-1");

        store.put(key + "/1",
                ObjectMapperFactory.getMapper().writer().writeValueAsBytes("value-2"),
                Optional.empty(), EnumSet.of(CreateOption.Ephemeral)).join();

        lock.updateValue("value-2").join();
        assertEquals(lock.getValue(), "value-2");
        assertEquals(cache.get(key + "/1").join().get(), "value-2");
    }

    @Test(dataProvider = "impl")
    public void updateValueWhenKeyDisappears(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        MetadataCache<String> cache = store.getMetadataCache(String.class);

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);

        @Cleanup
        LockManager<String> lockManager = coordinationService.getLockManager(String.class);

        String key = newKey();
        ResourceLock<String> lock = lockManager.acquireLock(key + "/1", "lock-1").join();
        assertEquals(lock.getValue(), "lock-1");
        assertEquals(cache.get(key + "/1").join().get(), "lock-1");

        store.delete(key + "/1", Optional.empty()).join();

        lock.updateValue("value-2").join();
        assertEquals(lock.getValue(), "value-2");
        assertEquals(cache.get(key + "/1").join().get(), "value-2");
    }

    @Test(dataProvider = "impl")
    public void revalidateLockWithinSameSession(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        @Cleanup
        CoordinationService cs2 = new CoordinationServiceImpl(store);
        @Cleanup
        LockManager<String> lm2 = cs2.getLockManager(String.class);

        String path1 = newKey();

        // Simulate existing lock with same content
        store.put(path1, "\"value-1\"".getBytes(StandardCharsets.UTF_8), Optional.of(-1L),
                EnumSet.of(CreateOption.Ephemeral)).join();
        ResourceLock<String> rl2 = lm2.acquireLock(path1, "value-1").join();

        assertEquals(new String(store.get(path1).join().get().getValue()), "\"value-1\"");
        assertFalse(rl2.getLockExpiredFuture().isDone());

        String path2 = newKey();

        // Simulate existing lock with different content
        store.put(path2, "\"value-1\"".getBytes(StandardCharsets.UTF_8), Optional.of(-1L),
                EnumSet.of(CreateOption.Ephemeral)).join();
        rl2 = lm2.acquireLock(path2, "value-2").join();

        assertEquals(new String(store.get(path2).join().get().getValue()), "\"value-2\"");
        assertFalse(rl2.getLockExpiredFuture().isDone());
    }

    @Test(dataProvider = "impl")
    public void revalidateLockOnDifferentSession(String provider, Supplier<String> urlSupplier) throws Exception {
        if (provider.equals("Memory") || provider.equals("RocksDB")) {
            // Local memory provider doesn't really have the concept of multiple sessions
            return;
        }

        @Cleanup
        MetadataStoreExtended store1 = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().build());
        @Cleanup
        MetadataStoreExtended store2 = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().build());

        @Cleanup
        CoordinationService cs1 = new CoordinationServiceImpl(store1);
        @Cleanup
        LockManager<String> lm1 = cs1.getLockManager(String.class);

        @Cleanup
        CoordinationService cs2 = new CoordinationServiceImpl(store2);
        @Cleanup
        LockManager<String> lm2 = cs2.getLockManager(String.class);

        String path1 = newKey();

        // Simulate existing lock with different content
        ResourceLock<String> rl1 = lm1.acquireLock(path1, "value-1").join();

        try {
            lm2.acquireLock(path1, "value-2").join();
        } catch (CompletionException e) {
            assertEquals(e.getCause().getClass(), LockBusyException.class);
        }

        // Lock-1 should not get invalidated
        assertFalse(rl1.getLockExpiredFuture().isDone());

        assertEquals(new String(store1.get(path1).join().get().getValue()), "\"value-1\"");

        // Simulate existing lock with same content. The 2nd acquirer will steal the lock
        String path2 = newKey();
        store1.put(path2, ObjectMapperFactory.getMapper().writer().writeValueAsBytes("value-1"), Optional.of(-1L),
                EnumSet.of(CreateOption.Ephemeral)).join();

        ResourceLock<String> rl2 = lm2.acquireLock(path2, "value-1").join();

        assertFalse(rl2.getLockExpiredFuture().isDone());

        Awaitility.await().untilAsserted(() -> {
            // On 'store1' we might see for a short amount of time an empty result still cached while the lock is
            // being reacquired.
            assertEquals(new String(store1.get(path2).join().get().getValue()), "\"value-1\"");
        });
    }

    @Test(dataProvider = "impl")
    public void testCleanUpStateWhenRevalidationGotLockBusy(String provider, Supplier<String> urlSupplier)
            throws Exception {

        if (provider.equals("Memory") || provider.equals("RocksDB")) {
            // Local memory provider doesn't really have the concept of multiple sessions
            return;
        }

        @Cleanup
        MetadataStoreExtended store1 = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().build());
        @Cleanup
        MetadataStoreExtended store2 = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().build());

        @Cleanup
        CoordinationService cs1 = new CoordinationServiceImpl(store1);
        @Cleanup
        LockManager<String> lm1 = cs1.getLockManager(String.class);

        @Cleanup
        CoordinationService cs2 = new CoordinationServiceImpl(store2);
        @Cleanup
        LockManager<String> lm2 = cs2.getLockManager(String.class);

        String path1 = newKey();

        ResourceLock<String> lock1 = lm1.acquireLock(path1, "value-1").join();
        AtomicReference<ResourceLock<String>> lock2 = new AtomicReference<>();
        // lock 2 will steal the distributed lock first.
        Awaitility.await().until(()-> {
            // Ensure steal the lock success.
            try {
                lock2.set(lm2.acquireLock(path1, "value-1").join());
                return true;
            } catch (Exception ex) {
                return false;
            }
        });

        // Since we can steal the lock repeatedly, we don't know which one will get it.
        // But we can verify the final state.
        Awaitility.await().untilAsserted(() -> {
            if (lock1.getLockExpiredFuture().isDone()) {
                assertTrue(lm1.listLocks(path1).join().isEmpty());
                assertFalse(lock2.get().getLockExpiredFuture().isDone());
            } else if (lock2.get().getLockExpiredFuture().isDone()) {
                assertTrue(lm2.listLocks(path1).join().isEmpty());
                assertFalse(lock1.getLockExpiredFuture().isDone());
            } else {
                fail("unexpected behaviour");
            }
        });
    }

    @Test(dataProvider = "impl")
    public void lockDeletedAndReacquired(String provider, Supplier<String> urlSupplier) throws Exception {
        @Cleanup
        MetadataStoreExtended store = MetadataStoreExtended.create(urlSupplier.get(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());

        MetadataCache<String> cache = store.getMetadataCache(String.class);

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);

        @Cleanup
        LockManager<String> lockManager = coordinationService.getLockManager(String.class);

        String key = newKey();
        ResourceLock<String> lock = lockManager.acquireLock(key, "lock").join();
        assertEquals(lock.getValue(), "lock");
        var res = cache.get(key).join();
        assertTrue(res.isPresent());
        assertEquals(res.get(), "lock");

        store.delete(key, Optional.empty()).join();

        Awaitility.await().untilAsserted(() -> {
            Optional<GetResult> val = store.get(key).join();
            assertTrue(val.isPresent());
            assertFalse(lock.getLockExpiredFuture().isDone());
        });
    }

    @Test
    public void locksDeletedWhileDisconnectedAreRevalidatedAfterReconnection() throws Exception {
        // ZooKeeper doesn't replay the notifications that a client missed while it was disconnected, even if the client
        // reconnects with the same session
        AtomicBoolean connected = new AtomicBoolean(true);
        Set<String> missedDeletions = ConcurrentHashMap.newKeySet();
        @Cleanup
        FaultInjectionMetadataStore store = new FaultInjectionMetadataStore(new ZKMetadataStore(
                zks.getConnectionString(), MetadataStoreConfig.builder().build(), true)) {
            @Override
            public Runnable registerCancellableListener(Consumer<Notification> listener) {
                return super.registerCancellableListener(n -> {
                    if (connected.get()) {
                        listener.accept(n);
                    } else if (n.getType() == NotificationType.Deleted) {
                        missedDeletions.add(n.getPath());
                    }
                });
            }
        };
        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);
        @Cleanup
        LockManager<String> lockManager = coordinationService.getLockManager(String.class);

        @Cleanup
        MetadataStoreExtended otherStore = MetadataStoreExtended.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().build());
        @Cleanup
        CoordinationService otherCoordinationService = new CoordinationServiceImpl(otherStore);
        @Cleanup
        LockManager<String> otherLockManager = otherCoordinationService.getLockManager(String.class);

        String deletedKey = newKey();
        ResourceLock<String> deletedLock = lockManager.acquireLock(deletedKey, "owner").join();
        String takenKey = newKey();
        ResourceLock<String> takenLock = lockManager.acquireLock(takenKey, "owner").join();

        connected.set(false);
        store.triggerSessionEvent(SessionEvent.ConnectionLost);
        otherStore.delete(deletedKey, Optional.empty()).join();
        otherStore.delete(takenKey, Optional.empty()).join();
        ResourceLock<String> newLock = otherLockManager.acquireLock(takenKey, "new-owner").join();
        Awaitility.await().untilAsserted(() -> assertEquals(missedDeletions, Set.of(deletedKey, takenKey)));

        connected.set(true);
        store.triggerSessionEvent(SessionEvent.Reconnected);

        // The lock that nobody holds is acquired again
        Awaitility.await().untilAsserted(() -> {
            Optional<GetResult> res = store.get(deletedKey).join();
            assertTrue(res.isPresent(), "the missing lock was not acquired again");
            assertEquals(new String(res.get().getValue(), StandardCharsets.UTF_8), "\"owner\"");
            assertTrue(res.get().getStat().isCreatedBySelf());
        });
        assertFalse(deletedLock.getLockExpiredFuture().isDone());

        // The lock that was taken over is reported as expired, and left to its new owner
        takenLock.getLockExpiredFuture().get(10, TimeUnit.SECONDS);
        assertEquals(otherLockManager.readLock(takenKey).join(), Optional.of("new-owner"));
        assertFalse(newLock.getLockExpiredFuture().isDone());
    }

    static class ValueWithoutEquals {
        public String broker = "owner";
    }

    @Test
    public void lockStillHeldIsNotRecreatedAfterReconnection() throws Exception {
        AtomicBoolean revalidating = new AtomicBoolean();
        @Cleanup
        FaultInjectionMetadataStore store = new FaultInjectionMetadataStore(new ZKMetadataStore(
                zks.getConnectionString(), MetadataStoreConfig.builder().build(), true)) {
            @Override
            public CompletableFuture<Void> sync(String path) {
                revalidating.set(true);
                return super.sync(path);
            }
        };
        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);
        @Cleanup
        LockManager<ValueWithoutEquals> lockManager = coordinationService.getLockManager(ValueWithoutEquals.class);

        String key = newKey();
        ResourceLock<ValueWithoutEquals> lock = lockManager.acquireLock(key, new ValueWithoutEquals()).join();
        Stat stat = store.get(key).join().orElseThrow().getStat();

        store.triggerSessionEvent(SessionEvent.Reconnected);
        Awaitility.await().untilTrue(revalidating);
        // Runs after the revalidation that the reconnection started
        lock.validate().join();

        assertEquals(store.get(key).join().orElseThrow().getStat(), stat);
        assertFalse(lock.getLockExpiredFuture().isDone());
    }

    @Test
    public void changedValueIsWrittenWithoutRecreatingTheLockAfterReconnection() throws Exception {
        AtomicBoolean revalidating = new AtomicBoolean();
        AtomicBoolean deleteBeforeNextPut = new AtomicBoolean();
        @Cleanup
        FaultInjectionMetadataStore store = new FaultInjectionMetadataStore(new ZKMetadataStore(
                zks.getConnectionString(), MetadataStoreConfig.builder().build(), true)) {
            @Override
            public CompletableFuture<Void> sync(String path) {
                revalidating.set(true);
                return super.sync(path);
            }

            @Override
            public CompletableFuture<Stat> put(String path, byte[] value, Optional<Long> expectedVersion,
                                               Set<Option> opts) {
                if (deleteBeforeNextPut.compareAndSet(true, false)) {
                    return delete(path, Optional.empty())
                            .thenCompose(__ -> super.put(path, value, expectedVersion, opts));
                }
                return super.put(path, value, expectedVersion, opts);
            }
        };
        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);
        @Cleanup
        LockManager<ValueWithoutEquals> lockManager = coordinationService.getLockManager(ValueWithoutEquals.class);

        String key = newKey();
        ValueWithoutEquals value = new ValueWithoutEquals();
        ResourceLock<ValueWithoutEquals> lock = lockManager.acquireLock(key, value).join();
        Stat stat = store.get(key).join().orElseThrow().getStat();

        // The value changes in place while the lock still holds it
        value.broker = "changed";
        store.triggerSessionEvent(SessionEvent.Reconnected);
        Awaitility.await().untilTrue(revalidating);
        // Runs after the revalidation that the reconnection started
        lock.validate().join();

        GetResult updated = store.get(key).join().orElseThrow();
        assertEquals(new String(updated.getValue(), StandardCharsets.UTF_8), "{\"broker\":\"changed\"}");
        // A recreated node would start at the first version again
        assertEquals(updated.getStat().getVersion(), stat.getVersion() + 1);
        assertEquals(updated.getStat().getCreationTimestamp(), stat.getCreationTimestamp());
        assertFalse(lock.getLockExpiredFuture().isDone());

        // If the node disappears between the read and the write, the lock is acquired again
        value.broker = "changed again";
        deleteBeforeNextPut.set(true);
        lock.validate().join();
        GetResult reacquired = store.get(key).join().orElseThrow();
        assertEquals(new String(reacquired.getValue(), StandardCharsets.UTF_8), "{\"broker\":\"changed again\"}");
        assertTrue(reacquired.getStat().isCreatedBySelf());
        assertFalse(lock.getLockExpiredFuture().isDone());
    }

    @Test(dataProvider = "impl")
    public void releaseWaitsForUpdateInFlight(String provider, Supplier<String> urlSupplier) throws Exception {
        if (provider.equals("ZooKeeper")) {
            // FaultInjectionMetadataStore can't wrap the caches of the DualMetadataStore that a ZooKeeper URL
            // creates. MockZooKeeper covers the ZooKeeper store.
            return;
        }

        // Once armed, the store applies a put but holds its outcome back: the lock learns the version that the put
        // produced only when the test lets it.
        AtomicBoolean holdPutOutcome = new AtomicBoolean();
        AtomicReference<CompletableFuture<Stat>> appliedPut = new AtomicReference<>();
        CompletableFuture<Void> putOutcomeGate = new CompletableFuture<>();
        @Cleanup
        MetadataStoreExtended store = new FaultInjectionMetadataStore(MetadataStoreExtended.create(
                urlSupplier.get(), MetadataStoreConfig.builder().fsyncEnable(false).build())) {
            @Override
            public CompletableFuture<Stat> put(String path, byte[] value, Optional<Long> expectedVersion,
                                               Set<Option> opts) {
                CompletableFuture<Stat> put = super.put(path, value, expectedVersion, opts);
                if (!holdPutOutcome.get()) {
                    return put;
                }
                appliedPut.set(put);
                return put.thenCombine(putOutcomeGate, (stat, __) -> stat);
            }
        };

        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(store);

        @Cleanup
        LockManager<String> lockManager = coordinationService.getLockManager(String.class);

        String key = newKey();
        ResourceLock<String> lock = lockManager.acquireLock(key, "value-1").join();

        holdPutOutcome.set(true);
        CompletableFuture<Void> update = lock.updateValue("value-2");
        // The store has applied the update, but the lock still knows the version it replaced
        appliedPut.get().join();
        CompletableFuture<Void> release = lock.release();

        putOutcomeGate.complete(null);
        update.join();
        release.join();
        assertEquals(lockManager.readLock(key).join(), Optional.empty());
        assertTrue(lock.getLockExpiredFuture().isDone());
    }

    @Test
    public void restartedBrokerTakesOverItsLoadReportLock() throws Exception {
        // The killed broker: its session hasn't expired yet, so its ephemeral node is still there
        @Cleanup
        MetadataStoreExtended oldStore = MetadataStoreExtended.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().build());
        String key = newKey();
        LoadReport oldReport = new LoadReport("http://broker-1:8080", null, "pulsar://broker-1:6650", null);
        oldReport.setTimestamp(1);
        oldStore.put(key, ObjectMapperFactory.getMapper().writer().writeValueAsBytes(oldReport),
                Optional.of(-1L), EnumSet.of(CreateOption.Ephemeral)).join();

        // The same broker after the restart, with a new load report
        @Cleanup
        MetadataStoreExtended newStore = MetadataStoreExtended.create(zks.getConnectionString(),
                MetadataStoreConfig.builder().build());
        @Cleanup
        CoordinationService coordinationService = new CoordinationServiceImpl(newStore);
        @Cleanup
        LockManager<LoadReport> lockManager = coordinationService.getLockManager(LoadReport.class);
        LoadReport newReport = new LoadReport("http://broker-1:8080", null, "pulsar://broker-1:6650", null);
        newReport.setTimestamp(2);
        ResourceLock<LoadReport> lock = lockManager.acquireLock(key, newReport).get(10, TimeUnit.SECONDS);

        assertFalse(lock.getLockExpiredFuture().isDone());
        assertTrue(newStore.get(key).join().orElseThrow().getStat().isCreatedBySelf());
        assertEquals(lockManager.readLock(key).join().orElseThrow().getTimestamp(), 2);
    }
}
