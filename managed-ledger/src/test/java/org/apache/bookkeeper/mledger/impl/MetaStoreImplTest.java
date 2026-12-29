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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.bookkeeper.common.util.OrderedScheduler;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetaStoreException;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.testng.annotations.Test;

public class MetaStoreImplTest extends MockedBookKeeperTestCase {

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    static class MyClass {
        String a;
        int b;
    }

    @Test
    void getMLList() throws Exception {
        MetaStore store = new MetaStoreImpl(metadataStore, executor);

        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                op == FaultInjectionMetadataStore.OperationType.GET_CHILDREN
                    && path.equals("/managed-ledgers")
            );

        try {
            store.getManagedLedgers();
            fail("should fail in getting the list");
        } catch (MetaStoreException e) {
            // ok
        }
    }

    @Test
    void deleteNonExistingML() throws Exception {
        MetaStore store = new MetaStoreImpl(metadataStore, executor);

        AtomicReference<MetaStoreException> exception = new AtomicReference<>();
        CountDownLatch counter = new CountDownLatch(1);

        store.removeManagedLedger("non-existing", new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void result, Stat version) {
                counter.countDown();
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                exception.set(e);
                counter.countDown();
            }

        });

        counter.await();
        assertNotNull(exception.get());
    }

    @Test(timeOut = 20000)
    void removeManagedLedgerOnlyMatchesExpectedVersion() throws Exception {
        MetaStore store = new MetaStoreImpl(metadataStore, executor);
        String path = "/managed-ledgers/my_test";
        metadataStore.put(path, new byte[0], Optional.empty()).join();
        Stat staleStat = metadataStore.get(path).join().orElseThrow().getStat();
        metadataStore.put(path, "updated".getBytes(), Optional.of(staleStat.getVersion())).join();

        CompletableFuture<MetaStoreException> failure = new CompletableFuture<>();
        store.removeManagedLedger("my_test", staleStat, new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void result, Stat version) {
                failure.completeExceptionally(new AssertionError("Expected a version mismatch"));
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                failure.complete(e);
            }
        });
        assertThat(failure.get(10, TimeUnit.SECONDS)).isInstanceOf(MetaStoreException.BadVersionException.class);
        assertThat(metadataStore.exists(path).join()).isTrue();

        Stat currentStat = metadataStore.get(path).join().orElseThrow().getStat();
        CompletableFuture<Void> removed = new CompletableFuture<>();
        store.removeManagedLedger("my_test", currentStat, new MetaStoreCallback<Void>() {
            @Override
            public void operationComplete(Void result, Stat version) {
                removed.complete(null);
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                removed.completeExceptionally(e);
            }
        });
        removed.get(10, TimeUnit.SECONDS);
        assertThat(metadataStore.exists(path).join()).isFalse();
    }

    @Test(timeOut = 20000)
    void readMalformedML() throws Exception {
        MetaStore store = new MetaStoreImpl(metadataStore, executor);
        metadataStore.put("/managed-ledgers/my_test", "non-valid".getBytes(), Optional.empty()).join();

        final CountDownLatch latch = new CountDownLatch(1);

        store.getManagedLedgerInfo("my_test", false, new MetaStoreCallback<ManagedLedgerInfo>() {
            public void operationFailed(MetaStoreException e) {
                // Ok
                latch.countDown();
            }

            public void operationComplete(ManagedLedgerInfo result, Stat version) {
                fail("Operation should have failed");
            }
        });

        latch.await();
    }

    @Test(timeOut = 20000)
    void readMalformedCursorNode() throws Exception {
        MetaStore store = new MetaStoreImpl(metadataStore, executor);

        metadataStore.put("/managed-ledgers/my_test", "".getBytes(), Optional.empty()).join();
        metadataStore.put("/managed-ledgers/my_test/c1", "non-valid".getBytes(), Optional.empty()).join();

        final CountDownLatch latch = new CountDownLatch(1);
        store.asyncGetCursorInfo("my_test", "c1", new MetaStoreCallback<ManagedCursorInfo>() {

            public void operationFailed(MetaStoreException e) {
                // Ok
                latch.countDown();
            }

            public void operationComplete(ManagedCursorInfo result, Stat version) {
                fail("Operation should have failed");
            }
        });

        latch.await();
    }

    @Test(timeOut = 20000)
    void failInCreatingMLnode() throws Exception {
        MetaStore store = new MetaStoreImpl(metadataStore, executor);

        final CompletableFuture<Void> promise = new CompletableFuture<>();

        metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                op == FaultInjectionMetadataStore.OperationType.PUT
        );

        store.getManagedLedgerInfo("my_test", false, new MetaStoreCallback<ManagedLedgerInfo>() {
            public void operationFailed(MetaStoreException e) {
                promise.complete(null);
            }

            public void operationComplete(ManagedLedgerInfo result, Stat version) {
                promise.completeExceptionally(new Exception("Operation should have failed"));
            }
        });
        promise.get();
    }

    /**
     * The z-node backing a managed ledger can be created by another party (for example
     * {@code AdminResource#tryCreatePartitionAsync}) in between the read and the write that
     * {@code getManagedLedgerInfo(createIfMissing = true)} performs. The metadata store reports that as a
     * {@link MetadataStoreException.BadVersionException}, which must not fail the managed ledger initialization.
     */
    @Test(timeOut = 20000)
    void createMLNodeConcurrently() throws Exception {
        String ledgerName = "my_test";
        String path = "/managed-ledgers/" + ledgerName;

        AtomicBoolean raceInjected = new AtomicBoolean();
        MetadataStoreExtended racyStore = spy(metadataStore);
        doAnswer(invocation -> {
            if (path.equals(invocation.getArgument(0)) && raceInjected.compareAndSet(false, true)) {
                // Create the z-node behind the caller's back and report it as still missing, so that the
                // subsequent create hits an already existing z-node.
                metadataStore.put(path, new byte[0], Optional.of(-1L)).get();
                return CompletableFuture.completedFuture(Optional.empty());
            }
            return invocation.callRealMethod();
        }).when(racyStore).get(anyString());

        MetaStore store = new MetaStoreImpl(racyStore, executor);

        final CompletableFuture<ManagedLedgerInfo> promise = new CompletableFuture<>();
        store.getManagedLedgerInfo(ledgerName, true, new MetaStoreCallback<ManagedLedgerInfo>() {
            public void operationFailed(MetaStoreException e) {
                promise.completeExceptionally(e);
            }

            public void operationComplete(ManagedLedgerInfo result, Stat version) {
                promise.complete(result);
            }
        });

        ManagedLedgerInfo info = promise.get();
        assertNotNull(info);
        assertEquals(info.getLedgerInfosCount(), 0);
        assertTrue(raceInjected.get());
    }

    @Test(timeOut = 60000)
    void testCallbackInvokedAfterSchedulerShutdown() throws Exception {
        OrderedScheduler scheduler = OrderedScheduler.newSchedulerBuilder().numThreads(1).name("shutdown-test").build();
        MetaStore store = new MetaStoreImpl(metadataStore, scheduler);
        scheduler.shutdownNow();

        String ledgerName = "ml-after-shutdown";
        Stat stat = new Stat("/managed-ledgers/" + ledgerName, 0, 0, 0, false, true);
        ManagedLedgerInfo mlInfo = new ManagedLedgerInfo();
        ManagedCursorInfo cursorInfo = new ManagedCursorInfo();
        cursorInfo.setCursorsLedgerId(-1);

        // The store operations complete on the metadata store thread, but the callback can't be dispatched to the
        // shut down scheduler. The callback must still be invoked, either with a result or with a failure.
        MetaStoreImplTest.<ManagedLedgerInfo>assertCallbackInvoked("getManagedLedgerInfo",
                callback -> store.getManagedLedgerInfo(ledgerName, false, null, callback));
        MetaStoreImplTest.<Void>assertCallbackInvoked("asyncUpdateLedgerIds",
                callback -> store.asyncUpdateLedgerIds(ledgerName, mlInfo, stat, callback));
        MetaStoreImplTest.<List<String>>assertCallbackInvoked("getCursors",
                callback -> store.getCursors(ledgerName, callback));
        MetaStoreImplTest.<ManagedCursorInfo>assertCallbackInvoked("asyncGetCursorInfo",
                callback -> store.asyncGetCursorInfo(ledgerName, "cursor", callback));
        MetaStoreImplTest.<Void>assertCallbackInvoked("asyncUpdateCursorInfo",
                callback -> store.asyncUpdateCursorInfo(ledgerName, "cursor", cursorInfo, null, callback));
        MetaStoreImplTest.<Void>assertCallbackInvoked("asyncRemoveCursor",
                callback -> store.asyncRemoveCursor(ledgerName, "non-existing-cursor", callback));
        MetaStoreImplTest.<Void>assertCallbackInvoked("removeManagedLedger",
                callback -> store.removeManagedLedger(ledgerName, callback));
    }

    private static <T> void assertCallbackInvoked(String operation, Consumer<MetaStoreCallback<T>> call)
            throws Exception {
        CompletableFuture<Void> invoked = new CompletableFuture<>();
        call.accept(new MetaStoreCallback<T>() {
            @Override
            public void operationComplete(T result, Stat version) {
                invoked.complete(null);
            }

            @Override
            public void operationFailed(MetaStoreException e) {
                invoked.complete(null);
            }
        });
        try {
            invoked.get(5, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            fail("The callback of " + operation + " was never invoked after the ordered scheduler was shut down");
        }
    }

    @Test(timeOut = 20000)
    void updatingCursorNode() throws Exception {
        MetaStore store = new MetaStoreImpl(metadataStore, executor);

        metadataStore.put("/managed-ledgers/my_test", "".getBytes(), Optional.empty()).join();

        final CompletableFuture<Void> promise = new CompletableFuture<>();

        ManagedCursorInfo info = new ManagedCursorInfo().setCursorsLedgerId(1);
        store.asyncUpdateCursorInfo("my_test", "c1", info, null, new MetaStoreCallback<Void>() {
            public void operationFailed(MetaStoreException e) {
                promise.completeExceptionally(e);
            }

            public void operationComplete(Void result, Stat version) {
                // Update again using the version
                metadataStore.failConditional(new MetadataStoreException("error"), (op, path) ->
                        op == FaultInjectionMetadataStore.OperationType.PUT
                                && path.contains("my_test") && path.contains("c1")
                );

                ManagedCursorInfo info = new ManagedCursorInfo().setCursorsLedgerId(2);
                store.asyncUpdateCursorInfo("my_test", "c1", info, version, new MetaStoreCallback<Void>() {
                    public void operationFailed(MetaStoreException e) {
                        // ok
                        promise.complete(null);
                    }

                    @Override
                    public void operationComplete(Void result, Stat version) {
                        promise.completeExceptionally(new Exception("should have failed"));
                    }
                });
            }
        });
        promise.get();
    }

    @Test(timeOut = 20000)
    void updatingMLNode() throws Exception {
        MetaStore store = new MetaStoreImpl(metadataStore, executor);

        metadataStore.put("/managed-ledgers/my_test", "".getBytes(), Optional.empty());

        final CompletableFuture<Void> promise = new CompletableFuture<>();

        store.getManagedLedgerInfo("my_test", false, new MetaStoreCallback<ManagedLedgerInfo>() {
            public void operationFailed(MetaStoreException e) {
                promise.completeExceptionally(e);
            }

            public void operationComplete(ManagedLedgerInfo mlInfo, Stat version) {
                // Update again using the version
                metadataStore.failConditional(new MetadataStoreException.BadVersionException("error"), (op, path) ->
                        op == FaultInjectionMetadataStore.OperationType.PUT
                                && path.contains("my_test")
                );

                store.asyncUpdateLedgerIds("my_test", mlInfo, version, new MetaStoreCallback<Void>() {
                    public void operationFailed(MetaStoreException e) {
                        // ok
                        promise.complete(null);
                    }

                    @Override
                    public void operationComplete(Void result, Stat version) {
                        promise.completeExceptionally(new Exception("should have failed"));
                    }
                });
            }
        });

        promise.get();
    }

    @Test(timeOut = 20000)
    void unwatchKeepsWatchOfAnotherCallback() throws Exception {
        MetaStore store = new MetaStoreImpl(metadataStore, executor);
        metadataStore.put("/managed-ledgers/my_test", "".getBytes(), Optional.empty()).join();
        CompletableFuture<ManagedLedgerInfo> notified = new CompletableFuture<>();
        MetaStore.UpdateCallback<ManagedLedgerInfo> replacedCallback = (mlInfo, stat) -> { };
        store.watchManagedLedgerInfo("my_test", replacedCallback);
        store.watchManagedLedgerInfo("my_test", (mlInfo, stat) -> notified.complete(mlInfo));

        // Unwatching with the replaced callback, as an instance closed after another one started watching would
        store.unwatchManagedLedgerInfo("my_test", replacedCallback);
        metadataStore.put("/managed-ledgers/my_test", "".getBytes(), Optional.empty()).join();

        assertNotNull(notified.get(10, TimeUnit.SECONDS));
    }

    @Test
    public void testGetChildrenWatch() throws Exception {
        MetadataCache<MyClass> objCache1 = metadataStore.getMetadataCache(MyClass.class);

        String path = "/managed-ledgers/prop-xyz/ns1/persistent";
        assertTrue(objCache1.getChildren(path).get().isEmpty());

        metadataStore.put("/managed-ledgers/prop-xyz/ns1/persistent/t1", "".getBytes(), Optional.empty()).join();

        ManagedLedgerTest.retryStrategically((test) -> {
            try {
                return !objCache1.getChildren(path).get().isEmpty();
            } catch (Exception e) {
                // Ok
            }
            return false;
        }, 5, 1000);
        assertFalse(objCache1.getChildren(path).get().isEmpty());
    }
}
