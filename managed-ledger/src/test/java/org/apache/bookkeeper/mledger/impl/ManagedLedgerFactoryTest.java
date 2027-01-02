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
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.apache.bookkeeper.client.AsyncCallback.DeleteCallback;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenReadOnlyManagedLedgerCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactoryConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo.CursorInfo;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo.MessageRangeInfo;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.ReadOnlyManagedLedger;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl.ManagedLedgerInitializeLedgerCallback;
import org.apache.bookkeeper.mledger.util.Futures;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Option;
import org.apache.pulsar.metadata.api.Stat;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class ManagedLedgerFactoryTest extends MockedBookKeeperTestCase {

    @Test
    public void testOffloadTokenBucketIsScopedToFactory() throws Exception {
        assertThat(factory.getOffloadTokenBucket()).isNull();

        ManagedLedgerFactoryConfig config = new ManagedLedgerFactoryConfig();
        config.setManagedLedgerOffloadFlowPermitsPerSecond(100);
        ManagedLedgerFactoryImpl first = new ManagedLedgerFactoryImpl(metadataStore, bkc, config);
        ManagedLedgerFactoryImpl second = null;
        try {
            second = new ManagedLedgerFactoryImpl(metadataStore, bkc, config);

            assertThat(first.getOffloadTokenBucket()).isNotNull();
            assertThat(first.getOffloadTokenBucket().getRate()).isEqualTo(100);
            assertThat(first.getOffloadTokenBucket()).isSameAs(first.getOffloadTokenBucket());
            assertThat(first.getOffloadTokenBucket()).isNotSameAs(second.getOffloadTokenBucket());
        } finally {
            first.shutdownAsync().get(5, TimeUnit.SECONDS);
            if (second != null) {
                second.shutdownAsync().get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    public void testOffloadTokenBucketCapacityDoesNotOverflow() throws Exception {
        ManagedLedgerFactoryConfig config = new ManagedLedgerFactoryConfig();
        config.setManagedLedgerOffloadFlowPermitsPerSecond(Long.MAX_VALUE);
        ManagedLedgerFactoryImpl factoryWithLargeLimit = new ManagedLedgerFactoryImpl(metadataStore, bkc, config);
        try {
            assertThat(factoryWithLargeLimit.getOffloadTokenBucket().getCapacity()).isEqualTo(Long.MAX_VALUE);
        } finally {
            factoryWithLargeLimit.shutdownAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test(timeOut = 20000)
    public void testGetManagedLedgerInfoWithClose() throws Exception {
        ManagedLedgerConfig conf = defaultConfig();
        conf.setMaxEntriesPerLedger(1);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("testGetManagedLedgerInfo", conf);
        ManagedCursor c1 = ledger.openCursor("c1");

        Position p1 = ledger.addEntry("entry1".getBytes());
        Position p2 = ledger.addEntry("entry2".getBytes());
        Position p3 = ledger.addEntry("entry3".getBytes());
        ledger.addEntry("entry4".getBytes());

        c1.delete(p2);
        c1.delete(p3);

        ledger.close();

        ManagedLedgerInfo info = factory.getManagedLedgerInfo("testGetManagedLedgerInfo");

        assertEquals(info.ledgers.size(), 5);

        assertEquals(info.ledgers.get(0).ledgerId, 3);
        assertEquals(info.ledgers.get(1).ledgerId, 4);
        assertEquals(info.ledgers.get(2).ledgerId, 5);
        assertEquals(info.ledgers.get(3).ledgerId, 6);

        for (ManagedLedgerInfo.LedgerInfo linfo : info.ledgers) {
            assertNotNull(linfo.timestamp);
        }

        assertEquals(info.cursors.size(), 1);

        CursorInfo cursorInfo = info.cursors.get("c1");
        assertEquals(cursorInfo.markDelete.ledgerId, 3);
        assertEquals(cursorInfo.markDelete.entryId, -1);

        assertEquals(cursorInfo.individualDeletedMessages.size(), 2);

        MessageRangeInfo mri = cursorInfo.individualDeletedMessages.get(0);
        assertEquals(mri.from.ledgerId, p2.getLedgerId());
        assertEquals(mri.from.entryId, -1);
        assertEquals(mri.to.ledgerId, p2.getLedgerId());
        assertEquals(mri.to.entryId, 0);
    }

    /** The properties of a cursor, read from its metadata without opening the managed ledger. */
    @Test(timeOut = 20000)
    public void testGetCursorProperties() throws Exception {
        ManagedLedger ledger = factory.open("testGetCursorProperties", defaultConfig());
        ledger.openCursor("with-properties", InitialPosition.Earliest, Map.of(), Map.of("a", "1", "b", "2"));
        ledger.openCursor("without-properties");
        ledger.close();

        assertThat(factory.getCursorPropertiesAsync("testGetCursorProperties", "with-properties").get())
                .isEqualTo(Map.of("a", "1", "b", "2"));
        assertThat(factory.getCursorPropertiesAsync("testGetCursorProperties", "without-properties").get())
                .isEmpty();
        assertThat(factory.getCursorPropertiesAsync("testGetCursorProperties", "missing").get()).isEmpty();
    }

    /** The properties of the last mark-delete, read from where the closed or the lost cursor left them. */
    @Test(timeOut = 20000)
    public void testRecoverMarkDeleteProperties() throws Exception {
        String name = "testRecoverMarkDeleteProperties";
        ManagedLedgerConfig config = defaultConfig();
        ManagedLedger ledger = factory.open(name, config);
        ManagedCursor closedCursor = ledger.openCursor("closed");
        ManagedCursor lostCursor = ledger.openCursor("lost");
        ManagedCursor lostLedgerCursor = ledger.openCursor("lost-ledger");
        Position first = ledger.addEntry("first".getBytes());
        Position second = ledger.addEntry("second".getBytes());
        for (ManagedCursor cursor : List.of(closedCursor, lostCursor, lostLedgerCursor)) {
            cursor.markDelete(first, Map.of("id", 1L));
            cursor.markDelete(second, Map.of("id", 2L));
        }
        closedCursor.close();
        // The other cursors stay open, like those of a broker that crashed: their metadata is behind the cursor ledger.
        Map<String, CursorInfo> cursors = factory.getManagedLedgerInfo(name).cursors;
        assertThat(cursors.get("closed").cursorsLedgerId).isEqualTo(-1);
        assertThat(cursors.get("lost").cursorsLedgerId).isNotEqualTo(-1);
        assertThat(cursors.get("lost").properties).isNotEqualTo(Map.of("id", 2L));
        bkc.deleteLedger(cursors.get("lost-ledger").cursorsLedgerId);
        Map<String, Long> metadataProperties = cursors.get("lost-ledger").properties;

        assertThat(factory.recoverMarkDeletePropertiesAsync(name, "closed", config).get())
                .isEqualTo(Map.of("id", 2L));
        assertThat(factory.recoverMarkDeletePropertiesAsync(name, "lost", config).get())
                .isEqualTo(Map.of("id", 2L));
        assertThat(factory.recoverMarkDeletePropertiesAsync(name, "lost-ledger", config).get())
                .as("falls back to the cursor metadata")
                .isEqualTo(metadataProperties == null ? Map.of() : metadataProperties);
        assertThat(factory.recoverMarkDeletePropertiesAsync(name, "missing", config).get()).isEmpty();
    }

    @Test(timeOut = 30000)
    public void testDeleteCursorLedgerMetadataFailure() throws Exception {
        String name = "delete-cursor-failure";
        long cursorLedgerId = prepareClosedLedgerWithCursor(name);
        // The ZooKeeper ledger manager reports metadata deletion failures (such as connection loss) as ZKException.
        injectCursorDeleteFailure(cursorLedgerId, BKException.Code.ZKException);

        CompletableFuture<Void> deletion = deleteAsync(name);
        assertThatThrownBy(() -> deletion.get(5, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(BKException.ZKException.class);
        verify(bkc).asyncDeleteLedger(eq(cursorLedgerId), any(), any());
        verify(metadataStore, never()).delete(eq("/managed-ledgers/" + name + "/c1"), any());
        assertThat(factory.getManagedLedgerInfo(name).cursors).containsKey("c1");
    }

    @DataProvider(name = "cursorDeleteResults")
    public Object[][] cursorDeleteResults() {
        return new Object[][] {
                {BKException.Code.OK},
                {BKException.Code.NoSuchLedgerExistsException},
                {BKException.Code.NoSuchLedgerExistsOnMetadataServerException}
        };
    }

    @Test(dataProvider = "cursorDeleteResults", timeOut = 30000)
    public void testDeleteCursorLedgerSuccess(int result) throws Exception {
        String name = "delete-cursor-success";
        long cursorLedgerId = prepareClosedLedgerWithCursor(name);
        if (result != BKException.Code.OK) {
            bkc.deleteLedger(cursorLedgerId);
            injectCursorDeleteFailure(cursorLedgerId, result);
        }

        deleteAsync(name).get(5, TimeUnit.SECONDS);
        verify(bkc).asyncDeleteLedger(eq(cursorLedgerId), any(), any());
        verify(metadataStore).delete(eq("/managed-ledgers/" + name + "/c1"), eq(Optional.empty()));
        assertThat(metadataStore.exists("/managed-ledgers/" + name).get(5, TimeUnit.SECONDS)).isFalse();
        assertThat(bkc.getLedgers()).doesNotContain(cursorLedgerId);
    }

    private long prepareClosedLedgerWithCursor(String name) throws Exception {
        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        bkc = spy(bkc);
        metadataStore = spy(metadataStore);
        factory = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        ManagedLedgerConfig config = defaultConfig().setMaxUnackedRangesToPersistInMetadataStore(0)
                .setThrottleMarkDelete(0);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        ManagedCursorImpl cursor = (ManagedCursorImpl) ledger.openCursor("c1");
        ledger.addEntry(new byte[] {1});
        Position position = ledger.addEntry(new byte[] {2});
        cursor.delete(position);
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .until(() -> cursor.getStats().getPersistLedgerSucceed() > 0);
        ledger.close();
        assertThat(factory.ledgers).doesNotContainKey(name);
        long cursorLedgerId = factory.getManagedLedgerInfo(name).cursors.get("c1").cursorsLedgerId;
        assertThat(cursorLedgerId).isNotEqualTo(-1L);
        return cursorLedgerId;
    }

    private void injectCursorDeleteFailure(long cursorLedgerId, int result) {
        doAnswer(invocation -> {
            DeleteCallback callback = invocation.getArgument(1);
            callback.deleteComplete(result, invocation.getArgument(2));
            return null;
        }).when(bkc).asyncDeleteLedger(eq(cursorLedgerId), any(), any());
    }

    private CompletableFuture<Void> deleteAsync(String name) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        factory.asyncDelete(name, new DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                result.complete(null);
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                result.completeExceptionally(exception);
            }
        }, null);
        return result;
    }

    /**
     * see: https://github.com/apache/pulsar/pull/18688.
     */
    @Test
    public void testConcurrentCloseLedgerAndSwitchLedgerForReproduceIssue() throws Exception {
        String managedLedgerName = "lg_" + UUID.randomUUID().toString().replaceAll("-", "_");

        ManagedLedgerConfig config = defaultConfig();
        config.setThrottleMarkDelete(1);
        config.setMaximumRolloverTime(Integer.MAX_VALUE, TimeUnit.SECONDS);
        config.setMaxEntriesPerLedger(5);

        // create managedLedger once and close it.
        ManagedLedgerImpl managedLedger1 = (ManagedLedgerImpl) factory.open(managedLedgerName, config);
        waitManagedLedgerStateEquals(managedLedger1, ManagedLedgerImpl.State.LedgerOpened);
        managedLedger1.close();

        // create managedLedger the second time.
        ManagedLedgerImpl managedLedger2 = (ManagedLedgerImpl) factory.open(managedLedgerName, config);
        waitManagedLedgerStateEquals(managedLedger2, ManagedLedgerImpl.State.LedgerOpened);

        // Mock the task create ledger complete now, it will change the state to another value which not is Closed.
        // Close managedLedger1 the second time.
        managedLedger1.createComplete(1, null, null);
        managedLedger1.close();

        // Verify managedLedger2 is still there.
        Assert.assertFalse(factory.ledgers.isEmpty());
        Assert.assertEquals(factory.ledgers.get(managedLedger2.getName()).join(), managedLedger2);

        // cleanup.
        managedLedger2.close();
    }

    @Test(timeOut = 30000)
    public void testShutdownWaitsForManagedLedgersToClose() throws Exception {
        CompletableFuture<Void> closeRequested = new CompletableFuture<>();
        CompletableFuture<Void> closeGate = new CompletableFuture<>();
        replaceFactoryWithGatedClose("ml", closeRequested, closeGate);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("ml");

        CompletableFuture<Void> shutdown = factory.shutdownAsync();
        closeRequested.get(5, TimeUnit.SECONDS);
        Awaitility.await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(5))
                .until(() -> !shutdown.isDone());

        closeGate.complete(null);
        shutdown.get(5, TimeUnit.SECONDS);
        assertEquals(ledger.getState(), ManagedLedgerImpl.State.Closed);
    }

    @Test(timeOut = 30000)
    public void testShutdownDoesNotWaitForeverForStuckManagedLedgerClose() throws Exception {
        CompletableFuture<Void> closeRequested = new CompletableFuture<>();
        replaceFactoryWithGatedClose("ml", closeRequested, new CompletableFuture<>());
        factory.setShutdownLedgerCloseTimeoutMillis(100);
        factory.open("ml");

        // The close never completes, so the shutdown completes once it times out
        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        assertTrue(closeRequested.isDone());
    }

    @Test(timeOut = 30000)
    public void testShutdownFailsOpenThatNeverStartedInitializing() throws Exception {
        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        // The BookKeeper client never becomes available, so the open never starts initializing the ledger
        factory = new ManagedLedgerFactoryImpl(metadataStore, policyConfig -> new CompletableFuture<>(),
                new ManagedLedgerFactoryConfig());
        factory.setShutdownLedgerCloseTimeoutMillis(100);
        CompletableFuture<ManagedLedger> open = new CompletableFuture<>();
        factory.asyncOpen("ml", new OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                open.complete(ledger);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                open.completeExceptionally(exception);
            }
        }, null);

        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        assertThatThrownBy(() -> open.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ManagedLedgerException.ManagedLedgerFactoryClosedException.class);
    }

    @Test(timeOut = 30000)
    public void testShutdownClosesManagedLedgersAddedDuringShutdown() throws Exception {
        CompletableFuture<Void> closeRequested = new CompletableFuture<>();
        CompletableFuture<Void> closeGate = new CompletableFuture<>();
        replaceFactoryWithGatedClose("ml", closeRequested, closeGate);
        factory.open("ml");
        ManagedLedgerImpl lateLedger = (ManagedLedgerImpl) factory.open("late-ml");
        // Simulate an open that passed the closed check before the shutdown started, but added its ledger only
        // after the shutdown had listed the ledgers to close
        CompletableFuture<ManagedLedgerImpl> lateLedgerFuture = factory.ledgers.remove("late-ml");

        CompletableFuture<Void> shutdown = factory.shutdownAsync();
        closeRequested.get(5, TimeUnit.SECONDS);
        factory.ledgers.put("late-ml", lateLedgerFuture);
        closeGate.complete(null);

        shutdown.get(5, TimeUnit.SECONDS);
        assertEquals(lateLedger.getState(), ManagedLedgerImpl.State.Closed);
        assertThat(factory.ledgers).isEmpty();
    }

    @Test(timeOut = 30000)
    public void testShutdownDoesNotMissOpenRegisteringItsFuture() throws Exception {
        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        CompletableFuture<Void> acquisitionStarted = new CompletableFuture<>();
        CountDownLatch acquisitionGate = new CountDownLatch(1);
        AtomicInteger instancesCreated = new AtomicInteger();
        factory = new ManagedLedgerFactoryImpl(metadataStore, policy -> {
            acquisitionStarted.complete(null);
            try {
                assertThat(acquisitionGate.await(10, TimeUnit.SECONDS)).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return CompletableFuture.failedFuture(e);
            }
            return CompletableFuture.completedFuture(bkc);
        }, new ManagedLedgerFactoryConfig()) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                    ManagedLedgerConfig config, Supplier<CompletableFuture<Boolean>> mlOwnershipChecker) {
                instancesCreated.incrementAndGet();
                return super.createManagedLedger(bk, store, name, config, mlOwnershipChecker);
            }
        };
        factory.setShutdownLedgerCloseTimeoutMillis(100);
        CompletableFuture<Void> invocationReturned = new CompletableFuture<>();
        CompletableFuture<ManagedLedger> open =
                CompletableFuture.supplyAsync(() -> openAsync("registration-race", defaultConfig()), cachedExecutor)
                        .whenComplete((__, ___) -> invocationReturned.complete(null))
                        .thenCompose(future -> future);
        try {
            // Pause inside the real asyncOpen path, where computeIfAbsent used to hide the future from shutdown.
            acquisitionStarted.get(5, TimeUnit.SECONDS);
            factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        } finally {
            acquisitionGate.countDown();
        }
        invocationReturned.get(5, TimeUnit.SECONDS);
        assertThat(factory.ledgers).isEmpty();
        assertThatThrownBy(() -> open.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ManagedLedgerException.ManagedLedgerFactoryClosedException.class);
        assertThat(instancesCreated).hasValue(0);
    }

    @Test(timeOut = 30000)
    public void testReadOnlyOpenAfterShutdownFailsOnceWithoutAcquiringBookKeeper() throws Exception {
        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        AtomicInteger acquisitions = new AtomicInteger();
        factory = new ManagedLedgerFactoryImpl(metadataStore, policy -> {
            acquisitions.incrementAndGet();
            return CompletableFuture.completedFuture(bkc);
        }, new ManagedLedgerFactoryConfig());
        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        AtomicInteger callbacks = new AtomicInteger();
        Object context = new Object();
        factory.asyncOpenReadOnlyManagedLedger("closed-read-only", new OpenReadOnlyManagedLedgerCallback() {
            @Override
            public void openReadOnlyManagedLedgerComplete(ReadOnlyManagedLedger ledger, Object ctx) {
                callbacks.incrementAndGet();
                Assert.fail("A closed factory must reject the read-only open");
            }

            @Override
            public void openReadOnlyManagedLedgerFailed(ManagedLedgerException exception, Object ctx) {
                callbacks.incrementAndGet();
                assertThat(exception).isInstanceOf(ManagedLedgerException.ManagedLedgerFactoryClosedException.class);
                assertThat(ctx).isSameAs(context);
            }
        }, defaultConfig(), context);
        assertThat(acquisitions).hasValue(0);
        assertThat(callbacks).hasValue(1);
    }

    @Test(timeOut = 30000)
    public void testShutdownTimeoutDoesNotDependOnManagedLedgerScheduler() throws Exception {
        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        ManagedLedgerFactoryConfig config = new ManagedLedgerFactoryConfig();
        config.setNumManagedLedgerSchedulerThreads(1);
        factory = new ManagedLedgerFactoryImpl(metadataStore, bkc, config);
        factory.setShutdownLedgerCloseTimeoutMillis(100);
        factory.open("blocked-scheduler", defaultConfig());
        CountDownLatch workerBlocked = new CountDownLatch(1);
        CountDownLatch workerGate = new CountDownLatch(1);
        factory.getScheduledExecutor().execute(() -> {
            workerBlocked.countDown();
            try {
                workerGate.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        CompletableFuture<Void> shutdown = null;
        try {
            assertThat(workerBlocked.await(5, TimeUnit.SECONDS)).isTrue();
            shutdown = factory.shutdownAsync();
            // The close callback and its timeout must not both wait behind the blocked worker.
            shutdown.get(5, TimeUnit.SECONDS);
            assertThat(factory.getScheduledExecutor().isShutdown()).isTrue();
        } finally {
            workerGate.countDown();
            if (shutdown != null) {
                shutdown.get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test(timeOut = 30000)
    public void testTimedOutInitializationIsStoppedAndClosed() throws Exception {
        CompletableFuture<Void> initializeGate = new CompletableFuture<>();
        CompletableFuture<ManagedLedgerImpl> gatedLedger = replaceFactoryWithGatedInitialize(initializeGate, null);
        ManagedLedgerConfig config = defaultConfig().setMetadataOperationsTimeoutSeconds(1);
        CompletableFuture<ManagedLedger> timedOutOpen = openAsync("ml", config);
        ManagedLedgerImpl timedOutLedger = gatedLedger.get(5, TimeUnit.SECONDS);
        // Let the pending initialization time out
        Thread.sleep(1100);

        // The retried open removes the pending initialization and fails the open waiting for it
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) openAsync("ml", config).get(5, TimeUnit.SECONDS);
        assertThatThrownBy(() -> timedOutOpen.get(5, TimeUnit.SECONDS))
                .hasMessageContaining("initialization timed out");
        assertThat(ledger).isNotSameAs(timedOutLedger);
        assertThat(ledger.entryCache).isNotSameAs(timedOutLedger.entryCache);

        initializeGate.complete(null);
        Awaitility.await().untilAsserted(() ->
                assertThat(timedOutLedger.getState()).isEqualTo(ManagedLedgerImpl.State.Closed));
        assertThat(factory.ledgers.get("ml").join()).isSameAs(ledger);
        assertThat(factory.getEntryCacheManager().getEntryCache(ledger)).isSameAs(ledger.entryCache);
        // The abandoned initialization stopped without opening or creating ledgers, or updating the metadata
        assertThat(timedOutLedger.getLedgersInfo()).isEmpty();
        assertThat(metadataStore.get("/managed-ledgers/ml").join().orElseThrow().getStat().getVersion())
                .isEqualTo(ledger.ledgersStat.getVersion());
    }

    @Test(timeOut = 30000)
    public void testOpenRetriesFailedOpen() throws Exception {
        CompletableFuture<ManagedLedgerImpl> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new ManagedLedgerException("open failed"));
        factory.ledgers.put("ml", failedFuture);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("ml");
        assertThat(factory.ledgers.get("ml").join()).isSameAs(ledger);
    }

    @Test(timeOut = 30000)
    public void testOpenDoesNotTimeOutInitializationOfAnotherFuture() throws Exception {
        CompletableFuture<Void> initializeGate = new CompletableFuture<>();
        CompletableFuture<ManagedLedgerImpl> gatedLedger = replaceFactoryWithGatedInitialize(initializeGate, null);
        ManagedLedgerConfig config = defaultConfig().setMetadataOperationsTimeoutSeconds(1);
        CompletableFuture<ManagedLedger> open = openAsync("ml", config);
        ManagedLedgerImpl pendingLedger = gatedLedger.get(5, TimeUnit.SECONDS);
        // Let the pending initialization time out
        Thread.sleep(1100);

        // Simulate an open that read an older future, which a timed out open has replaced since then
        CompletableFuture<ManagedLedgerImpl> pendingLedgerFuture = factory.ledgers.get("ml");
        CompletableFuture<ManagedLedgerImpl> olderFuture = new CompletableFuture<>();
        factory.ledgers.put("ml", olderFuture);
        CompletableFuture<ManagedLedger> staleOpen = openAsync("ml", config);
        assertThat(factory.ledgers.get("ml")).isSameAs(olderFuture);
        factory.ledgers.put("ml", pendingLedgerFuture);
        olderFuture.completeExceptionally(new ManagedLedgerException("older open failed"));
        assertThatThrownBy(() -> staleOpen.get(5, TimeUnit.SECONDS)).hasMessageContaining("older open failed");

        // The pending initialization wasn't timed out by the stale open
        initializeGate.complete(null);
        assertThat(open.get(5, TimeUnit.SECONDS)).isSameAs(pendingLedger);
        assertThat(pendingLedger.getState()).isEqualTo(ManagedLedgerImpl.State.LedgerOpened);
    }

    @Test(timeOut = 30000)
    public void testTimedOutInitializationFailureKeepsEntryCacheOfRetriedOpen() throws Exception {
        CompletableFuture<Void> initializeGate = new CompletableFuture<>();
        CompletableFuture<ManagedLedgerImpl> gatedLedger = replaceFactoryWithGatedInitialize(initializeGate,
                callback -> callback.initializeFailed(new ManagedLedgerException("injected failure")));
        ManagedLedgerConfig config = defaultConfig().setMetadataOperationsTimeoutSeconds(1);
        CompletableFuture<ManagedLedger> timedOutOpen = openAsync("ml", config);
        ManagedLedgerImpl timedOutLedger = gatedLedger.get(5, TimeUnit.SECONDS);
        // Let the pending initialization time out
        Thread.sleep(1100);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) openAsync("ml", config).get(5, TimeUnit.SECONDS);

        initializeGate.complete(null);
        Awaitility.await().untilAsserted(() ->
                assertThat(timedOutLedger.getState()).isEqualTo(ManagedLedgerImpl.State.Closed));
        assertThatThrownBy(() -> timedOutOpen.get(5, TimeUnit.SECONDS))
                .hasMessageContaining("initialization timed out");
        assertThat(factory.ledgers.get("ml").join()).isSameAs(ledger);
        assertThat(factory.getEntryCacheManager().getEntryCache(ledger)).isSameAs(ledger.entryCache);
    }

    @Test(timeOut = 30000)
    public void testShutdownClosesInitializationThatCompletesAfterIt() throws Exception {
        CompletableFuture<Void> initializeGate = new CompletableFuture<>();
        // The initialization completes without the scheduler of the factory, which the shutdown stops
        CompletableFuture<ManagedLedgerImpl> gatedLedger = replaceFactoryWithGatedInitialize(initializeGate,
                ManagedLedgerInitializeLedgerCallback::initializeComplete);
        factory.setShutdownLedgerCloseTimeoutMillis(100);
        CompletableFuture<ManagedLedger> open = openAsync("ml", defaultConfig());
        ManagedLedgerImpl pendingLedger = gatedLedger.get(5, TimeUnit.SECONDS);

        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        assertThatThrownBy(() -> open.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ManagedLedgerException.ManagedLedgerFactoryClosedException.class);

        initializeGate.complete(null);
        Awaitility.await().untilAsserted(() ->
                assertThat(pendingLedger.getState()).isEqualTo(ManagedLedgerImpl.State.Closed));
    }

    @Test(timeOut = 30000)
    public void testReopenWaitsForAllCursorWritesEvenAfterOneCloseFails() throws Exception {
        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        FaultInjectionMetadataStore store = spy(metadataStore);
        factory = new ManagedLedgerFactoryImpl(store, bkc);
        String name = "close-with-two-writes";
        ManagedLedger ledger = factory.open(name, defaultConfig());
        ManagedCursor first = ledger.openCursor("first");
        ledger.openCursor("second");
        CountDownLatch started = new CountDownLatch(2);
        CompletableFuture<Stat> failing = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        doAnswer(inv -> {
            started.countDown();
            return failing;
        }).doCallRealMethod().when(store).put(eq("/managed-ledgers/" + name + "/first"),
                any(byte[].class), any(), anySet());
        doAnswer(inv -> {
            Set<Option> options = inv.getArgument(3);
            CompletableFuture<Stat> write = metadataStore.put(inv.getArgument(0), inv.getArgument(1),
                    inv.getArgument(2), options);
            started.countDown();
            return write.thenCompose(stat -> release.thenApply(__ -> stat));
        }).doCallRealMethod().when(store).put(eq("/managed-ledgers/" + name + "/second"),
                any(byte[].class), any(), anySet());

        Futures.CloseFuture closing = new Futures.CloseFuture();
        CompletableFuture<ManagedLedger> reopened;
        try {
            ledger.asyncClose(closing, null);
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            Futures.CloseFuture firstClose = new Futures.CloseFuture();
            first.asyncClose(firstClose, null);
            failing.completeExceptionally(new MetadataStoreException("first cursor write failed"));
            assertThatThrownBy(() -> firstClose.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ManagedLedgerException.MetaStoreException.class);
            reopened = openAsync(name, defaultConfig());
            assertThat(closing).isNotDone();
            assertThat(reopened).isNotDone();
            assertThat(factory.ledgers.get(name).getNow(null)).isSameAs(ledger);
        } finally {
            failing.completeExceptionally(new MetadataStoreException("release failed write"));
            release.complete(null);
        }
        assertThatThrownBy(() -> closing.get(5, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ManagedLedgerException.MetaStoreException.class);
        assertThat(reopened.get(5, TimeUnit.SECONDS)).isNotSameAs(ledger);
    }

    private CompletableFuture<ManagedLedger> openAsync(String name, ManagedLedgerConfig config) {
        return openAsync(name, config, null);
    }

    private CompletableFuture<ManagedLedger> openAsync(String name, ManagedLedgerConfig config,
                                                       Supplier<CompletableFuture<Boolean>> ownershipChecker) {
        CompletableFuture<ManagedLedger> future = new CompletableFuture<>();
        factory.asyncOpen(name, config, new OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger ledger, Object ctx) {
                future.complete(ledger);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                future.completeExceptionally(exception);
            }
        }, ownershipChecker, null);
        return future;
    }

    /**
     * Replaces the factory with one whose first managed ledger instance only initializes once {@code initializeGate}
     * completes, by calling {@code initialize} with the initialization callback if it's set. The returned future
     * completes with the instance when its initialization is requested.
     */
    private CompletableFuture<ManagedLedgerImpl> replaceFactoryWithGatedInitialize(
            CompletableFuture<Void> initializeGate, Consumer<ManagedLedgerInitializeLedgerCallback> initialize)
            throws Exception {
        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        CompletableFuture<ManagedLedgerImpl> gatedLedger = new CompletableFuture<>();
        factory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                                                            ManagedLedgerConfig config,
                                                            Supplier<CompletableFuture<Boolean>> mlOwnershipChecker) {
                if (gatedLedger.isDone()) {
                    return super.createManagedLedger(bk, store, name, config, mlOwnershipChecker);
                }
                ManagedLedgerImpl ledger = new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name,
                        mlOwnershipChecker) {
                    @Override
                    synchronized void initialize(ManagedLedgerInitializeLedgerCallback callback, Object ctx) {
                        initializeGate.thenRun(() -> {
                            if (initialize != null) {
                                initialize.accept(callback);
                            } else {
                                super.initialize(callback, ctx);
                            }
                        });
                        gatedLedger.complete(this);
                    }
                };
                return ledger;
            }
        };
        return gatedLedger;
    }

    /**
     * Replaces the factory with one whose managed ledger {@code gatedName} only closes once {@code closeGate}
     * completes; {@code closeRequested} completes when its close is requested.
     */
    private void replaceFactoryWithGatedClose(String gatedName, CompletableFuture<Void> closeRequested,
                                              CompletableFuture<Void> closeGate) throws Exception {
        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        factory = new ManagedLedgerFactoryImpl(metadataStore, bkc) {
            @Override
            protected ManagedLedgerImpl createManagedLedger(BookKeeper bk, MetaStore store, String name,
                                                            ManagedLedgerConfig config,
                                                            Supplier<CompletableFuture<Boolean>> mlOwnershipChecker) {
                if (!name.equals(gatedName)) {
                    return super.createManagedLedger(bk, store, name, config, mlOwnershipChecker);
                }
                return new ManagedLedgerImpl(this, bk, store, config, scheduledExecutor, name, mlOwnershipChecker) {
                    @Override
                    public synchronized void asyncClose(CloseCallback callback, Object ctx) {
                        closeRequested.complete(null);
                        closeGate.thenRun(() -> super.asyncClose(callback, ctx));
                    }
                };
            }
        };
    }

    private void waitManagedLedgerStateEquals(ManagedLedgerImpl managedLedger, ManagedLedgerImpl.State expectedStat){
        Awaitility.await().untilAsserted(() ->
                Assert.assertTrue(managedLedger.getState() == expectedStat));
    }

    // The close PUT commits immediately. Only its callback is delayed.
    private Futures.CloseFuture startDelayedClose(String name, CompletableFuture<Void> release) throws Exception {
        factory.shutdownAsync().get(5, TimeUnit.SECONDS);
        FaultInjectionMetadataStore store = spy(metadataStore);
        factory = new ManagedLedgerFactoryImpl(store, bkc);
        ManagedLedger ledger = factory.open(name, defaultConfig());
        ledger.openCursor("sub");
        ledger.addEntry("old".getBytes());
        CompletableFuture<Void> committed = new CompletableFuture<>();
        doAnswer(inv -> {
            Set<Option> options = inv.getArgument(3);
            return metadataStore.put(inv.getArgument(0), inv.getArgument(1), inv.getArgument(2), options)
                    .thenCompose(stat -> {
                        committed.complete(null);
                        return release.thenApply(__ -> stat);
                    });
        }).doCallRealMethod().when(store).put(eq("/managed-ledgers/" + name + "/sub"),
                any(byte[].class), any(), anySet());
        Futures.CloseFuture closing = new Futures.CloseFuture();
        ledger.asyncClose(closing, null);
        committed.get(5, TimeUnit.SECONDS);
        assertThat(closing).isNotDone();
        return closing;
    }

    @Test(timeOut = 30000)
    public void testShutdownFailsReopenWaitingForClose() throws Exception {
        String name = "reopen-during-shutdown";
        CompletableFuture<Void> release = new CompletableFuture<>();
        try {
            startDelayedClose(name, release);
            CompletableFuture<ManagedLedger> opened = openAsync(name, defaultConfig());
            assertThat(opened).isNotDone();
            factory.setShutdownLedgerCloseTimeoutMillis(100);
            factory.shutdownAsync().get(5, TimeUnit.SECONDS);
            assertThatThrownBy(() -> opened.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ManagedLedgerException.ManagedLedgerFactoryClosedException.class);
        } finally {
            release.complete(null);
        }
    }

    @Test(timeOut = 30000)
    public void testClosingLedgerDoesNotReplayOpenOrDeleteAfterHandoff() throws Exception {
        String name = "close-before-handoff";
        CompletableFuture<Void> release = new CompletableFuture<>();
        ManagedLedgerFactoryImpl next = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        try {
            Futures.CloseFuture closing = startDelayedClose(name, release);
            CompletableFuture<ManagedLedger> opening = openAsync(name, defaultConfig(),
                    () -> CompletableFuture.completedFuture(true));
            CompletableFuture<Void> deletion = deleteAsync(name);
            assertThatThrownBy(() -> opening.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ManagedLedgerException.ManagedLedgerAlreadyClosedException.class);
            assertThatThrownBy(() -> deletion.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(ManagedLedgerException.ManagedLedgerAlreadyClosedException.class);

            // The next owner can already be writing by the time the old close receives its reply.
            ManagedLedger replacement = next.open(name, defaultConfig());
            Position written = replacement.addEntry("new".getBytes());
            release.complete(null);
            closing.get(5, TimeUnit.SECONDS);
            assertThat(factory.getManagedLedgers()).doesNotContainKey(name);
            assertThat(metadataStore.exists("/managed-ledgers/" + name).get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(bkc.getLedgers()).contains(written.getLedgerId());
        } finally {
            release.complete(null);
            next.shutdownAsync().get(10, TimeUnit.SECONDS);
        }
    }
}
