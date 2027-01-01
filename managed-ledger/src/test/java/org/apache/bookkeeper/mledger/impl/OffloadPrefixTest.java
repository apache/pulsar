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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Sets;
import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import lombok.CustomLog;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.api.ReadHandle;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OffloadCallback;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo.LedgerInfo;
import org.apache.bookkeeper.mledger.proto.OffloadContext;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class OffloadPrefixTest extends MockedBookKeeperTestCase {

    @Test
    public void testNullOffloader() throws Exception {
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        int i = 0;
        for (; i < 25; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        Position p = ledger.getLastConfirmedEntry();

        for (; i < 45; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 5);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 0);
        try {
            ledger.offloadPrefix(p);
            fail("Should have thrown an exception");
        } catch (ManagedLedgerException e) {
            assertTrue(e.getMessage().contains("does not support offload"));
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 5);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 0);

        // add more entries to ensure we can update the ledger list
        for (; i < 55; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 6);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 0);
    }

    @Test
    public void testOffload() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        int i = 0;
        for (; i < 25; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        ledger.offloadPrefix(ledger.getLastConfirmedEntry());

        assertEquals(ledger.getLedgersInfoAsList().size(), 3);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete())
                            .map(e -> e.getLedgerId()).collect(Collectors.toSet()),
                            offloader.offloadedLedgers());

        // ledgers should be marked as offloaded
        ledger.getLedgersInfoAsList().stream().allMatch(l -> l.hasOffloadContext());
    }

    @Test
    public void testOffloadFenced() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        int i = 0;
        for (; i < 25; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        metadataStore.failConditional(new MetadataStoreException.BadVersionException("err"), (op, path) ->
                path.equals("/managed-ledgers/my_test_ledger")
                        && op == FaultInjectionMetadataStore.OperationType.PUT
        );

        assertThrows(ManagedLedgerException.ManagedLedgerFencedException.class, () ->
            ledger.offloadPrefix(ledger.getLastConfirmedEntry()));

        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        // the offloader actually wrote the data on the storage
        assertEquals(ledger.getLedgersInfoAsList().stream()
                        .filter(e -> e.getOffloadContext().isComplete())
                        .map(e -> e.getLedgerId()).collect(Collectors.toSet()),
                offloader.offloadedLedgers());

        // but the ledgers should not be marked as offloaded in local memory, as the write to metadata failed
        ledger.getLedgersInfoAsList().stream().allMatch(l -> !l.hasOffloadContext());

        // check that the ledger is fenced
        assertEquals(ManagedLedgerImpl.State.Fenced, ledger.getState());

    }

    @Test
    public void testPositionOutOfRange() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        int i = 0;
        for (; i < 25; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        try {
            ledger.offloadPrefix(PositionFactory.EARLIEST);
            fail("Should have thrown an exception");
        } catch (ManagedLedgerException.InvalidCursorPositionException e) {
            // expected
        }
        try {
            ledger.offloadPrefix(PositionFactory.LATEST);
            fail("Should have thrown an exception");
        } catch (ManagedLedgerException.InvalidCursorPositionException e) {
            // expected
        }

        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 0);
        assertEquals(offloader.offloadedLedgers().size(), 0);
    }

    @Test
    public void testPositionOnEdgeOfLedger() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        int i = 0;
        for (; i < 20; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        // After filling exactly 2 ledgers, the 2nd is closed and a 3rd empty ledger starts
        // being created asynchronously. Wait for that to finish so the rest of the test runs
        // against a stable state (l1 full, l2 full, l3 empty) instead of racing with rollover.
        Awaitility.await().untilAsserted(() ->
                assertEquals(ledger.getLedgersInfoAsList().size(), 3));

        Position p = ledger.getLastConfirmedEntry(); // position at end of second ledger

        ledger.addEntry("entry-blah".getBytes());
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        Position firstUnoffloaded = ledger.offloadPrefix(p);

        // only the first ledger should have been offloaded
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);
        assertEquals(offloader.offloadedLedgers().size(), 1);
        assertTrue(offloader.offloadedLedgers().contains(ledger.getLedgersInfoAsList().get(0).getLedgerId()));
        assertTrue(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 1);
        assertEquals(firstUnoffloaded.getLedgerId(), ledger.getLedgersInfoAsList().get(1).getLedgerId());
        assertEquals(firstUnoffloaded.getEntryId(), 0);

        // offload again, with the position in the third ledger
        Position firstUnoffloaded2 = ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);
        assertEquals(offloader.offloadedLedgers().size(), 2);
        assertTrue(offloader.offloadedLedgers().contains(ledger.getLedgersInfoAsList().get(0).getLedgerId()));
        assertTrue(offloader.offloadedLedgers().contains(ledger.getLedgersInfoAsList().get(1).getLedgerId()));
        assertTrue(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());
        assertTrue(ledger.getLedgersInfoAsList().get(1).getOffloadContext().isComplete());
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 2);
        assertEquals(firstUnoffloaded2.getLedgerId(), ledger.getLedgersInfoAsList().get(2).getLedgerId());
    }

    @Test
    public void testPositionOnLastEmptyLedger() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        for (int i = 0; i < 5; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }

        // Re-open to trigger the case of empty ledger
        ledger.close();
        ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        assertEquals(ledger.getLedgersInfoAsList().size(), 2);

        assertTrue(ledger.getLedgersInfoAsList().get(0).getSize() > 0);
        assertEquals(ledger.getLedgersInfoAsList().get(1).getSize(), 0);

        // position past the end of first ledger
        Position p = PositionFactory.create(ledger.getLedgersInfoAsList().get(1).getLedgerId(), 0);

        Position firstUnoffloaded = ledger.offloadPrefix(p);

        // only the first ledger should have been offloaded
        assertEquals(ledger.getLedgersInfoAsList().size(), 2);
        assertEquals(offloader.offloadedLedgers().size(), 1);
        assertTrue(offloader.offloadedLedgers().contains(ledger.getLedgersInfoAsList().get(0).getLedgerId()));
        assertTrue(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 1);
        assertEquals(firstUnoffloaded.getLedgerId(), ledger.getLedgersInfoAsList().get(1).getLedgerId());
        assertEquals(firstUnoffloaded.getEntryId(), 0);
    }

    @Test
    public void testTrimOccursDuringOffload() throws Exception {
        CountDownLatch offloadStarted = new CountDownLatch(1);
        CompletableFuture<Void> blocker = new CompletableFuture<>();
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public CompletableFuture<Void> offload(ReadHandle ledger,
                                                       UUID uuid,
                                                       Map<String, String> extraMetadata) {
                    offloadStarted.countDown();
                    return blocker.thenCompose((f) -> super.offload(ledger, uuid, extraMetadata));
                }
            };

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(0, TimeUnit.MINUTES);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("foobar");

        // Create 3 ledgers, saving position at start of each
        for (int i = 0; i < 21; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        Position startOfSecondLedger = PositionFactory.create(ledger.getLedgersInfoAsList().get(1).getLedgerId(), 0);
        Position startOfThirdLedger = PositionFactory.create(ledger.getLedgersInfoAsList().get(2).getLedgerId(), 0);

        // trigger an offload which should offload the first two ledgers
        OffloadCallbackPromise cbPromise = new OffloadCallbackPromise();
        ledger.asyncOffloadPrefix(startOfThirdLedger, cbPromise, null);
        offloadStarted.await();

        // trim first ledger
        cursor.markDelete(startOfSecondLedger, new HashMap<>());
        assertEventuallyTrue(() -> ledger.getLedgersInfoAsList().size() == 2);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 0);

        // complete offloading
        blocker.complete(null);
        cbPromise.get();

        assertEquals(ledger.getLedgersInfoAsList().size(), 2);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 1);
        assertTrue(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());
        assertEquals(offloader.offloadedLedgers().size(), 1);
        assertTrue(offloader.offloadedLedgers().contains(ledger.getLedgersInfoAsList().get(0).getLedgerId()));
    }

    @Test
    public void testTrimOccursDuringOffloadLedgerDeletedBeforeOffload() throws Exception {
        CountDownLatch offloadStarted = new CountDownLatch(1);
        CompletableFuture<Long> blocker = new CompletableFuture<>();
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public CompletableFuture<Void> offload(ReadHandle ledger,
                                                       UUID uuid,
                                                       Map<String, String> extraMetadata) {
                    offloadStarted.countDown();
                    return blocker.thenCompose(
                            (trimmedLedger) -> {
                                if (trimmedLedger == ledger.getId()) {
                                    CompletableFuture<Void> future = new CompletableFuture<>();
                                    future.completeExceptionally(new BKException.BKNoSuchLedgerExistsException());
                                    return future;
                                } else {
                                    return super.offload(ledger, uuid, extraMetadata);
                                }
                            });
                }
            };

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(0, TimeUnit.MINUTES);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("foobar");

        for (int i = 0; i < 21; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        Position startOfSecondLedger = PositionFactory.create(ledger.getLedgersInfoAsList().get(1).getLedgerId(), 0);
        Position startOfThirdLedger = PositionFactory.create(ledger.getLedgersInfoAsList().get(2).getLedgerId(), 0);

        // trigger an offload which should offload the first two ledgers
        OffloadCallbackPromise cbPromise = new OffloadCallbackPromise();
        ledger.asyncOffloadPrefix(startOfThirdLedger, cbPromise, null);
        offloadStarted.await();

        // trim first ledger
        long trimmedLedger = ledger.getLedgersInfoAsList().get(0).getLedgerId();
        cursor.markDelete(startOfSecondLedger, new HashMap<>());
        assertEventuallyTrue(() -> ledger.getLedgersInfoAsList().size() == 2);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getLedgerId() == trimmedLedger).count(), 0);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 0);

        // complete offloading
        blocker.complete(trimmedLedger);
        cbPromise.get();

        assertEquals(ledger.getLedgersInfoAsList().size(), 2);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 1);
        assertTrue(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());
        assertEquals(offloader.offloadedLedgers().size(), 1);
        assertTrue(offloader.offloadedLedgers().contains(ledger.getLedgersInfoAsList().get(0).getLedgerId()));
    }

    @Test
    public void testOffloadClosedManagedLedger() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        for (int i = 0; i < 21; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }

        Position p = ledger.getLastConfirmedEntry();
        ledger.close();

        try {
            ledger.offloadPrefix(p);
            fail("Should fail because ML is closed");
        } catch (ManagedLedgerException.ManagedLedgerAlreadyClosedException e) {
            // expected
        }

        assertEquals(ledger.getLedgersInfoAsList().size(), 3);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 0);
        assertEquals(offloader.offloadedLedgers().size(), 0);
    }

    @Test
    public void testOffloadSamePositionTwice() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        int i = 0;
        for (; i < 25; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        ledger.offloadPrefix(ledger.getLastConfirmedEntry());

        assertEquals(ledger.getLedgersInfoAsList().size(), 3);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete())
                            .map(e -> e.getLedgerId()).collect(Collectors.toSet()),
                            offloader.offloadedLedgers());

        ledger.offloadPrefix(ledger.getLastConfirmedEntry());

        assertEquals(ledger.getLedgersInfoAsList().size(), 3);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete())
                            .map(e -> e.getLedgerId()).collect(Collectors.toSet()),
                            offloader.offloadedLedgers());

    }

    /**
     * A manual offload lists the ledgers to offload before it takes the offload mutex. An automatic offload that is
     * just finishing can complete some of them in between, so the manual offload then runs with an outdated list.
     */
    @Test
    public void testOffloadWithOutdatedListKeepsCompletedOffload() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        for (int i = 0; i < 25; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        List<LedgerInfo> outdatedList = ledger.getLedgersInfoAsList();
        assertEquals(outdatedList.size(), 3);
        long firstLedgerId = outdatedList.get(0).getLedgerId();
        long secondLedgerId = outdatedList.get(1).getLedgerId();
        Position startOfThirdLedger = PositionFactory.create(outdatedList.get(2).getLedgerId(), 0);

        // The first ledger is completed after the list was built.
        ledger.offloadPrefix(PositionFactory.create(secondLedgerId, 0));
        assertEquals(offloader.offloadedLedgers(), Set.of(firstLedgerId));
        UUID completedOffload = offloader.offloads.get(firstLedgerId);

        CompletableFuture<Position> promise = new CompletableFuture<>();
        ledger.offloadLoop(promise, new LinkedList<>(outdatedList.subList(0, 2)), startOfThirdLedger,
                Optional.empty());
        // Check the completed offload before the result of the request.
        promise.handle((position, error) -> null).get(30, TimeUnit.SECONDS);

        OffloadContext context = ledger.getLedgersInfo().get(firstLedgerId).getOffloadContext();
        assertTrue(context.isComplete());
        assertEquals(new UUID(context.getUidMsb(), context.getUidLsb()), completedOffload,
                "the metadata must still refer to the completed offload");
        assertEquals(offloader.offloads.get(firstLedgerId), completedOffload,
                "the data of the completed offload must be kept");
        assertEquals(offloader.deletedOffloads(), Set.of());
        // The request succeeds and offloads the rest of the list.
        assertEquals(promise.join(), startOfThirdLedger);
        assertEquals(offloader.offloadedLedgers(), Set.of(firstLedgerId, secondLedgerId));
        assertTrue(ledger.getLedgersInfo().get(secondLedgerId).getOffloadContext().isComplete());
    }

    public void offloadThreeOneFails(int failIndex) throws Exception {
        CompletableFuture<Set<Long>> promise = new CompletableFuture<>();
        MockLedgerOffloader offloader = new ErroringMockLedgerOffloader(promise);
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        int i = 0;
        for (; i < 35; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 4);

        // mark ledgers to fail
        promise.complete(Set.of(ledger.getLedgersInfoAsList().get(failIndex).getLedgerId()));

        try {
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        } catch (ManagedLedgerException e) {
            assertEquals(e.getCause().getClass(), CompletionException.class);
        }

        assertEquals(ledger.getLedgersInfoAsList().size(), 4);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete())
                            .map(e -> e.getLedgerId()).collect(Collectors.toSet()),
                            offloader.offloadedLedgers());
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 2);
        assertFalse(ledger.getLedgersInfoAsList().get(failIndex).getOffloadContext().isComplete());
    }

    @Test
    public void testOffloadThreeFirstFails() throws Exception {
        offloadThreeOneFails(0);
    }

    @Test
    public void testOffloadThreeSecondFails() throws Exception {
        offloadThreeOneFails(1);
    }

    @Test
    public void testOffloadThreeThirdFails() throws Exception {
        offloadThreeOneFails(2);
    }

    @Test
    public void testOffloadNewML() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        try {
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        } catch (ManagedLedgerException.InvalidCursorPositionException e) {
            // expected
        }
        // add one entry and try again
        ledger.addEntry("foobar".getBytes());

        Position p = ledger.getLastConfirmedEntry();
        assertEquals(p, ledger.offloadPrefix(ledger.getLastConfirmedEntry()));
        assertEquals(ledger.getLedgersInfoAsList().size(), 1);
        assertEquals(offloader.offloadedLedgers().size(), 0);
    }

    @Test
    public void testOffloadConflict() throws Exception {
        Set<Pair<Long, UUID>> deleted = ConcurrentHashMap.newKeySet();
        CompletableFuture<Set<Long>> errorLedgers = new CompletableFuture<>();
        Set<Pair<Long, UUID>> failedOffloads = ConcurrentHashMap.newKeySet();

        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public CompletableFuture<Void> offload(ReadHandle ledger,
                                                       UUID uuid,
                                                       Map<String, String> extraMetadata) {
                    return errorLedgers.thenCompose(
                            (errors) -> {
                                if (errors.remove(ledger.getId())) {
                                    failedOffloads.add(Pair.of(ledger.getId(), uuid));
                                    CompletableFuture<Void> future = new CompletableFuture<>();
                                    future.completeExceptionally(new Exception("Some kind of error"));
                                    return future;
                                } else {
                                    return super.offload(ledger, uuid, extraMetadata);
                                }
                            });
                }

                @Override
                public CompletableFuture<Void> deleteOffloaded(long ledgerId, UUID uuid,
                                                               Map<String, String> offloadDriverMetadata) {
                    deleted.add(Pair.of(ledgerId, uuid));
                    return super.deleteOffloaded(ledgerId, uuid, offloadDriverMetadata);
                }
            };
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        for (int i = 0; i < 15; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }

        Set<Long> errorSet = ConcurrentHashMap.newKeySet();
        errorSet.add(ledger.getLedgersInfoAsList().get(0).getLedgerId());
        errorLedgers.complete(errorSet);

        try {
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        } catch (ManagedLedgerException e) {
            // expected
        }
        assertTrue(errorSet.isEmpty());
        assertEquals(failedOffloads.size(), 1);
        assertEquals(deleted.size(), 0);

        long expectedFailedLedger = ledger.getLedgersInfoAsList().get(0).getLedgerId();
        UUID expectedFailedUUID = new UUID(ledger.getLedgersInfoAsList().get(0).getOffloadContext().getUidMsb(),
                                           ledger.getLedgersInfoAsList().get(0).getOffloadContext().getUidLsb());
        assertEquals(failedOffloads.stream().findFirst().get(),
                            Pair.of(expectedFailedLedger, expectedFailedUUID));
        assertFalse(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());

        // try offload again
        ledger.offloadPrefix(ledger.getLastConfirmedEntry());

        assertEquals(failedOffloads.size(), 1);
        assertEquals(deleted.size(), 1);
        assertEquals(deleted.stream().findFirst().get(),
                            Pair.of(expectedFailedLedger, expectedFailedUUID));
        UUID successUUID = new UUID(ledger.getLedgersInfoAsList().get(0).getOffloadContext().getUidMsb(),
                                    ledger.getLedgersInfoAsList().get(0).getOffloadContext().getUidLsb());
        assertNotEquals(expectedFailedUUID, successUUID);
        assertTrue(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());
    }

    @Test
    public void testOffloadDelete() throws Exception {
        Set<Pair<Long, UUID>> deleted = ConcurrentHashMap.newKeySet();
        CompletableFuture<Set<Long>> errorLedgers = new CompletableFuture<>();
        Set<Pair<Long, UUID>> failedOffloads = ConcurrentHashMap.newKeySet();

        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(0, TimeUnit.MINUTES);
        offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(100L);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(100L);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("foobar");

        for (int i = 0; i < 15; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }

        assertEquals(ledger.getLedgersInfoAsList().size(), 2);
        ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        assertEquals(ledger.getLedgersInfoAsList().size(), 2);

        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 1);
        assertTrue(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());
        long firstLedger = ledger.getLedgersInfoAsList().get(0).getLedgerId();
        long secondLedger = ledger.getLedgersInfoAsList().get(1).getLedgerId();

        cursor.markDelete(ledger.getLastConfirmedEntry());
        assertEventuallyTrue(() -> ledger.getLedgersInfoAsList().size() == 1);
        assertEquals(ledger.getLedgersInfoAsList().get(0).getLedgerId(), secondLedger);

        assertEventuallyTrue(() -> offloader.deletedOffloads().contains(firstLedger));
    }

    @Test
    public void testOffloadDeleteClosedLedger() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(0, TimeUnit.MINUTES);
        offloader.getOffloadPolicies().setManagedLedgerOffloadDeletionLagInMillis(100L);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(100L);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("foobar");

        for (int i = 0; i < 15; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }

        assertEquals(ledger.getLedgersInfoAsList().size(), 2);
        ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        assertEquals(ledger.getLedgersInfoAsList().size(), 2);

        assertEquals(ledger.getLedgersInfoAsList().stream()
                .filter(e -> e.getOffloadContext().isComplete()).count(), 1);
        assertTrue(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());

        Set<Long> offloadedledgers = Sets.newHashSet(offloader.offloadedLedgers());
        assertTrue(offloadedledgers.size() > 0);

        Set<Long> bkLedgersInMLedger = Sets.newHashSet(ledger.getLedgersInfo().keySet());
        assertTrue(bkLedgersInMLedger.size() > 0);

        factory.close(ledger);
        ledger.close();

        AtomicInteger success = new AtomicInteger(0);
        factory.asyncDelete("my_test_ledger", CompletableFuture.completedFuture(config),
                new AsyncCallbacks.DeleteLedgerCallback() {
            @Override
            public void deleteLedgerComplete(Object ctx) {
                success.set(1);
            }

            @Override
            public void deleteLedgerFailed(ManagedLedgerException exception, Object ctx) {
                success.set(-1);
            }
        }, null);
        assertEventuallyTrue(() -> success.get() == 1);
        Set<Long> deletedledgers = offloader.deletedOffloads();
        assertEquals(offloadedledgers, deletedledgers);

        for (long ledgerId: bkLedgersInMLedger) {
            assertFalse(bkc.getLedgers().contains(ledgerId));
        }
    }

    @Test
    public void testOffloadDeleteIncomplete() throws Exception {
        Set<Pair<Long, UUID>> deleted = ConcurrentHashMap.newKeySet();
        CompletableFuture<Set<Long>> errorLedgers = new CompletableFuture<>();
        Set<Pair<Long, UUID>> failedOffloads = ConcurrentHashMap.newKeySet();

        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public CompletableFuture<Void> offload(ReadHandle ledger,
                                                       UUID uuid,
                                                       Map<String, String> extraMetadata) {
                    return super.offload(ledger, uuid, extraMetadata)
                        .thenCompose((res) -> {
                                CompletableFuture<Void> f = new CompletableFuture<>();
                                f.completeExceptionally(new Exception("Fail after offload occurred"));
                                return f;
                            });
                }
            };
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(0, TimeUnit.MINUTES);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);
        ManagedCursor cursor = ledger.openCursor("foobar");
        for (int i = 0; i < 15; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }

        assertEquals(ledger.getLedgersInfoAsList().size(), 2);
        try {
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        } catch (ManagedLedgerException mle) {
            // expected
        }

        assertEquals(ledger.getLedgersInfoAsList().size(), 2);

        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete()).count(), 0);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().hasUidMsb()).count(), 1);
        assertTrue(ledger.getLedgersInfoAsList().get(0).getOffloadContext().hasUidMsb());

        long firstLedger = ledger.getLedgersInfoAsList().get(0).getLedgerId();
        long secondLedger = ledger.getLedgersInfoAsList().get(1).getLedgerId();

        cursor.markDelete(ledger.getLastConfirmedEntry());
        assertEventuallyTrue(() -> ledger.getLedgersInfoAsList().size() == 1);
        assertEquals(ledger.getLedgersInfoAsList().get(0).getLedgerId(), secondLedger);

        assertEventuallyTrue(() -> offloader.deletedOffloads().contains(firstLedger));
    }

    @Test
    public void testDontOffloadEmpty() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        int i = 0;
        for (; i < 35; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 4);

        long firstLedgerId = ledger.getLedgersInfoAsList().get(0).getLedgerId();
        long secondLedgerId = ledger.getLedgersInfoAsList().get(1).getLedgerId();
        long thirdLedgerId = ledger.getLedgersInfoAsList().get(2).getLedgerId();
        long fourthLedgerId = ledger.getLedgersInfoAsList().get(3).getLedgerId();

        // make an ledger empty
        Field ledgersField = ledger.getClass().getDeclaredField("ledgers");
        ledgersField.setAccessible(true);
        @SuppressWarnings("unchecked")
        Map<Long, LedgerInfo> ledgers = (Map<Long, LedgerInfo>) ledgersField.get(ledger);
        ledgers.put(secondLedgerId,
                    new LedgerInfo().copyFrom(ledgers.get(secondLedgerId)).setEntries(0).setSize(0));

        Position firstUnoffloaded = ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        assertEquals(firstUnoffloaded.getLedgerId(), fourthLedgerId);
        assertEquals(firstUnoffloaded.getEntryId(), 0);

        assertEquals(ledger.getLedgersInfoAsList().size(), 4);
        assertEquals(ledger.getLedgersInfoAsList().stream()
                            .filter(e -> e.getOffloadContext().isComplete())
                            .map(e -> e.getLedgerId()).collect(Collectors.toSet()),
                            offloader.offloadedLedgers());
        assertEquals(offloader.offloadedLedgers(), Set.of(firstLedgerId, thirdLedgerId));
    }

    private static byte[] buildEntry(int size, String pattern) {
        byte[] entry = new byte[size];
        byte[] patternBytes = pattern.getBytes();

        for (int i = 0; i < entry.length; i++) {
            entry[i] = patternBytes[i % patternBytes.length];
        }
        return entry;
    }

    @DataProvider(name = "testAutoTriggerOffload")
    public Object[][] testAutoTriggerOffloadProvider() {
        return new Object[][]{
                {null, 0L},
                {100L, null},
                {-1L, null},
                {null, null},
                {-1L, -1L},
                {1L, 1L},
                {100L, Long.MAX_VALUE}
        };
    }

    @Test(dataProvider = "testAutoTriggerOffload")
    public void testAutoTriggerOffload(Long sizeThreshold, Long timeThreshold) throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(sizeThreshold);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(timeThreshold);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger" + UUID.randomUUID(), config);

        // Ledger will roll twice, offload will run on first ledger after second closed
        for (int i = 0; i < 25; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }

        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        if (sizeThreshold == null && timeThreshold != null && timeThreshold == 0L) {
            // All the inactive ledgers will be offloaded
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 2);
            List<Long> allLedgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
            assertEquals(offloader.offloadedLedgers(), Set.of(allLedgerIds.get(0), allLedgerIds.get(1)));
        } else if (sizeThreshold != null && sizeThreshold == 100L && timeThreshold == null) {
            // The last 2 ledgers won't be offloaded
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 1);
            List<Long> allLedgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
            assertEquals(offloader.offloadedLedgers(), Set.of(allLedgerIds.get(0)));
        } else if (sizeThreshold != null && sizeThreshold == -1L && timeThreshold == null) {
            // Offloading is disabled, no ledgers will be offloaded.
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 0);
            assertEquals(offloader.offloadedLedgers().size(), 0);
        } else if (sizeThreshold == null && timeThreshold == null) {
            // Offloading is disabled, no ledgers will be offloaded.
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 0);
            assertEquals(offloader.offloadedLedgers().size(), 0);
        } else if (sizeThreshold != null && sizeThreshold == 1L && timeThreshold != null && timeThreshold == 1L) {
            // All the inactive ledgers will be offloaded
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 2);
            List<Long> allLedgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
            assertEquals(offloader.offloadedLedgers(), Set.of(allLedgerIds.get(0), allLedgerIds.get(1)));
        } else if (sizeThreshold != null && sizeThreshold == 100L
                && timeThreshold != null && timeThreshold == Long.MAX_VALUE) {
            // The last 2 ledgers won't be offloaded
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 1);
            List<Long> allLedgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
            assertEquals(offloader.offloadedLedgers(), Set.of(allLedgerIds.get(0)));
        }
    }

    @DataProvider(name = "manualTriggerWhileAutoInProgress")
    public Object[][] manualTriggerWhileAutoInProgressProvider() {
        return new Object[][]{
                {null, 0L},
                {100L, null},
                {1L, 1L},
                {0L, 0L}
        };
    }

    @Test(dataProvider = "manualTriggerWhileAutoInProgress")
    public void manualTriggerWhileAutoInProgress(Long sizeThreshold, Long timeThreshold) throws Exception {
        CompletableFuture<Void> slowOffload = new CompletableFuture<>();
        CountDownLatch offloadRunning = new CountDownLatch(1);
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public CompletableFuture<Void> offload(ReadHandle ledger,
                                                       UUID uuid,
                                                       Map<String, String> extraMetadata) {
                    offloadRunning.countDown();
                    return slowOffload.thenCompose((res) -> super.offload(ledger, uuid, extraMetadata));
                }
            };

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(sizeThreshold);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(timeThreshold);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        // Ledger will roll twice, offload will run on first ledger after second closed
        for (int i = 0; i < 25; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        offloadRunning.await();

        for (int i = 0; i < 20; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        Position p = ledger.addEntry(buildEntry(10, "last-entry"));

        try {
            ledger.offloadPrefix(p);
            fail("Shouldn't have succeeded");
        } catch (ManagedLedgerException.OffloadInProgressException e) {
            // expected
        }

        slowOffload.complete(null);

        Assert.assertEquals(5, ledger.getLedgersInfoAsList().size());

        if (null == sizeThreshold && timeThreshold != null && timeThreshold.equals(0L)) {
            // All the inactive ledgers will be offloaded.
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 4);
            assertEquals(offloader.offloadedLedgers(),
                    Set.of(ledger.getLedgersInfoAsList().get(0).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(1).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(2).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(3).getLedgerId()));
        } else if (sizeThreshold != null && sizeThreshold.equals(100L) && timeThreshold == null) {
            // the last 2 ledgers won't be offloaded.
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 3);
            assertEquals(offloader.offloadedLedgers(),
                    Set.of(ledger.getLedgersInfoAsList().get(0).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(1).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(2).getLedgerId()));
        } else if (sizeThreshold != null && sizeThreshold.equals(1L)
                && timeThreshold != null && timeThreshold.equals(1L)) {
            // the last 1 ledger wont be offloaded.
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 4);
            assertEquals(offloader.offloadedLedgers(),
                    Set.of(ledger.getLedgersInfoAsList().get(0).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(1).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(2).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(3).getLedgerId()));
        } else if (sizeThreshold != null && sizeThreshold.equals(0L)
                && timeThreshold != null && timeThreshold.equals(0L)) {
            // All the inactive ledgers will be offloaded.
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 4);
            assertEquals(offloader.offloadedLedgers(),
                    Set.of(ledger.getLedgersInfoAsList().get(0).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(1).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(2).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(3).getLedgerId()));
        }


        // then a manual offload can run and offload the one ledger under the threshold
        ledger.offloadPrefix(p);

        assertEquals(offloader.offloadedLedgers().size(), 4);
        assertEquals(offloader.offloadedLedgers(),
                Set.of(ledger.getLedgersInfoAsList().get(0).getLedgerId(),
                                            ledger.getLedgersInfoAsList().get(1).getLedgerId(),
                                            ledger.getLedgersInfoAsList().get(2).getLedgerId(),
                                            ledger.getLedgersInfoAsList().get(3).getLedgerId()));
    }

    @Test(dataProvider = "manualTriggerWhileAutoInProgress")
    public void autoTriggerWhileManualInProgress(Long sizeThreshold, Long timeThreshold) throws Exception {
        CompletableFuture<Void> slowOffload = new CompletableFuture<>();
        CountDownLatch offloadRunning = new CountDownLatch(1);
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public CompletableFuture<Void> offload(ReadHandle ledger,
                                                       UUID uuid,
                                                       Map<String, String> extraMetadata) {
                    offloadRunning.countDown();
                    return slowOffload.thenCompose((res) -> super.offload(ledger, uuid, extraMetadata));
                }
            };

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(sizeThreshold);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(timeThreshold);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        // Ledger rolls once, threshold not hit so auto shouldn't run
        for (int i = 0; i < 14; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        Position p = ledger.addEntry(buildEntry(10, "trigger-entry"));

        OffloadCallbackPromise cbPromise = new OffloadCallbackPromise();
        ledger.asyncOffloadPrefix(p, cbPromise, null);
        offloadRunning.await();

        // add enough entries to roll the ledger a couple of times and trigger some offloads
        for (int i = 0; i < 20; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }

        Assert.assertEquals(4, ledger.getLedgersInfoAsList().size());

        // allow the manual offload to complete
        slowOffload.complete(null);

        if (null == sizeThreshold && timeThreshold != null && timeThreshold.equals(0L)) {
            // All the inactive ledgers will be offloaded.
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 3);
            assertEquals(offloader.offloadedLedgers(),
                    Set.of(ledger.getLedgersInfoAsList().get(0).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(1).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(2).getLedgerId()));
        } else if (sizeThreshold != null && sizeThreshold.equals(100L) && timeThreshold == null) {
            // the last 2 ledgers won't be offloaded.
            assertEquals(cbPromise.join(),
                    PositionFactory.create(ledger.getLedgersInfoAsList().get(1).getLedgerId(), 0));
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 2);
            assertEquals(offloader.offloadedLedgers(),
                    Set.of(ledger.getLedgersInfoAsList().get(0).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(1).getLedgerId()));
        } else if (sizeThreshold != null && sizeThreshold.equals(1L)
                && timeThreshold != null && timeThreshold.equals(1L)) {
            // the last 1 ledger wont be offloaded.
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 3);
            assertEquals(offloader.offloadedLedgers(),
                    Set.of(ledger.getLedgersInfoAsList().get(0).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(1).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(2).getLedgerId()));
        } else if (sizeThreshold != null && sizeThreshold.equals(0L)
                && timeThreshold != null && timeThreshold.equals(0L)) {
            // All the inactive ledgers will be offloaded.
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 3);
            assertEquals(offloader.offloadedLedgers(),
                    Set.of(ledger.getLedgersInfoAsList().get(0).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(1).getLedgerId(),
                            ledger.getLedgersInfoAsList().get(2).getLedgerId()));
        }
    }

    @Test(dataProvider = "testAutoTriggerOffload")
    public void multipleAutoTriggers(Long sizeThreshold, Long timeThreshold) throws Exception {
        CompletableFuture<Void> slowOffload = new CompletableFuture<>();
        CountDownLatch offloadRunning = new CountDownLatch(1);
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public CompletableFuture<Void> offload(ReadHandle ledger,
                                                       UUID uuid,
                                                       Map<String, String> extraMetadata) {
                    offloadRunning.countDown();
                    return slowOffload.thenCompose((res) -> super.offload(ledger, uuid, extraMetadata));
                }
            };

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(sizeThreshold);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(timeThreshold);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        // Ledger will roll twice, offload will run on first ledger after second closed
        for (int i = 0; i < 25; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        offloadRunning.await(5, TimeUnit.SECONDS);

        // trigger a bunch more rolls. Eventually there will be 5 ledgers.
        // first 3 should be offloaded, 4th is 100bytes, 5th is 0 bytes.
        // 4th and 5th sum to 100 bytes so they're just at edge of threshold
        for (int i = 0; i < 20; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }

        // allow the first offload to continue
        slowOffload.complete(null);

        Assert.assertEquals(5, ledger.getLedgersInfoAsList().size());

        if (sizeThreshold == null && timeThreshold != null && timeThreshold == 0L) {
            // All the inactive ledgers will be offloaded
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 4);
            List<Long> allLedgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
            assertEquals(offloader.offloadedLedgers(),
                    Set.of(allLedgerIds.get(0),
                            allLedgerIds.get(1),
                            allLedgerIds.get(2),
                            allLedgerIds.get(3))
            );
        } else if (sizeThreshold != null && sizeThreshold == 100L && timeThreshold == null) {
            // The last 2 ledgers won't be offloaded
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 3);
            List<Long> allLedgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
            assertEquals(offloader.offloadedLedgers(),
                    Set.of(allLedgerIds.get(0),
                            allLedgerIds.get(1),
                            allLedgerIds.get(2))
            );
        } else if (sizeThreshold != null && sizeThreshold == -1L && timeThreshold == null) {
            // Offloading is disabled, no ledgers will be offloaded.
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 0);
            assertEquals(offloader.offloadedLedgers().size(), 0);
        } else if (sizeThreshold == null && timeThreshold == null) {
            // Offloading is disabled, no ledgers will be offloaded.
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 0);
            assertEquals(offloader.offloadedLedgers().size(), 0);
        } else if (sizeThreshold != null && sizeThreshold == 1L && timeThreshold != null && timeThreshold == 1L) {
            // All the inactive ledgers will be offloaded
            assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 4);
            List<Long> allLedgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
            assertEquals(offloader.offloadedLedgers(),
                    Set.of(allLedgerIds.get(0),
                            allLedgerIds.get(1),
                            allLedgerIds.get(2),
                            allLedgerIds.get(3))
            );
        }
    }

    @Test
    public void automaticOffloadTriggersAreCoalescedWhileOffloadInProgress() throws Exception {
        CompletableFuture<Void> slowOffload = new CompletableFuture<>();
        CountDownLatch offloadRunning = new CountDownLatch(1);
        AtomicInteger offloadPolicyCalls = new AtomicInteger();
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public CompletableFuture<Void> offload(ReadHandle ledger,
                                                       UUID uuid,
                                                       Map<String, String> extraMetadata) {
                    offloadRunning.countDown();
                    return slowOffload.thenCompose((res) -> super.offload(ledger, uuid, extraMetadata));
                }

                @Override
                public OffloadPoliciesImpl getOffloadPolicies() {
                    offloadPolicyCalls.incrementAndGet();
                    return super.getOffloadPolicies();
                }
            };

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(0L);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(null);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("my_test_ledger" + UUID.randomUUID(), config);

        for (int i = 0; i < 25; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        assertTrue(offloadRunning.await(5, TimeUnit.SECONDS));

        // Repeated automatic triggers should stop at the controller and avoid another policy lookup.
        int callsBeforeRepeatedTriggers = offloadPolicyCalls.get();
        for (int i = 0; i < 20; i++) {
            ledger.maybeOffloadInBackground(ManagedLedgerImpl.AUTOMATIC_OFFLOAD_TRIGGER);
        }

        assertEquals(offloadPolicyCalls.get(), callsBeforeRepeatedTriggers);

        slowOffload.complete(null);

        assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 2);
        List<Long> allLedgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
        assertEquals(offloader.offloadedLedgers(), Set.of(allLedgerIds.get(0), allLedgerIds.get(1)));
    }

    @Test
    public void automaticOffloadRunsAgainForCoalescedTrigger() throws Exception {
        CompletableFuture<Void> slowOffload = new CompletableFuture<>();
        CountDownLatch offloadRunning = new CountDownLatch(1);
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public CompletableFuture<Void> offload(ReadHandle ledger,
                                                       UUID uuid,
                                                       Map<String, String> extraMetadata) {
                    offloadRunning.countDown();
                    return slowOffload.thenCompose((res) -> super.offload(ledger, uuid, extraMetadata));
                }
            };

        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(0L);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(null);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("my_test_ledger" + UUID.randomUUID(), config);

        for (int i = 0; i < 11; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        assertTrue(offloadRunning.await(5, TimeUnit.SECONDS));

        // The next ledger closes after the first automatic scan, so it depends on the coalesced rerun.
        for (int i = 11; i < 21; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        assertEquals(offloader.offloadedLedgers().size(), 0);

        slowOffload.complete(null);

        assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 2);
        List<Long> allLedgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
        assertEquals(offloader.offloadedLedgers(), Set.of(allLedgerIds.get(0), allLedgerIds.get(1)));
    }

    @Test
    public void automaticOffloadWithoutThresholdDoesNotBlockLaterTriggers() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(-1L);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(null);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("my_test_ledger" + UUID.randomUUID(), config);

        for (int i = 0; i < 25; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        ledger.maybeOffloadInBackground(ManagedLedgerImpl.AUTOMATIC_OFFLOAD_TRIGGER);
        assertEquals(offloader.offloadedLedgers().size(), 0);

        // A disabled automatic trigger must complete internally so a later valid trigger can run.
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(0L);
        ledger.maybeOffloadInBackground(ManagedLedgerImpl.AUTOMATIC_OFFLOAD_TRIGGER);

        assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 2);
        List<Long> allLedgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
        assertEquals(offloader.offloadedLedgers(), Set.of(allLedgerIds.get(0), allLedgerIds.get(1)));
    }

    @Test
    public void automaticOffloadFailureInBackgroundTaskDoesNotBlockLaterTriggers() throws Exception {
        // When armed, fail once in the background offload task before it takes the offload mutex. Other callers,
        // such as the trigger on the caller thread or ledger trimming, are not affected.
        AtomicBoolean failureArmed = new AtomicBoolean();
        CountDownLatch failureThrown = new CountDownLatch(1);
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public boolean isAppendable() {
                    if (isOnStack("maybeOffload") && failureArmed.compareAndSet(true, false)) {
                        failureThrown.countDown();
                        throw new IllegalStateException("injected offloader failure");
                    }
                    return super.isAppendable();
                }
            };
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(-1L);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(null);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("my_test_ledger" + UUID.randomUUID(), config);

        for (int i = 0; i < 25; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        assertEquals(offloader.offloadedLedgers().size(), 0);

        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(0L);
        failureArmed.set(true);
        ledger.maybeOffloadInBackground(ManagedLedgerImpl.AUTOMATIC_OFFLOAD_TRIGGER);
        assertTrue(failureThrown.await(5, TimeUnit.SECONDS));

        // The failed automatic run must finish so that a later automatic trigger still offloads.
        ledger.maybeOffloadInBackground(ManagedLedgerImpl.AUTOMATIC_OFFLOAD_TRIGGER);

        assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 2);
        List<Long> allLedgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
        assertEquals(offloader.offloadedLedgers(), Set.of(allLedgerIds.get(0), allLedgerIds.get(1)));
    }

    @DataProvider(name = "failingLedgerIndex")
    public Object[][] failingLedgerIndexProvider() {
        return new Object[][]{
                // The first ledger fails when the run starts offloading after taking the offload mutex.
                {0},
                // The second ledger fails when the loop continues from the first ledger's completion callback.
                {1}
        };
    }

    @Test(dataProvider = "failingLedgerIndex")
    public void offloadLoopFailureReleasesOffloadMutex(int failingLedgerIndex) throws Exception {
        // When armed, the offload loop fails once while it starts offloading the ledger at failingLedgerIndex.
        AtomicInteger loopCallsUntilFailure = new AtomicInteger(-1);
        CountDownLatch failureThrown = new CountDownLatch(1);
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public String getOffloadDriverName() {
                    if (calledFromOffloadLoop()
                            && loopCallsUntilFailure.getAndUpdate(n -> n >= 0 ? n - 1 : n) == 0) {
                        failureThrown.countDown();
                        throw new IllegalStateException("injected offloader failure");
                    }
                    return super.getOffloadDriverName();
                }
            };
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(-1L);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(null);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger =
                (ManagedLedgerImpl) factory.open("my_test_ledger" + UUID.randomUUID(), config);

        for (int i = 0; i < 25; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        List<Long> ledgerIds = ledger.getLedgersInfoAsList().stream().map(LedgerInfo::getLedgerId).toList();
        assertEquals(ledgerIds.size(), 3);
        assertEquals(offloader.offloadedLedgers().size(), 0);

        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(0L);
        loopCallsUntilFailure.set(failingLedgerIndex);
        ledger.maybeOffloadInBackground(ManagedLedgerImpl.AUTOMATIC_OFFLOAD_TRIGGER);
        assertTrue(failureThrown.await(5, TimeUnit.SECONDS));

        // The failed run must release the offload mutex, so an explicit offload is not rejected as in progress.
        Position offloadTo = PositionFactory.create(ledgerIds.get(2), 0);
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .ignoreException(ManagedLedgerException.OffloadInProgressException.class)
                .untilAsserted(() -> ledger.offloadPrefix(offloadTo));
        assertEquals(offloader.offloadedLedgers(), Set.of(ledgerIds.get(0), ledgerIds.get(1)));

        // The failed automatic run must finish, so the automatic offload triggered by the next rollover runs.
        for (int i = 25; i < 35; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }
        assertEventuallyTrue(() -> offloader.offloadedLedgers().contains(ledgerIds.get(2)));
    }

    private static boolean isOnStack(String methodName) {
        return StackWalker.getInstance().walk(frames -> frames.anyMatch(f -> f.getMethodName().equals(methodName)));
    }

    // Matches only the offload loop's own lookup of the driver name, not lookups from callbacks it completes inline.
    private static boolean calledFromOffloadLoop() {
        // Skip this method and the overridden offloader method to reach their caller.
        String caller = StackWalker.getInstance().walk(frames -> frames.skip(2).findFirst())
                .map(StackWalker.StackFrame::getMethodName).orElse("");
        return caller.equals("offloadLoop") || caller.equals("offloadNextLedger");
    }

    @DataProvider(name = "offloadAsSoonAsClosed")
    public Object[][] offloadAsSoonAsClosedProvider() {
        return new Object[][]{
                {null, 0L},
                {0L, null}
        };
    }

    @Test(dataProvider = "offloadAsSoonAsClosed")
    public void offloadAsSoonAsClosed(Long sizeThreshold, Long timeThreshold) throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(sizeThreshold);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(timeThreshold);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        for (int i = 0; i < 11; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }

        assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 1);
        assertEquals(offloader.offloadedLedgers(),
                Set.of(ledger.getLedgersInfoAsList().get(0).getLedgerId()));

        for (int i = 0; i < 10; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }

        assertEventuallyTrue(() -> offloader.offloadedLedgers().size() == 2);
        assertEquals(offloader.offloadedLedgers(),
                Set.of(ledger.getLedgersInfoAsList().get(0).getLedgerId(),
                                            ledger.getLedgersInfoAsList().get(1).getLedgerId()));
    }

    @Test
    public void offloadTerminatedLastLedger() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger" + UUID.randomUUID(), config);

        for (int i = 0; i < 5; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }

        long lastLedgerId = ledger.getLastConfirmedEntry().getLedgerId();
        Position lastPosition = ledger.terminate();

        Position firstUnoffloaded = ledger.offloadPrefix(lastPosition);

        assertEquals(firstUnoffloaded, lastPosition.getNext());
        assertEquals(offloader.offloadedLedgers(), Set.of(lastLedgerId));
        LedgerInfo lastLedgerInfo = ledger.getLedgersInfoAsList().get(0);
        assertEquals(lastLedgerInfo.getLedgerId(), lastLedgerId);
        assertTrue(lastLedgerInfo.getEntries() > 0);
        assertTrue(lastLedgerInfo.getSize() > 0);
        assertTrue(lastLedgerInfo.getTimestamp() > 0);
        assertTrue(lastLedgerInfo.getOffloadContext().isComplete());
    }

    @Test
    public void offloadDoesNotIncludeFinalLedgerBeforeTerminationClose() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger" + UUID.randomUUID(), config);
        for (int i = 0; i < 5; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }

        long lastLedgerId = ledger.getLastConfirmedEntry().getLedgerId();
        Position lastPosition = ledger.getLastConfirmedEntry();
        CompletableFuture<Void> closeLedger = bkc.promiseAfter(0);
        CompletableFuture<Position> terminationResult = new CompletableFuture<>();
        try {
            ledger.asyncTerminate(new AsyncCallbacks.TerminateCallback() {
                @Override
                public void terminateComplete(Position lastCommittedPosition, Object ctx) {
                    terminationResult.complete(lastCommittedPosition);
                }

                @Override
                public void terminateFailed(ManagedLedgerException exception, Object ctx) {
                    terminationResult.completeExceptionally(exception);
                }
            }, null);
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> closeLedger.getNumberOfDependents() > 0);
            assertFalse(terminationResult.isDone());
            assertEquals(ledger.getLedgersInfo().get(lastLedgerId).getEntries(), 0);

            Position firstUnoffloaded = ledger.offloadPrefix(lastPosition);
            assertEquals(firstUnoffloaded, PositionFactory.create(lastLedgerId, 0));
            assertTrue(offloader.offloadedLedgers().isEmpty());
        } finally {
            closeLedger.complete(null);
        }

        assertEquals(terminationResult.get(5, TimeUnit.SECONDS), lastPosition);
        assertEquals(ledger.offloadPrefix(lastPosition), lastPosition.getNext());
        assertEquals(offloader.offloadedLedgers(), Set.of(lastLedgerId));
    }

    @DataProvider(name = "terminationOffloadThresholds")
    public Object[][] terminationOffloadThresholds() {
        return new Object[][] {{-1L}, {0L}};
    }

    @Test(dataProvider = "terminationOffloadThresholds")
    public void manualOffloadWaitsForTerminationMetadataUpdate(long automaticOffloadThreshold) throws Exception {
        CompletableFuture<Void> allowOffload = new CompletableFuture<>();
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
            @Override
            public CompletableFuture<Void> offload(ReadHandle ledger, UUID uuid, Map<String, String> extraMetadata) {
                return allowOffload.thenCompose(__ -> super.offload(ledger, uuid, extraMetadata));
            }
        };
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(automaticOffloadThreshold);
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);

        String ledgerName = "my_test_ledger" + UUID.randomUUID();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(ledgerName, config);
        for (int i = 0; i < 5; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }

        long lastLedgerId = ledger.getLastConfirmedEntry().getLedgerId();
        Position lastPosition = ledger.getLastConfirmedEntry();
        CountDownLatch terminationMetadataPutStarted = new CountDownLatch(1);
        CountDownLatch allowTerminationMetadataPut = new CountDownLatch(1);
        AtomicBoolean allowConcurrentMetadataPuts = new AtomicBoolean();
        AtomicInteger metadataPutCount = new AtomicInteger();
        String metadataPath = "/managed-ledgers/" + ledgerName;
        metadataStore.failConditional(new MetadataStoreException.BadVersionException("concurrent metadata update"),
                (operation, path) -> {
                    if (operation != FaultInjectionMetadataStore.OperationType.PUT || !metadataPath.equals(path)) {
                        return false;
                    }
                    if (metadataPutCount.incrementAndGet() == 1) {
                        terminationMetadataPutStarted.countDown();
                        try {
                            return !allowTerminationMetadataPut.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            return true;
                        }
                    }
                    return !allowConcurrentMetadataPuts.get();
                });

        CompletableFuture<Position> terminationResult = new CompletableFuture<>();
        ledger.asyncTerminate(new AsyncCallbacks.TerminateCallback() {
            @Override
            public void terminateComplete(Position lastCommittedPosition, Object ctx) {
                terminationResult.complete(lastCommittedPosition);
            }

            @Override
            public void terminateFailed(ManagedLedgerException exception, Object ctx) {
                terminationResult.completeExceptionally(exception);
            }
        }, null);
        assertTrue(terminationMetadataPutStarted.await(5, TimeUnit.SECONDS));

        OffloadCallbackPromise offloadResult = new OffloadCallbackPromise();
        try {
            ledger.asyncOffloadPrefix(lastPosition, offloadResult, null);
            assertFalse(offloadResult.isDone());
            assertEquals(metadataPutCount.get(), 1);
        } finally {
            allowConcurrentMetadataPuts.set(true);
            allowTerminationMetadataPut.countDown();
        }

        try {
            assertEquals(terminationResult.get(5, TimeUnit.SECONDS), lastPosition);
        } finally {
            // Keep the first copy in flight until the pending manual request has resumed on the ledger executor.
            ledger.getExecutor().execute(() -> allowOffload.complete(null));
        }
        assertEquals(offloadResult.get(5, TimeUnit.SECONDS), lastPosition.getNext());
        assertEquals(offloader.offloadedLedgers(), Set.of(lastLedgerId));
        assertFalse(ledger.getState().isFenced());
    }

    @Test
    public void offloadTerminatedLastLedgerOnlyWhenPositionCoversTerminatedPosition() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger" + UUID.randomUUID(), config);

        for (int i = 0; i < 5; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }

        long lastLedgerId = ledger.getLastConfirmedEntry().getLedgerId();
        Position lastPosition = ledger.terminate();
        Position beforeTerminatedPosition = PositionFactory.create(lastLedgerId, lastPosition.getEntryId() - 1);

        Position firstUnoffloaded = ledger.offloadPrefix(beforeTerminatedPosition);

        assertEquals(firstUnoffloaded, PositionFactory.create(lastLedgerId, 0));
        assertEquals(offloader.offloadedLedgers().size(), 0);
        assertFalse(ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());
    }

    @Test
    public void offloadTerminatedLastLedgerIsIdempotent() throws Exception {
        AtomicInteger offloadCalls = new AtomicInteger();
        MockLedgerOffloader offloader = new MockLedgerOffloader() {
                @Override
                public CompletableFuture<Void> offload(ReadHandle ledger,
                                                       UUID uuid,
                                                       Map<String, String> extraMetadata) {
                    offloadCalls.incrementAndGet();
                    return super.offload(ledger, uuid, extraMetadata);
                }
            };
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger" + UUID.randomUUID(), config);

        for (int i = 0; i < 5; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }

        long lastLedgerId = ledger.getLastConfirmedEntry().getLedgerId();
        Position lastPosition = ledger.terminate();

        Position firstUnoffloaded = ledger.offloadPrefix(lastPosition);
        Position firstUnoffloadedAgain = ledger.offloadPrefix(lastPosition);

        assertEquals(firstUnoffloaded, lastPosition.getNext());
        assertEquals(firstUnoffloadedAgain, lastPosition.getNext());
        assertEquals(offloader.offloadedLedgers(), Set.of(lastLedgerId));
        assertEquals(offloadCalls.get(), 1);
    }

    @Test
    public void terminateTriggersAutomaticOffloadForLastLedger() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(10);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInBytes(0L);
        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(null);
        config.setLedgerOffloader(offloader);

        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger" + UUID.randomUUID(), config);

        for (int i = 0; i < 5; i++) {
            ledger.addEntry(buildEntry(10, "entry-" + i));
        }

        long lastLedgerId = ledger.getLastConfirmedEntry().getLedgerId();
        Position lastPosition = ledger.terminate();

        assertEquals(lastPosition.getLedgerId(), lastLedgerId);
        Awaitility.await().untilAsserted(() -> assertEquals(offloader.offloadedLedgers(), Set.of(lastLedgerId)));
        assertTrue(ledger.isTerminated());
        assertEquals(ledger.getLedgersInfoAsList().size(), 1);
        // the offloader completes before the ledger info is marked complete with an async metadata update
        Awaitility.await().until(() -> ledger.getLedgersInfoAsList().get(0).getOffloadContext().isComplete());
    }

    @Test
    public void reopenedTerminatedLedgerDoesNotOffloadEmptyLastLedger() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        String name = "my_test_ledger" + UUID.randomUUID();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open(name, config);
        long firstLedgerId = ledger.addEntry(buildEntry(10, "entry")).getLedgerId();
        ledger.close();
        // Opening the managed ledger creates a new ledger, which is still empty when the termination closes it.
        ledger = (ManagedLedgerImpl) factory.open(name, config);
        ledger.terminate();
        ledger.close();

        offloader.getOffloadPolicies().setManagedLedgerOffloadThresholdInSeconds(0L);
        ledger = (ManagedLedgerImpl) factory.open(name, config);
        CompletableFuture<Position> offloaded = new CompletableFuture<>();
        ledger.maybeOffloadInBackground(offloaded);
        offloaded.get(10, TimeUnit.SECONDS);

        assertEquals(offloader.offloadedLedgers(), Set.of(firstLedgerId));
    }


    static void assertEventuallyTrue(BooleanSupplier predicate) throws Exception {
        // wait up to 3 seconds
        for (int i = 0; i < 30 && !predicate.getAsBoolean(); i++) {
            Thread.sleep(100);
        }
        assertTrue(predicate.getAsBoolean());
    }

    static class OffloadCallbackPromise extends CompletableFuture<Position> implements OffloadCallback {
        @Override
        public void offloadComplete(Position pos, Object ctx) {
            complete(pos);
        }

        @Override
        public void offloadFailed(ManagedLedgerException exception, Object ctx) {
            completeExceptionally(exception);
        }
    }

    static class MockLedgerOffloader implements LedgerOffloader {
        interface InjectAfterOffload {
            void call();
        }

        ConcurrentHashMap<Long, UUID> offloads = new ConcurrentHashMap<Long, UUID>();
        ConcurrentHashMap<Long, UUID> deletes = new ConcurrentHashMap<Long, UUID>();
        InjectAfterOffload inject = null;

        Set<Long> offloadedLedgers() {
            return offloads.keySet();
        }

        Set<Long> deletedOffloads() {
            return deletes.keySet();
        }

        OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.create("S3", "", "", "",
                null, null,
                null, null,
                OffloadPoliciesImpl.DEFAULT_MAX_BLOCK_SIZE_IN_BYTES,
                OffloadPoliciesImpl.DEFAULT_READ_BUFFER_SIZE_IN_BYTES,
                OffloadPoliciesImpl.DEFAULT_OFFLOAD_THRESHOLD_IN_BYTES,
                OffloadPoliciesImpl.DEFAULT_OFFLOAD_THRESHOLD_IN_SECONDS,
                OffloadPoliciesImpl.DEFAULT_OFFLOAD_DELETION_LAG_IN_MILLIS,
                OffloadPoliciesImpl.DEFAULT_OFFLOADED_READ_PRIORITY);

        @Override
        public String getOffloadDriverName() {
            return "mock";
        }

        @Override
        public CompletableFuture<Void> offload(ReadHandle ledger,
                                               UUID uuid,
                                               Map<String, String> extraMetadata) {
            CompletableFuture<Void> promise = new CompletableFuture<>();
            if (offloads.putIfAbsent(ledger.getId(), uuid) == null) {
                promise.complete(null);
            } else {
                promise.completeExceptionally(new Exception("Already exists exception"));
            }

            if (inject != null) {
                inject.call();
            }
            return promise;
        }

        @Override
        public CompletableFuture<ReadHandle> readOffloaded(long ledgerId, UUID uuid,
                                                           Map<String, String> offloadDriverMetadata) {
            CompletableFuture<ReadHandle> promise = new CompletableFuture<>();
            promise.completeExceptionally(new UnsupportedOperationException(
                    "MockLedgerOffloader does not support read"));
            return promise;
        }

        @Override
        public CompletableFuture<Void> deleteOffloaded(long ledgerId, UUID uuid,
                                                       Map<String, String> offloadDriverMetadata) {
            CompletableFuture<Void> promise = new CompletableFuture<>();
            if (offloads.remove(ledgerId, uuid)) {
                deletes.put(ledgerId, uuid);
                promise.complete(null);
            } else {
                promise.completeExceptionally(new Exception("Not found"));
            }
            return promise;
        };

        @Override
        public OffloadPoliciesImpl getOffloadPolicies() {
            return offloadPolicies;
        }

        @Override
        public void close() {

        }
    }

    @Test
    public void testFailByZk() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        int i = 0;
        for (; i < 25; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        offloader.inject = () -> {
            try {
                stopMetadataStore();
            } catch (Exception e) {
                e.printStackTrace();
            }
        };

        try {
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        } catch (Exception e) {

        }
        final LedgerInfo ledgerInfo = ledger.getLedgersInfoAsList().get(0);
        final OffloadContext offloadContext = ledgerInfo.getOffloadContext();
        //should not set complete when
        assertEquals(offloadContext.isComplete(), false);
    }

    @Test
    public void testOffloadCompletionIsRetriedAfterMetadataStoreFailure() throws Exception {
        MockLedgerOffloader offloader = new MockLedgerOffloader();
        ManagedLedgerConfig config = defaultConfig();
        config.setMaxEntriesPerLedger(10);
        config.setMinimumRolloverTime(0, TimeUnit.SECONDS);
        config.setRetentionTime(10, TimeUnit.MINUTES);
        config.setRetentionSizeInMB(10);
        config.setLedgerOffloader(offloader);
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) factory.open("my_test_ledger", config);

        int i = 0;
        for (; i < 25; i++) {
            String content = "entry-" + i;
            ledger.addEntry(content.getBytes());
        }
        assertEquals(ledger.getLedgersInfoAsList().size(), 3);

        // Fail the first metadata update of the completion phase exactly once. The fault is armed
        // when offload() is called, which happens after prepareLedgerInfoForOffloaded() has already
        // written the offload UUID, so the next PUT to the ledger metadata is the completion update
        // of the first ledger. Later updates succeed.
        AtomicBoolean injected = new AtomicBoolean(false);
        offloader.inject = () -> {
            if (injected.compareAndSet(false, true)) {
                metadataStore.failConditional(new MetadataStoreException("failed"),
                        (op, path) -> path.equals("/managed-ledgers/my_test_ledger")
                                && op == FaultInjectionMetadataStore.OperationType.PUT);
            }
        };

        // The first offload attempt fails; a working retry would complete the offload afterwards.
        try {
            ledger.offloadPrefix(ledger.getLastConfirmedEntry());
        } catch (ManagedLedgerException e) {
            log.warn().exception(e).log("First offload attempt failed");
        }

        // Expected: the metadata store failure while completing the offload is retried and the
        // offload eventually succeeds, so every ledger that was offloaded ends up marked complete.
        Set<Long> offloadedLedgerIds = offloader.offloadedLedgers();
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            Set<Long> completeLedgerIds = ledger.getLedgersInfoAsList().stream()
                    .filter(e -> e.getOffloadContext().isComplete())
                    .map(e -> e.getLedgerId())
                    .collect(Collectors.toSet());
            assertEquals(completeLedgerIds, offloadedLedgerIds,
                    "All offloaded ledgers should be marked as offloaded after the completion was retried");
        });
    }

    static class ErroringMockLedgerOffloader extends MockLedgerOffloader {
        CompletableFuture<Set<Long>> errorLedgers = new CompletableFuture<>();

        ErroringMockLedgerOffloader(CompletableFuture<Set<Long>> errorLedgers) {
            this.errorLedgers = errorLedgers;
        }

        @Override
        public CompletableFuture<Void> offload(ReadHandle ledger,
                                               UUID uuid,
                                               Map<String, String> extraMetadata) {
            return errorLedgers.thenCompose(
                            (errors) -> {
                                if (errors.contains(ledger.getId())) {
                                    CompletableFuture<Void> future = new CompletableFuture<>();
                                    future.completeExceptionally(new Exception("Some kind of error"));
                                    return future;
                                } else {
                                    return super.offload(ledger, uuid, extraMetadata);
                                }
                            });
        }
    }
}
