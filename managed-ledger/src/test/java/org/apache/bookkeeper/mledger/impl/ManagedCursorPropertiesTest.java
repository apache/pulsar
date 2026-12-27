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

import static org.apache.bookkeeper.mledger.ManagedCursor.CURSOR_INTERNAL_PROPERTY_PREFIX;
import static org.apache.bookkeeper.mledger.util.Futures.executeWithRetry;
import static org.apache.bookkeeper.mledger.util.ManagedLedgerTestUtil.defaultConfig;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ClearBacklogCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.awaitility.Awaitility;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.testng.Assert;
import org.testng.annotations.Test;

public class ManagedCursorPropertiesTest extends MockedBookKeeperTestCase {

    @Test(timeOut = 20000)
    void testPropertiesClose() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", new ManagedLedgerConfig());
        ManagedCursor c1 = ledger.openCursor("c1");

        assertEquals(c1.getProperties(), Collections.emptyMap());

        ledger.addEntry("entry-1".getBytes());
        ledger.addEntry("entry-2".getBytes());
        Position p3 = ledger.addEntry("entry-3".getBytes());
        ledger.addEntry("entry-4".getBytes());

        Map<String, Long> properties = new TreeMap<>();
        properties.put("a", 1L);
        properties.put("b", 2L);
        properties.put("c", 3L);
        c1.markDelete(p3, properties);

        assertEquals(c1.getProperties(), properties);

        Map<String, Long> properties2 = new TreeMap<>();
        properties2.put("a", 4L);
        properties2.put("b", 5L);
        properties2.put("c", 6L);
        c1.markDelete(p3, properties2);

        assertEquals(c1.getProperties(), properties2);

        ledger.close();

        // Reopen the managed ledger
        ledger = factory.open("my_test_ledger", new ManagedLedgerConfig());
        c1 = ledger.openCursor("c1");

        assertEquals(c1.getMarkDeletedPosition(), p3);
        assertEquals(c1.getProperties(), properties2);
    }

    @Test(timeOut = 20000)
    public void testClearBacklogKeepsCursorProperties() throws Exception {
        ManagedLedger ledger = factory.open("testClearBacklogKeepsCursorProperties", defaultConfig());
        ManagedCursor c1 = ledger.openCursor("c1");

        ledger.addEntry("entry-1".getBytes());
        Position p2 = ledger.addEntry("entry-2".getBytes());
        ledger.addEntry("entry-3".getBytes());
        ledger.addEntry("entry-4".getBytes());
        ledger.addEntry("entry-5".getBytes());

        Map<String, Long> properties = new TreeMap<>();
        properties.put("a", 1L);
        properties.put("rs", 1L);
        c1.markDelete(p2, properties);
        assertEquals(c1.getProperties(), properties);

        CountDownLatch counter = new CountDownLatch(1);
        c1.asyncClearBacklog(new ClearBacklogCallback() {
            @Override
            public void clearBacklogComplete(Object ctx) {
                counter.countDown();
            }

            @Override
            public void clearBacklogFailed(ManagedLedgerException exception, Object ctx) {
                counter.countDown();
            }
        }, null);
        assertTrue(counter.await(10, TimeUnit.SECONDS));

        assertEquals(c1.getProperties(), properties);

        ledger.close();
        ledger = factory.open("testClearBacklogKeepsCursorProperties", defaultConfig());
        c1 = ledger.openCursor("c1");

        assertEquals(c1.getProperties(), properties);
    }

    @Test(timeOut = 20000)
    public void testSkipEntriesKeepsCursorProperties() throws Exception {
        ManagedLedger ledger = factory.open("testSkipEntriesKeepsCursorProperties", defaultConfig());
        ManagedCursor c1 = ledger.openCursor("c1");

        ledger.addEntry("entry-1".getBytes());
        Position p2 = ledger.addEntry("entry-2".getBytes());
        ledger.addEntry("entry-3".getBytes());
        ledger.addEntry("entry-4".getBytes());
        ledger.addEntry("entry-5".getBytes());

        Map<String, Long> properties = new TreeMap<>();
        properties.put("a", 1L);
        properties.put("rs", 1L);
        c1.markDelete(p2, properties);
        assertEquals(c1.getProperties(), properties);

        c1.skipEntries(1, ManagedCursor.IndividualDeletedEntries.Include);

        assertEquals(c1.getProperties(), properties);

        ledger.close();
        ledger = factory.open("testSkipEntriesKeepsCursorProperties", defaultConfig());
        c1 = ledger.openCursor("c1");

        assertEquals(c1.getProperties(), properties);
    }

    @Test(timeOut = 20000)
    void testPropertiesRecoveryAfterCrash() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", new ManagedLedgerConfig());

        Map<String, String> cursorProperties = new TreeMap<>();
        cursorProperties.put("custom1", "one");
        cursorProperties.put("custom2", "two");

        ManagedCursor c1 = ledger.openCursor("c1", InitialPosition.Latest, Collections.emptyMap(), cursorProperties);

        assertEquals(c1.getProperties(), Collections.emptyMap());
        assertEquals(c1.getCursorProperties(), cursorProperties);

        ledger.addEntry("entry-1".getBytes());
        ledger.addEntry("entry-2".getBytes());
        Position p3 = ledger.addEntry("entry-3".getBytes());
        ledger.addEntry("entry-4".getBytes());

        Map<String, Long> properties = new TreeMap<>();
        properties.put("a", 1L);
        properties.put("b", 2L);
        properties.put("c", 3L);
        c1.markDelete(p3, properties);

        // Create a new factory to force a managed ledger close and recovery
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);

        // Reopen the managed ledger
        ledger = factory2.open("my_test_ledger", new ManagedLedgerConfig());
        c1 = ledger.openCursor("c1");

        assertEquals(c1.getMarkDeletedPosition(), p3);
        assertEquals(c1.getProperties(), properties);
        assertEquals(c1.getCursorProperties(), cursorProperties);

        factory2.shutdown();
    }

    @Test(timeOut = 20000)
    void testPropertiesOnDelete() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", new ManagedLedgerConfig());
        ManagedCursor c1 = ledger.openCursor("c1");

        assertEquals(c1.getProperties(), Collections.emptyMap());

        ledger.addEntry("entry-1".getBytes());
        Position p2 = ledger.addEntry("entry-2".getBytes());
        Position p3 = ledger.addEntry("entry-3".getBytes());
        ledger.addEntry("entry-4".getBytes());

        Map<String, Long> properties = new TreeMap<>();
        properties.put("a", 1L);
        properties.put("b", 2L);
        properties.put("c", 3L);
        c1.markDelete(p2, properties);

        assertEquals(c1.getProperties(), properties);

        // Delete p3 and ensure the properties are carried over
        c1.markDelete(p3, properties);

        assertEquals(c1.getProperties(), properties);

        ledger.close();

        // Reopen the managed ledger
        ledger = factory.open("my_test_ledger", new ManagedLedgerConfig());
        c1 = ledger.openCursor("c1");

        assertEquals(c1.getMarkDeletedPosition(), p3);
        assertEquals(c1.getProperties(), properties);
    }

    @Test
    void testPropertiesAtCreation() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger_at_creation", new ManagedLedgerConfig());


        Map<String, Long> properties = new TreeMap<>();
        properties.put("a", 1L);
        properties.put("b", 2L);
        properties.put("c", 3L);

        Map<String, String> cursorProperties = new TreeMap<>();
        cursorProperties.put("custom1", "one");
        cursorProperties.put("custom2", "two");

        ManagedCursor c1 = ledger.openCursor("c1", InitialPosition.Latest, properties, cursorProperties);
        assertEquals(c1.getProperties(), properties);
        assertEquals(c1.getCursorProperties(), cursorProperties);

        ledger.addEntry("entry-1".getBytes());

        ledger.close();

        // Reopen the managed ledger
        ledger = factory.open("my_test_ledger_at_creation", new ManagedLedgerConfig());
        c1 = ledger.openCursor("c1");

        assertEquals(c1.getProperties(), properties);
        assertEquals(c1.getCursorProperties(), cursorProperties);
    }

    @Test
    void testUpdateCursorProperties() throws Exception {
        ManagedLedger ledger = factory.open("testUpdateCursorProperties", new ManagedLedgerConfig());

        Map<String, Long> properties = new TreeMap<>();
        properties.put("a", 1L);

        Map<String, String> cursorProperties = new TreeMap<>();
        cursorProperties.put("custom1", "one");
        cursorProperties.put("custom2", "two");

        ManagedCursor c1 = ledger.openCursor("c1", InitialPosition.Latest, properties, cursorProperties);
        assertEquals(c1.getProperties(), properties);
        assertEquals(c1.getCursorProperties(), cursorProperties);

        ledger.addEntry("entry-1".getBytes());

        Map<String, String> cursorPropertiesUpdated = new TreeMap<>();
        cursorPropertiesUpdated.put("custom1", "three");
        cursorPropertiesUpdated.put("custom2", "four");

        c1.setCursorProperties(cursorPropertiesUpdated).get(10, TimeUnit.SECONDS);

        ledger.close();

        // Reopen the managed ledger
        ledger = factory.open("testUpdateCursorProperties", new ManagedLedgerConfig());
        c1 = ledger.openCursor("c1");

        assertEquals(c1.getProperties(), properties);
        assertEquals(c1.getCursorProperties(), cursorPropertiesUpdated);

        c1.putCursorProperty("custom3", "Five").get();
        cursorPropertiesUpdated.put("custom3", "Five");
        c1.removeCursorProperty("custom1").get();
        cursorPropertiesUpdated.remove("custom1");
        assertEquals(c1.getCursorProperties(), cursorPropertiesUpdated);

        // Create a new factory to force a managed ledger close and recovery
        ManagedLedgerFactory factory2 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        // Reopen the managed ledger
        ledger = factory2.open("testUpdateCursorProperties", new ManagedLedgerConfig());
        c1 = ledger.openCursor("c1");

        assertEquals(c1.getProperties(), properties);
        assertEquals(c1.getCursorProperties(), cursorPropertiesUpdated);

        ledger.close();

        factory2.shutdown();

        // Create a new factory to force a managed ledger close and recovery
        ManagedLedgerFactory factory3 = new ManagedLedgerFactoryImpl(metadataStore, bkc);
        // Reopen the managed ledger
        ledger = factory3.open("testUpdateCursorProperties", new ManagedLedgerConfig());
        c1 = ledger.openCursor("c1");

        c1.putCursorProperty(CURSOR_INTERNAL_PROPERTY_PREFIX + "test", "test").get(10, TimeUnit.SECONDS);
        c1.putCursorProperty("custom4", "custom4").get(10, TimeUnit.SECONDS);
        c1.setCursorProperties(cursorPropertiesUpdated).get(10, TimeUnit.SECONDS);

        cursorPropertiesUpdated.put(CURSOR_INTERNAL_PROPERTY_PREFIX + "test", "test");

        try {
            c1.setCursorProperties(cursorPropertiesUpdated).get(10, TimeUnit.SECONDS);
            Assert.fail("Should fail");
        } catch (Exception e) {
            assertTrue(
                    FutureUtil.unwrapCompletionException(e).getMessage().contains("The property key can't start with"));
        }

        assertEquals(c1.getCursorProperties(), cursorPropertiesUpdated);

        ledger.close();

        factory3.shutdown();
    }

    @Test
    public void testUpdateCursorPropertiesConcurrent() throws Exception {
        ManagedLedger ledger = factory.open("my_test_ledger", new ManagedLedgerConfig());
        ManagedCursor c1 = ledger.openCursor("c1");

        List<CompletableFuture<Void>> futures = new ArrayList<>();

        Map<String, String> map = new HashMap<>();
        map.put("a", "1");
        map.put("b", "2");
        map.put("c", "3");

        futures.add(executeWithRetry(() -> c1.setCursorProperties(map),
                ManagedLedgerException.BadVersionException.class, 3));

        futures.add(executeWithRetry(() -> c1.putCursorProperty("a", "2"),
                ManagedLedgerException.BadVersionException.class, 3));

        futures.add(executeWithRetry(() -> c1.removeCursorProperty("c"),
                ManagedLedgerException.BadVersionException.class, 3));

        for (CompletableFuture<Void> future : futures) {
            future.get(10, TimeUnit.SECONDS);
        }

        assertEquals(c1.getCursorProperties().get("a"), "2");
        assertEquals(c1.getCursorProperties().get("b"), "2");
        assertNull(c1.getCursorProperties().get("c"));
    }

    @Test(timeOut = 20000)
    public void testDelayedMetadataStoreFallbackReplyKeepsNewerProperties() throws Exception {
        // Two mark-deletes fail in the cursor ledger, so both positions are written to the metadata store. The first
        // write commits but its reply is delayed. The second one conflicts with it and refreshes the cache, and a
        // property update then moves the cache past the first write.
        DelayedReply write = new DelayedReply();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = factoryDelayingCursorWrite("delayed-write-reply-ledger", write);
        ManagedCursorImpl cursor = openOwnedCursor(isolatedFactory, "delayed-write-reply-ledger");
        List<Position> positions = addEntries(cursor, 3);
        openCursorLedger(cursor, positions.get(0));

        write.armed.set(true);
        CompletableFuture<Void> firstAdd = bkc.promiseAfter(0);
        CompletableFuture<Void> secondAdd = bkc.promiseAfter(1);
        CompletableFuture<Void> first = markDelete(cursor, positions.get(1));
        CompletableFuture<Void> second = markDelete(cursor, positions.get(2));
        firstAdd.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
        assertThat(write.applied).succeedsWithin(5, TimeUnit.SECONDS);
        secondAdd.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
        assertThat(second).failsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.putCursorProperty("k", "v")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(first).isNotDone();

        write.release.complete(null);
        assertThat(first).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.getCursorProperties())
                .as("the delayed reply must not roll back the newer properties")
                .containsExactly(Map.entry("k", "v"));
        // The closing write uses the cached version, so it fails if the reply has rolled the version back.
        cursor.close();
        assertThat(factory.open("delayed-write-reply-ledger").openCursor("c1").getCursorProperties())
                .containsExactly(Map.entry("k", "v"));
    }

    @Test(timeOut = 20000)
    public void testDelayedRefreshOfMetadataStoreFallbackKeepsNewerProperties() throws Exception {
        // The re-read that follows the conflict of the second metadata store write is delayed until the reply of the
        // first write and a property update have moved the cache past it.
        DelayedReply write = new DelayedReply();
        DelayedReply read = new DelayedReply();
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        String path = "/managed-ledgers/delayed-refresh-ledger/c1";
        doAnswer(write).when(spyStore).put(eq(path), any(byte[].class), any());
        doAnswer(read).when(spyStore).get(eq(path));
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = new ManagedLedgerFactoryImpl(spyStore, bkc);
        ManagedCursorImpl cursor = openOwnedCursor(isolatedFactory, "delayed-refresh-ledger");
        List<Position> positions = addEntries(cursor, 3);
        openCursorLedger(cursor, positions.get(0));

        write.armed.set(true);
        CompletableFuture<Void> firstAdd = bkc.promiseAfter(0);
        CompletableFuture<Void> secondAdd = bkc.promiseAfter(1);
        CompletableFuture<Void> first = markDelete(cursor, positions.get(1));
        CompletableFuture<Void> second = markDelete(cursor, positions.get(2));
        firstAdd.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
        assertThat(write.applied).succeedsWithin(5, TimeUnit.SECONDS);
        read.armed.set(true);
        secondAdd.completeExceptionally(BKException.create(BKException.Code.NoBookieAvailableException));
        assertThat(read.applied).succeedsWithin(5, TimeUnit.SECONDS);
        write.release.complete(null);
        assertThat(first).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.putCursorProperty("k", "v")).succeedsWithin(5, TimeUnit.SECONDS);

        read.release.complete(null);
        assertThat(second).failsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.getCursorProperties())
                .as("the delayed refresh must not roll back the newer properties")
                .containsExactly(Map.entry("k", "v"));
        assertThat(cursor.putCursorProperty("k", "v2")).succeedsWithin(5, TimeUnit.SECONDS);
    }

    @Test(timeOut = 20000)
    public void testDelayedPropertyUpdateReplyKeepsNewerProperties() throws Exception {
        // A property update commits but its reply is delayed. A metadata store write of the position conflicts with
        // it and refreshes the cache, and a second property update then moves the cache past the first one.
        DelayedReply write = new DelayedReply();
        @Cleanup("shutdown")
        ManagedLedgerFactoryImpl isolatedFactory = factoryDelayingCursorWrite("delayed-property-reply-ledger", write);
        ManagedCursorImpl cursor = openOwnedCursor(isolatedFactory, "delayed-property-reply-ledger");
        List<Position> positions = addEntries(cursor, 2);
        openCursorLedger(cursor, positions.get(0));

        write.armed.set(true);
        CompletableFuture<Void> first = cursor.putCursorProperty("k", "v1");
        assertThat(write.applied).succeedsWithin(5, TimeUnit.SECONDS);
        bkc.addEntryFailAfter(0, BKException.Code.NoBookieAvailableException);
        assertThat(markDelete(cursor, positions.get(1))).failsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.putCursorProperty("k", "v2")).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(first).isNotDone();

        write.release.complete(null);
        assertThat(first).succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(cursor.getCursorProperties())
                .as("the delayed reply must not roll back the newer properties")
                .containsExactly(Map.entry("k", "v2"));
        assertThat(cursor.putCursorProperty("k", "v3")).succeedsWithin(5, TimeUnit.SECONDS);
    }

    /** Once armed, holds back the reply of the next call of the stubbed metadata store method until released. */
    private static class DelayedReply implements Answer<Object> {
        private final AtomicBoolean armed = new AtomicBoolean();
        private final CompletableFuture<Void> applied = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();

        @Override
        public Object answer(InvocationOnMock invocation) throws Throwable {
            CompletableFuture<?> real = (CompletableFuture<?>) invocation.callRealMethod();
            if (!armed.compareAndSet(true, false)) {
                return real;
            }
            return real.thenCompose(result -> {
                applied.complete(null);
                return release.thenApply(__ -> result);
            });
        }
    }

    private ManagedLedgerFactoryImpl factoryDelayingCursorWrite(String ledgerName, DelayedReply write)
            throws Exception {
        FaultInjectionMetadataStore spyStore = spy(metadataStore);
        doAnswer(write).when(spyStore)
                .put(eq("/managed-ledgers/" + ledgerName + "/c1"), any(byte[].class), any());
        return new ManagedLedgerFactoryImpl(spyStore, bkc);
    }

    /** Opens a cursor of a ledger that has an ownership checker, so that it re-reads the cursor after a conflict. */
    private static ManagedCursorImpl openOwnedCursor(ManagedLedgerFactory factory, String ledgerName)
            throws Exception {
        CompletableFuture<ManagedLedger> ledger = new CompletableFuture<>();
        factory.asyncOpen(ledgerName, new ManagedLedgerConfig(), new AsyncCallbacks.OpenLedgerCallback() {
            @Override
            public void openLedgerComplete(ManagedLedger opened, Object ctx) {
                ledger.complete(opened);
            }

            @Override
            public void openLedgerFailed(ManagedLedgerException exception, Object ctx) {
                ledger.completeExceptionally(exception);
            }
        }, () -> CompletableFuture.completedFuture(true), null);
        return (ManagedCursorImpl) ledger.get(5, TimeUnit.SECONDS).openCursor("c1");
    }

    private static List<Position> addEntries(ManagedCursorImpl cursor, int count) throws Exception {
        List<Position> positions = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            positions.add(cursor.getManagedLedger().addEntry(("entry-" + i).getBytes(StandardCharsets.UTF_8)));
        }
        return positions;
    }

    private static void openCursorLedger(ManagedCursorImpl cursor, Position position) throws Exception {
        cursor.markDelete(position);
        Awaitility.await().until(() -> cursor.getState().equals(ManagedCursorImpl.State.Open.toString()));
    }

    private static CompletableFuture<Void> markDelete(ManagedCursor cursor, Position position) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        cursor.asyncMarkDelete(position, new AsyncCallbacks.MarkDeleteCallback() {
            @Override
            public void markDeleteComplete(Object ctx) {
                result.complete(null);
            }

            @Override
            public void markDeleteFailed(ManagedLedgerException exception, Object ctx) {
                result.completeExceptionally(exception);
            }
        }, null);
        return result;
    }
}
