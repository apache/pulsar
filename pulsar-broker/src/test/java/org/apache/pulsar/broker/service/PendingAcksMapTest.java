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
package org.apache.pulsar.broker.service;

import static org.apache.pulsar.broker.BrokerTestUtil.createMockConsumer;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.NavigableMap;
import java.util.Random;
import java.util.TreeMap;
import org.testng.annotations.Test;

public class PendingAcksMapTest {

    private record Key(long ledger, long entry) { }
    private record Ack(Key key, int remaining, int hash) { }

    private static final Comparator<Key> KEY_ORDER =
            Comparator.comparingLong(Key::ledger).thenComparingLong(Key::entry);

    @Test
    public void mixedOperationsAgreeWithPendingAckModel() {
        long[] ledgers = {0, 1, 2, 1L << 32, (1L << 32) + 1};
        long[] entries = {0, 1, 2, 63, 64, 65, (1L << 32) - 1, 1L << 32, Long.MAX_VALUE};
        Consumer consumer = createMockConsumer("model");
        for (long seed : new long[]{1L, 42L, 0x5eedL, 20261226L}) {
            Random random = new Random(seed);
            PendingAcksMap acks = new PendingAcksMap(consumer, () -> null, () -> null);
            NavigableMap<Key, Ack> model = new TreeMap<>(KEY_ORDER);
            for (int step = 0; step < 1000; step++) {
                Key key = new Key(ledgers[random.nextInt(ledgers.length)], entries[random.nextInt(entries.length)]);
                if (!model.isEmpty() && random.nextInt(3) == 0) {
                    key = random.nextBoolean() ? model.firstKey() : model.lastKey();
                }
                long ledger = key.ledger();
                long entry = key.entry();
                int operation = random.nextInt(10);
                String context = "seed=" + seed + ", step=" + step + ", operation=" + operation + ", key=" + key;
                Ack before = model.get(key);
                switch (operation) {
                    case 0, 1, 2, 3, 4 -> {
                        int remaining = 1 + random.nextInt(8);
                        int hash = 1 + random.nextInt(4);
                        int replaced = acks.addPendingAckAndGetReplaced(ledger, entry, remaining, hash);
                        assertEquals(replaced, before == null ? PendingAcksMap.PENDING_ACK_NOT_FOUND
                                : before.remaining(), context);
                        model.put(key, new Ack(key, remaining, hash));
                    }
                    case 5, 6 -> {
                        int delta = 1 + random.nextInt(8);
                        boolean valid = before != null && delta <= before.remaining();
                        assertEquals(acks.updateRemainingUnacked(ledger, entry, delta), valid, context);
                        if (valid) {
                            model.put(key, new Ack(key, before.remaining() - delta, before.hash()));
                        }
                    }
                    case 7 -> assertEquals(acks.remove(ledger, entry), model.remove(key) != null, context);
                    case 8, 9 -> removePrefixAndCheckCallbacks(acks, model, key, context);
                    default -> throw new AssertionError(context);
                }
                assertContents(acks, model, context);
                Ack after = model.get(key);
                assertEquals(acks.contains(ledger, entry), after != null, context);
                assertEquals(acks.getRemainingUnacked(ledger, entry),
                        after == null ? PendingAcksMap.PENDING_ACK_NOT_FOUND : after.remaining(), context);
            }
            List<Ack> closed = new ArrayList<>();
            acks.forEachAndClose((l, e, n, h) -> closed.add(new Ack(new Key(l, e), n, h)));
            assertEquals(closed, new ArrayList<>(model.values()), "close, seed=" + seed);
            model.clear();
            assertContents(acks, model, "after close, seed=" + seed);
            assertFalse(acks.addPendingAckIfAllowed(0, 1, 1, 1));
        }
    }

    @Test
    public void removeAllUpTo_AgreesWithModelAcrossBlockAndLedgerBoundaries() {
        int block = PendingAcksLedgerMap.BLOCK_CAPACITY;
        long[] ledgers = {1L, (1L << 32) + 1};
        for (boolean shuffled : new boolean[]{false, true}) {
            PendingAcksMap acks = new PendingAcksMap(createMockConsumer("dense"), () -> null, () -> null);
            NavigableMap<Key, Ack> model = new TreeMap<>(KEY_ORDER);
            for (long ledger : ledgers) {
                for (int entry = 0; entry < 3 * block; entry++) {
                    Key key = new Key(ledger, entry);
                    model.put(key, new Ack(key, 1 + entry % 8, model.size() + 1));
                }
            }
            // Appends fill consecutive blocks. Out-of-order inserts also force full blocks to split.
            List<Ack> additions = new ArrayList<>(model.values());
            if (shuffled) {
                Collections.shuffle(additions, new Random(42));
            }
            for (Ack ack : additions) {
                assertTrue(acks.addPendingAckIfAllowed(ack.key().ledger(), ack.key().entry(),
                        ack.remaining(), ack.hash()), "shuffled=" + shuffled + ", adding=" + ack.key());
            }

            // The first cutoff in the second ledger also removes the surviving tail of the first ledger.
            for (long ledger : ledgers) {
                for (int entry : new int[]{block - 1, block, 2 * block - 1, 2 * block}) {
                    Key cutoff = new Key(ledger, entry);
                    String context = "shuffled=" + shuffled + ", cutoff=" + cutoff;
                    removePrefixAndCheckCallbacks(acks, model, cutoff, context);
                    assertContents(acks, model, context);
                    assertFalse(acks.contains(ledger, entry), context);
                    for (Ack ack : model.values()) {
                        assertEquals(acks.getRemainingUnacked(ack.key().ledger(), ack.key().entry()),
                                ack.remaining(), context);
                    }
                }
            }
        }
    }

    private static void removePrefixAndCheckCallbacks(PendingAcksMap acks, NavigableMap<Key, Ack> model,
                                                      Key cutoff, String context) {
        List<Ack> removed = new ArrayList<>();
        acks.removeAllUpTo(cutoff.ledger(), cutoff.entry(),
                (ledger, entry, remaining, hash) -> removed.add(new Ack(new Key(ledger, entry), remaining, hash)));
        var prefix = model.headMap(cutoff, true);
        assertEquals(removed, new ArrayList<>(prefix.values()), context);
        prefix.clear();
    }

    private static void assertContents(PendingAcksMap acks, NavigableMap<Key, Ack> model, String context) {
        List<Ack> actual = new ArrayList<>();
        acks.forEach((l, e, n, h) -> actual.add(new Ack(new Key(l, e), n, h)));
        assertEquals(acks.size(), (long) model.size(), context);
        assertEquals(actual, new ArrayList<>(model.values()), context);
    }

    @Test
    public void addPendingAckIfAllowed_AddsAckWhenAllowed() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);

        boolean result = pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);

        assertTrue(result);
        assertTrue(pendingAcksMap.contains(1L, 1L));
        assertEquals(pendingAcksMap.size(), 1);
    }

    @Test
    public void addPendingAckIfAllowed_DoesNotAddAckWhenNotAllowed() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap.PendingAcksAddHandler addHandler = mock(PendingAcksMap.PendingAcksAddHandler.class);
        when(addHandler.handleAdding(any(), anyLong(), anyLong(), anyInt())).thenReturn(false);
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> addHandler, () -> null);

        boolean result = pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);

        assertFalse(result);
        assertFalse(pendingAcksMap.contains(1L, 1L));
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void addPendingAckIfAllowed_DoesNotAddAfterClosed() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.forEachAndClose((ledgerId, entryId, batchSize, stickyKeyHash) -> {});

        boolean result = pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);

        assertFalse(result);
        assertFalse(pendingAcksMap.contains(1L, 1L));
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void addPendingAckAndGetReplaced_ReturnsReplacedRemainingUnacked() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);

        assertEquals(pendingAcksMap.addPendingAckAndGetReplaced(1L, 1L, 6, 123), PendingAcksMap.PENDING_ACK_NOT_FOUND);
        assertTrue(pendingAcksMap.updateRemainingUnacked(1L, 1L, 2));

        assertEquals(pendingAcksMap.addPendingAckAndGetReplaced(1L, 1L, 6, 123), 4);
        assertEquals(pendingAcksMap.getRemainingUnacked(1L, 1L), 6);
        assertEquals(pendingAcksMap.size(), 1);
    }

    @Test
    public void addPendingAckAndGetReplaced_ReturnsNotAllowedWhenNotAdded() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap.PendingAcksAddHandler addHandler = mock(PendingAcksMap.PendingAcksAddHandler.class);
        when(addHandler.handleAdding(any(), anyLong(), anyLong(), anyInt())).thenReturn(false);
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> addHandler, () -> null);

        assertEquals(pendingAcksMap.addPendingAckAndGetReplaced(1L, 1L, 1, 123),
                PendingAcksMap.PENDING_ACK_ADD_NOT_ALLOWED);
        assertFalse(pendingAcksMap.contains(1L, 1L));
    }

    @Test
    public void forEach_ProcessesAllPendingAcks() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);

        List<Long> processedEntries = new ArrayList<>();
        pendingAcksMap.forEach((ledgerId, entryId, batchSize, stickyKeyHash) -> processedEntries.add(entryId));

        assertEquals(processedEntries, List.of(1L, 2L));
    }

    @Test
    public void forEachAndClose_ProcessesAndClearsAllPendingAcks() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);

        List<Long> processedEntries = new ArrayList<>();
        pendingAcksMap.forEachAndClose((ledgerId, entryId, batchSize, stickyKeyHash) -> processedEntries.add(entryId));

        assertEquals(processedEntries, List.of(1L, 2L));
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void remove_RemovesPendingAck() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);

        boolean result = pendingAcksMap.remove(1L, 1L);

        assertTrue(result);
        assertFalse(pendingAcksMap.contains(1L, 1L));
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void removeAllUpTo_RemovesAllPendingAcksUpToSpecifiedEntry() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);
        pendingAcksMap.addPendingAckIfAllowed(2L, 1L, 1, 125);

        pendingAcksMap.removeAllUpTo(1L, 2L, (ledgerId, entryId, batchSize, stickyKeyHash) -> {
        });

        assertFalse(pendingAcksMap.contains(1L, 1L));
        assertFalse(pendingAcksMap.contains(1L, 2L));
        assertTrue(pendingAcksMap.contains(2L, 1L));
        assertEquals(pendingAcksMap.size(), 1);
    }

    @Test
    public void forEachAndClear_VisitsTheEntriesAfterOneThatTheCallbackRemoves() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);
        pendingAcksMap.addPendingAckIfAllowed(1L, 3L, 1, 125);
        List<Long> visited = new ArrayList<>();

        pendingAcksMap.forEachAndClear((ledgerId, entryId, batchSize, stickyKeyHash) -> {
            visited.add(entryId);
            if (entryId == 2L) {
                pendingAcksMap.remove(1L, 2L);
            }
        });

        assertEquals(visited, List.of(1L, 2L, 3L));
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test(timeOut = 10_000)
    public void removeAllUpTo_DoesntRemoveAnEntryThatTheCallbackAddsBeforeTheCurrentOne() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 3L, 1, 125);
        List<Long> removed = new ArrayList<>();

        // adding an entry before the current one, and one after it, which is removed too
        pendingAcksMap.removeAllUpTo(1L, 3L, (ledgerId, entryId, batchSize, stickyKeyHash) -> {
            removed.add(entryId);
            if (entryId == 1L) {
                pendingAcksMap.addPendingAckIfAllowed(1L, 0L, 1, 122);
                pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);
            } else if (entryId == 2L) {
                // re-adding the removed first entry, which would be removed again without an end
                pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
            }
        });

        assertEquals(removed, List.of(1L, 2L, 3L));
        assertTrue(pendingAcksMap.contains(1L, 0L));
        assertTrue(pendingAcksMap.contains(1L, 1L));
        assertEquals(pendingAcksMap.size(), 2);
    }

    @Test
    public void removeAllUpTo_KeepsTheSizeWhenTheCallbackRemovesTheCurrentEntry() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);
        pendingAcksMap.addPendingAckIfAllowed(1L, 3L, 1, 125);
        pendingAcksMap.addPendingAckIfAllowed(1L, 4L, 1, 126);

        pendingAcksMap.removeAllUpTo(1L, 2L, (ledgerId, entryId, batchSize, stickyKeyHash) ->
                pendingAcksMap.remove(ledgerId, entryId));

        // each removed entry is counted once
        assertEquals(pendingAcksMap.size(), 2);
        assertTrue(pendingAcksMap.contains(1L, 3L));
        assertTrue(pendingAcksMap.contains(1L, 4L));
    }

    @Test
    public void forEachAndClear_DoesntVisitAnEntryThatTheCallbackRemoves() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        for (long entryId = 1; entryId <= 5; entryId++) {
            pendingAcksMap.addPendingAckIfAllowed(1L, entryId, 1, 120 + (int) entryId);
        }
        List<Long> visited = new ArrayList<>();

        pendingAcksMap.forEachAndClear((ledgerId, entryId, batchSize, stickyKeyHash) -> {
            visited.add(entryId);
            if (entryId == 2L) {
                pendingAcksMap.remove(1L, 3L);
            }
        });

        assertEquals(visited, List.of(1L, 2L, 4L, 5L));
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void reusesAnEmptiedLedgerMapForTheNextEntries() {
        // a consumer whose pending acks drop to none between messages
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        for (long entryId = 0; entryId < 100; entryId++) {
            assertTrue(pendingAcksMap.addPendingAckIfAllowed(entryId / 10, entryId, 1, 123));
            assertEquals(pendingAcksMap.getRemainingUnacked(entryId / 10, entryId), 1);
            assertEquals(pendingAcksMap.removeAndGetRemainingUnacked(entryId / 10, entryId), 1);
            assertEquals(pendingAcksMap.size(), 0);
            assertFalse(pendingAcksMap.contains(entryId / 10, entryId));
        }
        pendingAcksMap.addPendingAckIfAllowed(20L, 1L, 2, 123);
        pendingAcksMap.addPendingAckIfAllowed(20L, 2L, 3, 124);
        assertEquals(pendingAcksMap.getRemainingUnacked(20L, 1L), 2);
        assertEquals(pendingAcksMap.getRemainingUnacked(20L, 2L), 3);
        assertEquals(pendingAcksMap.size(), 2);
    }

    @Test
    public void removeAllUpTo_KeepsAnEntryThatTheCallbackAddsToAnotherLedgerAfterEmptyingTheCurrentOne() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);

        pendingAcksMap.removeAllUpTo(1L, 1L, (ledgerId, entryId, batchSize, stickyKeyHash) -> {
            // emptying the ledger map that the removal iterates, then adding an entry to another ledger
            pendingAcksMap.remove(1L, 1L);
            pendingAcksMap.addPendingAckIfAllowed(2L, 1L, 1, 124);
        });

        assertFalse(pendingAcksMap.contains(1L, 1L));
        assertTrue(pendingAcksMap.contains(2L, 1L));
        assertEquals(pendingAcksMap.size(), 1);
    }

    @Test
    public void forEachAndClear_DoesntVisitAnEntryThatTheCallbackAddsToAnotherLedgerAfterEmptyingTheCurrentOne() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        List<String> visited = new ArrayList<>();

        pendingAcksMap.forEachAndClear((ledgerId, entryId, batchSize, stickyKeyHash) -> {
            visited.add(ledgerId + ":" + entryId);
            if (ledgerId == 1L) {
                pendingAcksMap.remove(1L, 1L);
                pendingAcksMap.addPendingAckIfAllowed(2L, 5L, 1, 124);
            }
        });

        assertEquals(visited, List.of("1:1"));
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void removeAllUpTo_KeepsTheSizeWhenTheCallbackThrows() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);

        try {
            pendingAcksMap.removeAllUpTo(1L, 2L, (ledgerId, entryId, batchSize, stickyKeyHash) -> {
                if (entryId == 2L) {
                    throw new IllegalStateException("failing callback");
                }
            });
        } catch (IllegalStateException expected) {
            // the entries before the failing one were removed, the failing one wasn't
        }

        assertFalse(pendingAcksMap.contains(1L, 1L));
        assertTrue(pendingAcksMap.contains(1L, 2L));
        assertEquals(pendingAcksMap.size(), 1);
        assertTrue(pendingAcksMap.remove(1L, 2L));
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void removeAllUpTo_KeepsTheSizeWhenTheCallbackAddsAnEntry() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);

        pendingAcksMap.removeAllUpTo(1L, 1L, (ledgerId, entryId, batchSize, stickyKeyHash) ->
                pendingAcksMap.addPendingAckIfAllowed(1L, 3L, 1, 125));

        assertFalse(pendingAcksMap.contains(1L, 1L));
        assertTrue(pendingAcksMap.contains(1L, 2L));
        assertTrue(pendingAcksMap.contains(1L, 3L));
        assertEquals(pendingAcksMap.size(), 2);
    }

    @Test
    public void removeAllUpTo_RemovesAllPendingAcksUpToSpecifiedEntryAcrossMultipleLedgers() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);
        pendingAcksMap.addPendingAckIfAllowed(2L, 1L, 1, 125);
        pendingAcksMap.addPendingAckIfAllowed(2L, 2L, 1, 126);
        pendingAcksMap.addPendingAckIfAllowed(3L, 1L, 1, 127);

        pendingAcksMap.removeAllUpTo(2L, 1L, (ledgerId, entryId, batchSize, stickyKeyHash) -> {
        });

        assertFalse(pendingAcksMap.contains(1L, 1L));
        assertFalse(pendingAcksMap.contains(1L, 2L));
        assertFalse(pendingAcksMap.contains(2L, 1L));
        assertTrue(pendingAcksMap.contains(2L, 2L));
        assertTrue(pendingAcksMap.contains(3L, 1L));
        assertEquals(pendingAcksMap.size(), 2);
    }

    @Test
    public void addPendingAckIfAllowed_InvokesAddHandler() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap.PendingAcksAddHandler addHandler = mock(PendingAcksMap.PendingAcksAddHandler.class);
        when(addHandler.handleAdding(any(), anyLong(), anyLong(), anyInt())).thenReturn(true);
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> addHandler, () -> null);

        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);

        verify(addHandler).handleAdding(consumer, 1L, 1L, 123);
    }

    @Test
    public void remove_InvokesRemoveHandler() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap.PendingAcksRemoveHandler removeHandler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> removeHandler);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);

        pendingAcksMap.remove(1L, 1L);

        verify(removeHandler).handleRemoving(consumer, 1L, 1L, 123, false);
    }

    @Test
    public void removeAllUpTo_InvokesRemoveHandlerForEachEntry() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap.PendingAcksRemoveHandler removeHandler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> removeHandler);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);
        pendingAcksMap.addPendingAckIfAllowed(2L, 1L, 1, 125);

        pendingAcksMap.removeAllUpTo(1L, 2L, (ledgerId, entryId, batchSize, stickyKeyHash) -> {
        });

        verify(removeHandler).handleRemoving(consumer, 1L, 1L, 123, false);
        verify(removeHandler).handleRemoving(consumer, 1L, 2L, 124, false);
        verify(removeHandler, never()).handleRemoving(consumer, 2L, 1L, 125, false);
    }

    @Test
    public void removeAllUpTo_NotifiesOnceWhenTheCallbackRemovesTheCurrentEntry() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap.PendingAcksRemoveHandler removeHandler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> removeHandler);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);

        pendingAcksMap.removeAllUpTo(1L, 2L, (ledgerId, entryId, remainingUnacked, stickyKeyHash) -> {
            if (entryId == 1L) {
                assertTrue(pendingAcksMap.remove(ledgerId, entryId));
            }
        });

        assertEquals(pendingAcksMap.size(), 0L);
        var order = inOrder(removeHandler);
        order.verify(removeHandler).startBatch();
        order.verify(removeHandler).handleRemoving(consumer, 1L, 1L, 123, false);
        order.verify(removeHandler).handleRemoving(consumer, 1L, 2L, 124, false);
        order.verify(removeHandler).endBatch();
        verifyNoMoreInteractions(removeHandler);
    }

    @Test
    public void removeAllUpTo_DoesNotNotifyForAnEntryRetainedAfterCallbackFailure() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap.PendingAcksRemoveHandler removeHandler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> removeHandler);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);

        assertThrows(IllegalStateException.class, () -> pendingAcksMap.removeAllUpTo(1L, 1L,
                (ledgerId, entryId, remainingUnacked, stickyKeyHash) -> {
                    throw new IllegalStateException("failing callback");
                }));

        assertEquals(pendingAcksMap.size(), 1L);
        assertTrue(pendingAcksMap.contains(1L, 1L));
        verify(removeHandler).startBatch();
        verify(removeHandler).endBatch();
        verifyNoMoreInteractions(removeHandler);
    }

    @Test
    public void removeAllUpTo_RetainsTheCurrentEntryWhenTheHandlerThrows() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap.PendingAcksRemoveHandler removeHandler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> removeHandler);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        doThrow(new IllegalStateException("failing handler")).when(removeHandler)
                .handleRemoving(consumer, 1L, 1L, 123, false);

        assertThrows(IllegalStateException.class, () -> pendingAcksMap.removeAllUpTo(1L, 1L, null));

        assertEquals(pendingAcksMap.size(), 1L);
        assertTrue(pendingAcksMap.contains(1L, 1L));
        verify(removeHandler).endBatch();
    }

    @Test
    public void removeAllUpTo_DoesNotNotifyTwiceWhenTheCallbackClearsTheMap() {
        verifyNestedDrain(false);
    }

    @Test
    public void removeAllUpTo_DoesNotNotifyTwiceWhenTheCallbackClosesTheMap() {
        verifyNestedDrain(true);
    }

    private void verifyNestedDrain(boolean close) {
        Consumer owner = createMockConsumer("consumer1");
        var handler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        var map = new PendingAcksMap(owner, () -> null, () -> handler);
        assertTrue(map.addPendingAckIfAllowed(1L, 1L, 1, 123));
        assertTrue(map.addPendingAckIfAllowed(2L, 2L, 1, 124));
        List<Long> drained = new ArrayList<>();
        map.removeAllUpTo(2L, 2L, (ledger, entry, count, hash) -> {
            PendingAcksMap.PendingAcksConsumer record = (l, e, n, h) -> drained.add(e);
            if (close) {
                map.forEachAndClose(record);
            } else {
                map.forEachAndClear(record);
            }
        });

        assertEquals(drained, List.of(1L, 2L));
        verify(handler).handleRemoving(owner, 1L, 1L, 123, close);
        verify(handler).handleRemoving(owner, 2L, 2L, 124, close);
        assertFalse(map.contains(1L, 1L));
        assertFalse(map.contains(2L, 2L));
        assertEquals(map.size(), 0L);
    }

    @Test
    public void removeAllUpTo_ReportsOnlyLiveEntriesAfterTheCallbackClearsAndRefillsTheLedger() {
        Consumer owner = createMockConsumer("consumer1");
        var handler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        var map = new PendingAcksMap(owner, () -> null, () -> handler);
        assertTrue(map.addPendingAckIfAllowed(1L, 1L, 1, 123));
        List<Long> visited = new ArrayList<>();
        map.removeAllUpTo(1L, 2L, (ledger, entry, count, hash) -> {
            visited.add(entry);
            if (entry == 1L) {
                map.forEachAndClear((l, e, n, h) -> assertEquals(e, 1L));
                assertTrue(map.addPendingAckIfAllowed(1L, 2L, 1, 124));
                assertTrue(map.addPendingAckIfAllowed(1L, 3L, 1, 125));
            }
        });

        assertEquals(visited, List.of(1L, 2L));
        verify(handler).handleRemoving(owner, 1L, 1L, 123, false);
        verify(handler).handleRemoving(owner, 1L, 2L, 124, false);
        verify(handler, never()).handleRemoving(owner, 1L, 3L, 125, false);
        assertEquals(map.size(), 1L);
        assertTrue(map.contains(1L, 3L));
    }

    @Test
    public void removeAllUpTo_PreservesTheNextLedgerRefilledAfterANestedClear() {
        Consumer owner = createMockConsumer("consumer1");
        var handler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        var map = new PendingAcksMap(owner, () -> null, () -> handler);
        assertTrue(map.addPendingAckIfAllowed(1L, 1L, 1, 123));
        assertTrue(map.addPendingAckIfAllowed(2L, 1L, 1, 124));

        map.removeAllUpTo(2L, 1L, (ledger, entry, count, hash) -> {
            assertEquals(ledger, 1L);
            map.forEachAndClear((l, e, n, h) -> assertEquals(e, 1L));
            assertTrue(map.addPendingAckIfAllowed(2L, 2L, 1, 125));
        });

        verify(handler).handleRemoving(owner, 1L, 1L, 123, false);
        verify(handler).handleRemoving(owner, 2L, 1L, 124, false);
        verify(handler, never()).handleRemoving(owner, 2L, 2L, 125, false);
        assertEquals(map.size(), 1L);
        assertTrue(map.contains(2L, 2L));
    }

    @Test
    public void removeAllUpTo_NotifiesWithTheHashOfTheEntryReplacedByTheCallback() {
        Consumer owner = createMockConsumer("consumer1");
        var handler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        var map = new PendingAcksMap(owner, () -> null, () -> handler);
        assertTrue(map.addPendingAckIfAllowed(1L, 1L, 1, 123));

        map.removeAllUpTo(1L, 1L, (ledger, entry, count, hash) -> {
            assertEquals(hash, 123);
            assertTrue(map.addPendingAckIfAllowed(ledger, entry, count, 124));
        });

        verify(handler).handleRemoving(owner, 1L, 1L, 124, false);
        verify(handler, never()).handleRemoving(owner, 1L, 1L, 123, false);
        assertEquals(map.size(), 0L);
    }

    @Test
    public void removeAllUpToWithCallback_InvokesCallbackForEachRemovedEntry() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 3, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 5, 124);
        pendingAcksMap.addPendingAckIfAllowed(2L, 1L, 7, 125);

        List<int[]> callbackInvocations = new ArrayList<>();
        pendingAcksMap.removeAllUpTo(1L, 2L,
                (ledgerId, entryId, batchSize, stickyKeyHash) -> {
                    callbackInvocations.add(new int[]{(int) ledgerId, (int) entryId, batchSize, stickyKeyHash});
                });

        assertEquals(callbackInvocations.size(), 2);
        assertEquals(callbackInvocations.get(0), new int[]{1, 1, 3, 123});
        assertEquals(callbackInvocations.get(1), new int[]{1, 2, 5, 124});
        assertFalse(pendingAcksMap.contains(1L, 1L));
        assertFalse(pendingAcksMap.contains(1L, 2L));
        assertTrue(pendingAcksMap.contains(2L, 1L));
    }

    @Test
    public void size_ReturnsCorrectSize() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        assertEquals(pendingAcksMap.size(), 0);

        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);
        pendingAcksMap.addPendingAckIfAllowed(2L, 1L, 1, 125);

        assertEquals(pendingAcksMap.size(), 3);

        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 10, 123);
        pendingAcksMap.updateRemainingUnacked(1L, 1L, 2);

        assertEquals(pendingAcksMap.size(), 3);

        pendingAcksMap.remove(1L, 2L);

        assertEquals(pendingAcksMap.size(), 2);

        pendingAcksMap.removeAllUpTo(1L, 1L, (ledgerId, entryId, batchSize, stickyKeyHash) -> {
        });

        assertEquals(pendingAcksMap.size(), 1);

        assertFalse(pendingAcksMap.remove(2L, 1L, 10, 125));

        assertEquals(pendingAcksMap.size(), 1);

        assertTrue(pendingAcksMap.remove(2L, 1L, 1, 125));

        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void forEachAndClear_ProcessesAndClearsAllPendingAcks() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);

        List<Long> processedEntries = new ArrayList<>();
        pendingAcksMap.forEachAndClear((ledgerId, entryId, batchSize, stickyKeyHash) -> processedEntries.add(entryId));

        assertEquals(processedEntries, List.of(1L, 2L));
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void forEachAndClear_AllowsAddingAfterClear() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);

        pendingAcksMap.forEachAndClear((ledgerId, entryId, batchSize, stickyKeyHash) -> {});

        // Unlike forEachAndClose, forEachAndClear should allow new additions
        boolean result = pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);
        assertTrue(result);
        assertTrue(pendingAcksMap.contains(1L, 2L));
    }

    @Test
    public void forEachAndClear_InvokesRemoveHandler() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap.PendingAcksRemoveHandler removeHandler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> removeHandler);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, 124);

        pendingAcksMap.forEachAndClear((ledgerId, entryId, batchSize, stickyKeyHash) -> {});

        verify(removeHandler).startBatch();
        verify(removeHandler).handleRemoving(consumer, 1L, 1L, 123, false);
        verify(removeHandler).handleRemoving(consumer, 1L, 2L, 124, false);
        verify(removeHandler).endBatch();
    }

    @Test
    public void removeAndGetRemainingUnacked_RemovesAndReturnsEntry() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 5, 123);

        int result = pendingAcksMap.removeAndGetRemainingUnacked(1L, 1L);

        assertEquals(result, 5);
        assertFalse(pendingAcksMap.contains(1L, 1L));
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void removeAndGetRemainingUnacked_ReturnsNotFoundWhenNotFound() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);

        int result = pendingAcksMap.removeAndGetRemainingUnacked(1L, 1L);

        assertEquals(result, PendingAcksMap.PENDING_ACK_NOT_FOUND);
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void removeAndGetRemainingUnacked_InvokesRemoveHandler() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap.PendingAcksRemoveHandler removeHandler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> removeHandler);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 5, 123);

        pendingAcksMap.removeAndGetRemainingUnacked(1L, 1L);

        verify(removeHandler).handleRemoving(consumer, 1L, 1L, 123, false);
    }

    @Test
    public void getRemainingUnacked_ReturnsStoredCount() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 0, -1);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, Integer.MAX_VALUE, Integer.MIN_VALUE);

        assertEquals(pendingAcksMap.getRemainingUnacked(1L, 1L), 0);
        assertEquals(pendingAcksMap.getRemainingUnacked(1L, 2L), Integer.MAX_VALUE);
        assertEquals(pendingAcksMap.getRemainingUnacked(1L, 3L), PendingAcksMap.PENDING_ACK_NOT_FOUND);
    }

    @Test
    public void removeAndGetRemainingUnacked_RemovesAndInvokesRemoveHandler() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap.PendingAcksRemoveHandler removeHandler = mock(PendingAcksMap.PendingAcksRemoveHandler.class);
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> removeHandler);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 0, Integer.MIN_VALUE);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, Integer.MAX_VALUE, -1);

        assertEquals(pendingAcksMap.removeAndGetRemainingUnacked(1L, 1L), 0);
        assertEquals(pendingAcksMap.removeAndGetRemainingUnacked(1L, 2L), Integer.MAX_VALUE);
        assertEquals(pendingAcksMap.removeAndGetRemainingUnacked(1L, 3L), PendingAcksMap.PENDING_ACK_NOT_FOUND);

        verify(removeHandler).handleRemoving(consumer, 1L, 1L, Integer.MIN_VALUE, false);
        verify(removeHandler).handleRemoving(consumer, 1L, 2L, -1, false);
        verifyNoMoreInteractions(removeHandler);
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void packedPendingAckFields_RoundTripThroughPublicAccessors() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        int[][] values = new int[][] {
                {1, 123},
                {0, 0},
                {Integer.MAX_VALUE, Integer.MIN_VALUE},
                {2, Integer.MAX_VALUE},
                {42, -123456789}
        };

        for (int i = 0; i < values.length; i++) {
            pendingAcksMap.addPendingAckIfAllowed(10L + i, 100L + i, values[i][0], values[i][1]);
        }

        List<int[]> forEachValues = new ArrayList<>();
        pendingAcksMap.forEach((ledgerId, entryId, remainingUnacked, stickyKeyHash) ->
                forEachValues.add(new int[] {
                        (int) ledgerId, (int) entryId, remainingUnacked, stickyKeyHash
                }));
        assertEquals(forEachValues.size(), values.length);
        for (int i = 0; i < values.length; i++) {
            assertEquals(pendingAcksMap.getRemainingUnacked(10L + i, 100L + i), values[i][0]);
            assertEquals(forEachValues.get(i), new int[] {10 + i, 100 + i, values[i][0], values[i][1]});
        }

        for (int i = 0; i < values.length; i++) {
            assertEquals(pendingAcksMap.removeAndGetRemainingUnacked(10L + i, 100L + i), values[i][0]);
        }
        assertEquals(pendingAcksMap.size(), 0);
    }

    @Test
    public void updateRemainingUnacked_PreservesStickyKeyHash() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 10, Integer.MIN_VALUE);

        assertTrue(pendingAcksMap.updateRemainingUnacked(1L, 1L, 4));

        assertOnlyPendingAck(pendingAcksMap, 1L, 1L, 6, Integer.MIN_VALUE);
    }

    @Test
    public void updateRemainingUnacked_AllowsZeroRemainingUnacked() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, -1);

        assertTrue(pendingAcksMap.updateRemainingUnacked(1L, 1L, 1));

        assertEquals(pendingAcksMap.getRemainingUnacked(1L, 1L), 0);
        assertOnlyPendingAck(pendingAcksMap, 1L, 1L, 0, -1);
        assertEquals(pendingAcksMap.size(), 1);
    }

    @Test
    public void updateRemainingUnacked_DoesNotStoreNegativeRemainingUnacked() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, 1, 123);

        assertFalse(pendingAcksMap.updateRemainingUnacked(1L, 1L, 2));

        assertOnlyPendingAck(pendingAcksMap, 1L, 1L, 1, 123);
    }

    @Test
    public void removeAllUpTo_PreservesPackedFieldsInCallback() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, Integer.MAX_VALUE, Integer.MIN_VALUE);
        pendingAcksMap.addPendingAckIfAllowed(1L, 2L, 1, -1);
        pendingAcksMap.addPendingAckIfAllowed(2L, 1L, 2, Integer.MAX_VALUE);

        List<int[]> callbackInvocations = new ArrayList<>();
        pendingAcksMap.removeAllUpTo(1L, 2L, (ledgerId, entryId, remainingUnacked, stickyKeyHash) ->
                callbackInvocations.add(new int[] {
                        (int) ledgerId, (int) entryId, remainingUnacked, stickyKeyHash
                }));

        assertEquals(callbackInvocations.size(), 2);
        assertEquals(callbackInvocations.get(0), new int[] {1, 1, Integer.MAX_VALUE, Integer.MIN_VALUE});
        assertEquals(callbackInvocations.get(1), new int[] {1, 2, 1, -1});
        assertTrue(pendingAcksMap.contains(2L, 1L));
    }

    @Test
    public void removeWithValue_MatchesSignedPackedFields() {
        Consumer consumer = createMockConsumer("consumer1");
        PendingAcksMap pendingAcksMap = new PendingAcksMap(consumer, () -> null, () -> null);
        pendingAcksMap.addPendingAckIfAllowed(1L, 1L, Integer.MAX_VALUE, -1);

        assertFalse(pendingAcksMap.remove(1L, 1L, Integer.MAX_VALUE, 1));
        assertTrue(pendingAcksMap.remove(1L, 1L, Integer.MAX_VALUE, -1));
        assertFalse(pendingAcksMap.contains(1L, 1L));
    }

    private static void assertOnlyPendingAck(PendingAcksMap pendingAcksMap, long ledgerId, long entryId,
                                             int remainingUnacked, int stickyKeyHash) {
        List<long[]> pendingAcks = new ArrayList<>();
        pendingAcksMap.forEach((actualLedgerId, actualEntryId, actualRemainingUnacked, actualStickyKeyHash) ->
                pendingAcks.add(new long[] {
                        actualLedgerId, actualEntryId, actualRemainingUnacked, actualStickyKeyHash
                }));
        assertEquals(pendingAcks.size(), 1);
        assertEquals(pendingAcks.get(0), new long[] {ledgerId, entryId, remainingUnacked, stickyKeyHash});
    }
}
