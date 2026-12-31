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
package org.apache.pulsar.broker.service.persistent;

import static org.apache.pulsar.broker.service.StickyKeyConsumerSelector.STICKY_KEY_HASH_NOT_SET;
import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertEqualsNoOrder;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.NavigableMap;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class MessageRedeliveryControllerTest {
    private static final List<Long> HASHES = List.of(1L, 2L, 3L);

    @DataProvider(name = "allowOutOfOrderDelivery")
    public Object[][] dataProvider() {
        return new Object[][] { { true }, { false } };
    }

    @Test(dataProvider = "allowOutOfOrderDelivery")
    public void testReplayLongEntryIds(boolean allowOutOfOrderDelivery) {
        MessageRedeliveryController controller = new MessageRedeliveryController(allowOutOfOrderDelivery);
        long boundary = 1L << 32;
        controller.add(2, 0);
        controller.add(1, Long.MAX_VALUE);
        controller.add(1, boundary);
        controller.add(1, boundary - 1);
        controller.add(1, 0);

        assertThat(controller.getFirstPositionInReplay()).contains(PositionFactory.create(1, 0));
        assertThat(controller.getMessagesToReplayNow(3, position -> true)).containsExactly(
                PositionFactory.create(1, 0), PositionFactory.create(1, boundary - 1),
                PositionFactory.create(1, boundary));
        assertThat(controller.getMessagesToReplayNow(2, position -> position.getEntryId() >= boundary))
                .containsExactly(PositionFactory.create(1, boundary), PositionFactory.create(1, Long.MAX_VALUE));

        controller.remove(1, 0);
        controller.remove(1, boundary - 1);
        controller.remove(1, boundary);
        assertThat(controller.getFirstPositionInReplay()).contains(PositionFactory.create(1, Long.MAX_VALUE));
        controller.remove(1, Long.MAX_VALUE);
        assertThat(controller.getMessagesToReplayNow(10, position -> true))
                .containsExactly(PositionFactory.create(2, 0));
    }

    @Test(dataProvider = "allowOutOfOrderDelivery")
    public void testRemoveAllUpToLongEntryIds(boolean allowOutOfOrderDelivery) {
        MessageRedeliveryController controller = new MessageRedeliveryController(allowOutOfOrderDelivery);
        long boundary = 1L << 32;
        controller.add(1, Long.MAX_VALUE, 100);
        controller.add(2, 0, 100);
        controller.add(2, boundary - 1, 100);
        controller.add(2, boundary, 200);
        controller.add(2, boundary + 5, 300);
        controller.add(2, Long.MAX_VALUE, 300);
        controller.add(3, 0, 400);

        controller.removeAllUpTo(2, -1);
        assertThat(controller.getHash(1, Long.MAX_VALUE)).isNull();
        assertThat(controller.getFirstPositionInReplay()).contains(PositionFactory.create(2, 0));
        assertThat(controller.containsStickyKeyHash(100)).isEqualTo(!allowOutOfOrderDelivery);

        controller.removeAllUpTo(2, boundary);
        assertThat(controller.getMessagesToReplayNow(10, position -> true)).containsExactly(
                PositionFactory.create(2, boundary + 5), PositionFactory.create(2, Long.MAX_VALUE),
                PositionFactory.create(3, 0));
        assertThat(controller.getHash(2, boundary - 1)).isNull();
        assertThat(controller.getHash(2, boundary)).isNull();
        assertThat(controller.containsStickyKeyHash(100)).isFalse();
        assertThat(controller.containsStickyKeyHash(200)).isFalse();
        assertThat(controller.containsStickyKeyHash(300)).isEqualTo(!allowOutOfOrderDelivery);

        controller.removeAllUpTo(2, Long.MAX_VALUE);
        assertThat(controller.getMessagesToReplayNow(10, position -> true))
                .containsExactly(PositionFactory.create(3, 0));
        assertThat(controller.getHash(2, boundary + 5)).isNull();
        assertThat(controller.getHash(2, Long.MAX_VALUE)).isNull();
        assertThat(controller.containsStickyKeyHash(300)).isFalse();
        assertThat(controller.getHash(3, 0)).isEqualTo(400L);

        controller.removeAllUpTo(3, 0);
        controller.add(Long.MAX_VALUE, Long.MAX_VALUE, 500);
        controller.removeAllUpTo(Long.MAX_VALUE, Long.MAX_VALUE);
        assertThat(controller.isEmpty()).isTrue();
        assertThat(controller.getHash(Long.MAX_VALUE, Long.MAX_VALUE)).isNull();
        assertThat(controller.containsStickyKeyHash(500)).isFalse();
    }

    @Test(dataProvider = "allowOutOfOrderDelivery", timeOut = 10000)
    public void testAddAndRemove(boolean allowOutOfOrderDelivery) {
        MessageRedeliveryController controller = new MessageRedeliveryController(allowOutOfOrderDelivery);

        assertEquals(controller.isPositionToStickyKeyHashInitialized(), !allowOutOfOrderDelivery);
        assertTrue(controller.isEmpty());
        assertEquals(controller.size(), 0);

        controller.add(1, 1);
        controller.add(1, 2);

        assertFalse(controller.isEmpty());
        assertEquals(controller.size(), 2);
        assertTrue(controller.contains(1, 1));
        assertTrue(controller.contains(1, 2));
        assertFalse(controller.contains(1, 3));
        assertNull(controller.getHash(1, 1));
        assertNull(controller.getHash(1, 2));
        assertEquals(controller.isPositionToStickyKeyHashInitialized(), !allowOutOfOrderDelivery);

        controller.remove(1, 1);
        controller.remove(1, 2);

        assertTrue(controller.isEmpty());
        assertEquals(controller.size(), 0);
        assertFalse(controller.contains(1, 1));

        controller.add(2, 1, 100);
        controller.add(2, 2, 101);
        controller.add(2, 3, 101);

        assertFalse(controller.isEmpty());
        assertEquals(controller.size(), 3);
        assertTrue(controller.isPositionToStickyKeyHashInitialized());
        assertEquals(controller.getHash(2, 1), Long.valueOf(100));
        assertEquals(controller.getHash(2, 2), Long.valueOf(101));
        assertEquals(controller.getHash(2, 3), Long.valueOf(101));
        if (!allowOutOfOrderDelivery) {
            assertTrue(controller.containsStickyKeyHash(100));
            assertTrue(controller.containsStickyKeyHash(101));
        }

        controller.remove(2, 1);
        controller.remove(2, 2);

        assertEquals(controller.size(), 1);
        assertNull(controller.getHash(2, 1));
        assertNull(controller.getHash(2, 2));
        assertEquals(controller.getHash(2, 3), Long.valueOf(101));
        if (!allowOutOfOrderDelivery) {
            assertFalse(controller.containsStickyKeyHash(100));
            assertTrue(controller.containsStickyKeyHash(101));
        }

        controller.clear();
        assertTrue(controller.isEmpty());
        assertEquals(controller.size(), 0);
        assertFalse(controller.contains(2, 3));
        assertNull(controller.getHash(2, 3));
        if (!allowOutOfOrderDelivery) {
            assertFalse(controller.containsStickyKeyHash(101));
        }

        controller.add(2, 2, 201);
        controller.add(1, 3, 100);
        controller.add(3, 1, 300);
        controller.add(2, 1, 200);
        controller.add(3, 2, 301);
        controller.add(1, 2, 101);
        controller.add(1, 1, 100);

        controller.removeAllUpTo(1, 3);
        assertEquals(controller.size(), 4);
        assertNull(controller.getHash(1, 1));
        assertNull(controller.getHash(1, 2));
        assertNull(controller.getHash(1, 3));
        assertEquals(controller.getHash(2, 1), Long.valueOf(200));
        assertEquals(controller.getHash(2, 2), Long.valueOf(201));
        assertEquals(controller.getHash(3, 1), Long.valueOf(300));
        assertEquals(controller.getHash(3, 2), Long.valueOf(301));
        if (!allowOutOfOrderDelivery) {
            assertFalse(controller.containsStickyKeyHash(100));
            assertFalse(controller.containsStickyKeyHash(101));
            assertTrue(controller.containsStickyKeyHash(200));
            assertTrue(controller.containsStickyKeyHash(201));
            assertTrue(controller.containsStickyKeyHash(300));
            assertTrue(controller.containsStickyKeyHash(301));
        }

        controller.removeAllUpTo(3, 1);
        assertEquals(controller.size(), 1);
        assertNull(controller.getHash(2, 1));
        assertNull(controller.getHash(2, 2));
        assertNull(controller.getHash(3, 1));
        assertEquals(controller.getHash(3, 2), Long.valueOf(301));
        if (!allowOutOfOrderDelivery) {
            assertFalse(controller.containsStickyKeyHash(200));
            assertFalse(controller.containsStickyKeyHash(201));
            assertFalse(controller.containsStickyKeyHash(300));
            assertTrue(controller.containsStickyKeyHash(301));
        }

        controller.removeAllUpTo(5, 10);
        assertTrue(controller.isEmpty());
        assertEquals(controller.size(), 0);
        assertNull(controller.getHash(3, 2));
        if (!allowOutOfOrderDelivery) {
            assertFalse(controller.containsStickyKeyHash(301));
        }
    }

    @Test(dataProvider = "allowOutOfOrderDelivery", timeOut = 10000)
    public void testRemoveAllUpToASparsePrefixRemovesItsHashes(boolean allowOutOfOrderDelivery) {
        MessageRedeliveryController controller = new MessageRedeliveryController(allowOutOfOrderDelivery);
        // a gap between the positions removed and the one kept, in the same ledger
        controller.add(1, 5, 100);
        controller.add(1, 100, 200);

        controller.removeAllUpTo(1, 10);

        assertEquals(controller.size(), 1);
        assertNull(controller.getHash(1, 5));
        assertEquals(controller.getHash(1, 100), Long.valueOf(200));
        assertFalse(controller.containsStickyKeyHash(100));
        if (!allowOutOfOrderDelivery) {
            assertTrue(controller.containsStickyKeyHash(200));
        }
    }

    @Test(timeOut = 10000)
    public void testOutOfOrderSentinelHashDoesNotInitializePositionHashMap() {
        MessageRedeliveryController controller = new MessageRedeliveryController(true);

        controller.add(1, 1, STICKY_KEY_HASH_NOT_SET);

        assertFalse(controller.isPositionToStickyKeyHashInitialized());
        assertEquals(controller.size(), 1);
        assertNull(controller.getHash(1, 1));

        controller.removeAllUpTo(1, 1);
        assertTrue(controller.isEmpty());
        assertFalse(controller.isPositionToStickyKeyHashInitialized());
    }

    @Test(dataProvider = "allowOutOfOrderDelivery", timeOut = 10000)
    public void testContainsStickyKeyHash(boolean allowOutOfOrderDelivery) throws Exception {
        MessageRedeliveryController controller = new MessageRedeliveryController(allowOutOfOrderDelivery);
        controller.add(1, 1, 100);
        controller.add(1, 2, 101);
        controller.add(1, 3, 102);
        controller.add(2, 2, 103);
        controller.add(2, 1, 104);

        if (allowOutOfOrderDelivery) {
            assertFalse(controller.containsStickyKeyHash(100));
            assertFalse(controller.containsStickyKeyHash(101));
            assertFalse(controller.containsStickyKeyHash(104));
        } else {
            assertTrue(controller.containsStickyKeyHash(100));
            assertTrue(controller.containsStickyKeyHash(101));
            assertTrue(controller.containsStickyKeyHash(104));
        }

        assertFalse(controller.containsStickyKeyHash(99));
        assertFalse(controller.containsStickyKeyHash(105));
        assertFalse(controller.containsStickyKeyHash(106));
    }

    @Test(dataProvider = "allowOutOfOrderDelivery", timeOut = 10000)
    public void testGetMessagesToReplayNow(boolean allowOutOfOrderDelivery) throws Exception {
        MessageRedeliveryController controller = new MessageRedeliveryController(allowOutOfOrderDelivery);
        controller.add(2, 2);
        controller.add(1, 3);
        controller.add(3, 1);
        controller.add(2, 1);
        controller.add(3, 2);
        controller.add(1, 2);
        controller.add(1, 1);

        if (allowOutOfOrderDelivery) {
            // The entries are sorted by ledger ID but not by entry ID
            Position[] actual1 = controller.getMessagesToReplayNow(3, item -> true).toArray(new Position[3]);
            Position[] expected1 = { PositionFactory.create(1, 1),
                    PositionFactory.create(1, 2), PositionFactory.create(1, 3) };
            assertEqualsNoOrder(actual1, expected1);
        } else {
            // The entries are completely sorted
            Set<Position> actual2 = controller.getMessagesToReplayNow(6, item -> true);
            Set<Position> expected2 = new TreeSet<>();
            expected2.add(PositionFactory.create(1, 1));
            expected2.add(PositionFactory.create(1, 2));
            expected2.add(PositionFactory.create(1, 3));
            expected2.add(PositionFactory.create(2, 1));
            expected2.add(PositionFactory.create(2, 2));
            expected2.add(PositionFactory.create(3, 1));
            assertEquals(actual2, expected2);
        }
    }

    @Test(dataProvider = "allowOutOfOrderDelivery")
    public void testInterleavedOperationsMatchSortedMap(boolean allowOutOfOrderDelivery) {
        long seed = 1L;
        Random random = new Random(seed);
        MessageRedeliveryController controller = new MessageRedeliveryController(allowOutOfOrderDelivery);
        // A null value denotes a queued position whose sticky key hash is still unknown.
        NavigableMap<Position, Long> model = new TreeMap<>();

        // A small pool makes duplicates and shared hashes frequent and lets us check removed positions too.
        List<Position> positions = new ArrayList<>();
        for (long ledgerId = 1; ledgerId <= 3; ledgerId++) {
            for (long entryId : new long[] {0, 1, 10, (1L << 32) - 1, 1L << 32, Long.MAX_VALUE}) {
                positions.add(PositionFactory.create(ledgerId, entryId));
            }
        }

        for (int step = 0; step < 3_000; step++) {
            Position position = positions.get(random.nextInt(positions.size()));
            long ledgerId = position.getLedgerId();
            long entryId = position.getEntryId();
            int operation = random.nextInt(100);
            try {
                if (operation < 45) {
                    // A delayed message can acquire a hash, but keep a known hash stable while queued.
                    long hash = model.computeIfAbsent(position, ignored -> HASHES.get(random.nextInt(HASHES.size())));
                    controller.add(ledgerId, entryId, hash);
                } else if (operation < 65) {
                    if (allowOutOfOrderDelivery && operation < 55) {
                        controller.add(ledgerId, entryId, STICKY_KEY_HASH_NOT_SET);
                    } else {
                        controller.add(ledgerId, entryId);
                    }
                    model.putIfAbsent(position, null);
                } else if (operation < 88) {
                    controller.remove(ledgerId, entryId);
                    model.remove(position);
                } else if (operation < 98) {
                    controller.removeAllUpTo(ledgerId, entryId);
                    model.headMap(position, true).clear();
                } else {
                    controller.clear();
                    model.clear();
                }

                int limit = 1 + random.nextInt(5);
                List<Long> permittedHashes = HASHES.subList(0, random.nextInt(HASHES.size() + 1));
                assertFilteredReplay(controller, model, limit, permittedHashes);
                assertRedeliveryState(controller, model, positions, allowOutOfOrderDelivery);
            } catch (AssertionError | RuntimeException error) {
                throw new AssertionError("seed=" + seed + ", step=" + step + ", allowOutOfOrderDelivery="
                        + allowOutOfOrderDelivery + ", position=" + position + ", model=" + model, error);
            }
        }
    }

    private static void assertRedeliveryState(MessageRedeliveryController controller,
                                              NavigableMap<Position, Long> model, List<Position> positions,
                                              boolean allowOutOfOrderDelivery) {
        assertThat(controller.size()).as("replay queue size").isEqualTo(model.size());
        assertThat(controller.isEmpty()).as("empty replay queue").isEqualTo(model.isEmpty());
        assertThat(controller.getFirstPositionInReplay().orElse(null))
                .as("first replay position").isEqualTo(model.isEmpty() ? null : model.firstKey());
        assertThat(controller.getMessagesToReplayNow(Integer.MAX_VALUE, ignored -> true))
                .as("all replay positions").containsExactlyElementsOf(model.keySet());
        for (Position position : positions) {
            assertThat(controller.contains(position.getLedgerId(), position.getEntryId()))
                    .as("membership of %s", position).isEqualTo(model.containsKey(position));
            assertThat(controller.getHash(position.getLedgerId(), position.getEntryId()))
                    .as("hash of %s", position).isEqualTo(model.get(position));
        }
        for (Long hash : HASHES) {
            assertThat(controller.containsStickyKeyHash(hash.intValue()))
                    .as("pending hash %s", hash).isEqualTo(!allowOutOfOrderDelivery && model.containsValue(hash));
        }
    }

    private static void assertFilteredReplay(MessageRedeliveryController controller,
                                             NavigableMap<Position, Long> model, int limit,
                                             List<Long> permittedHashes) {
        // Each permitted hash has one permit per read. Positions without a known hash bypass the permit check.
        Set<Long> expectedPermits = new HashSet<>(permittedHashes);
        List<Position> expectedVisits = new ArrayList<>();
        List<Position> expectedReplay = new ArrayList<>();
        for (var entry : model.entrySet()) {
            expectedVisits.add(entry.getKey());
            if (entry.getValue() == null || expectedPermits.remove(entry.getValue())) {
                expectedReplay.add(entry.getKey());
                if (expectedReplay.size() == limit) {
                    break;
                }
            }
        }

        Set<Long> permits = new HashSet<>(permittedHashes);
        List<Position> visits = new ArrayList<>();
        Set<Position> replay = controller.getMessagesToReplayNow(limit, position -> {
            visits.add(position);
            Long hash = controller.getHash(position.getLedgerId(), position.getEntryId());
            return hash == null || permits.remove(hash);
        });
        assertThat(visits).as("filter visits for limit %s and permitted hashes %s", limit, permittedHashes)
                .containsExactlyElementsOf(expectedVisits);
        assertThat(replay).as("replay for limit %s and permitted hashes %s", limit, permittedHashes)
                .containsExactlyElementsOf(expectedReplay);
    }
}
