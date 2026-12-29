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
package org.apache.pulsar.client.impl.v5;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.HashingScheme;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageRouter;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.RoundRobinPartitionMessageRouterImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.util.Murmur3_32Hash;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SegmentRouterTest {

    private static ActiveSegment seg(long id, int start, int end) {
        return new ActiveSegment(id, HashRange.of(start, end), "persistent://t/n/seg-" + id, null,
                List.of(), List.of());
    }

    /** Build a legacy segment (synthetic-layout entry wrapping an externally managed persistent:// topic). */
    private static ActiveSegment legacySeg(long id, int start, int end, String underlying) {
        return new ActiveSegment(id, HashRange.of(start, end), "segment://t/n/x/" + id, underlying,
                List.of(), List.of());
    }

    // --- route(key, ...) ---

    @Test
    public void testRouteByKeyLandsOnCorrectSegment() {
        SegmentRouter router = new SegmentRouter();
        // 4 equal segments covering 0x0000..0xFFFF.
        List<ActiveSegment> segments = List.of(
                seg(0, 0x0000, 0x3FFF),
                seg(1, 0x4000, 0x7FFF),
                seg(2, 0x8000, 0xBFFF),
                seg(3, 0xC000, 0xFFFF));

        // Route a handful of keys and verify each hash falls inside the assigned range.
        for (String key : new String[]{"a", "b", "c", "d", "e", "f", "g", "order-42", "customer-99"}) {
            long id = router.route(key, segments);
            ActiveSegment picked = segments.stream()
                    .filter(s -> s.segmentId() == id)
                    .findFirst().orElseThrow();
            int hash = SegmentRouter.hash(key);
            assertTrue(picked.hashRange().contains(hash),
                    "key=" + key + " hash=" + hash + " picked=" + picked);
        }
    }

    @Test
    public void testRouteByKeyIsDeterministic() {
        SegmentRouter router = new SegmentRouter();
        List<ActiveSegment> segments = List.of(
                seg(0, 0x0000, 0x7FFF),
                seg(1, 0x8000, 0xFFFF));
        long first = router.route("stable-key", segments);
        for (int i = 0; i < 20; i++) {
            assertEquals(router.route("stable-key", segments), first);
        }
    }

    @Test
    public void testRouteWithSingleSegmentAlwaysReturnsThatSegment() {
        SegmentRouter router = new SegmentRouter();
        List<ActiveSegment> segments = List.of(seg(0, 0x0000, 0xFFFF));
        for (String key : new String[]{"a", "b", "zzzzzz", ""}) {
            assertEquals(router.route(key, segments), 0L);
        }
    }

    @Test
    public void testRouteWithEmptyListThrows() {
        SegmentRouter router = new SegmentRouter();
        assertThrows(IllegalStateException.class, () -> router.route("k", List.of()));
    }

    @Test
    public void testRouteWithIncompleteCoverageThrowsForUncoveredHash() {
        // Only segments covering the first half of the hash space. Find a key whose hash
        // lands in the uncovered half and verify the router throws.
        SegmentRouter router = new SegmentRouter();
        List<ActiveSegment> segments = List.of(seg(0, 0x0000, 0x7FFF));
        String uncoveredKey = findKeyInRange(0x8000, 0xFFFF);
        assertThrows(IllegalStateException.class,
                () -> router.route(uncoveredKey, segments));
    }

    // --- routeRoundRobin ---

    @Test
    public void testRoundRobinCyclesThroughSegments() {
        SegmentRouter router = new SegmentRouter();
        List<ActiveSegment> segments = List.of(seg(0, 0, 0x3FFF), seg(1, 0x4000, 0x7FFF),
                seg(2, 0x8000, 0xBFFF));
        long first = router.routeRoundRobin(segments);
        long second = router.routeRoundRobin(segments);
        long third = router.routeRoundRobin(segments);
        long fourth = router.routeRoundRobin(segments);

        // Three distinct segments across three consecutive calls; fourth wraps to `first`.
        Set<Long> distinct = new HashSet<>();
        distinct.add(first);
        distinct.add(second);
        distinct.add(third);
        assertEquals(distinct.size(), 3, "round-robin must visit every segment once per cycle");
        assertEquals(fourth, first, "fourth call wraps back to the first segment");
    }

    @Test
    public void testRoundRobinWithEmptyListThrows() {
        SegmentRouter router = new SegmentRouter();
        assertThrows(IllegalStateException.class, () -> router.routeRoundRobin(List.of()));
    }

    // --- routeSequenceId ---

    @Test
    public void testSequenceIdMovesOnlyToSuccessorsOfItsSegment() {
        SegmentRouter router = new SegmentRouter();
        List<ActiveSegment> before = List.of(seg(1, 0x0000, 0x7FFF), seg(2, 0x8000, 0xFFFF));
        List<ActiveSegment> afterSplit =
                List.of(seg(3, 0x0000, 0x3FFF), seg(4, 0x4000, 0x7FFF), seg(2, 0x8000, 0xFFFF));
        for (long id = 0; id < 100; id++) {
            long segment = router.routeSequenceId(id, before);
            assertEquals(router.routeSequenceId(id, before), segment);
            long successor = router.routeSequenceId(id, afterSplit);
            assertEquals(successor == 2, segment == 2, "ID " + id + " moved to segment " + successor);
        }
    }

    @Test
    public void testSequenceIdIsRoutedRoundRobinOnARegularTopic() {
        SegmentRouter router = new SegmentRouter();
        List<ActiveSegment> segments = legacySegments(4);
        for (long call = 0; call < 8; call++) {
            // The same ID each time.
            assertEquals(router.routeSequenceId(7, segments), call % 4);
        }
    }

    // --- mod-N routing for synthetic layouts (all legacy segments) ---

    @DataProvider
    public Object[][] legacyRoutingModes() {
        // Partition counts: not only a power of two. For those, clearing the sign bit of the hash does
        // not change the partition, so they cannot tell a masked hash from a raw String.hashCode()
        return new Object[][] {
                {3, HashingScheme.Murmur3_32Hash},
                {4, HashingScheme.Murmur3_32Hash},
                {3, HashingScheme.JavaStringHash},
                {4, HashingScheme.JavaStringHash},
        };
    }

    @Test(dataProvider = "legacyRoutingModes")
    public void testAllLegacySegmentsRouteLikeV4Producer(int n, HashingScheme hashingScheme) {
        // Synthetic layout for an n-partition regular topic: n legacy segments
        // with segment_id == partition_index. Routing must match the partition a v4 producer
        // with that hashing scheme picks for the same key.
        SegmentRouter router = new SegmentRouter(hashingScheme);
        List<ActiveSegment> segments = legacySegments(n);
        ProducerConfigurationData v4Conf = new ProducerConfigurationData();
        MessageRouter v4Router = new RoundRobinPartitionMessageRouterImpl(hashingScheme, 0,
                v4Conf.isBatchingEnabled(),
                TimeUnit.MICROSECONDS.toMillis(v4Conf.batchingPartitionSwitchFrequencyIntervalMicros()));

        // For a synthetic layout, the router must NOT use hash ranges — it must do
        // mod-N over segment_id, exactly as v4 does. "customer-1" has a negative String.hashCode().
        List<String> keys = new ArrayList<>(List.of("a", "customer-1", "customer-2", "order-99", "",
                "cl\u00e9-\u00e9", "\u8ba2\u5355-1", "\uD83D\uDE00"));
        for (int i = 0; i < 100; i++) {
            keys.add("k-" + i);
        }
        for (String key : keys) {
            Message<byte[]> v4Message = MessageImpl.create(new MessageMetadata().setPartitionKey(key),
                    ByteBuffer.allocate(0), Schema.BYTES, "persistent://t/n/x");
            int expected = v4Router.choosePartition(v4Message, () -> n);
            assertEquals(router.route(key, segments), expected,
                    "key=" + key + " expected v4 partition " + expected);
        }
    }

    @Test(dataProvider = "partitionCounts")
    public void testLegacyRoutingDefaultsToMurmur3(int n) {
        // A router that is not told otherwise keeps the partition that released V5 producers picked
        // for a key: signSafeMod(murmurHash3_32(key), n)
        SegmentRouter router = new SegmentRouter();
        List<ActiveSegment> segments = legacySegments(n);
        for (int i = 0; i < 100; i++) {
            String key = "k-" + i;
            int hash = Murmur3_32Hash.getInstance().makeHash(key.getBytes(StandardCharsets.UTF_8));
            assertEquals(router.route(key, segments), hash % n, "key=" + key);
        }
    }

    @DataProvider
    public Object[][] partitionCounts() {
        return new Object[][] {{3}, {4}};
    }

    @Test
    public void testOptInSelectsTheDefaultHashOfV4Producers() {
        // The two hashes disagree on the partition of "a" in a 4-partition topic: a V5 producer has to
        // opt in to get the partition that a v4 producer with its default configuration picks.
        assertEquals(new ProducerConfigurationData().getHashingScheme(), HashingScheme.JavaStringHash);
        List<ActiveSegment> segments = legacySegments(4);
        assertEquals(new SegmentRouter().route("a", segments), 2L);
        assertEquals(new SegmentRouter(HashingScheme.Murmur3_32Hash).route("a", segments), 2L);
        assertEquals(new SegmentRouter(HashingScheme.JavaStringHash).route("a", segments), 1L);
    }

    private static List<ActiveSegment> legacySegments(int n) {
        List<ActiveSegment> segments = new ArrayList<>();
        for (int partition = 0; partition < n; partition++) {
            segments.add(legacySeg(partition, partition * 0x10000 / n, (partition + 1) * 0x10000 / n - 1,
                    "persistent://t/n/x-partition-" + partition));
        }
        return segments;
    }

    @Test
    public void testMixedLegacyAndRegularStillUsesHashRouting() {
        // After migration, the DAG has sealed legacy parents + active range-based children.
        // Routing on the active set is range-based — the all-legacy special-case only
        // triggers when *every* active segment is a legacy segment.
        SegmentRouter router = new SegmentRouter();
        List<ActiveSegment> mixed = List.of(
                legacySeg(0, 0x0000, 0x7FFF, "persistent://t/n/x-partition-0"),
                seg(1, 0x8000, 0xFFFF));

        // pick a key whose hash falls in the range owned by the *regular* segment;
        // it must land there, not on segment_id=mod.
        String regularKey = findKeyInRange(0x8000, 0xFFFF);
        assertEquals(router.route(regularKey, mixed), 1L);
    }

    @Test
    public void testAllLegacyRoutingIsDeterministic() {
        SegmentRouter router = new SegmentRouter();
        List<ActiveSegment> segments = List.of(
                legacySeg(0, 0x0000, 0x7FFF, "persistent://t/n/x-partition-0"),
                legacySeg(1, 0x8000, 0xFFFF, "persistent://t/n/x-partition-1"));
        long first = router.route("stable", segments);
        for (int i = 0; i < 20; i++) {
            assertEquals(router.route("stable", segments), first);
        }
    }

    // --- hash ---

    @Test
    public void testHashIsWithin16BitSpace() {
        // Every hash must fit in the 16-bit hash space [0, 0xFFFF].
        for (int i = 0; i < 1000; i++) {
            int h = SegmentRouter.hash("key-" + i);
            assertTrue(h >= 0 && h <= 0xFFFF, "hash out of 16-bit space: " + h);
        }
    }

    @Test
    public void testHashIsDeterministic() {
        assertEquals(SegmentRouter.hash("deterministic-key"),
                SegmentRouter.hash("deterministic-key"));
        assertEquals(SegmentRouter.hash(""), SegmentRouter.hash(""));
    }

    @Test
    public void testHashStringAndBytesAgree() {
        String key = "some-key";
        int fromString = SegmentRouter.hash(key);
        int fromBytes = SegmentRouter.hash(key.getBytes(StandardCharsets.UTF_8));
        assertEquals(fromString, fromBytes);
    }

    @Test
    public void testMurmurDecouplesIntoSegmentAndBucketHash() {
        // One Murmur3 hash splits into two independent 16-bit halves: high → segment, low → bucket.
        for (String key : new String[]{"a", "order-42", "customer-99", ""}) {
            int m = SegmentRouter.murmur(key.getBytes(StandardCharsets.UTF_8));
            int seg = SegmentRouter.segmentHash(m);
            int bucket = SegmentRouter.entryBucketHash(m);
            // Both halves are 16-bit.
            assertTrue(seg >= 0 && seg <= 0xFFFF, "segmentHash out of 16-bit range: " + seg);
            assertTrue(bucket >= 0 && bucket <= 0xFFFF, "entryBucketHash out of 16-bit range: " + bucket);
            // They are exactly the high and low halves of the same hash.
            assertEquals(seg, (m >>> 16) & 0xFFFF);
            assertEquals(bucket, m & 0xFFFF);
            // The hash(key) convenience agrees with the decoupled segment hash.
            assertEquals(SegmentRouter.hash(key), seg);
        }
    }

    // --- helpers ---

    /**
     * Find any key whose hash lands in [start, end].
     */
    private static String findKeyInRange(int start, int end) {
        for (int i = 0; i < 100_000; i++) {
            String k = "probe-" + i;
            int h = SegmentRouter.hash(k);
            if (h >= start && h <= end) {
                return k;
            }
        }
        throw new AssertionError("Failed to find a key hashing into [" + start + ", " + end + "]");
    }
}
