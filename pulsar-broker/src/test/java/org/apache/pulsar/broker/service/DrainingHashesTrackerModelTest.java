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
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import com.google.common.collect.EvictingQueue;
import com.google.common.collect.HashMultiset;
import com.google.common.collect.Multiset;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.apache.pulsar.common.policies.data.DrainingHash;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.policies.data.stats.SubscriptionStatsImpl;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class DrainingHashesTrackerModelTest {
    private static final List<Integer> HASHES = List.of(1, 100, 200, 32768, 65535);

    @Test
    public void nestedBatchesCoalesceUnblocksAcrossHashes() {
        Consumer owner = createMockConsumer("owner");
        Consumer next = createMockConsumer("next");
        List<Integer> notifications = new ArrayList<>();
        DrainingHashesTracker tracker = new DrainingHashesTracker("dispatcher", notifications::add);
        for (int hash : new int[] {100, 100, 100, 200, 200}) {
            tracker.addEntry(owner, hash);
        }
        assertThat(tracker.shouldBlockStickyKeyHash(next, 100)).isTrue();
        assertThat(tracker.shouldBlockStickyKeyHash(next, 200)).isTrue();

        tracker.startBatch();
        tracker.reduceRefCount(owner, 100, false);
        tracker.startBatch();
        tracker.reduceRefCount(owner, 100, false);
        tracker.reduceRefCount(owner, 200, false);
        tracker.reduceRefCount(owner, 100, false);
        assertThat(tracker.getEntry(100)).isNull();
        assertThat(tracker.getEntry(200).getRefCount()).isOne();
        tracker.reduceRefCount(owner, 200, false);
        assertThat(notifications).isEmpty();
        tracker.endBatch();

        // Only the notification is deferred. Both hashes are already available to the new consumer.
        assertThat(notifications).isEmpty();
        assertThat(tracker.getEntry(200)).isNull();
        assertThat(tracker.shouldBlockStickyKeyHash(next, 100)).isFalse();
        assertThat(tracker.shouldBlockStickyKeyHash(next, 200)).isFalse();
        ConsumerStatsImpl stats = new ConsumerStatsImpl();
        tracker.updateConsumerStats(owner, stats);
        assertThat(stats.drainingHashes).isEmpty();
        assertThat(stats.drainingHashesCount).isZero();
        assertThat(stats.drainingHashesUnackedMessages).isZero();
        assertThat(stats.drainingHashesClearedTotal).isEqualTo(2);
        SubscriptionStatsImpl subscription = new SubscriptionStatsImpl();
        tracker.addToSubscriptionStats(owner, subscription);
        tracker.addToSubscriptionStats(next, subscription);
        assertThat(subscription.drainingHashesCount).isZero();
        assertThat(subscription.drainingHashesUnackedMessages).isZero();
        assertThat(subscription.drainingHashesClearedTotal).isEqualTo(2);

        tracker.endBatch();
        assertThat(notifications).containsExactly(-1);
        tracker.startBatch();
        tracker.endBatch();
        assertThat(notifications).containsExactly(-1);
    }

    @Test
    public void nestedConsumerClosePreservesPendingUnblockFromAck() {
        Consumer owner = createMockConsumer("owner");
        Consumer closing = createMockConsumer("closing");
        Consumer next = createMockConsumer("next");
        List<Integer> notifications = new ArrayList<>();
        DrainingHashesTracker tracker = new DrainingHashesTracker("dispatcher", notifications::add);
        tracker.addEntry(owner, 100);
        tracker.addEntry(closing, 200);
        assertThat(tracker.shouldBlockStickyKeyHash(next, 100)).isTrue();
        assertThat(tracker.shouldBlockStickyKeyHash(next, 200)).isTrue();

        tracker.startBatch();
        tracker.reduceRefCount(owner, 100, false);
        assertThat(tracker.getEntry(100)).isNull();
        assertThat(notifications).isEmpty();

        // Closing another consumer must preserve the notification already owed for hash 100.
        tracker.startBatch();
        tracker.reduceRefCount(closing, 200, true);
        tracker.endBatch();
        tracker.consumerRemoved(closing);
        assertThat(tracker.getEntry(200)).isNull();
        assertThat(notifications).isEmpty();

        tracker.endBatch();
        assertThat(notifications).containsExactly(-1);
    }

    @Test
    public void rejectedUpdatesPreserveDrainingReferences() {
        ConsumerModel owner = new ConsumerModel("owner");
        ConsumerModel next = new ConsumerModel("next");
        List<ConsumerModel> consumers = List.of(owner, next);
        List<Integer> notifications = new ArrayList<>();
        DrainingHashesTracker tracker = new DrainingHashesTracker("dispatcher", notifications::add);
        int hash = 100;
        tracker.addEntry(owner.consumer, hash);
        tracker.addEntry(owner.consumer, hash);
        assertThat(tracker.shouldBlockStickyKeyHash(next.consumer, hash)).isTrue();
        owner.pending.add(hash, 2);
        owner.attempts.add(hash);

        assertThatThrownBy(() -> tracker.addEntry(next.consumer, hash)).isInstanceOf(IllegalStateException.class);
        assertState(tracker, consumers);
        assertThatThrownBy(() -> tracker.reduceRefCount(next.consumer, hash, false))
                .isInstanceOf(IllegalStateException.class);
        assertState(tracker, consumers);

        tracker.reduceRefCount(owner.consumer, hash, false);
        assertThat(notifications).isEmpty();
        tracker.reduceRefCount(owner.consumer, hash, false);
        assertThat(notifications).containsExactly(hash);
    }

    @DataProvider
    public Object[][] seeds() {
        return new Object[][] {{1L}, {379L}};
    }

    @Test(dataProvider = "seeds")
    public void interleavedOperationsMatchReferenceModel(long seed) {
        int steps = 3_000;
        Random random = new Random(seed);
        List<ConsumerModel> consumers = List.of(new ConsumerModel("A"), new ConsumerModel("B"), new ConsumerModel("C"));
        List<Integer> notifications = new ArrayList<>();
        DrainingHashesTracker tracker = new DrainingHashesTracker("dispatcher", notifications::add);
        // Collect individual releases, then compare with the single notification due at the outer batch boundary.
        List<Integer> released = new ArrayList<>();
        EvictingQueue<String> history = EvictingQueue.create(12);
        int depth = 0;
        for (int step = 0; step < steps || depth > 0; step++) {
            int hash = HASHES.get(random.nextInt(HASHES.size()));
            ConsumerModel selected = consumers.get(random.nextInt(consumers.size()));
            ConsumerModel owner = ownerOf(consumers, hash);
            // All pending entries for a draining hash must come from the same consumer.
            ConsumerModel source = owner == null ? selected : owner;
            int roll = random.nextInt(100);
            boolean endBatch = step >= steps || (roll < 8 && depth > 0);
            String prefix = "step=" + step + " depth=" + depth + " ";
            try {
                if (endBatch) {
                    history.add(prefix + "endBatch()");
                    tracker.endBatch();
                    depth--;
                } else if (roll < 14 && depth < 3) {
                    history.add(prefix + "startBatch()");
                    tracker.startBatch();
                    depth++;
                } else if (roll == 14 && depth == 0) {
                    history.add(prefix + "clear()");
                    tracker.clear();
                    consumers.forEach(ConsumerModel::reset);
                } else if (roll < 18) {
                    history.add(prefix + "closeConsumer(" + selected.name + ") pending=" + selected.pending);
                    closeConsumer(tracker, consumers, selected);
                } else if (roll < 48) {
                    history.add(prefix + "addEntry(" + source.name + ", " + hash + ")");
                    source.pending.add(hash);
                    tracker.addEntry(source.consumer, hash);
                } else if (roll < 75) {
                    history.add(prefix + "shouldBlockStickyKeyHash(" + selected.name + ", " + hash
                            + ") owner=" + (owner == null ? "none" : owner.name));
                    boolean blocked = owner != null && owner != selected;
                    assertThat(tracker.shouldBlockStickyKeyHash(selected.consumer, hash)).isEqualTo(blocked);
                    if (blocked) {
                        owner.attempts.add(hash);
                    } else if (owner != null) {
                        // The original consumer reclaimed this hash with pending acks still outstanding.
                        owner.clearHash(hash);
                    }
                } else {
                    history.add(prefix + "ack(" + source.name + ", " + hash + ")");
                    tracker.reduceRefCount(source.consumer, hash, false);
                    if (source.acknowledge(hash)) {
                        released.add(hash);
                    }
                }

                assertState(tracker, consumers);
                if (depth > 0) {
                    assertThat(notifications).isEmpty();
                } else {
                    List<Integer> expected = endBatch && !released.isEmpty() ? List.of(-1) : released;
                    assertThat(notifications).containsExactlyElementsOf(expected);
                    notifications.clear();
                    released.clear();
                }
            } catch (AssertionError | RuntimeException error) {
                throw new AssertionError("seed=" + seed + ", step=" + step + ", released=" + released
                        + ", notifications=" + notifications + "\nRecent operations (depth before each step)\n"
                        + String.join("\n", history), error);
            }
        }
    }

    private static void closeConsumer(DrainingHashesTracker tracker, List<ConsumerModel> consumers,
                                      ConsumerModel closing) {
        tracker.startBatch();
        for (int hash : List.copyOf(closing.pending)) {
            tracker.reduceRefCount(closing.consumer, hash, true);
            closing.acknowledge(hash);
        }
        tracker.endBatch();
        // Check the cleared count before removal discards this consumer's stats.
        assertState(tracker, consumers);
        tracker.consumerRemoved(closing.consumer);
        closing.reset();
    }

    // Track just the pending acks for draining hashes. Reclaiming a hash ends tracking without acknowledging it.
    private static class ConsumerModel {
        final String name;
        final Consumer consumer;
        final Multiset<Integer> pending = HashMultiset.create();
        final Multiset<Integer> attempts = HashMultiset.create();
        // Reuse the target to check that clearing the tracker or removing a consumer resets stale stats.
        final ConsumerStatsImpl stats = new ConsumerStatsImpl();
        int cleared;

        ConsumerModel(String name) {
            this.name = name;
            consumer = createMockConsumer(name);
        }

        // Only the last pending ack for a previously blocked hash needs to wake up the dispatcher.
        boolean acknowledge(int hash) {
            if (!pending.remove(hash) || pending.contains(hash)) {
                return false;
            }
            boolean blocked = attempts.contains(hash);
            clearHash(hash);
            return blocked;
        }

        void clearHash(int hash) {
            pending.setCount(hash, 0);
            attempts.setCount(hash, 0);
            cleared++;
        }

        void reset() {
            pending.clear();
            attempts.clear();
            cleared = 0;
        }
    }

    private static ConsumerModel ownerOf(List<ConsumerModel> consumers, int hash) {
        for (ConsumerModel consumer : consumers) {
            if (consumer.pending.contains(hash)) {
                return consumer;
            }
        }
        return null;
    }

    private static void assertState(DrainingHashesTracker tracker, List<ConsumerModel> consumers) {
        for (int hash : HASHES) {
            ConsumerModel owner = ownerOf(consumers, hash);
            var entry = tracker.getEntry(hash);
            if (owner == null) {
                assertThat(entry).as("released hash %s", hash).isNull();
            } else {
                assertThat(entry).as("draining hash %s", hash).isNotNull();
                assertThat(entry.getConsumer()).as("owner of %s", hash).isSameAs(owner.consumer);
                assertThat(entry.getRefCount()).as("references to %s", hash).isEqualTo(owner.pending.count(hash));
                assertThat(entry.getBlockedCount()).as("blocked by %s", hash).isEqualTo(owner.attempts.count(hash));
            }
        }

        SubscriptionStatsImpl subscription = new SubscriptionStatsImpl();
        int count = 0;
        int unacked = 0;
        int cleared = 0;
        for (ConsumerModel model : consumers) {
            ConsumerStatsImpl stats = model.stats;
            tracker.updateConsumerStats(model.consumer, stats);
            assertThat(stats.drainingHashesCount).isEqualTo(model.pending.elementSet().size());
            assertThat(stats.drainingHashesUnackedMessages).isEqualTo(model.pending.size());
            assertThat(stats.drainingHashesClearedTotal).isEqualTo(model.cleared);
            assertThat(stats.drainingHashes).as("draining hashes of %s", model.consumer)
                    .extracting(DrainingHash::getHash, DrainingHash::getUnackMsgs, DrainingHash::getBlockedAttempts)
                    .containsExactlyInAnyOrderElementsOf(model.pending.elementSet().stream()
                            .map(hash -> tuple(hash, model.pending.count(hash), model.attempts.count(hash))).toList());

            tracker.addToSubscriptionStats(model.consumer, subscription);
            count += model.pending.elementSet().size();
            unacked += model.pending.size();
            cleared += model.cleared;
        }
        assertThat(subscription.drainingHashesCount).isEqualTo(count);
        assertThat(subscription.drainingHashesUnackedMessages).isEqualTo(unacked);
        assertThat(subscription.drainingHashesClearedTotal).isEqualTo(cleared);
    }
}
