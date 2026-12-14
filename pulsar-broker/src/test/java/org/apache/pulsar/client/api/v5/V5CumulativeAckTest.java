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
package org.apache.pulsar.client.api.v5;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.scalable.ScalableTopicHashing;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * Coverage for {@link StreamConsumer#acknowledgeCumulative(MessageId)} on a multi-segment
 * scalable topic.
 *
 * <p>Each message returned by a V5 stream consumer carries a position vector — a snapshot
 * of the latest delivered offset on every active segment as of that point in the stream.
 * Cumulative-acking a single {@link MessageId} must therefore advance the cursor on
 * <em>every</em> segment, not just the segment that produced this particular message.
 *
 * <p>We assert this end-to-end: produce N messages across multiple segments, drain them,
 * cumulative-ack the last received id, then attach a fresh consumer on the same
 * subscription. The fresh consumer must observe an empty backlog.
 */
public class V5CumulativeAckTest extends V5ClientBaseTest {

    @Test
    public void testCumulativeAckCoversAllSegments() throws Exception {
        String topic = newScalableTopic(4);
        String subscription = "cum-ack-sub";

        // Subscribe before producing so the subscription cursor exists at the start of
        // every segment — an EARLIEST consumer would also work, but this keeps the test
        // unambiguous.
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(topic)
                .create();

        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        int n = 100;
        Set<String> sent = new HashSet<>();
        for (int i = 0; i < n; i++) {
            String v = "v-" + i;
            producer.newMessage().key("k-" + i).value(v).send();
            sent.add(v);
        }

        Set<String> received = new HashSet<>();
        MessageId last = null;
        for (int i = 0; i < n; i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(5));
            assertNotNull(msg, "missed message #" + i);
            received.add(msg.value());
            last = msg.id();
        }
        assertEquals(received, sent, "should drain every produced message");

        // Single cumulative ack on the last id — the position vector embedded in this id
        // must advance the cursor on every segment.
        assertNotNull(last);
        consumer.acknowledgeCumulative(last);

        // Close and re-open the consumer on the same subscription. With a complete
        // cumulative ack, the new attach must see no backlog.
        consumer.close();

        @Cleanup
        StreamConsumer<String> reopened = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(subscription)
                .subscribe();

        Message<String> stale = reopened.receive(Duration.ofMillis(500));
        assertNull(stale,
                "after a single cumulative ack of the last received id, no message"
                        + " should remain unacked on any segment");
    }

    /**
     * Cumulative ack in the middle of the stream: re-attaching the consumer must replay
     * exactly the unacked tail (not the whole stream).
     */
    @Test
    public void testCumulativeAckMidStreamReplaysUnackedTail() throws Exception {
        String topic = newScalableTopic(4);
        String subscription = "cum-ack-mid-sub";

        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(topic)
                .create();

        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        int n = 60;
        Set<String> sent = new HashSet<>();
        for (int i = 0; i < n; i++) {
            String v = "v-" + i;
            producer.newMessage().key("k-" + i).value(v).send();
            sent.add(v);
        }

        // Receive the first ackedCount messages, ack the last of those cumulatively.
        int ackedCount = 25;
        Set<String> firstHalf = new HashSet<>();
        MessageId midId = null;
        for (int i = 0; i < ackedCount; i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(5));
            assertNotNull(msg, "missed mid-stream message #" + i);
            firstHalf.add(msg.value());
            midId = msg.id();
        }
        consumer.acknowledgeCumulative(midId);

        // Drain the rest into a second set so both halves stay disjoint for the assertion.
        Set<String> secondHalf = new HashSet<>();
        for (int i = 0; i < n - ackedCount; i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(5));
            assertNotNull(msg, "missed tail message #" + (ackedCount + i));
            secondHalf.add(msg.value());
        }
        // The consumer must have seen all n messages exactly once across the two halves.
        Set<String> all = new HashSet<>(firstHalf);
        all.addAll(secondHalf);
        assertEquals(all, sent, "consumer must see every produced message exactly once");

        // Close before re-attaching so the broker treats this as a fresh consumer.
        consumer.close();

        @Cleanup
        StreamConsumer<String> reopened = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(subscription)
                .subscribe();

        // Re-attach must replay only the unacked tail. The exact count can differ from
        // (n - ackedCount) because the cumulative ack is per-segment and may include
        // messages that hadn't been touched yet on segments not crossed by the position
        // vector at midId. We assert: replayed.size() <= n - ackedCount, and every
        // replayed value comes from secondHalf (i.e. nothing already-acked is replayed).
        Set<String> replayed = new HashSet<>();
        while (true) {
            Message<String> msg = reopened.receive(Duration.ofMillis(500));
            if (msg == null) {
                break;
            }
            replayed.add(msg.value());
        }
        assertTrue(replayed.size() <= n - ackedCount,
                "replay must not exceed unacked tail size (" + (n - ackedCount)
                        + "), got " + replayed.size());
        for (String v : replayed) {
            assertTrue(!firstHalf.contains(v) || secondHalf.contains(v),
                    "replayed value " + v + " was already cumulative-acked");
        }
    }

    /**
     * Cumulative ack must continue to do the right thing across a split: messages from
     * the now-sealed parent segment that are covered by the ack stay acked, and the cursor
     * advances onto the children. Re-attaching after the split sees only the post-ack tail.
     */
    @Test
    public void testCumulativeAckCrossesSealedParentToChildren() throws Exception {
        String topic = newScalableTopic(1);
        String subscription = "cum-ack-cross-sub";

        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(topic)
                .create();
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        // Parent batch on the only initial segment.
        int parentBatch = 30;
        for (int i = 0; i < parentBatch; i++) {
            producer.newMessage().key("k-" + i).value("parent-" + i).send();
        }

        // Drain the parent batch and cumulative-ack the last one. That should fully ack
        // the (still active) parent segment.
        MessageId lastParent = null;
        for (int i = 0; i < parentBatch; i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(5));
            assertNotNull(msg, "missed parent #" + i);
            lastParent = msg.id();
        }
        consumer.acknowledgeCumulative(lastParent);

        // Split.
        long parentId = -1;
        var meta = admin.scalableTopics().getMetadata(topic);
        for (var seg : meta.getSegments().values()) {
            if (seg.isActive()) {
                parentId = seg.getSegmentId();
                break;
            }
        }
        assertTrue(parentId >= 0);
        admin.scalableTopics().splitSegment(topic, parentId);

        // The split is synchronous server-side, but the V5 client's DAG watch is async —
        // sending before the watch delivers the new layout would fail with TopicTerminated.
        Awaitility.await().untilAsserted(() -> {
            int active = 0;
            var m = admin.scalableTopics().getMetadata(topic);
            for (var seg : m.getSegments().values()) {
                if (seg.isActive()) {
                    active++;
                }
            }
            assertEquals(active, 2, "split must produce 2 active children");
        });

        // Child batch on the new children.
        int childBatch = 30;
        Set<String> childSent = new HashSet<>();
        for (int i = 0; i < childBatch; i++) {
            String v = "child-" + i;
            producer.newMessage().key("k-child-" + i).value(v).send();
            childSent.add(v);
        }

        // Drain children and cumulative-ack the last one.
        Set<String> childReceived = new HashSet<>();
        MessageId lastChild = null;
        for (int i = 0; i < childBatch; i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(5));
            assertNotNull(msg, "missed child #" + i);
            childReceived.add(msg.value());
            lastChild = msg.id();
        }
        assertEquals(childReceived, childSent, "consumer must see every child message");
        consumer.acknowledgeCumulative(lastChild);
        consumer.close();

        // Re-attach: parent fully acked + every child acked → no backlog.
        @Cleanup
        StreamConsumer<String> reopened = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(subscription)
                .subscribe();

        Message<String> stale = reopened.receive(Duration.ofMillis(500));
        assertNull(stale,
                "after cumulative-acking parent and all children, no message"
                        + " should remain on the subscription");
    }

    /**
     * A transactional cumulative ack that is aborted must not count as done: an ordinary ack of
     * the very same position afterwards still has to advance the cursor.
     */
    @Test
    public void testOrdinaryAckAfterAbortedTransactionalAckAdvancesTheCursor() throws Exception {
        PulsarClient txnClient = track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(1)).build())
                .build());
        String topic = newScalableTopic(1);
        String subscription = "abort-then-ack-sub";
        @Cleanup
        Producer<String> producer = txnClient.newProducer(Schema.string())
                .topic(topic)
                .create();
        @Cleanup
        StreamConsumer<String> consumer = txnClient.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();
        int n = 10;
        for (int i = 0; i < n; i++) {
            producer.newMessage().value("v-" + i).send();
        }
        MessageId last = receiveAll(consumer, n);
        assertTrue(subscriptionBacklog(topic, subscription) > 0, "nothing is acked yet");

        Transaction txn = txnClient.newTransaction();
        consumer.acknowledgeCumulative(last, txn);
        txn.abort();
        assertTrue(subscriptionBacklog(topic, subscription) > 0,
                "an aborted transactional ack must not move the cursor");

        // Same position, same id, no transaction: must reach the broker.
        consumer.acknowledgeCumulative(last);
        Awaitility.await().untilAsserted(() -> assertEquals(subscriptionBacklog(topic, subscription), 0L,
                "the ordinary ack after the abort must advance the cursor"));
    }

    /**
     * Every id of a stream consumer carries a position vector naming every segment the consumer
     * has delivered from, not just the message's own segment. A transactional cumulative ack must
     * not fail the transaction when one of those segments is idle, i.e. a committed transaction
     * already acked it up to the same position.
     */
    @Test
    public void testTransactionalCumulativeAckCommitsWhenASegmentIsIdle() throws Exception {
        String subscription = "idle-segment-sub";
        TwoSegments t = twoSegmentTopic(subscription);
        MessageId last = sendOnePerSegmentAndReceive(t, subscription);

        // The first transactional cumulative ack covers both segments and commits.
        Transaction txn1 = t.client().newTransaction();
        t.consumer().acknowledgeCumulative(last, txn1);
        txn1.commit();
        Awaitility.await().untilAsserted(() -> assertEquals(subscriptionBacklog(t.topic(), subscription), 0L,
                "the committed transactional ack must advance every segment's cursor"));

        // Only the first segment receives new messages; the second one stays idle.
        t.producer().newMessage().key(t.key0()).value("phase2-a").send();
        t.producer().newMessage().key(t.key0()).value("phase2-b").send();
        last = receiveAll(t.consumer(), 2);

        // The vector repeats the idle segment's already-acked position: the transaction must commit.
        Transaction txn2 = t.client().newTransaction();
        t.consumer().acknowledgeCumulative(last, txn2);
        txn2.commit();
        Awaitility.await().untilAsserted(() -> assertEquals(subscriptionBacklog(t.topic(), subscription), 0L,
                "the second transaction must advance the busy segment's cursor"));
    }

    /**
     * Two cumulative acks in one transaction whose second one repeats a segment's position from
     * the first must not fail the transaction.
     */
    @Test
    public void testTwoTransactionalCumulativeAcksRepeatingASegmentPositionCommit() throws Exception {
        String subscription = "repeat-in-txn-sub";
        TwoSegments t = twoSegmentTopic(subscription);
        MessageId first = sendOnePerSegmentAndReceive(t, subscription);
        t.producer().newMessage().key(t.key0()).value("phase2-a").send();
        t.producer().newMessage().key(t.key0()).value("phase2-b").send();
        MessageId second = receiveAll(t.consumer(), 2);

        Transaction txn = t.client().newTransaction();
        t.consumer().acknowledgeCumulative(first, txn);
        // Only the first segment moved since the first ack.
        t.consumer().acknowledgeCumulative(second, txn);
        txn.commit();
        Awaitility.await().untilAsserted(() -> assertEquals(subscriptionBacklog(t.topic(), subscription), 0L,
                "the committed transaction must advance every segment's cursor"));
    }

    /**
     * A segment position acked only by an aborted transaction is not acked: a later transaction
     * whose vector repeats that position must still ack it.
     */
    @Test
    public void testTransactionalCumulativeAckAfterAbortStillAcksTheRepeatedPosition() throws Exception {
        String subscription = "repeat-after-abort-sub";
        TwoSegments t = twoSegmentTopic(subscription);
        MessageId last = sendOnePerSegmentAndReceive(t, subscription);

        Transaction txn1 = t.client().newTransaction();
        t.consumer().acknowledgeCumulative(last, txn1);
        txn1.abort();
        assertEquals(subscriptionBacklog(t.topic(), subscription), 2L,
                "an aborted transactional ack must not move the cursors");

        // Only the first segment receives a new message; the second one's position repeats.
        t.producer().newMessage().key(t.key0()).value("phase2").send();
        last = receiveAll(t.consumer(), 1);
        Transaction txn2 = t.client().newTransaction();
        t.consumer().acknowledgeCumulative(last, txn2);
        txn2.commit();
        Awaitility.await().untilAsserted(() -> assertEquals(subscriptionBacklog(t.topic(), subscription), 0L,
                "the committed transaction must ack the position the aborted one did not"));
    }

    /**
     * A redelivery between a transactional cumulative ack and its commit does not void the ack:
     * once the transaction commits, a later transaction whose vector repeats the position must
     * still commit.
     */
    @Test
    public void testTransactionalCumulativeAckCommittedAfterARedeliveryCountsAsAcked() throws Exception {
        String subscription = "redelivery-in-txn-sub";
        TwoSegments t = twoSegmentTopic(subscription);
        MessageId last = sendOnePerSegmentAndReceive(t, subscription);

        Transaction txn1 = t.client().newTransaction();
        t.consumer().acknowledgeCumulative(last, txn1);
        // Throw the consumer off both segments before the commit. A pending cumulative ack does not
        // hold its messages back, so both are redelivered and each segment's delivery goes backwards.
        disconnectSegmentConsumers(t.topic(), subscription);
        Set<String> redelivered = new HashSet<>();
        for (int i = 0; i < 2; i++) {
            Message<String> msg = t.consumer().receive(Duration.ofSeconds(10));
            assertNotNull(msg, "the pending-acked messages must be redelivered");
            redelivered.add(msg.value());
        }
        assertEquals(redelivered, Set.of("phase1-a", "phase1-b"));
        txn1.commit();
        Awaitility.await().untilAsserted(() -> assertEquals(subscriptionBacklog(t.topic(), subscription), 0L,
                "the committed transactional ack must advance every segment's cursor"));

        // Only the first segment receives new messages; the second one's committed position repeats.
        t.producer().newMessage().key(t.key0()).value("phase2-a").send();
        t.producer().newMessage().key(t.key0()).value("phase2-b").send();
        last = receiveAll(t.consumer(), 2);
        Transaction txn2 = t.client().newTransaction();
        t.consumer().acknowledgeCumulative(last, txn2);
        txn2.commit();
        Awaitility.await().untilAsserted(() -> assertEquals(subscriptionBacklog(t.topic(), subscription), 0L,
                "the second transaction must advance the busy segment's cursor"));
    }

    /**
     * A committed transactional ack keeps counting as acked when the receive loop handles the
     * broker's redelivery of the acked messages only after the commit: the redelivery goes backwards
     * and resets the segment's plain-ack watermark, but the commit has moved the cursor for good.
     */
    @Test
    public void testTransactionalCumulativeAckCommittedBeforeARedeliveryIsHandledCountsAsAcked()
            throws Exception {
        String subscription = "redelivery-after-commit-sub";
        TwoSegments t = twoSegmentTopic(subscription);
        MessageId last = sendOnePerSegmentAndReceive(t, subscription);

        Transaction txn1 = t.client().newTransaction();
        t.consumer().acknowledgeCumulative(last, txn1);
        // Fill the receive queue (1000 messages by default) from the second segment without
        // receiving, which pauses that segment's receive loop: the redelivery below waits in its
        // v4 consumer until we drain.
        List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            sends.add(t.producer().async().newMessage().key(t.key1()).value("fill-" + i).send());
        }
        CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).get();
        // A pending cumulative ack does not hold its messages back: once the broker has dispatched
        // the redelivery to the reconnected consumers, the commit can no longer stop it.
        var disconnected = disconnectSegmentConsumers(t.topic(), subscription);
        Awaitility.await().untilAsserted(() -> assertTrue(
                redeliveryDispatched(t.topic(), subscription, disconnected),
                "the broker must redeliver to the reconnected consumers"));
        txn1.commit();

        MessageId redelivered = null;
        while (redelivered == null) {
            Message<String> msg = t.consumer().receive(Duration.ofSeconds(10));
            assertNotNull(msg, "the pending-acked message must be redelivered");
            if (msg.value().equals("phase1-b")) {
                redelivered = msg.id();
            }
        }
        // Its vector repeats positions txn1 committed on both segments.
        Transaction txn2 = t.client().newTransaction();
        t.consumer().acknowledgeCumulative(redelivered, txn2);
        txn2.commit();

        MessageId newest = redelivered;
        for (Message<String> msg; (msg = t.consumer().receive(Duration.ofSeconds(2))) != null;) {
            newest = msg.id();
        }
        Transaction txn3 = t.client().newTransaction();
        t.consumer().acknowledgeCumulative(newest, txn3);
        txn3.commit();
        Awaitility.await().untilAsserted(() -> assertEquals(subscriptionBacklog(t.topic(), subscription), 0L,
                "the last transaction must ack everything"));
    }

    /** A transactional client with a stream consumer on a 2-segment topic, and a key routing to each segment. */
    private record TwoSegments(PulsarClient client, String topic, Producer<String> producer,
                               StreamConsumer<String> consumer, String key0, String key1) {
    }

    private TwoSegments twoSegmentTopic(String subscription) throws Exception {
        PulsarClient txnClient = track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(2)).build())
                .build());
        String topic = newScalableTopic(2);
        // Keep the layout stable so the keys below keep routing to the same two segments.
        admin.scalableTopics().setAutoScalePolicy(topic,
                AutoScalePolicyOverride.builder().enabled(false).build());
        Awaitility.await().untilAsserted(() -> assertEquals(admin.scalableTopics().getMetadata(topic)
                .getSegments().values().stream().filter(seg -> seg.isActive()).count(), 2L,
                "expected 2 active segments"));
        List<String> keys = keysRoutingToEachActiveSegment(topic);
        assertEquals(keys.size(), 2, "must find a routing key for every active segment");

        Producer<String> producer = track(txnClient.newProducer(Schema.string())
                .topic(topic)
                .create());
        StreamConsumer<String> consumer = track(txnClient.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe());
        return new TwoSegments(txnClient, topic, producer, consumer, keys.get(0), keys.get(1));
    }

    /**
     * Send one message to each segment, receive both, and check that each segment holds one
     * unacked message. Returns the id of the last message received, whose vector names both.
     */
    private MessageId sendOnePerSegmentAndReceive(TwoSegments t, String subscription) throws Exception {
        t.producer().newMessage().key(t.key0()).value("phase1-a").send();
        t.producer().newMessage().key(t.key1()).value("phase1-b").send();
        MessageId last = receiveAll(t.consumer(), 2);
        List<Long> backlogs = subscriptionBacklogPerSegment(t.topic(), subscription);
        assertEquals(backlogs, List.of(1L, 1L), "one message must sit unacked on each segment");
        return last;
    }

    /**
     * One key per active segment of {@code topic}, computed with the same hash the V5 producer's
     * segment router uses: the high 16 bits of the key's Murmur3_32 must fall in the segment's
     * inclusive hash range.
     */
    private List<String> keysRoutingToEachActiveSegment(String topic) throws Exception {
        var meta = admin.scalableTopics().getMetadata(topic);
        Map<Long, String> keys = new LinkedHashMap<>();
        long active = meta.getSegments().values().stream().filter(seg -> seg.isActive()).count();
        for (int candidate = 0; keys.size() < active && candidate < 10_000; candidate++) {
            String key = "key-" + candidate;
            int hash = ScalableTopicHashing.segmentHash(
                    ScalableTopicHashing.murmur(key.getBytes(StandardCharsets.UTF_8)));
            for (var seg : meta.getSegments().values()) {
                if (!seg.isActive() || keys.containsKey(seg.getSegmentId())) {
                    continue;
                }
                var range = seg.getHashRange();
                if (hash >= range.getStart() && hash <= range.getEnd()) {
                    keys.put(seg.getSegmentId(), key);
                }
            }
        }
        return new ArrayList<>(keys.values());
    }

    /** Backlog of {@code subscription} on each segment that has it. */
    private List<Long> subscriptionBacklogPerSegment(String topic, String subscription) throws Exception {
        List<Long> result = new ArrayList<>();
        for (var seg : admin.scalableTopics().getStats(topic).getLayout().getSegments().values()) {
            var ref = getTopicReference(seg.getName());
            if (ref.isEmpty()) {
                continue;
            }
            var sub = ref.get().getSubscription(subscription);
            if (sub != null) {
                result.add(sub.getNumberOfEntriesInBacklog(true));
            }
        }
        return result;
    }

    /**
     * Disconnect the consumers of {@code subscription} on every segment; the client reconnects on its own.
     * Returns the broker consumers that were disconnected.
     */
    private List<org.apache.pulsar.broker.service.Consumer> disconnectSegmentConsumers(String topic,
            String subscription) throws Exception {
        List<org.apache.pulsar.broker.service.Consumer> disconnected = new ArrayList<>();
        for (var seg : admin.scalableTopics().getStats(topic).getLayout().getSegments().values()) {
            var ref = getTopicReference(seg.getName());
            if (ref.isEmpty()) {
                continue;
            }
            var sub = ref.get().getSubscription(subscription);
            if (sub != null) {
                for (var c : sub.getConsumers()) {
                    disconnected.add(c);
                    c.disconnect();
                }
            }
        }
        return disconnected;
    }

    /**
     * Whether, on every segment, {@code subscription} has a consumer other than the {@code disconnected}
     * ones, and the broker has dispatched messages to each of them.
     */
    private boolean redeliveryDispatched(String topic, String subscription,
            List<org.apache.pulsar.broker.service.Consumer> disconnected) throws Exception {
        for (var seg : admin.scalableTopics().getStats(topic).getLayout().getSegments().values()) {
            var ref = getTopicReference(seg.getName());
            if (ref.isEmpty()) {
                continue;
            }
            var sub = ref.get().getSubscription(subscription);
            if (sub == null) {
                continue;
            }
            var consumers = sub.getConsumers();
            if (consumers.isEmpty()) {
                return false;
            }
            for (var c : consumers) {
                // Identity: a reconnected consumer equals the one it replaces (same id and address).
                if (disconnected.stream().anyMatch(d -> d == c) || c.getMsgOutCounter() == 0) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * An ack issued while the consumer is off the broker, then retried with the same position once
     * it is back, must advance the cursor whether the client held the first attempt until the
     * re-subscribe or the broker dropped it.
     */
    @Test
    public void testRetryingAnAckIssuedWhileDisconnectedAdvancesTheCursor() throws Exception {
        String topic = newScalableTopic(1);
        String subscription = "retry-failed-ack-sub";
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(topic)
                .create();
        @Cleanup
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                // No grouping: every ack is sent right away while the consumer is subscribed.
                .acknowledgmentGroupTime(Duration.ZERO)
                .subscribe();
        int n = 10;
        for (int i = 0; i < n; i++) {
            producer.newMessage().value("v-" + i).send();
        }
        MessageId last = receiveAll(consumer, n);

        // Throw the consumer off the broker and ack while it is gone.
        var segments = admin.scalableTopics().getStats(topic).getLayout().getSegments().values();
        assertEquals(segments.size(), 1, "single-segment topic");
        var brokerSub = (PersistentSubscription) getTopicReference(segments.iterator().next().getName())
                .orElseThrow().getSubscription(subscription);
        Awaitility.await().until(() -> !brokerSub.getConsumers().isEmpty());
        // Fence the subscription while disconnecting: the client re-subscribes on its own after a short
        // backoff, and the fence keeps it off the broker until the ack has been issued.
        brokerSub.close(true, Optional.empty()).get();
        try {
            consumer.acknowledgeCumulative(last);
        } finally {
            brokerSub.resumeAfterFence();
        }

        // The ack either went out before the client saw the disconnect, and the broker, having dropped
        // the consumer, discarded it, or the client held it until the consumer re-subscribed and sent it
        // then. Only in the first case is anything redelivered, and the stream consumer lets the retry
        // below through only once it has seen that redelivery: drain up to a marker published now.
        producer.newMessage().value("marker").send();
        Message<String> msg;
        do {
            msg = consumer.receive(Duration.ofSeconds(5));
            assertNotNull(msg, "the marker must be delivered");
        } while (!msg.value().equals("marker"));

        // Retry with the id retained from the first delivery: either way, all but the marker ends up acked.
        consumer.acknowledgeCumulative(last);
        Awaitility.await().untilAsserted(() -> assertEquals(subscriptionBacklog(topic, subscription), 1L,
                "retrying the ack must leave only the marker unacked"));
    }

    /** Receive {@code n} messages and return the id of the last one. */
    private static MessageId receiveAll(StreamConsumer<String> consumer, int n) throws Exception {
        MessageId last = null;
        for (int i = 0; i < n; i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(5));
            assertNotNull(msg, "missed message #" + i);
            last = msg.id();
        }
        return last;
    }

    /**
     * Delivered-but-unacked backlog of {@code subscription} across every segment of the scalable
     * topic, read from the broker's Topic references (the topics REST admin does not serve the
     * {@code segment://} domain).
     */
    private long subscriptionBacklog(String topic, String subscription) throws Exception {
        long total = 0;
        for (var seg : admin.scalableTopics().getStats(topic).getLayout().getSegments().values()) {
            var ref = getTopicReference(seg.getName());
            if (ref.isEmpty()) {
                continue;
            }
            var sub = ref.get().getSubscription(subscription);
            if (sub != null) {
                total += sub.getNumberOfEntriesInBacklog(true);
            }
        }
        return total;
    }
}
