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
import java.time.Duration;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import lombok.Cleanup;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * End-to-end tests for {@link StreamConsumerBuilder#namespace}: a multi-topic
 * StreamConsumer follows the matching set live, multiplexes from every per-topic
 * consumer into one user-visible queue, and supports cumulative ack across
 * topics via per-message position vectors.
 */
public class V5MultiTopicStreamConsumerTest extends V5ClientBaseTest {

    private String topicName(String suffix) {
        return "topic://" + getNamespace() + "/" + suffix + "-"
                + UUID.randomUUID().toString().substring(0, 8);
    }

    @Test
    public void receivesFromAllTopicsInNamespace() throws Exception {
        String topicA = topicName("a");
        String topicB = topicName("b");
        admin.scalableTopics().createScalableTopic(topicA, 1);
        admin.scalableTopics().createScalableTopic(topicB, 1);

        @Cleanup
        Producer<String> pa = v5Client.newProducer(Schema.string()).topic(topicA).create();
        @Cleanup
        Producer<String> pb = v5Client.newProducer(Schema.string()).topic(topicB).create();

        @Cleanup
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName("multi-stream")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        Set<String> expected = new HashSet<>();
        for (int i = 0; i < 5; i++) {
            String va = "a-" + i;
            String vb = "b-" + i;
            pa.newMessage().value(va).send();
            pb.newMessage().value(vb).send();
            expected.add(va);
            expected.add(vb);
        }

        Set<String> received = new HashSet<>();
        MessageId last = null;
        long deadline = System.currentTimeMillis() + 30_000L;
        while (received.size() < expected.size() && System.currentTimeMillis() < deadline) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(1));
            if (msg != null) {
                received.add(msg.value());
                last = msg.id();
            }
        }
        assertEquals(received, expected, "should receive every message produced to either topic");
        // Cumulative ack must succeed across both per-topic consumers — exercises the
        // multi-topic position vector embedded in the message id.
        assertNotNull(last);
        consumer.acknowledgeCumulative(last);
    }

    @Test
    public void picksUpTopicCreatedAfterSubscribe() throws Exception {
        @Cleanup
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName("multi-stream-late")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        String lateTopic = topicName("late");
        admin.scalableTopics().createScalableTopic(lateTopic, 1);

        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(lateTopic).create();
        producer.newMessage().value("late-message").send();

        Message<String> msg = consumer.receive(Duration.ofSeconds(15));
        assertTrue(msg != null, "expected to receive message from late-added topic");
        assertEquals(msg.value(), "late-message");
        assertEquals(msg.topic(), lateTopic, "topic() should surface the parent scalable topic");
        consumer.acknowledgeCumulative(msg.id());
    }

    @Test
    public void cumulativeAckCoversEveryTopicSeenSoFar() throws Exception {
        // Two topics, interleaved producers. After we cumulatively ack the LAST message,
        // closing and re-subscribing must NOT redeliver any of the previous messages —
        // that would only happen if the per-topic ack didn't fire for the topic that's
        // not the message's own.
        String topicA = topicName("a");
        String topicB = topicName("b");
        admin.scalableTopics().createScalableTopic(topicA, 1);
        admin.scalableTopics().createScalableTopic(topicB, 1);

        @Cleanup
        Producer<String> pa = v5Client.newProducer(Schema.string()).topic(topicA).create();
        @Cleanup
        Producer<String> pb = v5Client.newProducer(Schema.string()).topic(topicB).create();

        StreamConsumer<String> first = v5Client.newStreamConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName("multi-stream-cumulative")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        int n = 5;
        for (int i = 0; i < n; i++) {
            pa.newMessage().value("a-" + i).send();
            pb.newMessage().value("b-" + i).send();
        }

        // Drain everything, remember the last message id.
        Set<String> drained = new HashSet<>();
        MessageId last = null;
        long deadline = System.currentTimeMillis() + 20_000L;
        while (drained.size() < 2 * n && System.currentTimeMillis() < deadline) {
            Message<String> msg = first.receive(Duration.ofSeconds(1));
            if (msg != null) {
                drained.add(msg.value());
                last = msg.id();
            }
        }
        assertEquals(drained.size(), 2 * n, "first consumer should drain every message");
        assertNotNull(last);
        // Cumulative ack — should fan out to BOTH topics' per-segment acks.
        first.acknowledgeCumulative(last);
        // Block briefly so the async ack flushes through to the broker before we close.
        Thread.sleep(500);
        first.close();

        // Re-subscribe with the same name. If the cumulative ack covered both topics,
        // there's nothing to re-deliver. If it only acked the message's OWN topic, the
        // other topic would re-deliver from the start.
        @Cleanup
        StreamConsumer<String> second = v5Client.newStreamConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName("multi-stream-cumulative")
                .subscribe();

        Message<String> stale = second.receive(Duration.ofSeconds(2));
        assertTrue(stale == null,
                "cumulative ack should have covered every topic; got redelivery: "
                        + (stale != null ? stale.value() : ""));
    }

    @Test
    public void closeWithoutAckDoesNotAcknowledgeAnything() throws Exception {
        // A stream consumer acknowledges only via explicit acknowledgeCumulative. Closing
        // the consumer (or, equivalently, a crash) must NOT acknowledge anything on the
        // application's behalf. Regression test for a close-time flush that used to ack each
        // per-topic consumer up to its prefetch frontier — silently acking messages the
        // application had buffered but never received. We assert it at the broker: after
        // receiving every message but acknowledging none, the subscription backlog must
        // still cover every message. (With the old flush this dropped to 0.)
        String topicA = topicName("a");
        String topicB = topicName("b");
        admin.scalableTopics().createScalableTopic(topicA, 1);
        admin.scalableTopics().createScalableTopic(topicB, 1);

        @Cleanup
        Producer<String> pa = v5Client.newProducer(Schema.string()).topic(topicA).create();
        @Cleanup
        Producer<String> pb = v5Client.newProducer(Schema.string()).topic(topicB).create();

        String subscription = "multi-stream-close-no-ack";
        StreamConsumer<String> first = v5Client.newStreamConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        int n = 5;
        for (int i = 0; i < n; i++) {
            pa.newMessage().value("a-" + i).send();
            pb.newMessage().value("b-" + i).send();
        }

        // Receive every message — advancing each per-topic prefetch frontier — but ack
        // NOTHING. If close flushed that frontier, all 2n would be acknowledged here.
        Set<String> receivedFirst = new HashSet<>();
        long deadline = System.currentTimeMillis() + 20_000L;
        while (receivedFirst.size() < 2 * n && System.currentTimeMillis() < deadline) {
            Message<String> msg = first.receive(Duration.ofSeconds(1));
            if (msg != null) {
                receivedFirst.add(msg.value());
            }
        }
        assertEquals(receivedFirst.size(), 2 * n, "first consumer should receive every message");
        first.close();

        // At the broker, every message must still be in the backlog: close acked nothing.
        Awaitility.await().untilAsserted(() ->
                assertEquals(subscriptionBacklog(subscription, topicA, topicB), 2L * n,
                        "close must not acknowledge anything; full backlog must remain"));
    }

    @Test
    public void transactionalCumulativeAckSkipsAlreadyAckedPositions() throws Exception {
        // Regression test: a namespace consumer's position vector names every topic seen so
        // far, so a transactional cumulative ack re-acks idle topics at their current
        // mark-delete position. The broker rejects such a pending ack and the whole
        // transaction then aborts at commit. Only positions that actually advance may be
        // issued: repeats within one transaction, and idle topics in a later transaction,
        // must be skipped.
        String topicA = topicName("a");
        String topicB = topicName("b");
        admin.scalableTopics().createScalableTopic(topicA, 1);
        admin.scalableTopics().createScalableTopic(topicB, 1);

        PulsarClient client = track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(2)).build())
                .build());
        @Cleanup
        Producer<String> pa = client.newProducer(Schema.string()).topic(topicA).create();
        @Cleanup
        Producer<String> pb = client.newProducer(Schema.string()).topic(topicB).create();
        String subscription = "multi-stream-txn-cumulative";
        @Cleanup
        StreamConsumer<String> consumer = client.newStreamConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        // Produce and receive b-0 first, then a-0: a message's position vector is a
        // snapshot at its enqueue time, so a-0's vector is guaranteed to name both
        // topics. (Acking whichever message happened to be received last would only
        // exercise the idle-topic skip when b-0 was received last.)
        pb.newMessage().value("b-0").send();
        Message<String> b0 = consumer.receive(Duration.ofSeconds(15));
        assertNotNull(b0, "expected the message from topic B");
        assertEquals(b0.value(), "b-0");
        pa.newMessage().value("a-0").send();
        Message<String> a0 = consumer.receive(Duration.ofSeconds(15));
        assertNotNull(a0, "expected the message from topic A");
        assertEquals(a0.value(), "a-0");
        MessageId last = a0.id();

        // Same transaction, same cumulative ack twice: the second call repeats every
        // position the first one already acked and must not issue another pending ack.
        Transaction firstTxn = client.newTransaction();
        consumer.acknowledgeCumulative(last, firstTxn);
        consumer.acknowledgeCumulative(last, firstTxn);
        firstTxn.commit();

        // Wait until the broker has applied the first commit before starting the
        // second transaction: the coordinator answers commit() once the decision
        // is published, but the subscription applies it later, and until it does
        // the pending cumulative ack still rejects a second transaction's ack
        // (TransactionConflictException at the second commit).
        Awaitility.await().untilAsserted(() ->
                assertEquals(subscriptionBacklog(subscription, topicA, topicB), 0L,
                        "first transaction's commit must be applied before the second starts"));

        // Second transaction where only topic A has a new message: the vector still names
        // topic B at its already-acked position, which must be skipped rather than
        // re-acked inside the transaction.
        pa.newMessage().value("a-1").send();
        Message<String> a1 = consumer.receive(Duration.ofSeconds(15));
        assertNotNull(a1, "expected the new message from topic A");
        assertEquals(a1.value(), "a-1");
        Transaction secondTxn = client.newTransaction();
        consumer.acknowledgeCumulative(a1.id(), secondTxn);
        secondTxn.commit();

        assertNull(consumer.receive(Duration.ofSeconds(2)),
                "messages acked in committed transactions must not be redelivered");
    }

    @Test
    public void transactionalCumulativeAckAbortedLeavesTheBacklogIntact() throws Exception {
        // The headline guarantee of acknowledgeCumulative(id, txn) on a namespace
        // consumer: the fan-out acks are part of the transaction, so aborting must
        // acknowledge nothing. (When the fan-out dropped the transaction and issued
        // plain cumulative acks, the abort could not roll them back and the backlog
        // silently dropped to 0 — messages lost with no error.) Asserted at the
        // broker via the subscription backlog, and a later committed transaction
        // acking the same position must still advance it.
        String topicA = topicName("a");
        String topicB = topicName("b");
        admin.scalableTopics().createScalableTopic(topicA, 1);
        admin.scalableTopics().createScalableTopic(topicB, 1);

        PulsarClient client = track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(2)).build())
                .build());
        @Cleanup
        Producer<String> pa = client.newProducer(Schema.string()).topic(topicA).create();
        @Cleanup
        Producer<String> pb = client.newProducer(Schema.string()).topic(topicB).create();
        String subscription = "multi-stream-txn-cumulative-abort";
        @Cleanup
        StreamConsumer<String> consumer = client.newStreamConsumer(Schema.string())
                .namespace(getNamespace())
                .subscriptionName(subscription)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        // Produce and receive one message at a time across both topics, so the last
        // message's position vector is guaranteed to cover every message.
        String[] values = {"a-0", "b-0", "a-1", "b-1", "a-2"};
        MessageId last = null;
        for (String value : values) {
            Producer<String> producer = value.startsWith("a-") ? pa : pb;
            producer.newMessage().value(value).send();
            Message<String> msg = consumer.receive(Duration.ofSeconds(15));
            assertNotNull(msg, "expected message " + value);
            assertEquals(msg.value(), value);
            last = msg.id();
        }
        assertNotNull(last);

        Transaction abortedTxn = client.newTransaction();
        consumer.acknowledgeCumulative(last, abortedTxn);
        abortedTxn.abort();

        Awaitility.await().untilAsserted(() ->
                assertEquals(subscriptionBacklog(subscription, topicA, topicB), (long) values.length,
                        "an aborted transactional cumulative ack must not acknowledge anything"));

        // The same position acked in a committed transaction advances the backlog.
        Transaction committedTxn = client.newTransaction();
        consumer.acknowledgeCumulative(last, committedTxn);
        committedTxn.commit();

        Awaitility.await().untilAsserted(() ->
                assertEquals(subscriptionBacklog(subscription, topicA, topicB), 0L,
                        "a committed transactional cumulative ack must acknowledge everything"));
    }

    /**
     * Total delivered-but-unacked backlog for {@code subscription} across every segment of
     * the given scalable topics. Reads the broker's Topic reference directly — the topics
     * REST admin does not serve the {@code segment://} domain.
     */
    private long subscriptionBacklog(String subscription, String... scalableTopics) throws Exception {
        long total = 0;
        for (String topic : scalableTopics) {
            var stats = admin.scalableTopics().getStats(topic);
            for (var seg : stats.getLayout().getSegments().values()) {
                var ref = getTopicReference(seg.getName());
                if (ref.isEmpty()) {
                    continue;
                }
                var sub = ref.get().getSubscription(subscription);
                if (sub != null) {
                    total += sub.getNumberOfEntriesInBacklog(true);
                }
            }
        }
        return total;
    }

    @Test
    public void filtersByPropertySoOnlyMatchingTopicsAttach() throws Exception {
        String aliceTopic = topicName("alice");
        String bobTopic = topicName("bob");
        admin.scalableTopics().createScalableTopic(aliceTopic, 1, Map.of("owner", "alice"));
        admin.scalableTopics().createScalableTopic(bobTopic, 1, Map.of("owner", "bob"));

        @Cleanup
        Producer<String> pa = v5Client.newProducer(Schema.string()).topic(aliceTopic).create();
        @Cleanup
        Producer<String> pb = v5Client.newProducer(Schema.string()).topic(bobTopic).create();

        @Cleanup
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .namespace(getNamespace(), Map.of("owner", "alice"))
                .subscriptionName("multi-stream-filter")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        pa.newMessage().value("alice-msg").send();
        pb.newMessage().value("bob-msg").send();

        Message<String> got = consumer.receive(Duration.ofSeconds(10));
        assertTrue(got != null, "expected one message");
        assertEquals(got.value(), "alice-msg");

        Message<String> empty = consumer.receive(Duration.ofSeconds(2));
        assertTrue(empty == null, "bob's message must be filtered out, got " + empty);
    }
}
