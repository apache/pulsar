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
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.StreamConsumerBuilder;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.config.TransactionPolicy;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * A segment that a stream consumer shared with another one by entry-bucket, and now owns whole. A position from the
 * shared time stands only for this consumer's messages, not for the unacked ones of the consumer that has left.
 */
public class V5StreamConsumerSharedSegmentAckTest extends V5ClientBaseTest {

    private static final String SUBSCRIPTION = "shared-segment-sub";

    private PulsarClient client;
    private Producer<String> producer;
    private StreamConsumer<String> a;
    private String sharedTopic;
    private String otherTopic;
    private MessageId messageOfA;
    private MessageId messageOfB;
    private MessageId otherMessage;
    private Message<String> receivedOfB;
    private Message<String> receivedOfA;
    /** A message of the other topic. Its vector also names A's last position on the segment that was shared. */
    private Message<String> held;
    private StreamConsumer<String> b;

    /** A and B share the segment and have received a message each. B has the earlier one. */
    private void shareSegment() throws Exception {
        client = track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .transactionPolicy(TransactionPolicy.builder().timeout(Duration.ofMinutes(2)).build())
                .build());
        sharedTopic = newUnscaledTopic();
        otherTopic = newUnscaledTopic();
        producer = track(client.newProducer(Schema.string()).topic(sharedTopic).create());
        Producer<String> otherProducer = track(client.newProducer(Schema.string()).topic(otherTopic).create());
        a = track(consumer().namespace(getNamespace()).subscribe());
        b = track(consumer().topic(sharedTopic).subscribe());
        awaitSubscription(sharedTopic, SubType.Key_Shared, 2);
        String keyOfA = findKey(producer, a, b);
        String keyOfB = findKey(producer, b, a);

        messageOfB = producer.newMessage().key(keyOfB).value("of-b").send();
        receivedOfB = receive(b);
        assertEquals(receivedOfB.value(), "of-b");
        messageOfA = producer.newMessage().key(keyOfA).value("of-a").send();
        receivedOfA = receive(a);
        assertEquals(receivedOfA.value(), "of-a");
        otherMessage = otherProducer.newMessage().value("other").send();
        held = receive(a);
        assertEquals(held.value(), "other");
        assertTrue(((MessageIdV5) held.id()).multiTopicVector().values().stream()
                        .anyMatch(segments -> segments.containsValue(((MessageIdV5) receivedOfA.id()).v4MessageId())),
                "the held message's vector must name the position on the shared segment");
    }

    /** B leaves with its message unacked, and A gets the whole segment. */
    private void closeB() throws Exception {
        b.close();
        awaitSubscription(sharedTopic, SubType.Exclusive, 1);
        assertFalse(isAcked(sharedTopic, messageOfB), "B left without having acked its message");
    }

    private void assertMessageOfBIsNotAcked() {
        // The acks of one fan-out are issued together, so the shared segment's would follow within moments.
        Awaitility.await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertFalse(isAcked(sharedTopic, messageOfB),
                        "a message that B didn't ack and A didn't receive was acknowledged"));
    }

    @Test(timeOut = 120_000)
    public void ackDoesNotCoverMessagesOfTheConsumerThatLeft() throws Exception {
        shareSegment();
        a.acknowledgeCumulative(receivedOfA.id());
        awaitAcked(sharedTopic, messageOfA);
        closeB();

        a.acknowledgeCumulative(held.id());
        awaitAcked(otherTopic, otherMessage);
        assertMessageOfBIsNotAcked();

        // It comes to A now, whose acks of the new attachment work as ever.
        Message<String> redelivered = receive(a);
        assertEquals(redelivered.value(), "of-b");
        a.acknowledgeCumulative(redelivered.id());
        awaitAcked(sharedTopic, messageOfB);
    }

    @Test(timeOut = 120_000)
    public void transactionalAckDoesNotCoverMessagesOfTheConsumerThatLeft() throws Exception {
        shareSegment();
        a.acknowledgeCumulative(receivedOfA.id());
        awaitAcked(sharedTopic, messageOfA);
        closeB();

        Transaction txn = client.newTransaction();
        a.acknowledgeCumulative(held.id(), txn);
        txn.commit();
        awaitAcked(otherTopic, otherMessage);
        assertMessageOfBIsNotAcked();
    }

    /** A transaction that acks before and after the segment changes takes effect with all of its acks. */
    @Test(timeOut = 120_000)
    public void transactionCanGoOnWhenTheSegmentIsNoLongerShared() throws Exception {
        shareSegment();
        Transaction txn = client.newTransaction();
        a.acknowledgeCumulative(receivedOfA.id(), txn);
        closeB();

        a.acknowledgeCumulative(held.id(), txn);
        Message<String> redelivered = receive(a);
        assertEquals(redelivered.value(), "of-b");
        a.acknowledgeCumulative(redelivered.id(), txn);
        txn.commit();
        awaitAcked(sharedTopic, messageOfA);
        awaitAcked(sharedTopic, messageOfB);
        awaitAcked(otherTopic, otherMessage);
    }

    /** The ack of A's own message was lost with a transaction, so a position from the shared time still acks it. */
    @Test(timeOut = 120_000)
    public void ackThatWasAbortedCanBeRepeatedWhenTheSegmentIsNoLongerShared() throws Exception {
        shareSegment();
        b.acknowledgeCumulative(receivedOfB.id());
        awaitAcked(sharedTopic, messageOfB);
        Transaction aborted = client.newTransaction();
        a.acknowledgeCumulative(receivedOfA.id(), aborted);
        b.close();
        awaitSubscription(sharedTopic, SubType.Exclusive, 1);
        aborted.abort();

        Transaction repeated = client.newTransaction();
        a.acknowledgeCumulative(held.id(), repeated);
        repeated.commit();
        awaitAcked(sharedTopic, messageOfA);
        awaitAcked(otherTopic, otherMessage);
    }

    /** As before, but A has subscribed to the segment again since, and the position is from that time. */
    @Test(timeOut = 120_000)
    public void abortedAckOfAnEarlierSubscribeCanBeRepeated() throws Exception {
        shareSegment();
        b.acknowledgeCumulative(receivedOfB.id());
        awaitAcked(sharedTopic, messageOfB);
        Transaction aborted = client.newTransaction();
        a.acknowledgeCumulative(receivedOfA.id(), aborted);
        b.close();
        awaitSubscription(sharedTopic, SubType.Exclusive, 1);
        b = track(consumer().topic(sharedTopic).subscribe());
        awaitSubscription(sharedTopic, SubType.Key_Shared, 2);

        MessageId later = producer.newMessage().key(findKey(producer, a, b)).value("later").send();
        Message<String> receivedLater = receive(a);
        assertEquals(receivedLater.value(), "later");
        a.acknowledgeCumulative(receivedLater.id());
        awaitAcked(sharedTopic, later);
        assertFalse(isAcked(sharedTopic, messageOfA), "the transaction is still open");
        b.close();
        awaitSubscription(sharedTopic, SubType.Exclusive, 1);
        aborted.abort();

        a.acknowledgeCumulative(receivedLater.id());
        awaitAcked(sharedTopic, messageOfA);
    }

    private StreamConsumerBuilder<String> consumer() throws Exception {
        return client.newStreamConsumer(Schema.string())
                .subscriptionName(SUBSCRIPTION)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .acknowledgmentGroupTime(Duration.ZERO);
    }

    /** A one-segment topic, served to several consumers by entry-bucket instead of being split. */
    private String newUnscaledTopic() throws Exception {
        String topic = newScalableTopic(1);
        admin.scalableTopics().setAutoScalePolicy(topic, AutoScalePolicyOverride.builder().enabled(false).build());
        return topic;
    }

    /** Find a key that {@code owner} receives, acking everything sent for it. */
    private static String findKey(Producer<String> producer, StreamConsumer<String> owner,
                                  StreamConsumer<String> other) throws Exception {
        Set<String> tried = new HashSet<>();
        for (int i = 0; i < 64; i++) {
            String key = "key-" + i;
            tried.add(key);
            producer.newMessage().key(key).value("probe").send();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (System.nanoTime() < deadline) {
                Message<String> msg = owner.receive(Duration.ofMillis(100));
                if (msg != null) {
                    owner.acknowledgeCumulative(msg.id());
                    return key;
                }
                msg = other.receive(Duration.ofMillis(100));
                if (msg != null) {
                    other.acknowledgeCumulative(msg.id());
                    break;
                }
            }
        }
        throw new AssertionError("the consumer owns none of the keys " + tried);
    }

    private static Message<String> receive(StreamConsumer<String> consumer) throws Exception {
        Message<String> msg = consumer.receive(Duration.ofSeconds(20));
        assertNotNull(msg, "a message must be delivered");
        return msg;
    }

    private void awaitSubscription(String topic, SubType type, int consumers) {
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            PersistentSubscription subscription = subscription(topic);
            assertNotNull(subscription);
            assertEquals(subscription.getType(), type);
            assertEquals(subscription.getConsumers().size(), consumers);
        });
    }

    private void awaitAcked(String topic, MessageId id) {
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertTrue(isAcked(topic, id)));
    }

    private boolean isAcked(String topic, MessageId id) throws Exception {
        return subscription(topic).getCursor().isMessageDeleted(position(id));
    }

    private PersistentSubscription subscription(String topic) throws Exception {
        String segment = admin.scalableTopics().getStats(topic).getLayout().getSegments().values().iterator().next()
                .getName();
        return (PersistentSubscription) getTopicReference(segment).orElseThrow().getSubscription(SUBSCRIPTION);
    }

    private static Position position(MessageId id) {
        MessageIdAdv v4Id = (MessageIdAdv) ((MessageIdV5) id).v4MessageId();
        return PositionFactory.create(v4Id.getLedgerId(), v4Id.getEntryId());
    }
}
