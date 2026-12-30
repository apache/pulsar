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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import java.time.Duration;
import java.util.HashSet;
import java.util.Set;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * End-to-end coverage for the parent-topic admin seek + clear-backlog operations on a
 * scalable-topic subscription. Exercises the real per-segment cursor-reset path
 * (managed-ledger {@code resetCursor(timestamp)} / {@code clearBacklog}), which the
 * controller-level mock-based tests do not cover.
 */
public class V5SeekSubscriptionTest extends V5ClientBaseTest {

    @Test
    public void testSubscriptionAndSegmentOperationsOnMissingTopic() {
        String topic = "topic://" + getNamespace() + "/missing";
        var topics = admin.scalableTopics();

        assertSoftly(softly -> {
            softly.assertThatThrownBy(() -> topics.seekSubscription(topic, "sub", System.currentTimeMillis()))
                    .as("seek").isInstanceOf(PulsarAdminException.NotFoundException.class);
            softly.assertThatThrownBy(() -> topics.clearBacklog(topic, "sub"))
                    .as("skip-all").isInstanceOf(PulsarAdminException.NotFoundException.class);
            softly.assertThatThrownBy(() -> topics.splitSegment(topic, 0))
                    .as("split").isInstanceOf(PulsarAdminException.NotFoundException.class);
            softly.assertThatThrownBy(() -> topics.rebucketSegment(topic, 0, 4))
                    .as("rebucket").isInstanceOf(PulsarAdminException.NotFoundException.class);
            softly.assertThatThrownBy(() -> topics.mergeSegments(topic, 0, 1))
                    .as("merge").isInstanceOf(PulsarAdminException.NotFoundException.class);
        });
    }

    @Test
    public void testMissingSubscriptionReturnsNotFound() throws Exception {
        String topic = newScalableTopic(1);
        var topics = admin.scalableTopics();

        assertSoftly(softly -> {
            softly.assertThatThrownBy(() -> topics.seekSubscription(topic, "typo", System.currentTimeMillis()))
                    .as("seek").isInstanceOf(PulsarAdminException.NotFoundException.class);
            softly.assertThatThrownBy(() -> topics.clearBacklog(topic, "typo"))
                    .as("skip-all").isInstanceOf(PulsarAdminException.NotFoundException.class);
            softly.assertThatThrownBy(() -> topics.deleteSubscription(topic, "typo"))
                    .as("delete").isInstanceOf(PulsarAdminException.NotFoundException.class);
        });
    }

    @Test
    public void testClearBacklogCreatesCursorOnSealedSegmentForLateSubscription() throws Exception {
        String topic = newScalableTopic(1);
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(topic)
                .create();
        for (int i = 0; i < 10; i++) {
            producer.newMessage().key("k-" + i).value("v-" + i).send();
        }
        admin.scalableTopics().splitSegment(topic, 0);
        Awaitility.await().untilAsserted(() -> {
            long active = admin.scalableTopics().getMetadata(topic).getSegments().values().stream()
                    .filter(segment -> segment.isActive())
                    .count();
            assertEquals(active, 2, "split must produce 2 active children");
        });

        admin.scalableTopics().createSubscription(topic, "late", ScalableSubscriptionType.STREAM);
        admin.scalableTopics().clearBacklog(topic, "late");

        assertTrue(admin.scalableTopics().getSegmentStats(topic, 0L).getSubscriptions().containsKey("late"),
                "clear-backlog must create the cursor on the sealed segment the subscription missed");
        @Cleanup
        StreamConsumer<String> consumer = v5Client.newStreamConsumer(Schema.string())
                .topic(topic)
                .subscriptionName("late")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();
        assertNull(consumer.receive(Duration.ofSeconds(2)),
                "messages skipped by clearBacklog must not be delivered");
    }

    @Test
    public void testSeekRewindsCursorAcrossSingleSegment() throws Exception {
        String topic = newScalableTopic(1);

        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(topic)
                .batchingPolicy(org.apache.pulsar.client.api.v5.config.BatchingPolicy.ofDisabled())
                .create();
        @Cleanup
        QueueConsumer<String> consumer = v5Client.newQueueConsumer(Schema.string())
                .topic(topic)
                .subscriptionName("seek-sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        // Produce 5 messages, consume + ack — drains the cursor so the rewind is observable.
        for (int i = 0; i < 5; i++) {
            producer.newMessage().value("v-" + i).send();
        }
        for (int i = 0; i < 5; i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(5));
            assertNotNull(msg);
            consumer.acknowledge(msg.id());
        }

        // Snapshot the rewind target — anything published before this should be redelivered.
        long mark = System.currentTimeMillis();
        // Slack for the broker's wall-clock vs the test's: producing immediately at `mark`
        // can land at `mark` or `mark+1`. Sleep a tick so post-mark messages have a strictly
        // later publish time.
        Thread.sleep(10);

        for (int i = 5; i < 10; i++) {
            producer.newMessage().value("v-" + i).send();
        }
        for (int i = 5; i < 10; i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(5));
            assertNotNull(msg);
            consumer.acknowledge(msg.id());
        }

        // Drained — confirm.
        assertNull(consumer.receive(Duration.ofMillis(500)));

        // Admin seek back to the mark — post-mark messages must be redelivered.
        admin.scalableTopics().seekSubscription(topic, "seek-sub", mark);

        Set<String> redelivered = new HashSet<>();
        for (int i = 0; i < 5; i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(10));
            assertNotNull(msg, "expected redelivery of post-mark message #" + i);
            redelivered.add(msg.value());
            consumer.acknowledge(msg.id());
        }
        assertEquals(redelivered, Set.of("v-5", "v-6", "v-7", "v-8", "v-9"),
                "seek must redeliver exactly the post-mark window");
    }

    @Test
    public void testSeekFailsWhenSegmentCursorResetCannotBePersisted() throws Exception {
        String topic = newScalableTopic(1);
        var topics = admin.scalableTopics();
        topics.createSubscription(topic, "sub", ScalableSubscriptionType.QUEUE);
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();
        producer.newMessage().value("one").send();
        topics.clearBacklog(topic, "sub");

        PersistentTopic segment = getFirstSegment(topic);
        var cursor = segment.getSubscription("sub").getCursor();
        assertEquals(segment.getNumberOfEntries(), 1L);
        assertEquals(cursor.getNumberOfEntriesInBacklog(true), 0L);

        // A closed cursor cannot persist the rewind, even though the retained entry is still readable.
        cursor.close();
        assertThatThrownBy(() -> topics.seekSubscription(topic, "sub", 0L))
                .isInstanceOf(PulsarAdminException.ServerSideErrorException.class);
    }

    @Test
    public void testSeekToleratesInvalidCursorPositionOnEmptySegment() throws Exception {
        String topic = newScalableTopic(1);
        var topics = admin.scalableTopics();
        topics.createSubscription(topic, "sub", ScalableSubscriptionType.QUEUE);
        PersistentTopic segment = getFirstSegment(topic);
        assertEquals(segment.getNumberOfEntries(), 0L);

        // Force the same reset failure, but there is nothing to rewind here.
        segment.getSubscription("sub").getCursor().close();
        topics.seekSubscription(topic, "sub", 0L);
    }

    private PersistentTopic getFirstSegment(String topic) throws PulsarAdminException {
        String name = admin.scalableTopics().getStats(topic).getLayout().getSegments().get(0L).getName();
        return (PersistentTopic) getTopicReference(name).orElseThrow();
    }

    /**
     * Regression: a freshly-split active child segment that has received no messages
     * straddles {@code timestampMs} but has an empty managed ledger; the per-segment
     * {@code resetCursor} on it would have failed with {@code SubscriptionInvalidCursorPosition},
     * which used to bring the entire parent-level seek down. The fix treats empty
     * segments as a no-op.
     */
    @Test
    public void testSeekToleratesEmptyChildSegmentsAfterSplit() throws Exception {
        String topic = newScalableTopic(1);

        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(topic)
                .batchingPolicy(org.apache.pulsar.client.api.v5.config.BatchingPolicy.ofDisabled())
                .create();
        @Cleanup
        QueueConsumer<String> consumer = v5Client.newQueueConsumer(Schema.string())
                .topic(topic)
                .subscriptionName("split-seek-sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();

        // Populate the initial segment.
        for (int i = 0; i < 5; i++) {
            producer.newMessage().value("pre-" + i).send();
        }

        // Drain so we don't redeliver them later.
        for (int i = 0; i < 5; i++) {
            Message<String> msg = consumer.receive(Duration.ofSeconds(5));
            assertNotNull(msg);
            consumer.acknowledge(msg.id());
        }

        // Split — children are empty; parent is sealed with all 5 messages.
        long activeSegmentId = -1;
        var meta = admin.scalableTopics().getMetadata(topic);
        for (var seg : meta.getSegments().values()) {
            if (seg.isActive()) {
                activeSegmentId = seg.getSegmentId();
                break;
            }
        }
        assertTrue(activeSegmentId >= 0);
        admin.scalableTopics().splitSegment(topic, activeSegmentId);

        // Wait for the split to be visible.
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

        // Seek to "now" — this exercises the bug. The two empty active children
        // straddle the timestamp; without the fix, the controller's allOf would fail
        // because resetCursor on an empty managed ledger throws
        // SubscriptionInvalidCursorPosition.
        long now = System.currentTimeMillis();
        admin.scalableTopics().seekSubscription(topic, "split-seek-sub", now);

        // After seek, no backlog (the sealed parent's data is all from before `now`,
        // and the children have no data). So receive must time out.
        assertNull(consumer.receive(Duration.ofSeconds(2)),
                "seek across empty children must succeed and leave no undelivered messages");
    }

    @Test
    public void testClearBacklogDropsAllUndeliveredMessages() throws Exception {
        String topic = newScalableTopic(2);

        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string())
                .topic(topic)
                .batchingPolicy(org.apache.pulsar.client.api.v5.config.BatchingPolicy.ofDisabled())
                .create();

        // Establish the subscription via a short-lived consumer — and then close it. The
        // V5 receive-queue would otherwise prefetch the produced messages into its
        // client-side buffer, masking the broker-side cursor advance from clearBacklog.
        // Closing also releases the segment-cursor fences so clearBacklog itself can
        // fence them cleanly.
        QueueConsumer<String> bootstrap = v5Client.newQueueConsumer(Schema.string())
                .topic(topic)
                .subscriptionName("clear-sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .subscribe();
        bootstrap.close();

        for (int i = 0; i < 20; i++) {
            producer.newMessage().key("k-" + i).value("v-" + i).send();
        }

        admin.scalableTopics().clearBacklog(topic, "clear-sub");

        // Re-attach the consumer — every cursor is at the end, so no backlog remains.
        @Cleanup
        QueueConsumer<String> consumer = v5Client.newQueueConsumer(Schema.string())
                .topic(topic)
                .subscriptionName("clear-sub")
                .subscribe();

        assertNull(consumer.receive(Duration.ofSeconds(2)),
                "clear-backlog must skip every undelivered message");

        // Subsequent messages still flow through.
        producer.newMessage().value("after-clear").send();
        Message<String> msg = consumer.receive(Duration.ofSeconds(5));
        assertNotNull(msg);
        assertEquals(msg.value(), "after-clear");
        consumer.acknowledge(msg.id());
    }
}
