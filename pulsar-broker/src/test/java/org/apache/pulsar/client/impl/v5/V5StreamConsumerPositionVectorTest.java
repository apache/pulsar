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

import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import lombok.Cleanup;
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
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.api.v5.config.ConnectionPolicy;
import org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;
import org.testng.asserts.SoftAssert;

/**
 * A cumulative ack must not acknowledge a message of another segment, or of another topic, that the application
 * hasn't received: if the application stops there, that message is lost.
 *
 * <p>Each test stalls the receive loop of the first message between publishing the message's position and enqueueing
 * the message, until another segment (or topic) has attempted to deliver on another thread. The application then
 * acks the first message that it receives, and stops.
 */
public class V5StreamConsumerPositionVectorTest extends V5ClientBaseTest {

    private static final String SUBSCRIPTION = "position-vector-sub";
    /** More segments (or topics) than delivery threads, so that not all of them share the stalled one's thread. */
    private static final int SOURCES = 8;
    private static final int DELIVERY_THREADS = 4;

    @Test(timeOut = 180_000)
    public void cumulativeAckDoesNotLoseAMessageOfAnotherSegment() throws Exception {
        String topic = newScalableTopic(SOURCES);
        @Cleanup
        Producer<String> producer = v5Client.newProducer(Schema.string()).topic(topic).create();

        verifyNoMessageIsLost(newConsumerClient().newStreamConsumer(Schema.string()).topic(topic),
                (consumer, hook) -> ((ScalableStreamConsumer<String>) consumer).beforeEnqueueHook = hook,
                i -> new Sent(topic, producer.newMessage().key("key-" + i).value("v-" + i).send()));
    }

    @Test(timeOut = 180_000)
    public void cumulativeAckDoesNotLoseAMessageOfAnotherTopic() throws Exception {
        List<String> topics = new ArrayList<>();
        List<Producer<String>> producers = new ArrayList<>();
        for (int i = 0; i < SOURCES; i++) {
            topics.add(newScalableTopic(1));
            producers.add(track(v5Client.newProducer(Schema.string()).topic(topics.get(i)).create()));
        }

        verifyNoMessageIsLost(newConsumerClient().newStreamConsumer(Schema.string()).namespace(getNamespace()),
                (consumer, hook) -> ((MultiTopicStreamConsumer<String>) consumer).beforeEnqueueHook = hook,
                i -> new Sent(topics.get(i % SOURCES),
                        producers.get(i % SOURCES).newMessage().value("v-" + i).send()));
    }

    private record Sent(String topic, MessageId id) {
    }

    private interface HookInstaller {
        void install(StreamConsumer<String> consumer, Consumer<MessageV5<String>> hook);
    }

    private interface Sender {
        Sent send(int i) throws Exception;
    }

    /** A client whose consumers complete their receives on several threads. */
    private PulsarClient newConsumerClient() throws Exception {
        return track(PulsarClient.builder()
                .serviceUrl(getBrokerServiceUrl())
                .connectionPolicy(ConnectionPolicy.builder().ioThreads(DELIVERY_THREADS).build())
                .build());
    }

    private void verifyNoMessageIsLost(StreamConsumerBuilder<String> builder, HookInstaller installer, Sender sender)
            throws Exception {
        builder.subscriptionName(SUBSCRIPTION)
                .subscriptionInitialPosition(SubscriptionInitialPosition.EARLIEST)
                .acknowledgmentGroupTime(Duration.ZERO);
        AtomicReference<Thread> stalledThread = new AtomicReference<>();
        AtomicReference<Throwable> hookFailure = new AtomicReference<>();
        CountDownLatch stalled = new CountDownLatch(1);
        CountDownLatch resume = new CountDownLatch(1);
        Map<String, Sent> sent = new TreeMap<>();
        Set<String> received = new TreeSet<>();

        StreamConsumer<String> consumer = track(builder.subscribe());
        try {
            installer.install(consumer, msg -> {
                if (!stalledThread.compareAndSet(null, Thread.currentThread())) {
                    return;
                }
                stalled.countDown();
                try {
                    if (!resume.await(150, TimeUnit.SECONDS)) {
                        hookFailure.set(new TimeoutException("the test didn't resume the stalled delivery"));
                    }
                } catch (InterruptedException e) {
                    hookFailure.set(e);
                }
            });
            sent.put("v-0", sender.send(0));
            assertTrue(stalled.await(30, TimeUnit.SECONDS), "the first message must reach the seam");
            for (int i = 1; i < 5 * SOURCES; i++) {
                sent.put("v-" + i, sender.send(i));
            }

            // Another segment's (or topic's) delivery either overtakes the stalled one, so that the application
            // receives its message now, or waits for the lock that the stalled one holds.
            Message<String> first;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while ((first = consumer.receive(Duration.ofMillis(50))) == null
                    && !isDeliveryWaitingFor(stalledThread.get())) {
                assertNull(hookFailure.get(), "the hook failed");
                assertTrue(System.nanoTime() < deadline, "no other delivery was attempted during the stalled one");
            }
            if (first == null) {
                resume.countDown();
                first = consumer.receive(Duration.ofSeconds(30));
            }
            assertNotNull(first, "a message must be delivered");
            assertNull(hookFailure.get(), "the hook failed");
            received.add(first.value());
            consumer.acknowledgeCumulative(first.id());

            MessageIdV5 firstId = (MessageIdV5) first.id();
            String firstTopic = sent.get(first.value()).topic();
            Map<String, Map<Long, org.apache.pulsar.client.api.MessageId>> covered = firstId.multiTopicVector() != null
                    ? firstId.multiTopicVector() : Map.of(firstTopic, firstId.positionVector());
            awaitAcked(covered);
            SoftAssert softly = new SoftAssert();
            softly.assertEquals(covered, Map.of(firstTopic, Map.of(firstId.segmentId(), firstId.v4MessageId())),
                    "the first message's vector must cover only that message");
            softly.assertEquals(ackedButNotReceived(sent, received), Set.of(),
                    "messages acknowledged without having been received");
            softly.assertAll();
        } finally {
            resume.countDown();
            consumer.close();
        }

        // Whatever the application didn't receive must be delivered to the subscription's next consumer.
        StreamConsumer<String> next = track(builder.subscribe());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!received.containsAll(sent.keySet())) {
            Message<String> msg = next.receive(Duration.ofSeconds(1));
            if (msg != null) {
                received.add(msg.value());
            } else if (System.nanoTime() > deadline) {
                Set<String> missing = new TreeSet<>(sent.keySet());
                missing.removeAll(received);
                fail("not redelivered in time: " + missing + ", of which acknowledged at the broker, so lost: "
                        + ackedButNotReceived(sent, received));
            }
        }
    }

    /** Whether a thread is entering a synchronized block of a stream consumer that the owner is in. */
    private static boolean isDeliveryWaitingFor(Thread owner) {
        var threads = ManagementFactory.getThreadMXBean();
        for (ThreadInfo info : threads.getThreadInfo(threads.getAllThreadIds(), 1)) {
            if (info != null && info.getThreadState() == Thread.State.BLOCKED
                    && info.getLockOwnerId() == owner.getId() && info.getStackTrace().length > 0) {
                String blockedIn = info.getStackTrace()[0].getClassName();
                if (blockedIn.equals(ScalableStreamConsumer.class.getName())
                        || blockedIn.equals(MultiTopicStreamConsumer.class.getName())) {
                    return true;
                }
            }
        }
        return false;
    }

    /** Wait until the broker has applied the ack of every given position. */
    private void awaitAcked(Map<String, Map<Long, org.apache.pulsar.client.api.MessageId>> positions) {
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            for (var topic : positions.entrySet()) {
                for (var segment : topic.getValue().entrySet()) {
                    assertTrue(isAcked(topic.getKey(), segment.getKey(), segment.getValue()),
                            "the broker must have applied the ack of " + topic.getKey() + " " + segment);
                }
            }
        });
    }

    private Set<String> ackedButNotReceived(Map<String, Sent> sent, Set<String> received) throws Exception {
        Set<String> lost = new TreeSet<>();
        for (var entry : sent.entrySet()) {
            MessageIdV5 id = (MessageIdV5) entry.getValue().id();
            if (!received.contains(entry.getKey())
                    && isAcked(entry.getValue().topic(), id.segmentId(), id.v4MessageId())) {
                lost.add(entry.getKey());
            }
        }
        return lost;
    }

    /** Whether the subscription's cursor on the segment has passed the position. */
    private boolean isAcked(String topic, long segmentId, org.apache.pulsar.client.api.MessageId messageId)
            throws Exception {
        String segment = admin.scalableTopics().getStats(topic).getLayout().getSegments().get(segmentId).getName();
        var subscription = (PersistentSubscription) getTopicReference(segment).orElseThrow()
                .getSubscription(SUBSCRIPTION);
        Position markDeleted = subscription.getCursor().getMarkDeletedPosition();
        MessageIdAdv id = (MessageIdAdv) messageId;
        return PositionFactory.create(id.getLedgerId(), id.getEntryId()).compareTo(markDeleted) <= 0;
    }
}
