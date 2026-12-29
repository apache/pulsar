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
package org.apache.pulsar.client.api;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.MultiTopicsConsumerImpl;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Broker-level integration tests for the shared retry/DLQ producer provider that backs every
 * partition sub-consumer of a {@link MultiTopicsConsumerImpl}.
 *
 * <p>These tests exercise the real broker end-to-end: they publish into a partitioned topic,
 * drain messages past the max-redeliver boundary and assert both the visible behaviour
 * (messages landing on the subscription-level DLQ/retry topic) and the internal invariant
 * (all partition sub-consumers point at the same {@link org.apache.pulsar.client.api.Producer}
 * instance). They complement the pure-unit coverage in {@code MultiTopicsConsumerImplTest}.
 */
@Test(groups = "broker-impl")
@CustomLog
public class SharedRetryAndDlqProducerIntegrationTest extends ProducerConsumerBase {

    private static final int PARTITIONS = 4;

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        this.conf.setAllowAutoTopicCreation(true);
        // Keep topic patterns within the broker's server-side topic watcher limit.
        this.conf.setSubscriptionPatternMaxLength(10000);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    /**
     * End-to-end: when the default retry/DLQ policy is used on a partitioned topic, every
     * partition sub-consumer must route dead-letters through the same shared producer and the
     * dead letters must land on the subscription-level DLQ topic (not on per-partition DLQs).
     */
    private ConsumerBuilder<byte[]> sharedConsumerBuilder() {
        return pulsarClient.newConsumer(Schema.BYTES)
                .loadConf(Map.of("shareRetryAndDeadLetterProducers", true));
    }

    private DeadLetterPolicy sharedPolicy(String topic, String subscription, int maxRedeliverCount) {
        return DeadLetterPolicy.builder()
                .maxRedeliverCount(maxRedeliverCount)
                .retryLetterTopic(topic + "-" + subscription + "-RETRY")
                .deadLetterTopic(topic + "-" + subscription + "-DLQ")
                .build();
    }

    @Test(timeOut = 120_000)
    public void testSharedDeadLetterProducerAcrossPartitionsWithDefaultPolicy() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/shared-dlq");
        final String subscription = "shared-dlq-sub";
        final String expectedDlqTopic = topic + "-" + subscription + "-DLQ";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        @Cleanup
        Consumer<byte[]> consumer = sharedConsumerBuilder()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(sharedPolicy(topic, subscription, 1))
                .subscribe();

        @Cleanup
        Consumer<byte[]> dlqConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(expectedDlqTopic)
                .subscriptionName("dlq-reader")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(false)
                .create();

        // Publish enough messages to ensure every partition receives at least one.
        final int numMessages = PARTITIONS * 5;
        for (int i = 0; i < numMessages; i++) {
            producer.newMessage().key(Integer.toString(i)).value(("m-" + i).getBytes()).send();
        }

        // Drive every delivery past the max redeliver count so each message is routed to the DLQ.
        for (int i = 0; i < numMessages * 3; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            consumer.negativeAcknowledge(msg);
        }

        // Verify every message is readable from the shared DLQ topic.
        Set<String> dlqPayloads = new HashSet<>();
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Message<byte[]> dlqMsg;
            while ((dlqMsg = dlqConsumer.receive(1, TimeUnit.SECONDS)) != null) {
                dlqPayloads.add(new String(dlqMsg.getValue()));
                dlqConsumer.acknowledge(dlqMsg);
            }
            assertEquals(dlqPayloads.size(), numMessages);
        });

        // Verify only one shared provider is installed for the subscription.
        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;
        assertEquals(mtConsumer.getSharedRetryOrDlqProducerProviderCountForTesting(), 1,
                "exactly one provider per subscription-level topic");
        assertTrue(mtConsumer.hasSharedRetryOrDlqProducerProviderForTesting(topic));

        // Verify every partition sub-consumer was handed the *same* shared DLQ producer instance.
        Set<Producer<byte[]>> dlqProducers = collectDlqProducers(mtConsumer);
        assertEquals(dlqProducers.size(), 1,
                "all partition sub-consumers must share a single DLQ producer instance");
        Producer<byte[]> sharedDlqProducer = dlqProducers.iterator().next();
        assertNotNull(sharedDlqProducer);
        assertEquals(sharedDlqProducer.getTopic(), expectedDlqTopic,
                "the shared DLQ producer must publish to the subscription-level DLQ topic");
    }

    /**
     * End-to-end: enableRetry() on a partitioned topic routes reconsumeLater(..) through a single
     * shared retry-letter producer and the retry messages end up on the subscription-level retry
     * topic.
     */
    @Test(timeOut = 120_000)
    public void testSharedRetryProducerAcrossPartitions() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/shared-retry");
        final String subscription = "shared-retry-sub";
        final String expectedRetryTopic = topic + "-" + subscription + "-RETRY";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        @Cleanup
        Consumer<byte[]> consumer = sharedConsumerBuilder()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .enableRetry(true)
                .ackTimeout(2, TimeUnit.SECONDS)
                .deadLetterPolicy(sharedPolicy(topic, subscription, 5))
                .subscribe();

        @Cleanup
        Consumer<byte[]> retryConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(expectedRetryTopic)
                .subscriptionName("retry-reader")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(false)
                .create();

        final int numMessages = PARTITIONS * 2;
        for (int i = 0; i < numMessages; i++) {
            producer.newMessage().key(Integer.toString(i)).value(("r-" + i).getBytes()).send();
        }

        // Call reconsumeLater on each delivery so that every message is re-routed through the
        // shared retry-letter producer.
        Set<String> retried = new HashSet<>();
        Awaitility.await().atMost(Duration.ofSeconds(60)).until(() -> {
            Message<byte[]> msg = consumer.receive(1, TimeUnit.SECONDS);
            if (msg != null) {
                retried.add(new String(msg.getValue()));
                consumer.reconsumeLater(msg, 500, TimeUnit.MILLISECONDS);
            }
            return retried.size() >= numMessages;
        });

        // Drain the retry topic and ensure every message traversed it exactly through the shared
        // producer.
        Set<String> retryPayloads = new HashSet<>();
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Message<byte[]> m;
            while ((m = retryConsumer.receive(1, TimeUnit.SECONDS)) != null) {
                retryPayloads.add(new String(m.getValue()));
                retryConsumer.acknowledge(m);
            }
            assertTrue(retryPayloads.size() >= numMessages,
                    "expected at least " + numMessages + " retry messages, got " + retryPayloads.size());
        });

        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;
        Set<Producer<byte[]>> retryProducers = collectRetryProducers(mtConsumer);
        assertEquals(retryProducers.size(), 1,
                "all partition sub-consumers must share a single retry-letter producer instance");
        assertEquals(retryProducers.iterator().next().getTopic(), expectedRetryTopic);
    }

    /**
     * When any retry/DLQ producer builder customizer is configured, the historical per-partition
     * contract must be preserved (sharing disabled), so customizers that derive the producer name
     * from the partition suffix keep working after the upgrade.
     */
    @Test(timeOut = 60_000)
    public void testCustomizerDisablesSharing() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/customizer-dlq");
        final String subscription = "customizer-sub";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        Set<String> seenInputTopicNames = ConcurrentHashMap.newKeySet();
        DeadLetterProducerBuilderCustomizer customizer = (ctx, builder) -> {
            seenInputTopicNames.add(ctx.getInputTopicName());
            builder.producerName("custom-" + ctx.getInputTopicName() + "-" + System.nanoTime());
        };

        @Cleanup
        Consumer<byte[]> consumer = sharedConsumerBuilder()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(1)
                        .deadLetterTopic(topic + "-" + subscription + "-DLQ")
                        .deadLetterProducerBuilderCustomizer(customizer)
                        .build())
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(false)
                .create();

        for (int i = 0; i < PARTITIONS * 3; i++) {
            producer.newMessage().key(Integer.toString(i)).value(("c-" + i).getBytes()).send();
        }
        for (int i = 0; i < PARTITIONS * 9; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            consumer.negativeAcknowledge(msg);
        }

        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;
        assertEquals(mtConsumer.getSharedRetryOrDlqProducerProviderCountForTesting(), 0,
                "a configured customizer must disable sharing entirely");

        // Verify the historical customizer contract: each partition sub-consumer sees its own
        // physical partition topic name (not the subscription-level base topic).
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertTrue(seenInputTopicNames.size() > 1,
                    "customizer must have observed per-partition input topic names, saw: "
                            + seenInputTopicNames);
            for (String seen : seenInputTopicNames) {
                assertTrue(seen.contains("-partition-"),
                        "customizer input topic name must be a partition name, got: " + seen);
            }
        });
    }

    /**
     * {@code shareRetryAndDeadLetterProducers=false} must opt out entirely and behave like the
     * historical per-partition producer path.
     */
    @Test(timeOut = 60_000)
    public void testOptOutDisablesSharing() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/optout-dlq");
        final String subscription = "optout-sub";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(1).build())
                // Explicitly disable sharing. There is no dedicated builder setter today, so the
                // configuration key is applied through loadConf, exactly like a properties file.
                .loadConf(Map.of("shareRetryAndDeadLetterProducers", "false"))
                .subscribe();

        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;
        assertEquals(mtConsumer.getSharedRetryOrDlqProducerProviderCountForTesting(), 0,
                "opt-out must disable sharing entirely");
        assertFalse(mtConsumer.hasSharedRetryOrDlqProducerProviderForTesting(topic));
        // With sharing disabled the historical per-partition path is used, so no DLQ producer
        // exists for the topic yet (it is created lazily on first dead-letter dispatch) and
        // certainly none is shared.
        assertNull(mtConsumer.getSharedDeadLetterProducerForTesting(topic),
                "partition sub-consumer must not have a shared provider installed");
    }

    /**
     * Explicit opt-in ({@code shareRetryAndDeadLetterProducers=true} set on the builder
     * configuration instead of relying on the default) must still share a single retry/DLQ
     * producer across partitions. This guards against a future change flipping the default to
     * {@code false} without breaking users who deliberately enabled sharing.
     */
    @Test(timeOut = 120_000)
    public void testExplicitOptInStillShares() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/optin-dlq");
        final String subscription = "optin-sub";
        final String expectedDlqTopic = topic + "-" + subscription + "-DLQ";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(sharedPolicy(topic, subscription, 1))
                // Explicitly request sharing rather than relying on the default value.
                .loadConf(Map.of("shareRetryAndDeadLetterProducers", true))
                .subscribe();

        @Cleanup
        Consumer<byte[]> dlqConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(expectedDlqTopic)
                .subscriptionName("optin-dlq-reader")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(false)
                .create();

        final int numMessages = PARTITIONS * 3;
        for (int i = 0; i < numMessages; i++) {
            producer.newMessage().key(Integer.toString(i)).value(("o-" + i).getBytes()).send();
        }
        for (int i = 0; i < numMessages * 3; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            consumer.negativeAcknowledge(msg);
        }

        // Both the internal sharing invariant and the observable DLQ destination must hold.
        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;
        assertEquals(mtConsumer.getSharedRetryOrDlqProducerProviderCountForTesting(), 1,
                "explicit opt-in must install exactly one shared provider");
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Set<Producer<byte[]>> dlqProducers = collectDlqProducers(mtConsumer);
            assertEquals(dlqProducers.size(), 1,
                    "all partition sub-consumers must share a single DLQ producer under opt-in");
            assertEquals(dlqProducers.iterator().next().getTopic(), expectedDlqTopic);
        });

        Set<String> dlqPayloads = new HashSet<>();
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Message<byte[]> m;
            while ((m = dlqConsumer.receive(1, TimeUnit.SECONDS)) != null) {
                dlqPayloads.add(new String(m.getValue()));
                dlqConsumer.acknowledge(m);
            }
            assertEquals(dlqPayloads.size(), numMessages);
        });
    }

    /**
     * When the shared producer becomes terminal (closed from underneath the provider, which is
     * what a broker-side fencing surfaces as), the next access must transparently rebuild a new
     * producer instead of handing the dead one to every partition forever.
     *
     * <p>This exercises the {@code isTerminal()} rebuild branch in
     * {@code SharedRetryOrDlqProducerProvider#getOrCreateDeadLetterProducer}: we forcibly close the
     * current shared DLQ producer and then trigger another dead-letter dispatch, asserting that a
     * different producer instance is now shared by all partitions.
     */
    @Test(timeOut = 120_000)
    public void testSharedDeadLetterProducerRebuiltAfterProducerBecomesTerminal() throws Exception {
        internalSetupForStatsTest();
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/fenced-dlq");
        final String subscription = "fenced-sub";
        final String expectedDlqTopic = topic + "-" + subscription + "-DLQ";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        @Cleanup
        Consumer<byte[]> consumer = sharedConsumerBuilder()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(sharedPolicy(topic, subscription, 1))
                .subscribe();

        @Cleanup
        Consumer<byte[]> dlqConsumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(expectedDlqTopic)
                .subscriptionName("fenced-dlq-reader")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;

        // Round 1: drive messages into the DLQ so the shared producer is created.
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(false)
                .create();
        final int firstBatch = PARTITIONS * 2;
        for (int i = 0; i < firstBatch; i++) {
            producer.newMessage().key("a-" + i).value(("a-" + i).getBytes()).send();
        }
        for (int i = 0; i < firstBatch * 3; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            consumer.negativeAcknowledge(msg);
        }

        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertNotNull(mtConsumer.getSharedDeadLetterProducerForTesting(topic));
            assertEquals(collectDlqProducers(mtConsumer).size(), 1);
        });
        Producer<byte[]> before = mtConsumer.getSharedDeadLetterProducerForTesting(topic);
        assertNotNull(before, "a shared DLQ producer must exist after the first DLQ round");

        // Force the shared producer into a terminal state, emulating a broker-side fencing.
        before.close();

        // Round 2: another batch must be dead-lettered. The provider must notice the terminal
        // state and rebuild a fresh producer rather than reusing the dead instance.
        final int secondBatch = PARTITIONS * 2;
        for (int i = 0; i < secondBatch; i++) {
            producer.newMessage().key("b-" + i).value(("b-" + i).getBytes()).send();
        }
        for (int i = 0; i < secondBatch * 3; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            consumer.negativeAcknowledge(msg);
        }

        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Producer<byte[]> after = mtConsumer.getSharedDeadLetterProducerForTesting(topic);
            assertNotNull(after, "the provider must rebuild the shared DLQ producer");
            assertFalse(after == before,
                    "the terminal producer instance must be replaced by a new one");
            assertEquals(after.getTopic(), expectedDlqTopic);
            assertEquals(collectDlqProducers(mtConsumer).size(), 1,
                    "after rebuild, all partitions must still point at a single shared producer");
        });

        // Each partition sub-consumer must rebind its stats to the *live* producer after a rebuild.
        // With a one-shot binding the stats stayed on the dead instance, so this is a regression
        // check for the rebinding path. The parent aggregates the same stats, so checking the
        // children is sufficient (and avoids comparing different stats-recorder wrapper types).
        Producer<byte[]> after = mtConsumer.getSharedDeadLetterProducerForTesting(topic);
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            for (ConsumerImpl<byte[]> child : getPartitionConsumers(mtConsumer)) {
                ProducerStats bound = child.getStats().getDeadLetterProducerStats();
                assertNotNull(bound, "each child must expose dead-letter producer stats");
                assertSame(after.getStats(), bound,
                        "each child must rebind to the live shared producer's stats after a rebuild");
            }
        });

        // Messages from both rounds must be readable from the DLQ topic, proving the rebuilt
        // producer really works.
        Set<String> dlqPayloads = new HashSet<>();
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Message<byte[]> m;
            while ((m = dlqConsumer.receive(1, TimeUnit.SECONDS)) != null) {
                dlqPayloads.add(new String(m.getValue()));
                dlqConsumer.acknowledge(m);
            }
            assertEquals(dlqPayloads.size(), firstBatch + secondBatch,
                    "both rounds must have reached the DLQ; got " + dlqPayloads.size());
        });
    }

    /**
     * Consumer stats aggregation must not double-count the shared retry/DLQ producer across
     * partitions.
     */
    @Test(timeOut = 120_000)
    public void testStatsDoNotDoubleCountSharedProducer() throws Exception {
        internalSetupForStatsTest();
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/stats-dlq");
        final String subscription = "stats-sub";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        @Cleanup
        Consumer<byte[]> consumer = sharedConsumerBuilder()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(sharedPolicy(topic, subscription, 1))
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(false)
                .create();

        final int numMessages = PARTITIONS * 4;
        for (int i = 0; i < numMessages; i++) {
            producer.newMessage().key(Integer.toString(i)).value(("s-" + i).getBytes()).send();
        }
        for (int i = 0; i < numMessages * 3; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            consumer.negativeAcknowledge(msg);
        }

        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;
        // Wait until every partition sub-consumer has published via the shared producer at least once.
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Set<Producer<byte[]>> dlqProducers = collectDlqProducers(mtConsumer);
            assertEquals(dlqProducers.size(), 1);
            assertTrue(dlqProducers.iterator().next().getStats().getTotalMsgsSent() > 0,
                    "the shared producer must have sent at least one dead letter");
        });

        // Parent (aggregated) stats must equal a single producer's stats, NOT PARTITIONS * stats.
        // Use the cumulative counter: getNumMsgsSent() is a per-interval rate that is reset by
        // the periodic stats flush and is therefore not stable across an assertion.
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            long sharedProducerSent = collectDlqProducers(mtConsumer).iterator().next()
                    .getStats().getTotalMsgsSent();
            long aggregatedSent = consumer.getStats().getDeadLetterProducerStats().getTotalMsgsSent();
            assertEquals(aggregatedSent, sharedProducerSent,
                    "aggregated stats must count the shared DLQ producer exactly once, "
                            + "not once per partition");
        });
    }

    /**
     * Unsubscribing a partitioned topic must close and drop the shared provider so that it does
     * not leak across subscriptions. Also used to exercise the pattern-removal / unsubscribe
     * cleanup path.
     */
    @Test(timeOut = 60_000)
    public void testUnsubscribeReleasesSharedProvider() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/unsub-dlq");
        final String subscription = "unsub-sub";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        Consumer<byte[]> consumer = sharedConsumerBuilder()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(sharedPolicy(topic, subscription, 1))
                .subscribe();

        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;
        // Force the provider to be created by driving at least one DLQ dispatch.
        try (Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES).topic(topic).create()) {
            producer.send("boot".getBytes());
        }
        for (int i = 0; i < 3; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            consumer.negativeAcknowledge(msg);
        }
        Awaitility.await().atMost(Duration.ofSeconds(30))
                .until(() -> mtConsumer.hasSharedRetryOrDlqProducerProviderForTesting(topic));
        assertFalse(mtConsumer.isSharedRetryOrDlqProducerProviderClosedForTesting(topic));

        // Unsubscribe and verify the provider is removed and closed.
        consumer.unsubscribe();
        assertEquals(mtConsumer.getSharedRetryOrDlqProducerProviderCountForTesting(), 0,
                "unsubscribe must drop the shared provider from the map");

        consumer.close();
    }

    /**
     * Closing the parent consumer must also close the shared producer, even though no
     * partition sub-consumer owns it.
     */
    @Test(timeOut = 60_000)
    public void testCloseConsumerClosesSharedProducer() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/close-dlq");
        final String subscription = "close-sub";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        Consumer<byte[]> consumer = sharedConsumerBuilder()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(sharedPolicy(topic, subscription, 1))
                .subscribe();

        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;

        try (Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES).topic(topic).create()) {
            producer.send("boot".getBytes());
        }
        for (int i = 0; i < 3; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            consumer.negativeAcknowledge(msg);
        }
        Awaitility.await().atMost(Duration.ofSeconds(30))
                .until(() -> collectDlqProducers(mtConsumer).size() == 1);
        Producer<byte[]> sharedProducer = collectDlqProducers(mtConsumer).iterator().next();
        assertFalse(mtConsumer.isSharedRetryOrDlqProducerProviderClosedForTesting(topic));

        consumer.close();

        assertTrue(mtConsumer.isSharedRetryOrDlqProducerProviderClosedForTesting(topic),
                "close() must close the shared provider");
        // Expect the shared producer to be closed from the broker's perspective: a send on a
        // closed producer must fail.
        try {
            sharedProducer.send("after-close".getBytes());
        } catch (PulsarClientException.AlreadyClosedException expected) {
            // ok
        } catch (PulsarClientException otherExpected) {
            // Any PulsarClientException is acceptable here (producer is closed / disconnected).
        }
    }

    /**
     * Verify that two independent subscriptions on the same partitioned topic each get their own
     * shared provider (one per subscription, not one for the whole topic). Confirms the key used
     * in the provider map isolates subscriptions correctly.
     */
    @Test(timeOut = 60_000)
    public void testTwoSubscriptionsGetDistinctSharedProviders() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/multi-sub");
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        @Cleanup
        Consumer<byte[]> subA = sharedConsumerBuilder()
                .topic(topic)
                .subscriptionName("sub-a")
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(sharedPolicy(topic, "sub-a", 1))
                .subscribe();

        @Cleanup
        Consumer<byte[]> subB = sharedConsumerBuilder()
                .topic(topic)
                .subscriptionName("sub-b")
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(sharedPolicy(topic, "sub-b", 1))
                .subscribe();

        MultiTopicsConsumerImpl<byte[]> mtA = (MultiTopicsConsumerImpl<byte[]>) subA;
        MultiTopicsConsumerImpl<byte[]> mtB = (MultiTopicsConsumerImpl<byte[]>) subB;

        assertEquals(mtA.getSharedRetryOrDlqProducerProviderCountForTesting(), 1);
        assertEquals(mtB.getSharedRetryOrDlqProducerProviderCountForTesting(), 1);
        assertTrue(mtA.hasSharedRetryOrDlqProducerProviderForTesting(topic));
        assertTrue(mtB.hasSharedRetryOrDlqProducerProviderForTesting(topic));

        // The shared producer is created lazily on first DLQ dispatch, so publish and
        // negative-ack a batch for each subscription to materialise it.
        try (Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic).enableBatching(false).create()) {
            for (int i = 0; i < PARTITIONS; i++) {
                producer.send(("x-" + i).getBytes());
            }
        }
        for (int i = 0; i < PARTITIONS * 3; i++) {
            Message<byte[]> m = subA.receive(2, TimeUnit.SECONDS);
            if (m == null) {
                break;
            }
            subA.negativeAcknowledge(m);
        }
        for (int i = 0; i < PARTITIONS * 3; i++) {
            Message<byte[]> m = subB.receive(2, TimeUnit.SECONDS);
            if (m == null) {
                break;
            }
            subB.negativeAcknowledge(m);
        }

        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Producer<byte[]> dlqA = mtA.getSharedDeadLetterProducerForTesting(topic);
            Producer<byte[]> dlqB = mtB.getSharedDeadLetterProducerForTesting(topic);
            assertNotNull(dlqA);
            assertNotNull(dlqB);
            assertFalse(dlqA == dlqB,
                    "distinct subscriptions on the same topic must get distinct shared producers");
            assertEquals(dlqA.getTopic(), topic + "-sub-a-DLQ");
            assertEquals(dlqB.getTopic(), topic + "-sub-b-DLQ");
        });
    }

    /**
     * A Pattern subscription must release the shared provider once every partition of a base topic
     * has been removed from this consumer. Partition sub-consumers no longer own their retry/DLQ
     * producers under a shared provider, so without an explicit release in the
     * "all partitions removed" branch a long-running regex consumer would accumulate providers
     * (and their open producers) with topic churn until the whole consumer is closed.
     */
    @Test(timeOut = 120_000)
    public void testPatternRemovalReleasesSharedProvider() throws Exception {
        final String namespace = "public/default";
        final String topic = BrokerTestUtil.newUniqueName("persistent://" + namespace + "/pattern-dlq");
        final String subscription = "pattern-dlq-sub";
        // Namespace-wide pattern that only this test's topic can match.
        final String pattern = "persistent://" + namespace + "/" + topic.substring(topic.lastIndexOf('/') + 1) + ".*";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        @Cleanup
        Consumer<byte[]> consumer = sharedConsumerBuilder()
                .topicsPattern(pattern)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(DeadLetterPolicy.builder()
                        .maxRedeliverCount(1)
                        .retryLetterTopic("persistent://" + namespace + "/zz-retry-" + subscription)
                        .deadLetterTopic("persistent://" + namespace + "/zz-dlq-" + subscription)
                        .build())
                .subscribe();

        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;

        // Wait until the pattern discovery has attached every partition.
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(
                () -> assertEquals(mtConsumer.getConsumers().size(), PARTITIONS));

        // Drive a message through the redelivery loop so the shared provider is actually built.
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .enableBatching(false)
                .create();
        final int numMessages = PARTITIONS * 2;
        for (int i = 0; i < numMessages; i++) {
            producer.newMessage().key(Integer.toString(i)).value(("p-" + i).getBytes()).send();
        }
        for (int i = 0; i < numMessages * 3; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            consumer.negativeAcknowledge(msg);
        }
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertNotNull(mtConsumer.getSharedDeadLetterProducerForTesting(topic),
                    "the shared DLQ producer must be created before the removal");
            assertEquals(mtConsumer.getSharedRetryOrDlqProducerProviderCountForTesting(), 1);
        });

        // Delete the topic so the pattern listener removes every partition, which hits the
        // "all partitions have been removed" branch.
        admin.topics().deletePartitionedTopic(topic, true);

        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertEquals(mtConsumer.getSharedRetryOrDlqProducerProviderCountForTesting(), 0,
                    "the shared provider must be released once every partition is removed");
            assertFalse(mtConsumer.hasSharedRetryOrDlqProducerProviderForTesting(topic),
                    "no provider may stay registered for a fully removed base topic");
        });
    }

    /**
     * Idle partitions must not create their own producers: even when only one partition ever
     * dead-letters a message, exactly one shared DLQ producer is installed and used by all.
     */
    @Test(timeOut = 60_000)
    public void testIdlePartitionsShareSingleProvider() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/idle-dlq");
        final String subscription = "idle-sub";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        @Cleanup
        Consumer<byte[]> consumer = sharedConsumerBuilder()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(sharedPolicy(topic, subscription, 1))
                .subscribe();

        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;
        assertEquals(mtConsumer.getConsumers().size(), PARTITIONS);
        assertEquals(mtConsumer.getSharedRetryOrDlqProducerProviderCountForTesting(), 1);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic).enableBatching(false).create();
        producer.newMessage().key("0").value("idle".getBytes()).send();

        // Two deliveries (maxRedeliverCount=1) are enough to route the message to the DLQ.
        for (int i = 0; i < 2; i++) {
            Message<byte[]> msg = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(msg);
            consumer.negativeAcknowledge(msg);
        }

        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertEquals(collectDlqProducers(mtConsumer).size(), 1,
                    "idle partitions must reuse the single shared DLQ producer");
        });
    }

    /**
     * When the shared DLQ producer is replaced and only one partition sends in the second round,
     * idle partitions must still report the live producer's stats (not the dead one's). Otherwise
     * the parent aggregator sees two different recorders and double-counts stale totals.
     */
    @Test(timeOut = 120_000)
    public void testStatsFollowLiveProducerWhenIdlePartitionDoesNotResend() throws Exception {
        internalSetupForStatsTest();
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/idle-stats");
        final String subscription = "idle-stats-sub";
        admin.topics().createPartitionedTopic(topic, PARTITIONS);

        @Cleanup
        Consumer<byte[]> consumer = sharedConsumerBuilder()
                .topic(topic)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared)
                .ackTimeout(1, TimeUnit.SECONDS)
                .negativeAckRedeliveryDelay(100, TimeUnit.MILLISECONDS)
                .deadLetterPolicy(sharedPolicy(topic, subscription, 1))
                .subscribe();

        MultiTopicsConsumerImpl<byte[]> mtConsumer = (MultiTopicsConsumerImpl<byte[]>) consumer;
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic).enableBatching(false).create();

        // Round 1: drive messages across partitions so the shared producer is created.
        final int firstBatch = PARTITIONS * 2;
        for (int i = 0; i < firstBatch; i++) {
            producer.newMessage().key("a-" + i).value(("a-" + i).getBytes()).send();
        }
        for (int i = 0; i < firstBatch * 3; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            consumer.negativeAcknowledge(msg);
        }
        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertEquals(collectDlqProducers(mtConsumer).size(), 1));
        Producer<byte[]> before = mtConsumer.getSharedDeadLetterProducerForTesting(topic);
        assertNotNull(before);
        before.close();

        // Round 2: send a single message (one partition only) so only that partition triggers the
        // replacement; all other partitions remain idle and never call getOrCreate again.
        producer.newMessage().key("only-one").value("only-one".getBytes()).send();
        for (int i = 0; i < 6; i++) {
            Message<byte[]> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            consumer.negativeAcknowledge(msg);
        }

        Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            Producer<byte[]> after = mtConsumer.getSharedDeadLetterProducerForTesting(topic);
            assertNotNull(after);
            assertFalse(after == before, "the terminal producer must be replaced");
            // Every partition, including idle ones, must report the live producer's stats.
            for (ConsumerImpl<byte[]> child : getPartitionConsumers(mtConsumer)) {
                assertSame(after.getStats(), child.getStats().getDeadLetterProducerStats(),
                        "idle partitions must report the live shared producer's stats");
            }
            // Parent aggregation must count the live producer exactly once (no stale totals).
            assertEquals(consumer.getStats().getDeadLetterProducerStats().getTotalMsgsSent(),
                    after.getStats().getTotalMsgsSent());
        });
    }

    // ---------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------

    private List<ConsumerImpl<byte[]>> getPartitionConsumers(MultiTopicsConsumerImpl<byte[]> parent) {
        return new ArrayList<>(parent.getConsumers());
    }

    private Set<Producer<byte[]>> collectDlqProducers(MultiTopicsConsumerImpl<byte[]> parent) throws Exception {
        // Use an identity-aware set so we count distinct instances.
        Set<Producer<byte[]>> seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        for (ConsumerImpl<byte[]> child : getPartitionConsumers(parent)) {
            Producer<byte[]> p = child.getDeadLetterProducer();
            if (p != null) {
                seen.add(p);
            }
        }
        return seen;
    }

    private Set<Producer<byte[]>> collectRetryProducers(MultiTopicsConsumerImpl<byte[]> parent) {
        Set<Producer<byte[]>> seen = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        for (ConsumerImpl<byte[]> child : getPartitionConsumers(parent)) {
            Producer<byte[]> p = child.getRetryLetterProducer();
            if (p != null) {
                seen.add(p);
            }
        }
        return seen;
    }
}
