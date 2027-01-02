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

import static org.apache.bookkeeper.mledger.ManagedCursor.CURSOR_INTERNAL_PROPERTY_PREFIX;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.Metric;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.parseMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Multimap;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import lombok.Cleanup;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.PulsarMockLedgerHandle;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.impl.LedgerMetadataUtils;
import org.apache.commons.lang3.mutable.MutableInt;
import org.apache.pulsar.PrometheusMetricsTestUtil;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.delayed.BucketDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicFencedException;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class BucketDelayedDeliveryTest extends DelayedDeliveryTest {

    @BeforeClass
    @Override
    public void setup() throws Exception {
        conf.setDelayedDeliveryTrackerFactoryClassName(BucketDelayedDeliveryTrackerFactory.class.getName());
        conf.setDelayedDeliveryMaxNumBuckets(10);
        conf.setDelayedDeliveryMaxTimeStepPerBucketSnapshotSegmentSeconds(1);
        conf.setDelayedDeliveryMaxIndexesPerBucketSnapshotSegment(10);
        conf.setDelayedDeliveryMinIndexCountPerBucket(50);
        conf.setManagedLedgerMaxEntriesPerLedger(50);
        conf.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        super.setup();
    }

    @Override
    @AfterClass(alwaysRun = true)
    public void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider
    public Object[][] delayedSubscriptionTypes() {
        return new Object[][]{{SubscriptionType.Shared}, {SubscriptionType.Key_Shared}};
    }

    @Test(dataProvider = "delayedSubscriptionTypes")
    public void testNonDurableDelayedSnapshots(SubscriptionType type) throws Exception {
        String namespace = BrokerTestUtil.newUniqueName("public/non-durable-delayed");
        admin.namespaces().createNamespace(namespace);
        // A non-durable subscription doesn't keep ledgers from being trimmed, even before it has read them.
        admin.namespaces().setRetention(namespace, new RetentionPolicies(-1, -1));
        String topic = "persistent://" + namespace + "/topic";
        List<Long> snapshots;
        PersistentTopic persistentTopic;
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub")
                .subscriptionType(type).subscriptionMode(SubscriptionMode.NonDurable).subscribe();
             Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
            for (int i = 0; i < 200; i++) {
                producer.newMessage().key("key").value(new byte[1]).deliverAfter(1, TimeUnit.HOURS).send();
            }
            persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
            PersistentSubscription sub = persistentTopic.getSubscription("sub");
            Awaitility.await().until(() -> sub.getDispatcher().getNumberOfDelayedMessages() == 200);
            snapshots = sub.getCursor().getCursorProperties().entrySet().stream()
                    .filter(e -> e.getKey().startsWith(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX))
                    .map(e -> Long.valueOf(e.getValue())).toList();
        }
        Awaitility.await().until(() -> persistentTopic.getSubscription("sub") == null);
        admin.topics().delete(topic);
        byte[] delayedIndexTopic = topic.getBytes(StandardCharsets.UTF_8);
        Awaitility.await().untilAsserted(() -> {
            List<Long> remaining = pulsarTestContext.getMockBookKeeper().getLedgerMap().values().stream()
                    .filter(ledger -> Arrays.equals(delayedIndexTopic, ledger.getLedgerMetadata().getCustomMetadata()
                            .get(LedgerMetadataUtils.METADATA_PROPERTY_DELAYED_INDEX_TOPIC)))
                    .map(LedgerHandle::getId).toList();
            assertThat(remaining).as("Snapshot ledgers remaining after topic deletion").isEmpty();
        });
        assertThat(snapshots).as("Snapshot references while the subscription was active").isEmpty();
    }

    @Test
    public void testBucketDelayedDeliveryWithAllConsumersDisconnecting() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testDelaysWithAllConsumerDis");

        Consumer<String> c1 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        for (int i = 0; i < 1000; i++) {
            producer.newMessage()
                    .value("msg")
                    .deliverAfter(1, TimeUnit.HOURS)
                    .send();
        }

        Dispatcher dispatcher = pulsar.getBrokerService().getTopicReference(topic)
                .get().getSubscription("sub").getDispatcher();
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(dispatcher.getNumberOfDelayedMessages(), 1000));
        List<String> bucketKeys =
                ((AbstractPersistentDispatcherMultipleConsumers) dispatcher).getCursor().getCursorProperties().keySet()
                        .stream().filter(x -> x.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList();

        c1.close();

        // Attach a new consumer. Since there are no consumers connected, this will trigger the cursor rewind
        @Cleanup
        Consumer<String> c2 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        Dispatcher dispatcher2 = pulsar.getBrokerService().getTopicReference(topic)
                .get().getSubscription("sub").getDispatcher();
        List<String> bucketKeys2 =
                ((AbstractPersistentDispatcherMultipleConsumers) dispatcher2).getCursor().getCursorProperties().keySet()
                        .stream().filter(x -> x.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList();

        Awaitility.await().untilAsserted(() -> Assert.assertEquals(dispatcher2.getNumberOfDelayedMessages(), 1000));
        Assert.assertEquals(bucketKeys, bucketKeys2);
    }

    @Test
    public void testResetCursorClearsDelayedMessages() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testResetClearsDelayed");

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        for (int i = 0; i < 100; i++) {
            producer.newMessage()
                    .value("msg")
                    .deliverAfter(1, TimeUnit.HOURS)
                    .send();
        }

        Dispatcher dispatcher = pulsar.getBrokerService().getTopicReference(topic)
                .get().getSubscription("sub").getDispatcher();
        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(dispatcher.getNumberOfDelayedMessages(), 100));
        List<String> bucketKeys =
                ((AbstractPersistentDispatcherMultipleConsumers) dispatcher).getCursor().getCursorProperties()
                        .keySet().stream().filter(x -> x.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList();
        assertFalse(bucketKeys.isEmpty());

        consumer.close();

        admin.topics().resetCursor(topic, "sub", MessageId.earliest);

        assertEquals(dispatcher.getNumberOfDelayedMessages(), 0,
                "The delayed delivery tracker should be cleared by the cursor reset");
        List<String> bucketKeysAfterReset =
                ((AbstractPersistentDispatcherMultipleConsumers) dispatcher).getCursor().getCursorProperties()
                        .keySet().stream().filter(x -> x.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList();
        assertTrue(bucketKeysAfterReset.isEmpty(),
                "The bucket cursor properties should be removed by the cursor reset");
    }

    @Test
    public void testResetCursorWithoutDispatcherCleansResidualBucketSnapshots() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testResetNoDispatcher");

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        for (int i = 0; i < 100; i++) {
            producer.newMessage()
                    .value("msg")
                    .deliverAfter(1, TimeUnit.HOURS)
                    .send();
        }

        PersistentSubscription subscription = (PersistentSubscription) pulsar.getBrokerService()
                .getTopicReference(topic).get().getSubscription("sub");
        Dispatcher dispatcher = subscription.getDispatcher();
        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(dispatcher.getNumberOfDelayedMessages(), 100));
        List<String> bucketKeys = subscription.getCursor().getCursorProperties().keySet().stream()
                .filter(x -> x.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList();
        assertFalse(bucketKeys.isEmpty());

        consumer.close();
        admin.topics().unload(topic);

        admin.topics().resetCursor(topic, "sub", MessageId.earliest);

        PersistentSubscription reloadedSubscription = (PersistentSubscription) pulsar.getBrokerService()
                .getTopicReference(topic).get().getSubscription("sub");
        assertNull(reloadedSubscription.getDispatcher(),
                "No consumer has connected since the topic was reloaded");
        List<String> bucketKeysAfterReset = reloadedSubscription.getCursor().getCursorProperties()
                .keySet().stream().filter(x -> x.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList();
        assertTrue(bucketKeysAfterReset.isEmpty(),
                "A reset without a dispatcher should still remove the residual bucket cursor properties");
    }

    @Test
    public void testResetCursorSucceedsWhenSnapshotLedgerAlreadyDeleted() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testResetLedgerGone");

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        for (int i = 0; i < 100; i++) {
            producer.newMessage()
                    .value("msg")
                    .deliverAfter(1, TimeUnit.HOURS)
                    .send();
        }

        PersistentSubscription subscription = (PersistentSubscription) pulsar.getBrokerService()
                .getTopicReference(topic).get().getSubscription("sub");
        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(subscription.getDispatcher().getNumberOfDelayedMessages(), 100));
        List<String> bucketKeys = subscription.getCursor().getCursorProperties().keySet().stream()
                .filter(x -> x.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList();
        assertFalse(bucketKeys.isEmpty());

        consumer.close();
        admin.topics().unload(topic);
        // Reload the topic before injecting failures, so the managed-ledger open cannot consume
        // one of the programmed failure slots.
        admin.topics().getStats(topic);

        // A snapshot ledger can outlive the cursor property that references it: the ledger delete
        // succeeded and the property removal did not, or the broker crashed in between. The
        // metadata-store BK driver then reports NoSuchLedgerExistsOnMetadataServerException (-25)
        // for the delete, which must be treated like NoSuchLedgerExistsException (-7): already
        // deleted, so the cleanup and the reset succeed instead of failing on every retry.
        for (int i = 0; i < bucketKeys.size(); i++) {
            pulsarTestContext.getMockBookKeeper().failAfter(i,
                    BKException.Code.NoSuchLedgerExistsOnMetadataServerException);
        }

        admin.topics().resetCursor(topic, "sub", MessageId.earliest);

        PersistentSubscription reloadedSubscription = (PersistentSubscription) pulsar.getBrokerService()
                .getTopicReference(topic).get().getSubscription("sub");
        assertNull(reloadedSubscription.getDispatcher(),
                "No consumer has connected since the topic was reloaded");
        List<String> bucketKeysAfterReset = reloadedSubscription.getCursor().getCursorProperties()
                .keySet().stream().filter(x -> x.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList();
        assertTrue(bucketKeysAfterReset.isEmpty(),
                "A snapshot ledger that is already deleted should not block the reset cleanup");
    }

    @Test
    public void testResetCursorSucceedsWhenSnapshotCleanupFails() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testResetCleanupFails");

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        for (int i = 0; i < 100; i++) {
            producer.newMessage()
                    .value("msg")
                    .deliverAfter(1, TimeUnit.HOURS)
                    .send();
        }

        PersistentSubscription subscription = (PersistentSubscription) pulsar.getBrokerService()
                .getTopicReference(topic).get().getSubscription("sub");
        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(subscription.getDispatcher().getNumberOfDelayedMessages(), 100));
        List<String> bucketKeys = subscription.getCursor().getCursorProperties().keySet().stream()
                .filter(x -> x.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList();
        assertFalse(bucketKeys.isEmpty());

        consumer.close();
        admin.topics().unload(topic);
        // Reload the topic before injecting failures, so the managed-ledger open cannot consume
        // one of the programmed failure slots.
        admin.topics().getStats(topic);

        // The delayed state is a derived cache: a cleanup failure must not make the reset itself
        // fail. The failure slot covers the first snapshot delete: the unload has released the
        // snapshot ledger handles, so there is none to close before it. A failed delete aborts the
        // sequenced cleanup, so the first reset settles with the cleanup failed and the
        // WARN-and-continue path engaged.
        pulsarTestContext.getMockBookKeeper().failNow(BKException.Code.LedgerFencedException);

        admin.topics().resetCursor(topic, "sub", MessageId.earliest);

        // The subscription is not fenced after the failed cleanup: a retry succeeds, and a new
        // consumer can subscribe again.
        admin.topics().resetCursor(topic, "sub", MessageId.earliest);

        @Cleanup
        Consumer<String> reconnectedConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
    }

    @Test(timeOut = 60_000)
    public void testResetCursorRedeliversDelayedMessagesAfterReset() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testResetRedelivers");

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        for (int i = 0; i < 100; i++) {
            producer.newMessage()
                    .value("msg-" + i)
                    .deliverAfter(10, TimeUnit.SECONDS)
                    .send();
        }

        Dispatcher dispatcher = pulsar.getBrokerService().getTopicReference(topic)
                .get().getSubscription("sub").getDispatcher();
        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(dispatcher.getNumberOfDelayedMessages(), 100));

        consumer.close();

        admin.topics().resetCursor(topic, "sub", MessageId.earliest);

        // After the reset to the earliest position, a reconnecting consumer must receive every
        // delayed message again, exactly once: the tracker is re-derived from the replayed
        // metadata, not from the pre-reset bucket snapshots.
        @Cleanup
        Consumer<String> reconnectedConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        Set<String> receivedMessages = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            Message<String> message = reconnectedConsumer.receive(30, TimeUnit.SECONDS);
            assertNotNull(message, "Timed out after receiving " + receivedMessages.size() + " messages");
            receivedMessages.add(message.getValue());
        }
        assertEquals(receivedMessages.size(), 100,
                "Every delayed message should be redelivered exactly once after the reset");
    }

    @Test(timeOut = 60_000)
    public void testForwardResetSkipsDelayedMessagesAfterReset() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testResetForwardSkip");

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        for (int i = 0; i < 100; i++) {
            producer.newMessage()
                    .value("msg-" + i)
                    .deliverAfter(3, TimeUnit.SECONDS)
                    .send();
        }

        PersistentSubscription subscription = (PersistentSubscription) pulsar.getBrokerService()
                .getTopicReference(topic).get().getSubscription("sub");
        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(subscription.getDispatcher().getNumberOfDelayedMessages(), 100));
        assertFalse(subscription.getCursor().getCursorProperties().keySet().stream()
                .filter(key -> key.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList().isEmpty());

        consumer.close();

        admin.topics().resetCursor(topic, "sub", MessageId.latest);

        @Cleanup
        Consumer<String> reconnectedConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        // The delayed messages were already due by the time the reconnected consumer attached. A
        // stale tracker or pre-reset bucket snapshot would deliver them; a clean reset must not.
        Message<String> skipped = reconnectedConsumer.receive(8, TimeUnit.SECONDS);
        assertNull(skipped, "Forward reset must not deliver messages it skipped");

        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(subscription.getDispatcher().getNumberOfDelayedMessages(), 0));
        assertTrue(subscription.getCursor().getCursorProperties().keySet().stream()
                .filter(key -> key.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList().isEmpty(),
                "Forward reset should remove the pre-reset bucket cursor properties");
    }

    @Test
    public void testResetCleansResidualSnapshotsAfterSubscriptionTypeSwitch() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testResetTypeSwitch");

        @Cleanup
        Consumer<String> sharedConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        for (int i = 0; i < 100; i++) {
            producer.newMessage()
                    .value("msg")
                    .deliverAfter(1, TimeUnit.HOURS)
                    .send();
        }

        PersistentSubscription subscription = (PersistentSubscription) pulsar.getBrokerService()
                .getTopicReference(topic).get().getSubscription("sub");
        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(subscription.getDispatcher().getNumberOfDelayedMessages(), 100));
        assertFalse(subscription.getCursor().getCursorProperties().keySet().stream()
                .filter(x -> x.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList().isEmpty());

        // Switch the subscription to Exclusive once the Shared consumers are gone. The replacement
        // single-active dispatcher has no bucket tracker, so its delayed-state clear is a no-op.
        sharedConsumer.close();
        @Cleanup
        Consumer<String> exclusiveConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Exclusive)
                .subscribe();
        exclusiveConsumer.close();

        admin.topics().resetCursor(topic, "sub", MessageId.earliest);

        PersistentSubscription resetSubscription = (PersistentSubscription) pulsar.getBrokerService()
                .getTopicReference(topic).get().getSubscription("sub");
        List<String> bucketKeysAfterReset = resetSubscription.getCursor().getCursorProperties()
                .keySet().stream().filter(x -> x.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX)).toList();
        assertTrue(bucketKeysAfterReset.isEmpty(),
                "A reset on a subscription whose dispatcher does not own the bucket snapshots"
                        + " should still remove the residual bucket cursor properties");
    }

    @Test(timeOut = 120_000)
    public void testReplayDeletesSupersededSnapshotLedgerOnReseal() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testResealSupersede");

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        // 60 messages with a 50-entry ledger rollover seal exactly one immutable bucket.
        for (int i = 0; i < 60; i++) {
            producer.newMessage()
                    .value("msg")
                    .deliverAfter(1, TimeUnit.HOURS)
                    .send();
        }

        PersistentSubscription subscription = (PersistentSubscription) pulsar.getBrokerService()
                .getTopicReference(topic).get().getSubscription("sub");
        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(subscription.getDispatcher().getNumberOfDelayedMessages(), 60));
        // The snapshot length update caches the snapshot's ledger handle; wait for it so the
        // failure-slot accounting below is deterministic.
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            PrometheusMetricsTestUtil.generate(pulsar, true, true, true, output);
            Multimap<String, Metric> metricsMap = parseMetrics(output.toString(StandardCharsets.UTF_8));
            boolean snapshotSizeRecorded =
                    metricsMap.get("pulsar_delayed_message_index_bucket_snapshot_size_bytes").stream()
                            .anyMatch(metric -> topic.equals(metric.tags.get("topic"))
                                    && metric.tags.containsKey("subscription") && metric.value > 0);
            assertTrue(snapshotSizeRecorded, "The snapshot length update should have completed");
        });
        Map<String, String> bucketPropertiesBefore = new HashMap<>(subscription.getCursor().getCursorProperties());
        bucketPropertiesBefore.keySet().removeIf(key -> !key.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX));
        assertEquals(bucketPropertiesBefore.size(), 1, "Exactly one bucket snapshot should be sealed");
        String bucketKey = bucketPropertiesBefore.keySet().iterator().next();
        long supersededLedgerId = Long.parseLong(bucketPropertiesBefore.get(bucketKey));

        consumer.close();

        // Fail every snapshot delete attempt (the tracker's four delete attempts and the
        // residual-cleanup delete) so the reset continues with a WARN and the bucket cursor
        // property survives as the only reference to the undeleted ledger.
        for (int i = 0; i < 6; i++) {
            pulsarTestContext.getMockBookKeeper().failAfter(i, BKException.Code.LedgerFencedException);
        }

        admin.topics().resetCursor(topic, "sub", MessageId.earliest);

        Map<String, String> propertiesAfterFailedClear = subscription.getCursor().getCursorProperties();
        assertEquals(propertiesAfterFailedClear.get(bucketKey), bucketPropertiesBefore.get(bucketKey),
                "The bucket cursor property should survive the failed snapshot delete");

        // Replaying from the reset position re-seals the same ledger range. Overwriting the bucket
        // cursor property must delete the superseded snapshot ledger instead of orphaning it.
        @Cleanup
        Consumer<String> reconnectedConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            Map<String, String> properties = subscription.getCursor().getCursorProperties();
            String replacedId = properties.get(bucketKey);
            assertNotNull(replacedId, "The replay should seal a replacement snapshot for the same range");
            assertNotEquals(Long.parseLong(replacedId), supersededLedgerId,
                    "The bucket cursor property should reference the replacement snapshot");
        });
        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(subscription.getDispatcher().getNumberOfDelayedMessages(), 60));

        assertLedgerDeleted(supersededLedgerId);
    }

    private void assertLedgerDeleted(long ledgerId) throws Exception {
        try {
            pulsarTestContext.getMockBookKeeper().deleteLedger(ledgerId);
            fail("Ledger " + ledgerId + " should have been deleted");
        } catch (BKException e) {
            assertEquals(e.getCode(), BKException.Code.NoSuchLedgerExistsException,
                    "Ledger " + ledgerId + " should be gone, got " + e.getCode());
        }
    }


    @Test
    public void testIncrementPartitionsDoesNotCopyBucketDelayedDeliveryState() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testBucketStatePartitionExpansion");
        String subscriptionName = "sub";
        admin.topics().createPartitionedTopic(topic, 1);
        String sourcePartition = TopicName.get(topic).getPartition(0).toString();

        @Cleanup
        Consumer<String> sourceConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(sourcePartition)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(sourcePartition)
                .enableBatching(false)
                .create();

        for (int i = 0; i < 1000; i++) {
            producer.newMessage().value("msg").deliverAfter(1, TimeUnit.HOURS).send();
        }

        Dispatcher sourceDispatcher = pulsar.getBrokerService().getTopicReference(sourcePartition)
                .get().getSubscription(subscriptionName).getDispatcher();
        Awaitility.await().untilAsserted(
                () -> Assert.assertEquals(sourceDispatcher.getNumberOfDelayedMessages(), 1000));
        List<String> bucketKeys = ((AbstractPersistentDispatcherMultipleConsumers) sourceDispatcher)
                .getCursor().getCursorProperties().keySet().stream()
                .filter(key -> key.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX + "delayed.bucket")).toList();
        assertFalse(bucketKeys.isEmpty());

        admin.topics().updatePartitionedTopic(topic, 2);

        String newPartition = TopicName.get(topic).getPartition(1).toString();
        PersistentTopic newTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(newPartition)
                .orElseThrow();
        Map<String, String> newCursorProperties = newTopic.getSubscription(subscriptionName)
                .getCursor().getCursorProperties();
        assertTrue(newCursorProperties == null
                || newCursorProperties.keySet().stream().noneMatch(bucketKeys::contains));

        @Cleanup
        Consumer<String> newPartitionConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(newPartition)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        Dispatcher newPartitionDispatcher = newTopic.getSubscription(subscriptionName).getDispatcher();
        Awaitility.await().untilAsserted(
                () -> assertEquals(newPartitionDispatcher.getNumberOfDelayedMessages(), 0));
        assertTrue(((AbstractPersistentDispatcherMultipleConsumers) sourceDispatcher).getCursor().getCursorProperties()
                .keySet().containsAll(bucketKeys));
    }


    @Test
    public void testUnsubscribe() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testUnsubscribes");

        @Cleanup
        Consumer<String> c1 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        for (int i = 0; i < 1000; i++) {
            producer.newMessage()
                    .value("msg")
                    .deliverAfter(1, TimeUnit.HOURS)
                    .send();
        }

        Dispatcher dispatcher = pulsar.getBrokerService().getTopicReference(topic)
                .get().getSubscription("sub").getDispatcher();
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(dispatcher.getNumberOfDelayedMessages(), 1000));

        Map<String, String> cursorProperties =
                ((AbstractPersistentDispatcherMultipleConsumers) dispatcher).getCursor().getCursorProperties();
        List<Long> bucketIds = cursorProperties.entrySet().stream()
                .filter(x -> x.getKey().startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX + "delayed.bucket")).map(
                        x -> Long.valueOf(x.getValue())).toList();

        assertTrue(bucketIds.size() > 0);

        c1.close();

        restartBroker();

        admin.topics().deleteSubscription(topic, "sub");

        for (Long bucketId : bucketIds) {
            try {
                LedgerHandle ledgerHandle =
                        pulsarTestContext.getBookKeeperClient()
                                .openLedger(bucketId, BookKeeper.DigestType.CRC32C, new byte[]{});
                Assert.fail("Should fail");
            } catch (BKException.BKNoSuchLedgerExistsException e) {
                // ignore it
            }
        }
    }


    @Test
    public void testBucketDelayedIndexMetrics() throws Exception {
        cleanup();
        setup();

        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testBucketDelayedIndexMetrics");

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("test_sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Consumer<String> consumer2 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("test_sub2")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        final int num = 101;

        for (int i = 0; i < num; i++) {
            producer.newMessage()
                    .value("msg-" + i)
                    .deliverAfter(3600 + i, TimeUnit.SECONDS)
                    .sendAsync();
        }
        producer.flush();

        Thread.sleep(2000);

        ByteArrayOutputStream output = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, true, true, true, output);
        String metricsStr = output.toString(StandardCharsets.UTF_8);
        Multimap<String, Metric> metricsMap = parseMetrics(metricsStr);

        List<Metric> bucketsMetrics =
                metricsMap.get("pulsar_delayed_message_index_bucket_total").stream()
                        .filter(metric -> metric.tags.get("topic").equals(topic)).toList();
        MutableInt bucketsSum = new MutableInt();
        bucketsMetrics.stream().filter(metric -> metric.tags.containsKey("subscription")).forEach(metric -> {
            assertEquals(3, metric.value);
            bucketsSum.add(metric.value);
        });
        assertEquals(6, bucketsSum.intValue());
        Optional<Metric> bucketsTopicMetric =
                bucketsMetrics.stream().filter(metric -> !metric.tags.containsKey("subscription")).findFirst();
        assertTrue(bucketsTopicMetric.isPresent());
        assertEquals(bucketsSum.intValue(), bucketsTopicMetric.get().value);

        List<Metric> loadedIndexMetrics =
                metricsMap.get("pulsar_delayed_message_index_loaded").stream()
                        .filter(metric -> metric.tags.get("topic").equals(topic)).toList();
        MutableInt loadedIndexSum = new MutableInt();
        long count = loadedIndexMetrics.stream().filter(metric -> metric.tags
                .containsKey("subscription")).peek(metric -> {
            assertTrue(metric.value > 0 && metric.value <= num);
            loadedIndexSum.add(metric.value);
        }).count();
        assertEquals(2, count);
        Optional<Metric> loadedIndexTopicMetrics =
                loadedIndexMetrics.stream().filter(metric -> !metric.tags.containsKey("subscription"))
                        .findFirst();
        assertTrue(loadedIndexTopicMetrics.isPresent());
        // With lazy segment loading a sealed bucket holds nothing resident until its earliest
        // timestamp is due, so each subscription only carries its mutable tail
        // (101 messages = 2 sealed buckets x 50 + 1 remaining).
        assertEquals(loadedIndexSum.intValue(), loadedIndexTopicMetrics.get().value);

        List<Metric> snapshotSizeBytesMetrics =
                metricsMap.get("pulsar_delayed_message_index_bucket_snapshot_size_bytes").stream()
                        .filter(metric -> metric.tags.get("topic").equals(topic)).toList();
        MutableInt snapshotSizeBytesSum = new MutableInt();
        count = snapshotSizeBytesMetrics.stream().filter(metric -> metric.tags.containsKey("subscription"))
                .peek(metric -> {
                    assertTrue(metric.value > 0);
                    snapshotSizeBytesSum.add(metric.value);
                }).count();
        assertEquals(2, count);
        Optional<Metric> snapshotSizeBytesTopicMetrics =
                snapshotSizeBytesMetrics.stream().filter(metric -> !metric.tags
                        .containsKey("subscription")).findFirst();
        assertTrue(snapshotSizeBytesTopicMetrics.isPresent());
        assertEquals(snapshotSizeBytesSum.intValue(), snapshotSizeBytesTopicMetrics.get().value);

        List<Metric> opCountMetrics =
                metricsMap.get("pulsar_delayed_message_index_bucket_op_count").stream()
                        .filter(metric -> metric.tags.get("topic").equals(topic)).toList();
        MutableInt opCountMetricsSum = new MutableInt();
        count = opCountMetrics.stream()
                .filter(metric -> metric.tags.get("state").equals("succeed") && metric.tags.get("type").equals("create")
                        && metric.tags.containsKey("subscription"))
                .peek(metric -> {
                    assertTrue(metric.value >= 2);
                    opCountMetricsSum.add(metric.value);
                }).count();
        assertEquals(2, count);
        Optional<Metric> opCountTopicMetrics =
                opCountMetrics.stream()
                        .filter(metric -> metric.tags.get("state").equals("succeed") && metric.tags.get("type")
                                .equals("create") && !metric.tags.containsKey("subscription")).findFirst();
        assertTrue(opCountTopicMetrics.isPresent());
        assertEquals(opCountMetricsSum.intValue(), opCountTopicMetrics.get().value);

        List<Metric> opLatencyMetrics =
                metricsMap.get("pulsar_delayed_message_index_bucket_op_latency_ms").stream()
                        .filter(metric -> metric.tags.get("topic").equals(topic)).toList();
        MutableInt opLatencyMetricsSum = new MutableInt();
        count = opLatencyMetrics.stream()
                .filter(metric -> metric.tags.get("type").equals("create")
                        && metric.tags.containsKey("subscription"))
                .peek(metric -> {
                    assertTrue(metric.tags.containsKey("quantile"));
                    opLatencyMetricsSum.add(metric.value);
                }).count();
        assertTrue(count >= 2);
        Optional<Metric> opLatencyTopicMetrics =
                opCountMetrics.stream()
                        .filter(metric -> metric.tags.get("type").equals("create")
                                && !metric.tags.containsKey("subscription")).findFirst();
        assertTrue(opLatencyTopicMetrics.isPresent());
        assertEquals(opLatencyMetricsSum.intValue(), opLatencyTopicMetrics.get().value);

        ByteArrayOutputStream namespaceOutput = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsar, false, true, true, namespaceOutput);
        Multimap<String, Metric> namespaceMetricsMap = parseMetrics(namespaceOutput.toString(StandardCharsets.UTF_8));

        Optional<Metric> namespaceMetric =
                namespaceMetricsMap.get("pulsar_delayed_message_index_bucket_total").stream().findFirst();
        assertTrue(namespaceMetric.isPresent());
        assertEquals(6, namespaceMetric.get().value);
    }

    @Test
    public void testDelete() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testDelete");

        @Cleanup
        Consumer<String> c1 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();

        for (int i = 0; i < 1000; i++) {
            producer.newMessage()
                    .value("msg")
                    .deliverAfter(1, TimeUnit.HOURS)
                    .send();
        }

        Dispatcher dispatcher = pulsar.getBrokerService().getTopicReference(topic)
                .get().getSubscription("sub").getDispatcher();
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(dispatcher.getNumberOfDelayedMessages(), 1000));

        Map<String, String> cursorProperties =
                ((AbstractPersistentDispatcherMultipleConsumers) dispatcher).getCursor().getCursorProperties();
        List<Long> bucketIds = cursorProperties.entrySet().stream()
                .filter(x -> x.getKey().startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX + "delayed.bucket")).map(
                        x -> Long.valueOf(x.getValue())).toList();

        assertTrue(bucketIds.size() > 0);

        admin.topics().delete(topic, true);

        for (Long bucketId : bucketIds) {
            try {
                LedgerHandle ledgerHandle =
                        pulsarTestContext.getBookKeeperClient()
                                .openLedger(bucketId, BookKeeper.DigestType.CRC32C, new byte[]{});
                Assert.fail("Should fail");
            } catch (BKException.BKNoSuchLedgerExistsException e) {
                // ignore it
            }
        }
    }

    @DataProvider(name = "subscriptionTypes")
    public Object[][] subscriptionTypes() {
        return new Object[][]{
                {SubscriptionType.Shared},
                {SubscriptionType.Key_Shared},
                {SubscriptionType.Failover},
                {SubscriptionType.Exclusive},
        };
    }

    /**
     * see: https://github.com/apache/pulsar/pull/21595.
     */
    @Test(dataProvider = "subscriptionTypes")
    public void testDeleteTopicIfCursorPropsEmpty(SubscriptionType subscriptionType) throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/tp_");
        final String subscriptionName = "s1";
        // create a topic.
        admin.topics().createNonPartitionedTopic(topic);
        // create a subscription without props.
        admin.topics().createSubscription(topic, subscriptionName, MessageId.earliest);
        pulsarClient.newConsumer().topic(topic).subscriptionName(subscriptionName)
                .subscriptionType(subscriptionType).subscribe().close();
        ManagedCursor cursor = findCursor(topic, subscriptionName);
        assertNotNull(cursor);
        assertTrue(cursor.getCursorProperties() == null || cursor.getCursorProperties().isEmpty());
        // Test topic deletion is successful.
        admin.topics().delete(topic);
    }

    /**
     * see: https://github.com/apache/pulsar/pull/21595.
     */
    @Test(dataProvider = "subscriptionTypes")
    public void testDeletePartitionedTopicIfCursorPropsEmpty(SubscriptionType subscriptionType) throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/tp_");
        final String subscriptionName = "s1";
        // create a topic.
        admin.topics().createPartitionedTopic(topic, 2);
        // create a subscription without props.
        admin.topics().createSubscription(topic, subscriptionName, MessageId.earliest);
        pulsarClient.newConsumer().topic(topic).subscriptionName(subscriptionName)
                .subscriptionType(subscriptionType).subscribe().close();
        ManagedCursor cursor = findCursor(topic + "-partition-0", subscriptionName);
        assertNotNull(cursor);
        assertTrue(cursor.getCursorProperties() == null || cursor.getCursorProperties().isEmpty());
        // Test topic deletion is successful.
        admin.topics().deletePartitionedTopic(topic);
    }

    /**
     * see: https://github.com/apache/pulsar/pull/21595.
     */
    @Test(dataProvider = "subscriptionTypes")
    public void testDeleteTopicIfCursorPropsNotEmpty(SubscriptionType subscriptionType) throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/tp_");
        final String subscriptionName = "s1";
        // create a topic.
        admin.topics().createNonPartitionedTopic(topic);
        // create a subscription without props.
        admin.topics().createSubscription(topic, subscriptionName, MessageId.earliest);
        pulsarClient.newConsumer().topic(topic).subscriptionName(subscriptionName)
                .subscriptionType(subscriptionType).subscribe().close();
        ManagedCursor cursor = findCursor(topic, subscriptionName);
        assertNotNull(cursor);
        assertTrue(cursor.getCursorProperties() == null || cursor.getCursorProperties().isEmpty());
        // Put a subscription prop.
        Map<String, String> properties = new HashMap<>();
        properties.put("ignore", "ignore");
        admin.topics().updateSubscriptionProperties(topic, subscriptionName, properties);
        assertTrue(cursor.getCursorProperties() != null && !cursor.getCursorProperties().isEmpty());
        // Test topic deletion is successful.
        admin.topics().delete(topic);
    }

    /**
     * see: https://github.com/apache/pulsar/pull/21595.
     */
    @Test(dataProvider = "subscriptionTypes")
    public void testDeletePartitionedTopicIfCursorPropsNotEmpty(SubscriptionType subscriptionType) throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/tp_");
        final String subscriptionName = "s1";
        // create a topic.
        admin.topics().createPartitionedTopic(topic, 2);
        pulsarClient.newProducer().topic(topic).create().close();
        // create a subscription without props.
        admin.topics().createSubscription(topic, subscriptionName, MessageId.earliest);
        pulsarClient.newConsumer().topic(topic).subscriptionName(subscriptionName)
                .subscriptionType(subscriptionType).subscribe().close();

        ManagedCursor cursor = findCursor(topic + "-partition-0", subscriptionName);
        assertNotNull(cursor);
        assertTrue(cursor.getCursorProperties() == null || cursor.getCursorProperties().isEmpty());
        // Put a subscription prop.
        Map<String, String> properties = new HashMap<>();
        properties.put("ignore", "ignore");
        admin.topics().updateSubscriptionProperties(topic, subscriptionName, properties);
        assertTrue(cursor.getCursorProperties() != null && !cursor.getCursorProperties().isEmpty());
        // Test topic deletion is successful.
        admin.topics().deletePartitionedTopic(topic);
    }


    @DataProvider(name = "reloadTopic")
    public Object[][] reloadTopic() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "reloadTopic", timeOut = 60_000)
    public void testUnsubscribeDeletesSnapshotsWhenDelayedDeliveryDisabled(boolean reloadTopic) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testUnsubscribeAfterDisable");
        Set<Long> snapshotLedgers = createSnapshotsAndCloseConsumer(topic, "sub");

        admin.topicPolicies().setDelayedDeliveryPolicy(topic,
                DelayedDeliveryPolicies.builder().active(false).tickTime(1000).build());
        if (reloadTopic) {
            // The reloaded subscription has no dispatcher until a consumer connects.
            admin.topics().unload(topic);
        }
        Awaitility.await().untilAsserted(() ->
                assertThat(getPersistentTopic(topic).isDelayedDeliveryEnabled()).isFalse());
        assertThat(getPersistentTopic(topic).getSubscription("sub").getDispatcher() == null).isEqualTo(reloadTopic);
        assertThat(pulsarTestContext.getMockBookKeeper().getLedgers()).containsAll(snapshotLedgers);

        admin.topics().deleteSubscription(topic, "sub");

        assertThat(pulsarTestContext.getMockBookKeeper().getLedgers())
                .as("ledgers after unsubscribing").doesNotContainAnyElementsOf(snapshotLedgers);
    }

    @Test(timeOut = 60_000)
    public void testUnsubscribeDeletesSnapshotsAfterSubscriptionTypeSwitch() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testUnsubscribeTypeSwitch");
        Set<Long> snapshotLedgers = createSnapshotsAndCloseConsumer(topic, "sub");

        // The dispatcher of an Exclusive subscription has no delayed delivery tracker to clear.
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Exclusive).subscribe().close();
        assertThat(pulsarTestContext.getMockBookKeeper().getLedgers()).containsAll(snapshotLedgers);

        admin.topics().deleteSubscription(topic, "sub");

        assertThat(pulsarTestContext.getMockBookKeeper().getLedgers())
                .as("ledgers after unsubscribing").doesNotContainAnyElementsOf(snapshotLedgers);
    }

    @Test(timeOut = 60_000)
    public void testUnsubscribeOfUnloadedTopicKeepsSnapshots() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testUnsubscribeUnloaded");
        Set<Long> snapshotLedgers = createSnapshotsAndCloseConsumer(topic, "sub");
        PersistentTopic unloaded = getPersistentTopic(topic);
        admin.topics().unload(topic);
        assertThat(getPersistentTopic(topic)).isNotSameAs(unloaded);

        Throwable failure = catchThrowable(() -> unloaded.unsubscribe("sub").get(30, TimeUnit.SECONDS));

        assertThat(pulsarTestContext.getMockBookKeeper().getLedgers())
                .as("ledgers after unsubscribing").containsAll(snapshotLedgers);
        assertThat(getSnapshotLedgers(topic, "sub")).isEqualTo(snapshotLedgers);
        assertThat(failure).hasCauseInstanceOf(TopicFencedException.class);
    }

    /**
     * Publishes delayed messages to a Shared subscription until its cursor references bucket snapshots.
     *
     * @return the ledger IDs of the snapshots
     */
    private Set<Long> createSnapshotsAndCloseConsumer(String topic, String subscriptionName) throws Exception {
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();
        for (int i = 0; i < 200; i++) {
            producer.newMessage().value("msg").deliverAfter(1, TimeUnit.HOURS).send();
        }
        Dispatcher dispatcher = getPersistentTopic(topic).getSubscription(subscriptionName).getDispatcher();
        Awaitility.await().untilAsserted(() -> {
            assertThat(dispatcher.getNumberOfDelayedMessages()).isEqualTo(200);
            assertThat(getSnapshotLedgers(topic, subscriptionName)).isNotEmpty();
        });
        consumer.close();
        return getSnapshotLedgers(topic, subscriptionName);
    }

    private Set<Long> getSnapshotLedgers(String topic, String subscriptionName) {
        return findCursor(topic, subscriptionName).getCursorProperties().entrySet().stream()
                .filter(x -> x.getKey().startsWith(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX))
                .map(x -> Long.valueOf(x.getValue()))
                .collect(Collectors.toSet());
    }

    private PersistentTopic getPersistentTopic(String topic) {
        return (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).join().orElseThrow();
    }

    private ManagedCursor findCursor(String topic, String subscriptionName) {
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).join().get();
        Iterator<ManagedCursor> cursorIterator = persistentTopic.getManagedLedger().getCursors().iterator();
        while (cursorIterator.hasNext()) {
            ManagedCursor managedCursor = cursorIterator.next();
            if (managedCursor == null || !managedCursor.getName().equals(subscriptionName)) {
                continue;
            }
            return managedCursor;
        }
        return null;
    }

    @Test(timeOut = 60_000)
    public void testUnloadReleasesBucketSnapshotLedgerHandles() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testUnloadReleasesHandles");
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().createSubscription(topic, "sub", MessageId.earliest);

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();
        for (int i = 0; i < 200; i++) {
            producer.newMessage().value("msg").deliverAfter(1, TimeUnit.HOURS).send();
        }

        Set<Long> snapshotLedgerIds = new HashSet<>();
        try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe()) {
            Awaitility.await().untilAsserted(() -> assertEquals(getNumberOfDelayedMessages(topic, "sub"), 200));
            ManagedCursor cursor = findCursor(topic, "sub");
            // 200 messages with a 50-entry ledger rollover seal three buckets.
            Awaitility.await().untilAsserted(() -> {
                snapshotLedgerIds.clear();
                cursor.getCursorProperties().forEach((key, value) -> {
                    if (key.startsWith(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX)) {
                        snapshotLedgerIds.add(Long.parseLong(value));
                    }
                });
                assertEquals(snapshotLedgerIds.size(), 3);
            });
        }
        // The write of a snapshot closes its ledger once. The handle that is opened to read it stays open.
        Map<Long, PulsarMockLedgerHandle> ledgers = pulsarTestContext.getMockBookKeeper().getLedgerMap();
        for (long ledgerId : snapshotLedgerIds) {
            assertEquals(ledgers.get(ledgerId).getAsyncCloseCount().get(), 1);
        }

        admin.topics().unload(topic);

        Awaitility.await().untilAsserted(() -> {
            for (long ledgerId : snapshotLedgerIds) {
                assertEquals(ledgers.get(ledgerId).getAsyncCloseCount().get(), 2,
                        "The unload should close the handle of snapshot ledger " + ledgerId);
            }
        });

        // The unload only released the handles: the topic recovers from the same snapshots.
        @Cleanup
        Consumer<String> consumerAfterUnload = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        Awaitility.await().untilAsserted(() -> assertEquals(getNumberOfDelayedMessages(topic, "sub"), 200));
        assertTrue(ledgers.keySet().containsAll(snapshotLedgerIds));
    }

    private long getNumberOfDelayedMessages(String topic, String subscriptionName) {
        return pulsar.getBrokerService().getTopicReference(topic).orElseThrow()
                .getSubscription(subscriptionName).getDispatcher().getNumberOfDelayedMessages();
    }
}
