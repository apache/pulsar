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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.delayed.BucketDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.InMemoryDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.SubscriptionType;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Tests a broker whose delayed delivery tracker factory was changed after delayed messages were tracked.
 */
@Test(groups = "broker")
public class DelayedDeliveryTrackerFactoryChangeTest extends ProducerConsumerBase {

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        conf.setDelayedDeliveryTrackerFactoryClassName(BucketDelayedDeliveryTrackerFactory.class.getName());
        conf.setDelayedDeliveryMinIndexCountPerBucket(50);
        conf.setManagedLedgerMaxEntriesPerLedger(50);
        conf.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 60_000)
    public void testUnsubscribeDeletesBucketSnapshots() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testUnsubscribeDeletesSnapshots");
        createBucketSnapshots(topic, "sub", "other-sub");

        restartBrokerWithInMemoryTracker(topic);

        Set<Long> snapshots = getBucketSnapshots(topic, "sub");
        Set<Long> snapshotsOfOtherSubscription = getBucketSnapshots(topic, "other-sub");
        assertThat(snapshots).isNotEmpty();
        assertThat(snapshotsOfOtherSubscription).isNotEmpty();
        assertThat(pulsarTestContext.getMockBookKeeper().getLedgers())
                .containsAll(snapshots).containsAll(snapshotsOfOtherSubscription);

        admin.topics().deleteSubscription(topic, "sub");

        assertThat(pulsarTestContext.getMockBookKeeper().getLedgers()).as("ledgers after unsubscribing")
                .doesNotContainAnyElementsOf(snapshots).containsAll(snapshotsOfOtherSubscription);
    }

    @Test(timeOut = 60_000)
    public void testDelayedUnsubscribeKeepsSubscriptionCreatedAgain() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testDelayedUnsubscribe");
        createBucketSnapshots(topic, "sub", "other-sub");
        restartBrokerWithInMemoryTracker(topic);

        // Hold the first delete of the subscription while it reads the metadata of one of its snapshots
        long snapshot = getBucketSnapshots(topic, "sub").iterator().next();
        CompletableFuture<Void> readStarted = new CompletableFuture<>();
        CompletableFuture<Void> readReleased = new CompletableFuture<>();
        doAnswer(invocation -> {
            CompletableFuture<?> metadata = (CompletableFuture<?>) invocation.callRealMethod();
            readStarted.complete(null);
            return readReleased.thenCompose(__ -> metadata);
        }).doCallRealMethod().when(pulsarTestContext.getMockBookKeeper()).getLedgerMetadata(snapshot);
        CompletableFuture<Void> delayedDelete = admin.topics().deleteSubscriptionAsync(topic, "sub");
        readStarted.get();

        admin.topics().deleteSubscription(topic, "sub");
        admin.topics().createSubscription(topic, "sub", MessageId.earliest);
        readReleased.complete(null);
        delayedDelete.get();

        assertThat(admin.topics().getSubscriptions(topic)).containsExactlyInAnyOrder("sub", "other-sub");
    }

    @Test(dataProvider = "trueFalse", timeOut = 60_000)
    public void testDelayedBucketUnsubscribeKeepsRecreatedCursor(boolean delaySnapshotDelete) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/testDelayedBucketUnsubscribe");
        createBucketSnapshots(topic, "sub", "other-sub");
        Class<?> factory = delaySnapshotDelete ? BucketDelayedDeliveryTrackerFactory.class : GatedBucketFactory.class;
        restartBroker(config -> config.setDelayedDeliveryTrackerFactoryClassName(factory.getName()));
        admin.lookups().lookupTopic(topic);
        assertThat(getBucketSnapshots(topic, "sub")).isNotEmpty();

        // Pause either the first snapshot deletion or the callback after the last property update.
        CompletableFuture<Void> resume = delaySnapshotDelete ? pulsarTestContext.getMockBookKeeper().promiseAfter(0)
                : ((GatedBucketFactory) pulsar.getBrokerService().getDelayedDeliveryTrackerFactory()).resume;
        CompletableFuture<Void> first = admin.topics().deleteSubscriptionAsync(topic, "sub");
        try {
            Awaitility.await().until(() -> resume.getNumberOfDependents() > 0);
            admin.topics().deleteSubscription(topic, "sub", true);
            admin.topics().createSubscription(topic, "sub", MessageId.earliest);
            admin.topics().updateSubscriptionProperties(topic, "sub", Map.of("generation", "new"));
        } finally {
            resume.complete(null);
        }
        first.get(10, TimeUnit.SECONDS);

        // The subscription may still be in the topic's map even if its cursor was deleted.
        admin.topics().unload(topic);
        assertThat(admin.topics().getSubscriptions(topic)).containsExactlyInAnyOrder("sub", "other-sub");
        assertThat(admin.topics().getSubscriptionProperties(topic, "sub")).containsEntry("generation", "new");
    }

    public static class GatedBucketFactory extends BucketDelayedDeliveryTrackerFactory {
        private final AtomicBoolean first = new AtomicBoolean(true);
        private final CompletableFuture<Void> resume = new CompletableFuture<>();

        @Override
        public CompletableFuture<Void> cleanResidualSnapshots(ManagedCursor cursor) {
            CompletableFuture<Void> cleanup = super.cleanResidualSnapshots(cursor);
            return first.getAndSet(false) ? cleanup.thenCompose(__ -> resume) : cleanup;
        }
    }

    private void restartBrokerWithInMemoryTracker(String topic) throws Exception {
        restartBroker(config -> config.setDelayedDeliveryTrackerFactoryClassName(
                InMemoryDelayedDeliveryTrackerFactory.class.getName()));
        // The restarted broker owns the topic only after a lookup
        admin.lookups().lookupTopic(topic);
    }

    private void createBucketSnapshots(String topic, String subscription, String otherSubscription) throws Exception {
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared).subscribe();
        @Cleanup
        Consumer<byte[]> otherConsumer = pulsarClient.newConsumer().topic(topic).subscriptionName(otherSubscription)
                .subscriptionType(SubscriptionType.Shared).subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        for (int i = 0; i < 200; i++) {
            producer.newMessage().value(new byte[1]).deliverAfter(1, TimeUnit.HOURS).send();
        }
        Awaitility.await().untilAsserted(() -> {
            assertThat(getBucketSnapshots(topic, subscription)).isNotEmpty();
            assertThat(getBucketSnapshots(topic, otherSubscription)).isNotEmpty();
        });
    }

    private Set<Long> getBucketSnapshots(String topic, String subscription) {
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).join().orElseThrow();
        return persistentTopic.getSubscription(subscription).getCursor().getCursorProperties().entrySet().stream()
                .filter(e -> e.getKey().startsWith(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX))
                .map(e -> Long.valueOf(e.getValue()))
                .collect(Collectors.toSet());
    }
}
