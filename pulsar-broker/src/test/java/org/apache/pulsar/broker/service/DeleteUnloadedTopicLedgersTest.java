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

import static org.assertj.core.api.Assertions.assertThat;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.bookkeeper.client.api.WriteHandle;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo.CursorInfo;
import org.apache.bookkeeper.mledger.impl.LedgerMetadataUtils;
import org.apache.pulsar.broker.delayed.BucketDelayedDeliveryTrackerFactory;
import org.apache.pulsar.broker.delayed.bucket.BucketDelayedDeliveryTracker;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.LongRunningProcessStatus;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.compaction.PulsarCompactionServiceFactory;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Deleting a topic that isn't loaded must also delete the ledgers that only its cursors reference.
 */
@Test(groups = "broker")
public class DeleteUnloadedTopicLedgersTest extends ProducerConsumerBase {
    private int maxRangesInMetadataStore;

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setDelayedDeliveryTrackerFactoryClassName(BucketDelayedDeliveryTrackerFactory.class.getName());
        conf.setDelayedDeliveryMinIndexCountPerBucket(50);
        conf.setManagedLedgerMaxEntriesPerLedger(50);
        conf.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        super.internalSetup();
        super.producerBaseSetup();
        maxRangesInMetadataStore = pulsar.getConfiguration().getManagedLedgerMaxUnackedRangesToPersistInMetadataStore();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @AfterMethod(alwaysRun = true)
    public void resetCursorState() {
        keepCursorStateInLedger(false);
    }

    /**
     * Sets whether the unload of a topic that is loaded from now on leaves the state of the cursors in their cursor
     * ledgers, as a broker crash does, instead of moving it to the metadata store.
     */
    private void keepCursorStateInLedger(boolean inLedger) {
        pulsar.getConfiguration().setManagedLedgerMaxUnackedRangesToPersistInMetadataStore(
                inLedger ? -1 : maxRangesInMetadataStore);
    }

    @DataProvider
    public Object[][] cursorStateInLedger() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "cursorStateInLedger", timeOut = 60000)
    public void testDeletesCompactedLedger(boolean cursorStateInLedger) throws Exception {
        String topic = newTopicName("compacted");
        keepCursorStateInLedger(cursorStateInLedger);
        createCompactedTopic(topic);
        long compactedLedger = compactedLedger(topic);
        admin.topics().unload(topic);
        CursorInfo cursor = compactionCursor(topic);
        if (cursorStateInLedger) {
            assertThat(cursor.cursorsLedgerId).as("cursor ledger").isNotEqualTo(-1);
            assertThat(Objects.requireNonNullElse(cursor.properties, Map.<String, Long>of()))
                    .as("the cursor metadata is behind the cursor ledger")
                    .doesNotContainEntry(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY, compactedLedger);
        } else {
            assertThat(cursor.cursorsLedgerId).as("cursor ledger").isEqualTo(-1);
        }

        deleteUnloadedTopic(topic);

        assertThat(ledgers()).doesNotContain(compactedLedger);
    }

    @Test(timeOut = 60000)
    public void testDeletesLedgerCompactedUnderShortTopicName() throws Exception {
        String topic = newTopicName("short-name");
        String shortName = topic.substring("persistent://".length());
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create()) {
            producer.newMessage().key("k").value(new byte[1]).send();
            producer.newMessage().key("k").value(new byte[1]).send();
        }
        // As "bin/pulsar compact-topic -t <short name>" does.
        long compactedLedger = ((PulsarCompactionServiceFactory) pulsar.getCompactionServiceFactory()).getCompactor()
                .compact(shortName).get();
        Awaitility.await().untilAsserted(() -> assertThat(compactedLedger(topic)).isEqualTo(compactedLedger));
        assertThat(pulsarTestContext.getMockBookKeeper().getLedgerMetadata(compactedLedger).get().getCustomMetadata()
                .get(LedgerMetadataUtils.METADATA_PROPERTY_COMPACTEDTOPIC))
                .as("topic name in the ledger metadata").isEqualTo(shortName.getBytes(StandardCharsets.UTF_8));
        admin.topics().unload(topic);

        deleteUnloadedTopic(topic);

        assertThat(ledgers()).doesNotContain(compactedLedger);
    }

    @Test(timeOut = 60000)
    public void testDeletesTopicWithoutReadableCursorLedger() throws Exception {
        String topic = newTopicName("lost-cursor-ledger");
        keepCursorStateInLedger(true);
        createCompactedTopic(topic);
        admin.topics().unload(topic);
        pulsarTestContext.getMockBookKeeper().deleteLedger(compactionCursor(topic).cursorsLedgerId);

        deleteUnloadedTopic(topic);
    }

    @Test(timeOut = 60000)
    public void testDeletesDelayedMessageSnapshots() throws Exception {
        String topic = newTopicName("delayed");
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared).subscribe();
             Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
            for (int i = 0; i < 200; i++) {
                producer.newMessage().value(new byte[1]).deliverAfter(1, TimeUnit.HOURS).send();
            }
            Awaitility.await().untilAsserted(() -> assertThat(snapshotLedgers(topic)).isNotEmpty());
        }
        admin.topics().unload(topic);
        Set<Long> snapshotLedgers = snapshotLedgers(topic);
        assertThat(snapshotLedgers).isNotEmpty();
        assertThat(ledgers()).containsAll(snapshotLedgers);

        deleteUnloadedTopic(topic);

        assertThat(ledgers()).doesNotContainAnyElementsOf(snapshotLedgers);
    }

    @Test(timeOut = 60000)
    public void testKeepsLedgersOfOtherTopics() throws Exception {
        String otherTopic = newTopicName("other");
        createCompactedTopic(otherTopic);
        long otherLedger = compactedLedger(otherTopic);
        long ledgerWithInvalidTopicName;
        try (WriteHandle ledger = pulsarTestContext.getMockBookKeeper().newCreateLedgerOp().withPassword(new byte[0])
                .withCustomMetadata(LedgerMetadataUtils.buildMetadataForDelayedIndexBucket("key", "a/b", "sub"))
                .execute().get()) {
            ledgerWithInvalidTopicName = ledger.getId();
        }
        String topic = newTopicName("wrong-references");
        createCompactedTopic(topic);
        admin.topics().createSubscription(topic, "sub", MessageId.earliest);
        cursor(topic, Compactor.COMPACTION_SUBSCRIPTION)
                .putProperty(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY, otherLedger);
        ManagedCursor cursor = cursor(topic, "sub");
        String bucketKey = BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX;
        cursor.putCursorProperty(bucketKey + "_1_2", String.valueOf(otherLedger)).get();
        cursor.putCursorProperty(bucketKey + "_3_4", "not a ledger ID").get();
        cursor.putCursorProperty(bucketKey + "_5_6", String.valueOf(ledgerWithInvalidTopicName)).get();
        admin.topics().unload(topic);
        assertThat(compactionCursor(topic).properties)
                .containsEntry(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY, otherLedger);

        deleteUnloadedTopic(topic);

        assertThat(ledgers()).contains(otherLedger, ledgerWithInvalidTopicName);
    }

    private static String newTopicName(String name) {
        return "persistent://public/default/" + name + "-" + UUID.randomUUID();
    }

    private Set<Long> ledgers() {
        return pulsarTestContext.getMockBookKeeper().getLedgers();
    }

    private ManagedCursor cursor(String topic, String subscription) {
        return ((PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow())
                .getSubscription(subscription).getCursor();
    }

    private long compactedLedger(String topic) throws Exception {
        long ledgerId = admin.topics().getInternalStats(topic).compactedLedger.ledgerId;
        assertThat(ledgers()).contains(ledgerId);
        return ledgerId;
    }

    private Set<Long> snapshotLedgers(String topic) throws Exception {
        return pulsar.getDefaultManagedLedgerFactory()
                .getCursorPropertiesAsync(TopicName.get(topic).getPersistenceNamingEncoding(), "sub").get()
                .entrySet().stream()
                .filter(e -> e.getKey().startsWith(BucketDelayedDeliveryTracker.DELAYED_BUCKET_KEY_PREFIX))
                .map(e -> Long.parseLong(e.getValue()))
                .collect(Collectors.toSet());
    }

    private CursorInfo compactionCursor(String topic) throws Exception {
        return pulsar.getDefaultManagedLedgerFactory()
                .getManagedLedgerInfo(TopicName.get(topic).getPersistenceNamingEncoding())
                .cursors.get(Compactor.COMPACTION_SUBSCRIPTION);
    }

    /**
     * Compacts twice, so that the cursor ledger has a compacted ledger ID that the cursor metadata didn't have when
     * the cursor ledger was created.
     */
    private void createCompactedTopic(String topic) throws Exception {
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create()) {
            for (int i = 0; i < 2; i++) {
                producer.newMessage().key("k").value(new byte[1]).send();
                producer.newMessage().key("k").value(new byte[1]).send();
                admin.topics().triggerCompaction(topic);
                Awaitility.await().untilAsserted(() -> assertThat(admin.topics().compactionStatus(topic).status)
                        .isEqualTo(LongRunningProcessStatus.Status.SUCCESS));
            }
        }
    }

    private void deleteUnloadedTopic(String topic) throws Exception {
        assertThat(pulsar.getBrokerService().getTopics()).doesNotContainKey(topic);
        admin.topics().delete(topic);
        assertThat(pulsar.getPulsarResources().getTopicResources().persistentTopicExists(TopicName.get(topic)).get())
                .as("topic exists after the delete").isFalse();
    }
}
