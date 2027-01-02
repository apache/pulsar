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

import static org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType.destination_storage;
import static org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType.message_age;
import static org.assertj.core.api.Assertions.assertThat;
import java.util.List;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class DedupTruncateTest extends ProducerConsumerBase {
    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        conf.setBrokerDeduplicationEnabled(true);
        conf.setManagedLedgerMaxEntriesPerLedger(5);
        conf.setManagedLedgerMinLedgerRolloverTimeMinutes(0);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider
    public Object[][] operations() {
        return new Object[][] {{"truncate"}, {"eviction"}};
    }

    @Test(dataProvider = "operations", timeOut = 60_000)
    public void sequenceIdsAreKept(String operation) throws Exception {
        String topic = "persistent://my-property/my-ns/" + operation;
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).producerName("app").create();
             Producer<byte[]> other = pulsarClient.newProducer().topic(topic).create()) {
            for (int i = 0; i < 10; i++) {
                producer.newMessage().sequenceId(i).value(new byte[1000]).send();
            }
            for (int i = 0; i < 20; i++) {
                if (i == 15) {
                    // A subscription with a small backlog
                    admin.topics().createSubscription(topic, "sub", MessageId.latest);
                }
                other.send(new byte[1000]);
            }
        }
        if (operation.equals("truncate")) {
            admin.topics().truncate(topic);
        } else {
            // Only the deduplication cursor is over the quota
            PersistentTopic persistentTopic =
                    (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
            admin.topicPolicies().setBacklogQuota(topic, BacklogQuota.builder().limitSize(12_000)
                    .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction).build());
            Awaitility.await().until(() ->
                    persistentTopic.getBacklogQuota(destination_storage).getLimitSize() == 12_000);
            pulsar.getBrokerService().monitorBacklogQuota();
            Awaitility.await().until(() -> persistentTopic.getBacklogSize() < 12_000);
        }
        admin.topics().unload(topic);
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).producerName("app").create()) {
            assertThat(producer.getLastSequenceId()).isEqualTo(9);
        }
    }

    @DataProvider(name = "operationsWithSnapshot")
    public Object[][] operationsWithSnapshot() {
        return new Object[][] {{"truncate"}, {"eviction"}};
    }

    @Test(dataProvider = "operationsWithSnapshot", timeOut = 60_000)
    public void sequenceIdsAreKeptWhenSnapshotIsRateLimited(String operation) throws Exception {
        String topic = "persistent://my-property/my-ns/rate-limited-" + operation;
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).producerName("app").create();
             Producer<byte[]> other = pulsarClient.newProducer().topic(topic).create()) {
            producer.newMessage().sequenceId(0).value(new byte[1000]).send();
            PersistentTopic persistentTopic =
                    (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
            MessageDeduplication deduplication = persistentTopic.getMessageDeduplication();
            deduplication.takeSnapshot();
            Awaitility.await().untilAsserted(() -> assertThat(
                    deduplication.getManagedCursor().getProperties()).containsEntry("app", 0L));
            for (int i = 1; i < 10; i++) {
                producer.newMessage().sequenceId(i).value(new byte[1000]).send();
            }
            for (int i = 0; i < 20; i++) {
                if (i == 15) {
                    admin.topics().createSubscription(topic, "sub", MessageId.latest);
                }
                other.send(new byte[1000]);
            }
        }
        if (operation.equals("truncate")) {
            admin.topics().truncate(topic);
        } else {
            PersistentTopic persistentTopic =
                    (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
            admin.topicPolicies().setBacklogQuota(topic, BacklogQuota.builder().limitSize(12_000)
                    .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction).build());
            Awaitility.await().until(() ->
                    persistentTopic.getBacklogQuota(destination_storage).getLimitSize() == 12_000);
            pulsar.getBrokerService().monitorBacklogQuota();
            Awaitility.await().until(() -> persistentTopic.getBacklogSize() < 12_000);
        }
        admin.topics().unload(topic);
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).producerName("app").create()) {
            assertThat(producer.getLastSequenceId()).isEqualTo(9);
        }
    }

    @Test(timeOut = 60_000)
    public void timeBasedEvictionKeepsSequenceIds() throws Exception {
        String topic = "persistent://my-property/my-ns/time-eviction";
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).producerName("app").create();
             Producer<byte[]> other = pulsarClient.newProducer().topic(topic).create()) {
            for (int i = 0; i < 10; i++) {
                producer.newMessage().sequenceId(i).value(new byte[1000]).send();
            }
            for (int i = 0; i < 20; i++) {
                if (i == 15) {
                    admin.topics().createSubscription(topic, "sub", MessageId.latest);
                }
                other.send(new byte[1000]);
            }
        }
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        ManagedLedgerImpl managedLedger = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        Awaitility.await().untilAsserted(() -> {
            List<ManagedLedgerInfo.LedgerInfo> closedLedgers = managedLedger.getLedgersInfoAsList().stream()
                    .filter(ledger -> ledger.getTimestamp() > 0).toList();
            assertThat(closedLedgers).isNotEmpty();
            assertThat(closedLedgers).allMatch(ledger ->
                    System.currentTimeMillis() - ledger.getTimestamp() > 1000);
        });
        admin.topicPolicies().setBacklogQuota(topic, BacklogQuota.builder().limitTime(1)
                .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction).build(), message_age);
        Awaitility.await().until(() ->
                persistentTopic.getBacklogQuota(message_age).getLimitTime() == 1);
        MessageDeduplication deduplication = persistentTopic.getMessageDeduplication();
        var markDeletedBeforeEviction = deduplication.getManagedCursor().getMarkDeletedPosition();
        pulsar.getBrokerService().monitorBacklogQuota();
        Awaitility.await().untilAsserted(() -> assertThat(
                deduplication.getManagedCursor().getMarkDeletedPosition())
                .isNotEqualTo(markDeletedBeforeEviction));
        admin.topics().unload(topic);
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).producerName("app").create()) {
            assertThat(producer.getLastSequenceId()).isEqualTo(9);
        }
    }
}
