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
package org.apache.pulsar.compaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.LongRunningProcessStatus;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class CompactedFailoverCursorResetTest extends ProducerConsumerBase {

    // branch-4.0 has no SharedPulsarBaseTest: run on the mocked broker of ProducerConsumerBase instead.
    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    private String getNamespace() {
        return "my-property/my-ns";
    }

    private CompletableFuture<Optional<Topic>> getTopic(String topic, boolean createIfMissing) {
        // The broker rejects the load of a topic whose bundle it does not own: look the topic up first.
        return pulsar.getNamespaceService()
                .getBrokerServiceUrlAsync(TopicName.get(topic), LookupOptions.builder().build())
                .thenCompose(__ -> pulsar.getBrokerService().getTopic(topic, createIfMissing));
    }

    @DataProvider
    public Object[][] resetPositions() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "resetPositions")
    public void testResetWithStandbyConsumer(boolean resetToEarliest) throws Exception {
        String topic = newTopicName();
        String subscription = "sub";
        admin.namespaces().setRetention(getNamespace(), new RetentionPolicies(-1, -1));
        admin.namespaces().setDeduplicationStatus(getNamespace(), false);
        var persistentTopic = (PersistentTopic) getTopic(topic, true).get(10, TimeUnit.SECONDS).orElseThrow();
        var ledger = persistentTopic.getManagedLedger();
        ledger.getConfig().setMaxEntriesPerLedger(1).setThrottleMarkDelete(0);
        ledger.getConfig().setMinimumRolloverTime(0, TimeUnit.SECONDS);

        MessageIdAdv trimmedMessage;
        MessageIdAdv retainedMessage;
        try (var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false).create()) {
            trimmedMessage = (MessageIdAdv) producer.newMessage().key("old-key").value("old").send();
            retainedMessage = (MessageIdAdv) producer.newMessage().key("new-key").value("new").send();
        }
        assertThat(trimmedMessage.getLedgerId()).isNotEqualTo(retainedMessage.getLedgerId());
        admin.topics().triggerCompaction(topic);
        Awaitility.await().untilAsserted(() -> assertThat(admin.topics().compactionStatus(topic).status)
                .isEqualTo(LongRunningProcessStatus.Status.SUCCESS));

        var consumerBuilder = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Failover).readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS);
        try (var primary = consumerBuilder.subscribe();
             var standby = consumerBuilder.clone().priorityLevel(1).subscribe()) {
            Message<String> old = primary.receiveAsync().get(10, TimeUnit.SECONDS);
            assertThat(old.getMessageId()).isEqualTo(trimmedMessage);
            assertThat(primary.receiveAsync().get(10, TimeUnit.SECONDS).getMessageId()).isEqualTo(retainedMessage);
            primary.acknowledgeCumulative(old);
            var cursor = persistentTopic.getSubscription(subscription).getCursor();
            Awaitility.await().untilAsserted(() -> assertThat(cursor.getPersistentMarkDeletedPosition())
                    .isGreaterThanOrEqualTo(PositionFactory.create(trimmedMessage.getLedgerId(),
                            trimmedMessage.getEntryId())));

            ledger.getConfig().setRetentionTime(0, TimeUnit.SECONDS).setRetentionSizeInMB(0);
            var trimmed = new CompletableFuture<Void>();
            ledger.trimConsumedLedgersInBackground(trimmed);
            trimmed.get(10, TimeUnit.SECONDS);
            assertThat(ledger.getLedgersInfo()).doesNotContainKey(trimmedMessage.getLedgerId())
                    .containsKey(retainedMessage.getLedgerId());

            admin.topics().resetCursor(topic, subscription, resetToEarliest ? MessageId.earliest : retainedMessage);
            assertThat(standby.isConnected()).isTrue();
            assertThat(primary.receiveAsync().get(10, TimeUnit.SECONDS).getMessageId())
                    .isEqualTo(resetToEarliest ? trimmedMessage : retainedMessage);
            if (resetToEarliest) {
                assertThat(primary.receiveAsync().get(10, TimeUnit.SECONDS).getMessageId())
                        .isEqualTo(retainedMessage);
            }
        }
    }

    @Test
    public void testResetWhileCompactedReadInFlightWithStandby() throws Exception {
        String topic = newTopicName();
        String subscription = "sub";
        admin.namespaces().setRetention(getNamespace(), new RetentionPolicies(-1, -1));
        admin.namespaces().setDeduplicationStatus(getNamespace(), false);
        var persistentTopic = (PersistentTopic) getTopic(topic, true).get(10, TimeUnit.SECONDS).orElseThrow();
        var ledger = persistentTopic.getManagedLedger();
        ledger.getConfig().setMaxEntriesPerLedger(1).setThrottleMarkDelete(0);
        ledger.getConfig().setMinimumRolloverTime(0, TimeUnit.SECONDS);

        MessageIdAdv trimmedMessage;
        MessageIdAdv retainedMessage;
        try (var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false).create()) {
            trimmedMessage = (MessageIdAdv) producer.newMessage().key("old-key").value("old").send();
            retainedMessage = (MessageIdAdv) producer.newMessage().key("new-key").value("new").send();
        }
        admin.topics().triggerCompaction(topic);
        Awaitility.await().untilAsserted(() -> assertThat(admin.topics().compactionStatus(topic).status)
                .isEqualTo(LongRunningProcessStatus.Status.SUCCESS));

        var consumerBuilder = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Failover).readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS);
        try (var primary = consumerBuilder.subscribe();
             var standby = consumerBuilder.clone().priorityLevel(1).subscribe()) {
            Message<String> old = primary.receiveAsync().get(10, TimeUnit.SECONDS);
            assertThat(old.getMessageId()).isEqualTo(trimmedMessage);
            assertThat(primary.receiveAsync().get(10, TimeUnit.SECONDS).getMessageId()).isEqualTo(retainedMessage);
            primary.acknowledgeCumulative(old);
            var cursor = persistentTopic.getSubscription(subscription).getCursor();
            Awaitility.await().untilAsserted(() -> assertThat(cursor.getPersistentMarkDeletedPosition())
                    .isGreaterThanOrEqualTo(PositionFactory.create(trimmedMessage.getLedgerId(),
                            trimmedMessage.getEntryId())));

            ledger.getConfig().setRetentionTime(0, TimeUnit.SECONDS).setRetentionSizeInMB(0);
            var trimmed = new CompletableFuture<Void>();
            ledger.trimConsumedLedgersInBackground(trimmed);
            trimmed.get(10, TimeUnit.SECONDS);
            assertThat(ledger.getLedgersInfo()).doesNotContainKey(trimmedMessage.getLedgerId())
                    .containsKey(retainedMessage.getLedgerId());

            AtomicBoolean holdRead = new AtomicBoolean(true);
            CompletableFuture<Void> readStarted = new CompletableFuture<>();
            CompletableFuture<Void> releaseRead = new CompletableFuture<>();
            TopicCompactionService compactionService = spy(persistentTopic.getTopicCompactionService());
            doAnswer(invocation -> {
                @SuppressWarnings("unchecked")
                CompletableFuture<List<Entry>> read = (CompletableFuture<List<Entry>>) invocation.callRealMethod();
                if (holdRead.compareAndSet(true, false)) {
                    readStarted.complete(null);
                    return read.thenCombine(releaseRead, (entries, ignored) -> entries);
                }
                return read;
            }).when(compactionService).readCompactedEntries(any(), anyInt());
            FieldUtils.writeDeclaredField(persistentTopic, "topicCompactionService", compactionService, true);

            admin.topics().resetCursor(topic, subscription, MessageId.earliest);
            readStarted.get(10, TimeUnit.SECONDS);

            // A second reset arrives while the replay read is in flight; release it before the primary resubscribes.
            try {
                admin.topics().resetCursor(topic, subscription, MessageId.earliest);
            } finally {
                releaseRead.complete(null);
            }

            assertThat(primary.receiveAsync().get(10, TimeUnit.SECONDS).getMessageId())
                    .isEqualTo(trimmedMessage);
            assertThat(primary.receiveAsync().get(10, TimeUnit.SECONDS).getMessageId())
                    .isEqualTo(retainedMessage);
            assertThat(standby.isConnected()).isTrue();
        }
    }
}
