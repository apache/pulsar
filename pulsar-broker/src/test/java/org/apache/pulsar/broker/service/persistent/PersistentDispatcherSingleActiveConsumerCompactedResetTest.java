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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.service.AbstractDispatcherSingleActiveConsumer;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.client.admin.LongRunningProcessStatus;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.compaction.TopicCompactionService;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * A compacted read for a Failover consumer can complete after an earliest reset reconnects the only consumer.
 * Discarding that stale read must keep the first-read state until the replacement consumer reads, otherwise the
 * replacement read starts at the first retained ledger and skips messages that exist only in the compacted ledger.
 */
@Test(groups = "broker")
public class PersistentDispatcherSingleActiveConsumerCompactedResetTest extends SharedPulsarBaseTest {

    @Test(timeOut = 60000)
    public void testLateCompactedReadAfterEarliestResetPreservesFirstRead() throws Exception {
        String topicName = newTopicName();
        String subscription = "s1";
        admin.namespaces().setRetention(getNamespace(), new RetentionPolicies(-1, -1));
        admin.namespaces().setDeduplicationStatus(getNamespace(), false);
        PersistentTopic topic = (PersistentTopic) getTopic(topicName, true).get(10, TimeUnit.SECONDS)
                .orElseThrow();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) topic.getManagedLedger();
        ledger.getConfig().setMaxEntriesPerLedger(1);
        ledger.getConfig().setMinimumRolloverTime(0, TimeUnit.SECONDS);
        ledger.getConfig().setThrottleMarkDelete(0);

        MessageIdAdv trimmedMessage;
        MessageIdAdv retainedMessage;
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName)
                .enableBatching(false).create()) {
            trimmedMessage = (MessageIdAdv) producer.newMessage().key("old-key").value("old").send();
            retainedMessage = (MessageIdAdv) producer.newMessage().key("new-key").value("new").send();
        }
        assertThat(trimmedMessage.getLedgerId()).isNotEqualTo(retainedMessage.getLedgerId());
        admin.topics().triggerCompaction(topicName);
        Awaitility.await().untilAsserted(() -> assertThat(admin.topics().compactionStatus(topicName).status)
                .isEqualTo(LongRunningProcessStatus.Status.SUCCESS));

        try (var consumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Failover)
                .readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .subscribe()) {
            Message<String> old = consumer.receiveAsync().get(10, TimeUnit.SECONDS);
            assertThat(old.getMessageId()).isEqualTo(trimmedMessage);
            Message<String> retained = consumer.receiveAsync().get(10, TimeUnit.SECONDS);
            assertThat(retained.getMessageId()).isEqualTo(retainedMessage);
            consumer.acknowledgeCumulative(old);
            ManagedCursor cursor = topic.getSubscription(subscription).getCursor();
            Awaitility.await().untilAsserted(() -> assertThat(cursor.getPersistentMarkDeletedPosition())
                    .isGreaterThanOrEqualTo(PositionFactory.create(trimmedMessage.getLedgerId(),
                            trimmedMessage.getEntryId())));

            ledger.getConfig().setRetentionTime(0, TimeUnit.SECONDS).setRetentionSizeInMB(0);
            var trimFuture = new CompletableFuture<Void>();
            ledger.trimConsumedLedgersInBackground(trimFuture);
            trimFuture.get(10, TimeUnit.SECONDS);
            assertThat(ledger.getLedgersInfo()).doesNotContainKey(trimmedMessage.getLedgerId())
                    .containsKey(retainedMessage.getLedgerId());

            AtomicBoolean holdRead = new AtomicBoolean(true);
            CompletableFuture<Void> readStarted = new CompletableFuture<>();
            CompletableFuture<Void> releaseRead = new CompletableFuture<>();
            TopicCompactionService compactionService = spy(topic.getTopicCompactionService());
            doAnswer(invocation -> {
                @SuppressWarnings("unchecked")
                CompletableFuture<List<Entry>> read =
                        (CompletableFuture<List<Entry>>) invocation.callRealMethod();
                if (holdRead.compareAndSet(true, false)) {
                    readStarted.complete(null);
                    return read.thenCombine(releaseRead, (entries, ignored) -> entries);
                }
                return read;
            }).when(compactionService).readCompactedEntries(any(), anyInt());
            FieldUtils.writeDeclaredField(topic, "topicCompactionService", compactionService, true);

            admin.topics().resetCursor(topicName, subscription, MessageId.earliest);
            readStarted.get(10, TimeUnit.SECONDS);
            PersistentSubscription persistentSubscription = topic.getSubscription(subscription);
            AbstractDispatcherSingleActiveConsumer dispatcher =
                    (AbstractDispatcherSingleActiveConsumer) persistentSubscription.getDispatcher();
            Consumer heldReadConsumer = dispatcher.getActiveConsumer();
            assertThat(heldReadConsumer).isNotNull();

            admin.topics().resetCursor(topicName, subscription, MessageId.earliest);
            // A late completion for heldReadConsumer is only delivered after the replacement consumer joins.
            Awaitility.await().untilAsserted(() -> {
                Consumer activeConsumer = dispatcher.getActiveConsumer();
                assertThat(activeConsumer).isNotNull()
                        .isNotSameAs(heldReadConsumer);
                assertThat(activeConsumer.cnx().isActive()).isTrue();
            });
            releaseRead.complete(null);

            Message<String> first = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(first).isNotNull();
            assertThat(first.getMessageId()).isEqualTo(trimmedMessage);
            Message<String> second = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(second).isNotNull();
            assertThat(second.getMessageId()).isEqualTo(retainedMessage);
        }
    }
}
