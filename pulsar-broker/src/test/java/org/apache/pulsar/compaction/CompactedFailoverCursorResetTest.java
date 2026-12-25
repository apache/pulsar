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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.LongRunningProcessStatus;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class CompactedFailoverCursorResetTest extends SharedPulsarBaseTest {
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
}
