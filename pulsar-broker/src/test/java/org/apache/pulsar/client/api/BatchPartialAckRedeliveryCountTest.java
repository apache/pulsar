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

import static org.assertj.core.api.Assertions.assertThat;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.service.RedeliveryTracker;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
public class BatchPartialAckRedeliveryCountTest extends SharedPulsarBaseTest {

    @DataProvider
    public Object[][] subscriptionTypes() {
        return new Object[][] {{SubscriptionType.Shared}, {SubscriptionType.Key_Shared}};
    }

    @Test(dataProvider = "subscriptionTypes", timeOut = 60_000)
    public void testPartialBatchAckMustNotResetRedeliveryCount(SubscriptionType subscriptionType) throws Exception {
        final String topic = newTopicName();
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(subscriptionType)
                .enableBatchIndexAcknowledgment(true)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS)
                .isAckReceiptEnabled(true)
                .receiverQueueSize(100)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
             Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                     .topic(topic)
                     .enableBatching(true)
                     .batchingMaxMessages(3)
                     .batchingMaxPublishDelay(60, TimeUnit.SECONDS)
                     .create()) {

            producer.newMessage().value("m0".getBytes()).sendAsync();
            producer.newMessage().value("m1".getBytes()).sendAsync();
            producer.newMessage().value("m2".getBytes()).sendAsync();
            producer.flush();

            List<Message<byte[]>> first = receiveMessages(consumer, 3);
            first.sort(Comparator.comparingInt(BatchPartialAckRedeliveryCountTest::batchIndex));
            assertThat(first).extracting(BatchPartialAckRedeliveryCountTest::entryKey)
                    .containsOnly(entryKey(first.get(0)));
            assertThat(first).extracting(BatchPartialAckRedeliveryCountTest::batchIndex)
                    .containsExactly(0, 1, 2);
            assertThat(first).allMatch(message -> message.getRedeliveryCount() == 0);

            // First redelivery: the batch entry enters round two and its redelivery count becomes 1.
            consumer.redeliverUnacknowledgedMessages();
            List<Message<byte[]>> second = receiveMessages(consumer, 3);
            second.sort(Comparator.comparingInt(BatchPartialAckRedeliveryCountTest::batchIndex));
            assertThat(second).allMatch(message -> message.getRedeliveryCount() == 1);

            // Acknowledge only the first message of the batch: the entry is still partially unacknowledged.
            Message<byte[]> firstMessageOfSecondDelivery = second.get(0);
            assertThat(batchIndex(firstMessageOfSecondDelivery)).isZero();
            consumer.acknowledgeAsync(firstMessageOfSecondDelivery.getMessageId()).get(10, TimeUnit.SECONDS);

            // Second redelivery of the remaining two messages: their redelivery count must continue at 2.
            consumer.redeliverUnacknowledgedMessages();
            List<Message<byte[]>> third = receiveMessages(consumer, 2);
            assertThat(third).extracting(Message::getRedeliveryCount).containsOnly(2);

            PersistentSubscription subscription = (PersistentSubscription) getTopic(topic, false)
                    .get(10, TimeUnit.SECONDS).orElseThrow().getSubscription("sub");
            RedeliveryTracker tracker = subscription.getDispatcher().getRedeliveryTracker();
            BatchMessageIdImpl messageId = (BatchMessageIdImpl) third.get(0).getMessageId();
            consumer.acknowledgeAsync(third.get(0)).get(10, TimeUnit.SECONDS);
            assertThat(tracker.getRedeliveryCount(messageId.getLedgerId(), messageId.getEntryId())).isEqualTo(2);
            consumer.acknowledgeAsync(third.get(1)).get(10, TimeUnit.SECONDS);
            assertThat(tracker.getRedeliveryCount(messageId.getLedgerId(), messageId.getEntryId())).isZero();
        }
    }

    private static List<Message<byte[]>> receiveMessages(Consumer<byte[]> consumer, int count) throws Exception {
        List<Message<byte[]>> messages = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("received message %d of %d", i + 1, count).isNotNull();
            messages.add(message);
        }
        return messages;
    }

    private static int batchIndex(Message<byte[]> message) {
        return ((BatchMessageIdImpl) message.getMessageId()).getBatchIndex();
    }

    private static String entryKey(Message<byte[]> message) {
        BatchMessageIdImpl messageId = (BatchMessageIdImpl) message.getMessageId();
        return messageId.getLedgerId() + ":" + messageId.getEntryId();
    }
}
