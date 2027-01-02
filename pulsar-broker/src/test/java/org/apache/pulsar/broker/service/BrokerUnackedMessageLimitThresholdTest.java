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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
public class BrokerUnackedMessageLimitThresholdTest extends ProducerConsumerBase {
    @Override
    @BeforeMethod
    protected void setup() throws Exception {
        // A broker limit of 12 with the default ratio rounds the per-dispatcher threshold down to 1, so its half is 0.
        conf.setMaxUnackedMessagesPerBroker(12);
        conf.setMaxUnackedMessagesPerSubscriptionOnBrokerBlocked(0.16);
        conf.setMaxUnackedMessagesPerSubscription(4);
        super.internalSetup();
        super.producerBaseSetup();
    }

    @Override
    @AfterMethod(alwaysRun = true)
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 60_000)
    public void testSubscriptionBlockedByOwnLimitRecoversAfterAckingAllMessages() throws Exception {
        String topicA = newTopicName();
        String topicB = newTopicName();
        admin.topics().createNonPartitionedTopic(topicA);
        admin.topics().createNonPartitionedTopic(topicB);
        BrokerService broker = pulsar.getBrokerService();
        assertThat(broker.maxUnackedMsgsPerDispatcher).isEqualTo(1);

        try (Producer<String> producerA = pulsarClient.newProducer(Schema.STRING)
                     .topic(topicA).enableBatching(true).batchingMaxMessages(12)
                     .batchingMaxPublishDelay(1, TimeUnit.MINUTES).create();
             var consumerA = pulsarClient.newConsumer(Schema.STRING)
                     .topic(topicA).subscriptionName("sub-a").subscriptionType(SubscriptionType.Shared)
                     .receiverQueueSize(20).isAckReceiptEnabled(true)
                     .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).subscribe()) {
            AbstractPersistentDispatcherMultipleConsumers dispatcherA =
                    (AbstractPersistentDispatcherMultipleConsumers) broker.getTopicReference(topicA)
                            .orElseThrow().getSubscription("sub-a").getDispatcher();

            for (int i = 0; i < 12; i++) {
                producerA.sendAsync("a-" + i);
            }
            producerA.flush();
            List<Message<String>> messagesA = receiveMessages(consumerA, 12);
            Awaitility.await().until(() -> dispatcherA.getTotalUnackedMessages() == 12);
            assertThat(dispatcherA.isBlockedDispatcherOnUnackedMsgs()).isTrue();
            assertThat(broker.getTotalUnackedMessages()).isEqualTo(12);

            broker.checkUnAckMessageDispatching();
            Awaitility.await().until(() -> broker.isBrokerDispatchingBlocked()
                    && broker.getBlockedDispatchers().contains(dispatcherA));

            try (Producer<String> producerB = pulsarClient.newProducer(Schema.STRING)
                         .topic(topicB).enableBatching(true).batchingMaxMessages(5)
                         .batchingMaxPublishDelay(1, TimeUnit.MINUTES).create();
                 var consumerB = pulsarClient.newConsumer(Schema.STRING)
                         .topic(topicB).subscriptionName("sub-b").subscriptionType(SubscriptionType.Shared)
                         .receiverQueueSize(20).isAckReceiptEnabled(true)
                         .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).subscribe()) {
                AbstractPersistentDispatcherMultipleConsumers dispatcherB =
                        (AbstractPersistentDispatcherMultipleConsumers) broker.getTopicReference(topicB)
                                .orElseThrow().getSubscription("sub-b").getDispatcher();

                for (int i = 0; i < 5; i++) {
                    producerB.sendAsync("b-" + i);
                }
                producerB.flush();
                List<Message<String>> messagesB = receiveMessages(consumerB, 5);
                Awaitility.await().until(() -> dispatcherB.getTotalUnackedMessages() == 5);
                assertThat(dispatcherB.isBlockedDispatcherOnUnackedMsgs())
                        .as("dispatcher blocked by its own subscription limit").isTrue();
                assertThat(broker.getBlockedDispatchers()).doesNotContain(dispatcherB);
                assertThat(broker.getTotalUnackedMessages()).isEqualTo(17);

                for (Message<String> message : messagesB) {
                    consumerB.acknowledge(message);
                }
                Awaitility.await().until(() -> dispatcherB.getTotalUnackedMessages() == 0);
                for (Message<String> message : messagesA) {
                    consumerA.acknowledge(message);
                }
                Awaitility.await().until(() -> dispatcherA.getTotalUnackedMessages() == 0
                        && broker.getTotalUnackedMessages() == 0);

                broker.checkUnAckMessageDispatching();
                Awaitility.await().until(() -> !broker.isBrokerDispatchingBlocked()
                        && !dispatcherA.isBlockedDispatcherOnUnackedMsgs());
                assertThat(dispatcherB.isBlockedDispatcherOnUnackedMsgs())
                        .as("dispatcher blocked by its own limit after draining").isFalse();
                assertThat(broker.getBlockedDispatchers()).doesNotContain(dispatcherB);

                producerB.sendAsync("after-recovery");
                producerB.flush();
                Message<String> next = consumerB.receive(10, TimeUnit.SECONDS);
                assertThat(next).as("delivery after draining").isNotNull();
                assertThat(next.getValue()).isEqualTo("after-recovery");
                consumerB.acknowledge(next);
            }
        }
    }

    private static List<Message<String>> receiveMessages(Consumer<String> consumer, int count) throws Exception {
        List<Message<String>> messages = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("delivery %s", i).isNotNull();
            messages.add(message);
        }
        return messages;
    }
}
