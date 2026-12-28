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

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.StickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.StickyKeyDispatcher;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
public class KeySharedDrainingHashesTest extends SharedPulsarBaseTest {
    @DataProvider
    public Object[][] closeOwner() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "closeOwner", timeOut = 60_000)
    public void reassignedKeysResumeIndependently(boolean closeOwner) throws Exception {
        String topic = newTopicName();
        try (Consumer<String> owner = subscribe(topic, "owner");
             Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                     .enableBatching(false).create()) {
            var subscription = getTopicReference(topic).orElseThrow().getSubscription("sub");
            var dispatcher = (StickyKeyDispatcher) subscription.getDispatcher();
            var brokerOwner = subscription.getConsumers().get(0);
            // Use the live selector to find two distinct hashes that will move when this consumer rejoins.
            List<String> keys;
            try (Consumer<String> next = subscribe(topic, "next")) {
                keys = keysFor(dispatcher.getSelector(), next.getConsumerName());
            }
            String slow = keys.get(0);
            String fast = keys.get(1);
            int slowHash = dispatcher.getSelector().makeStickyKeyHash(slow.getBytes(UTF_8));
            MessageId first = producer.newMessage().key(slow).value("slow-1").send();
            MessageId second = producer.newMessage().key(slow).value("slow-2").send();
            assertReceived(owner, first);
            assertReceived(owner, second);
            MessageId other = producer.newMessage().key(fast).value("fast-1").send();
            assertReceived(owner, other);

            try (Consumer<String> next = subscribe(topic, "next")) {
                // Put the slow key first in replay. The fast key must be able to pass it.
                MessageId slowFollowUp = producer.newMessage().key(slow).value("slow-3").send();
                MessageId fastFollowUp = producer.newMessage().key(fast).value("fast-2").send();
                Awaitility.await().atMost(10, SECONDS).untilAsserted(() -> {
                    assertThat(dispatcher.getNumberOfMessagesInReplay()).isEqualTo(2);
                    var stats = brokerOwner.getStats();
                    assertThat(stats.getDrainingHashesUnackedMessages()).isEqualTo(3);
                    assertThat(stats.getDrainingHashes()).hasSize(2)
                            .allSatisfy(hash -> assertThat(hash.getBlockedAttempts()).isPositive());
                });

                owner.acknowledge(first);
                owner.acknowledge(other);
                assertReceived(next, fastFollowUp);
                assertThat(dispatcher.getNumberOfMessagesInReplay()).isOne();
                assertThat(brokerOwner.getStats().getDrainingHashes()).singleElement().satisfies(hash -> {
                    assertThat(hash.getHash()).isEqualTo(slowHash);
                    assertThat(hash.getUnackMsgs()).isOne();
                });
                next.acknowledge(fastFollowUp);

                if (closeOwner) {
                    // The outstanding message must be replayed before the newer message for the same key.
                    owner.close();
                    assertReceived(next, second);
                    next.acknowledge(second);
                } else {
                    owner.acknowledge(second);
                }
                assertReceived(next, slowFollowUp);
                next.acknowledge(slowFollowUp);
                assertThat(dispatcher.getNumberOfMessagesInReplay()).isZero();
                assertThat(admin.topics().getStats(topic).getSubscriptions().get("sub").getDrainingHashesCount())
                        .isZero();
            }
        }
    }

    private Consumer<String> subscribe(String topic, String name) throws PulsarClientException {
        return pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub").consumerName(name)
                .subscriptionType(SubscriptionType.Key_Shared).isAckReceiptEnabled(true)
                .acknowledgmentGroupTime(0, SECONDS).subscribe();
    }

    private static List<String> keysFor(StickyKeyConsumerSelector selector, String name) {
        Map<Integer, String> keys = new LinkedHashMap<>();
        for (int i = 0; i < 10_000 && keys.size() < 2; i++) {
            String key = "key-" + i;
            int hash = selector.makeStickyKeyHash(key.getBytes(UTF_8));
            if (selector.select(hash).consumerName().equals(name)) {
                keys.put(hash, key);
            }
        }
        assertThat(keys).as("two distinct hashes assigned to %s", name).hasSize(2);
        return List.copyOf(keys.values());
    }

    private static void assertReceived(Consumer<String> consumer, MessageId expected) throws PulsarClientException {
        Message<String> message = consumer.receive(10, SECONDS);
        assertThat(message).as("message %s for %s", expected, consumer.getConsumerName()).isNotNull();
        assertThat(message.getMessageId()).isEqualTo(expected);
    }
}
