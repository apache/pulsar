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

import static org.apache.commons.lang3.reflect.FieldUtils.writeField;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.extern.slf4j.Slf4j;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.FilterContext;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Verifies that the Shared subscription dispatcher recovers when an entry filter throws while filtering a read
 * (https://github.com/apache/pulsar/issues/27218): the entries of the interrupted read must be replayed and the
 * dispatcher must keep dispatching further messages.
 */
@Slf4j
@Test(groups = "broker")
public class PersistentDispatcherFilterExceptionRecoveryTest extends BrokerTestBase {

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        baseSetup();
    }

    @AfterMethod
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    static class ThrowOnceEntryFilter implements EntryFilter {
        private final AtomicBoolean thrown = new AtomicBoolean();

        @Override
        public FilterResult filterEntry(Entry entry, FilterContext context) {
            if (context.getMsgMetadata() == null) {
                return FilterResult.ACCEPT;
            }
            for (KeyValue property : context.getMsgMetadata().getPropertiesList()) {
                if (!"filter".equals(property.getKey())) {
                    continue;
                }
                if ("reject".equals(property.getValue())) {
                    return FilterResult.REJECT;
                }
                if ("throw-once".equals(property.getValue()) && thrown.compareAndSet(false, true)) {
                    throw new IllegalStateException("simulated entry filter failure");
                }
            }
            return FilterResult.ACCEPT;
        }

        @Override
        public void close() {
        }
    }

    /**
     * Mirrors the reproduction from the issue: a filter rejects one entry of the read and throws on a later entry.
     * The subscription must still receive the remaining entries of that read and everything published afterwards.
     */
    @Test(timeOut = 60000)
    public void recoveredDispatchAfterEntryFilterException() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";

        try (org.apache.pulsar.client.api.Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topic).create()) {
            producer.newMessage().value("m1").send();
            producer.newMessage().value("m2").send();
            producer.newMessage().value("m3").property("filter", "reject").send();
            producer.newMessage().value("m4").send();
            producer.newMessage().value("m5").property("filter", "throw-once").send();
            producer.newMessage().value("m6").send();
            producer.newMessage().value("m7").send();
            producer.newMessage().value("m8").send();

            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get();
            writeField(topicRef, "entryFilters", org.apache.commons.lang3.tuple.Pair.of(null,
                    List.of(new ThrowOnceEntryFilter())), true);

            List<String> received = new ArrayList<>();
            try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName(subName)
                    .subscriptionType(SubscriptionType.Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageListener((c, msg) -> {
                        received.add(msg.getValue());
                        try {
                            c.acknowledge(msg);
                        } catch (PulsarClientException e) {
                            log.warn("Failed to acknowledge message in test", e);
                        }
                    })
                    .subscribe()) {

                producer.newMessage().value("m9").send();

                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(() -> org.testng.Assert.assertEquals(received,
                                List.of("m1", "m2", "m4", "m5", "m6", "m7", "m8", "m9")));
                // The REJECT settlement must survive the exception thrown on a later entry of the same read: the
                // rejected entry must be individually acknowledged, i.e. the subscription backlog drains to zero.
                PersistentSubscription subscription = topicRef.getSubscription(subName);
                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(() -> org.testng.Assert.assertEquals(
                                subscription.getNumberOfEntriesInBacklog(true), 0,
                                "the rejected entry was not acknowledged"));
            }
        }
    }

    @DataProvider(name = "singleActiveConsumerSubscriptionTypes")
    public Object[][] singleActiveConsumerSubscriptionTypes() {
        return new Object[][] {{SubscriptionType.Exclusive}, {SubscriptionType.Failover}};
    }

    /**
     * The same reproduction on the Exclusive and Failover subscriptions
     * (https://github.com/apache/pulsar/issues/28165): the SingleActiveConsumer dispatch path
     * has no recovery for an entry filter exception, so the entries of the
     * interrupted read are never dispatched and no further read is scheduled. The subscription must still receive
     * the remaining entries of that read and everything published afterwards.
     */
    @Test(timeOut = 60000, dataProvider = "singleActiveConsumerSubscriptionTypes")
    public void recoveredDispatchAfterEntryFilterExceptionSingleActiveConsumer(SubscriptionType subscriptionType)
            throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        // the read after the failed filtering waits for the read failure backoff
        conf.setDispatcherReadFailureBackoffInitialTimeInMs(10);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";

        try (org.apache.pulsar.client.api.Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topic).create()) {
            producer.newMessage().value("m1").send();
            producer.newMessage().value("m2").send();
            producer.newMessage().value("m3").property("filter", "reject").send();
            producer.newMessage().value("m4").send();
            producer.newMessage().value("m5").property("filter", "throw-once").send();
            producer.newMessage().value("m6").send();
            producer.newMessage().value("m7").send();
            producer.newMessage().value("m8").send();

            PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get();
            writeField(topicRef, "entryFilters", org.apache.commons.lang3.tuple.Pair.of(null,
                    List.of(new ThrowOnceEntryFilter())), true);

            List<String> received = new ArrayList<>();
            try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName(subName)
                    .subscriptionType(subscriptionType)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .messageListener((c, msg) -> {
                        received.add(msg.getValue());
                        try {
                            c.acknowledge(msg);
                        } catch (PulsarClientException e) {
                            log.warn("Failed to acknowledge message in test", e);
                        }
                    })
                    .subscribe()) {

                producer.newMessage().value("m9").send();

                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(() -> org.testng.Assert.assertEquals(received,
                                List.of("m1", "m2", "m4", "m5", "m6", "m7", "m8", "m9")));
                // The REJECT settlement must survive the exception thrown on a later entry of the same read: the
                // rejected entry must be individually acknowledged, i.e. the subscription backlog drains to zero.
                PersistentSubscription subscription = topicRef.getSubscription(subName);
                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(() -> org.testng.Assert.assertEquals(
                                subscription.getNumberOfEntriesInBacklog(true), 0,
                                "the rejected entry was not acknowledged"));
            }
        }
    }
}
