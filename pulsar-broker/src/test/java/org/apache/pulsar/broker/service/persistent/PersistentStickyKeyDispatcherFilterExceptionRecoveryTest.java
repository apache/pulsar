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
import static org.testng.Assert.assertEquals;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Verifies that the Key_Shared subscription dispatcher recovers when an entry filter throws while filtering a read
 * (https://github.com/apache/pulsar/issues/28165): the entries of the interrupted read must be replayed and the
 * dispatcher must keep dispatching further messages, like the recovery added for the non-chunked Shared path in
 * #27845 (https://github.com/apache/pulsar/issues/27218).
 */
@Slf4j
@Test(groups = "broker")
public class PersistentStickyKeyDispatcherFilterExceptionRecoveryTest extends BrokerTestBase {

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

    /**
     * Mirrors the reproduction from the issue: a filter rejects one entry of the read and throws on a later entry.
     * The subscription must still receive the remaining entries of that read and everything published afterwards.
     */
    @Test(timeOut = 120000)
    public void recoveredDispatchAfterEntryFilterExceptionOnKeySharedSubscription() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";

        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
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
            writeField(topicRef, "entryFilters", Pair.of(null,
                    List.<EntryFilter>of(new PersistentDispatcherFilterExceptionRecoveryTest
                            .ThrowOnceEntryFilter())), true);

            try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName(subName)
                    .subscriptionType(SubscriptionType.Key_Shared)
                    .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                    .subscribe()) {

                producer.newMessage().value("m9").send();

                List<String> received = new ArrayList<>();
                Awaitility.await()
                        .atMost(30, TimeUnit.SECONDS)
                        .until(() -> {
                            Message<String> msg = consumer.receive(1, TimeUnit.SECONDS);
                            if (msg != null) {
                                received.add(msg.getValue());
                                consumer.acknowledge(msg);
                            }
                            return received.size() >= 8;
                        });
                assertEquals(received, List.of("m1", "m2", "m4", "m5", "m6", "m7", "m8", "m9"));
                // The REJECT settlement must survive the exception thrown on a later entry of the same read: the
                // rejected entry must be individually acknowledged, i.e. the subscription backlog drains to zero.
                PersistentSubscription subscription = topicRef.getSubscription(subName);
                Awaitility.await()
                        .atMost(20, TimeUnit.SECONDS)
                        .untilAsserted(() -> assertEquals(
                                subscription.getNumberOfEntriesInBacklog(true), 0,
                                "the rejected entry was not acknowledged"));
            }
        }
    }
}