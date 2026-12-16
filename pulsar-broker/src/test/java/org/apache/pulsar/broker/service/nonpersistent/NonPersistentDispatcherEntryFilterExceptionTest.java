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
package org.apache.pulsar.broker.service.nonpersistent;

import static org.awaitility.Awaitility.await;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.fail;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.FilterContext;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.awaitility.core.ConditionTimeoutException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class NonPersistentDispatcherEntryFilterExceptionTest extends BrokerTestBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        internalCleanup();
    }

    @DataProvider(name = "subscriptionTypes")
    public Object[][] subscriptionTypes() {
        return new Object[][] {
                {SubscriptionType.Shared},
                {SubscriptionType.Exclusive},
                {SubscriptionType.Failover},
                {SubscriptionType.Key_Shared}
        };
    }

    /**
     * A throwing {@link EntryFilter} on a non-persistent topic must not close the producer connection or stop the
     * topic from dispatching: the failure has to stay contained to the dispatch of the message that triggered it.
     *
     * @see <a href="https://github.com/apache/pulsar/issues/28189">pulsar#28189</a>
     */
    @Test(timeOut = 120_000, dataProvider = "subscriptionTypes")
    public void testThrowingEntryFilterDoesNotCloseProducerConnection(SubscriptionType subscriptionType)
            throws Exception {
        String topicName = "non-persistent://prop/ns-abc/filter-exception-" + UUID.randomUUID();
        String subscriptionName = "sub";
        String throwingProducerName = "throwing-producer";

        // An entry filter that throws a RuntimeException for the first message of the producer named
        // "throwing-producer" and accepts everything else.
        AtomicBoolean thrown = new AtomicBoolean();
        EntryFilter throwingFilter = new EntryFilter() {
            @Override
            public FilterResult filterEntry(Entry entry, FilterContext context) {
                if (!thrown.get() && context.getMsgMetadata() != null
                        && throwingProducerName.equals(context.getMsgMetadata().getProducerName())) {
                    thrown.set(true);
                    throw new RuntimeException("test entry filter exception");
                }
                return FilterResult.ACCEPT;
            }

            @Override
            public void close() {
            }
        };

        // Install the filter at the broker level before the consumer subscribes, so the dispatcher picks it up
        // when it is created.
        FieldUtils.writeField(pulsar.getBrokerService().getEntryFilterProvider(), "brokerEntryFilters",
                List.of(throwingFilter), true);

        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName(subscriptionName)
                .subscriptionType(subscriptionType)
                .subscribe();
        Producer<String> throwingProducer = pulsarClient.newProducer(Schema.STRING)
                .topic(topicName)
                .producerName(throwingProducerName)
                .enableBatching(false)
                .create();
        Producer<String> normalProducer = pulsarClient.newProducer(Schema.STRING)
                .topic(topicName)
                .enableBatching(false)
                .create();

        try {
            // Wait until the dispatcher has dispatch permits, so the send below really reaches the entry filter.
            NonPersistentTopic topicRef = (NonPersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topicName).get();
            await().atMost(30, TimeUnit.SECONDS).until(() -> {
                Subscription subscription = topicRef.getSubscription(subscriptionName);
                return subscription != null
                        && subscription.getDispatcher() instanceof NonPersistentDispatcher dispatcher
                        && dispatcher.hasPermits();
            });

            // The client hides broker-side connection churn behind transparent reconnections: when the bug is
            // present, the broker closes the producer connection while dispatching "boom", the receipt of the
            // first send is lost, and the client re-sends the message on a new connection, so observing the
            // send result or isConnected() afterwards is not enough. The last-disconnection timestamp is a
            // permanent record: watch it change. With the bug, the broker closes the connection within
            // milliseconds of the send. With the fix, the failure is contained to the dispatch of the message
            // and the connection stays up, so the timestamp never changes and the wait below times out.
            long disconnectionBefore = throwingProducer.getLastDisconnectedTimestamp();
            throwingProducer.sendAsync("boom");

            try {
                await().atMost(3, TimeUnit.SECONDS).pollInterval(20, TimeUnit.MILLISECONDS)
                        .until(() -> throwingProducer.getLastDisconnectedTimestamp() > disconnectionBefore);
                fail("The entry filter exception closed the producer connection; the failure should be contained "
                        + "to the dispatch of the message");
            } catch (ConditionTimeoutException expected) {
                // No disconnection was recorded: the failure was contained.
            }

            // The topic keeps working: a message that the filter accepts is still dispatched.
            normalProducer.send("after-boom");
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "The subscription should still receive messages after a filtered failure");
            assertEquals(message.getValue(), "after-boom");
        } finally {
            consumer.close();
            throwingProducer.close();
            normalProducer.close();
        }
    }
}
