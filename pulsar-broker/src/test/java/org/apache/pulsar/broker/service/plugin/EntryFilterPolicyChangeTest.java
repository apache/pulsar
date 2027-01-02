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
package org.apache.pulsar.broker.service.plugin;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import java.util.List;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.testcontext.MockEntryFilterProvider;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class EntryFilterPolicyChangeTest extends BrokerTestBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        conf.setEntryFilterNames(List.of());
        super.baseSetup();
        MockEntryFilterProvider provider = new MockEntryFilterProvider(conf);
        provider.setMockEntryFilters(new EntryFilterDefinition("test", null, EntryFilterTest.class.getName()));
        FieldUtils.writeField(pulsar.getBrokerService(), "entryFilterProvider", provider, true);
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    private String newTopic() throws Exception {
        final String topic = "persistent://prop/ns-abc/policy-change-" + System.nanoTime();
        admin.topics().createNonPartitionedTopic(topic);
        return topic;
    }

    private void awaitDispatcherHasFilter(String topic, String subscription, boolean expected) {
        Awaitility.await().untilAsserted(() -> {
            Subscription sub = pulsar.getBrokerService().getTopic(topic, false).get().get()
                    .getSubscription(subscription);
            assertNotNull(sub);
            List<?> filters = (List<?>) FieldUtils.readField(sub.getDispatcher(), "entryFilters", true);
            assertEquals(!filters.isEmpty(), expected);
        });
    }

    // The "REJECT" property is rejected by EntryFilterTest
    private void sendRejectedMessage(Producer<String> producer) throws Exception {
        producer.newMessage().property("REJECT", "1").value("rejected").send();
    }

    @Test(timeOut = 120000)
    public void testExistingSubscriptionAppliesTopicEntryFilterPolicy() throws Exception {
        final String topic = newTopic();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("sub").subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();

        admin.topicPolicies().setEntryFiltersPerTopic(topic, new EntryFilters("test"));
        Topic t = pulsar.getBrokerService().getTopic(topic, false).get().get();
        Awaitility.await().untilAsserted(() -> assertEquals(t.getEntryFilters().size(), 1));
        awaitDispatcherHasFilter(topic, "sub", true);

        sendRejectedMessage(producer);
        Message<String> msg = consumer.receive(3, TimeUnit.SECONDS);
        assertNull(msg, "message rejected by the topic entry filter must not reach the existing subscription");

        // removing the policy stops the filtering on the existing subscription too
        admin.topicPolicies().removeEntryFiltersPerTopic(topic);
        awaitDispatcherHasFilter(topic, "sub", false);
        sendRejectedMessage(producer);
        msg = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(msg);
        assertEquals(msg.getValue(), "rejected");
    }

    @Test(timeOut = 120000)
    public void testExistingSubscriptionAppliesNamespaceEntryFilterPolicy() throws Exception {
        final String topic = newTopic();
        final String namespace = TopicName.get(topic).getNamespace();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("sub").subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();

        admin.namespaces().setNamespaceEntryFilters(namespace, new EntryFilters("test"));
        try {
            awaitDispatcherHasFilter(topic, "sub", true);
            sendRejectedMessage(producer);
            Message<String> msg = consumer.receive(3, TimeUnit.SECONDS);
            assertNull(msg, "message rejected by the namespace entry filter must not reach the existing subscription");
        } finally {
            admin.namespaces().removeNamespaceEntryFilters(namespace);
        }
    }

    @Test(timeOut = 120000)
    public void testExistingSubscriptionAppliesDynamicAllowOverrideEntryFilters() throws Exception {
        final String topic = newTopic();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("sub").subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();

        admin.topicPolicies().setEntryFiltersPerTopic(topic, new EntryFilters("test"));
        awaitDispatcherHasFilter(topic, "sub", true);

        try {
            // the topic entry filters are not used anymore, and there is no broker entry filter
            admin.brokers().updateDynamicConfiguration("allowOverrideEntryFilters", "false");
            awaitDispatcherHasFilter(topic, "sub", false);
            sendRejectedMessage(producer);
            Message<String> msg = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(msg);
            assertEquals(msg.getValue(), "rejected");
        } finally {
            admin.brokers().updateDynamicConfiguration("allowOverrideEntryFilters", "true");
        }

        awaitDispatcherHasFilter(topic, "sub", true);
        sendRejectedMessage(producer);
        assertNull(consumer.receive(3, TimeUnit.SECONDS),
                "message rejected by the topic entry filter must not reach the existing subscription");
    }
}
