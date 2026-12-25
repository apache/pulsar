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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.broker.service.plugin.EntryFilterDefinition;
import org.apache.pulsar.broker.service.plugin.EntryFilterMetaData;
import org.apache.pulsar.broker.service.plugin.EntryFilterProvider;
import org.apache.pulsar.broker.service.plugin.EntryFilterTest;
import org.apache.pulsar.broker.testcontext.MockEntryFilterProvider;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Verifies that the entry filters a topic loaded for an entry filter policy that was replaced or removed are closed.
 */
@Test(groups = "broker")
public class TopicEntryFiltersCloseTest extends ProducerConsumerBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @Override
    protected ServiceConfiguration getDefaultConf() {
        ServiceConfiguration conf = super.getDefaultConf();
        conf.setAllowOverrideEntryFilters(true);
        return conf;
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    /** A provider whose filters are mocks, remembered by the filter name they were loaded for. */
    private static class RecordingProvider extends MockEntryFilterProvider {
        final ConcurrentHashMap<String, List<EntryFilter>> loaded = new ConcurrentHashMap<>();

        RecordingProvider(ServiceConfiguration conf) throws IOException {
            super(conf);
        }

        @Override
        protected EntryFilter load(EntryFilterMetaData metadata) {
            final String name = metadata.getDefinition().getName();
            final EntryFilter filter = mock(EntryFilter.class);
            loaded.computeIfAbsent(name, n -> new CopyOnWriteArrayList<>()).add(filter);
            return filter;
        }
    }

    @Test(timeOut = 300_000)
    public void testEntryFiltersOfReplacedTopicPolicyAreClosed() throws Exception {
        final RecordingProvider provider = new RecordingProvider(conf);
        provider.setMockEntryFilters(
                new EntryFilterDefinition("filterA", null, EntryFilterTest.class.getName()),
                new EntryFilterDefinition("filterB", null, EntryFilterTest.class.getName()));
        final EntryFilterProvider oldProvider = pulsar.getBrokerService().getEntryFilterProvider();
        FieldUtils.writeField(pulsar.getBrokerService(), "entryFilterProvider", provider, true);
        try {
            final String topic = newTopicName();
            admin.topics().createNonPartitionedTopic(topic);
            pulsar.getBrokerService().getTopic(topic, false).get().orElseThrow();

            admin.topicPolicies().setEntryFiltersPerTopic(topic, new EntryFilters("filterA"));
            Awaitility.await().untilAsserted(() -> assertEquals(provider.loaded.getOrDefault("filterA", List.of())
                    .size(), 1));
            final EntryFilter filterA = provider.loaded.get("filterA").get(0);

            admin.topicPolicies().setEntryFiltersPerTopic(topic, new EntryFilters("filterB"));
            Awaitility.await().untilAsserted(() -> assertEquals(provider.loaded.getOrDefault("filterB", List.of())
                    .size(), 1));
            final EntryFilter filterB = provider.loaded.get("filterB").get(0);

            admin.topicPolicies().removeEntryFiltersPerTopic(topic);
            Awaitility.await().untilAsserted(() -> assertEquals(pulsar.getBrokerService().getTopic(topic, false)
                    .get().orElseThrow().getEntryFilters().size(), 0));

            // filterA and filterB are no longer used by the topic, so they have to be closed (after a delay that
            // lets the dispatchers that still filter with them finish), and only once.
            Awaitility.await().atMost(120, TimeUnit.SECONDS).untilAsserted(() -> {
                verify(filterA, times(1)).close();
                verify(filterB, times(1)).close();
            });
        } finally {
            FieldUtils.writeField(pulsar.getBrokerService(), "entryFilterProvider", oldProvider, true);
        }
    }

    @Test(timeOut = 300_000)
    public void testExistingDispatcherSwitchesToNewFiltersBeforeReplacedFiltersAreClosed() throws Exception {
        final RecordingProvider provider = new RecordingProvider(conf);
        provider.setMockEntryFilters(
                new EntryFilterDefinition("filterA", null, EntryFilterTest.class.getName()),
                new EntryFilterDefinition("filterB", null, EntryFilterTest.class.getName()));
        final EntryFilterProvider oldProvider = pulsar.getBrokerService().getEntryFilterProvider();
        FieldUtils.writeField(pulsar.getBrokerService(), "entryFilterProvider", provider, true);
        try {
            final String topic = newTopicName();
            admin.topics().createNonPartitionedTopic(topic);
            admin.topicPolicies().setEntryFiltersPerTopic(topic, new EntryFilters("filterA"));
            Awaitility.await().untilAsserted(() -> assertEquals(provider.loaded.getOrDefault("filterA", List.of())
                    .size(), 1));
            final EntryFilter filterA = provider.loaded.get("filterA").get(0);

            // The subscription, and so its dispatcher, exists before the policy changes.
            try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                    .subscriptionName("sub").subscribe();
                 Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create()) {
                producer.send("before");
                assertNotNull(consumer.receive(10, TimeUnit.SECONDS));

                admin.topicPolicies().setEntryFiltersPerTopic(topic, new EntryFilters("filterB"));
                Awaitility.await().untilAsserted(() -> assertEquals(provider.loaded.getOrDefault("filterB",
                        List.of()).size(), 1));
                final EntryFilter filterB = provider.loaded.get("filterB").get(0);

                // filterA is closed after a delay, and the dispatcher must not use it after that.
                Awaitility.await().atMost(120, TimeUnit.SECONDS).untilAsserted(() -> verify(filterA, times(1))
                        .close());
                clearInvocations(filterA, filterB);
                producer.send("after");
                assertNotNull(consumer.receive(10, TimeUnit.SECONDS));
                verify(filterA, never()).filterEntry(any(), any());
                verify(filterB, times(1)).filterEntry(any(), any());
            }
        } finally {
            FieldUtils.writeField(pulsar.getBrokerService(), "entryFilterProvider", oldProvider, true);
        }
    }

    @Test(timeOut = 300_000)
    public void testEntryFiltersAreNotLoadedAfterTopicClose() throws Exception {
        final RecordingProvider provider = new RecordingProvider(conf);
        provider.setMockEntryFilters(
                new EntryFilterDefinition("filterA", null, EntryFilterTest.class.getName()),
                new EntryFilterDefinition("filterB", null, EntryFilterTest.class.getName()));
        final EntryFilterProvider oldProvider = pulsar.getBrokerService().getEntryFilterProvider();
        FieldUtils.writeField(pulsar.getBrokerService(), "entryFilterProvider", provider, true);
        try {
            final String topic = newTopicName();
            admin.topics().createNonPartitionedTopic(topic);
            final AbstractTopic abstractTopic =
                    (AbstractTopic) pulsar.getBrokerService().getTopic(topic, false).get().orElseThrow();
            admin.topicPolicies().setEntryFiltersPerTopic(topic, new EntryFilters("filterA"));
            Awaitility.await().untilAsserted(() -> assertEquals(provider.loaded.getOrDefault("filterA", List.of())
                    .size(), 1));
            final EntryFilter filterA = provider.loaded.get("filterA").get(0);

            abstractTopic.close(false).get(30, TimeUnit.SECONDS);
            verify(filterA, times(1)).close();

            // A policy update that races with the topic close must not load filters that nothing closes, nor
            // schedule another close of the filters the topic close already closed.
            abstractTopic.getHierarchyTopicPolicies().getEntryFilters()
                    .updateTopicValue(new EntryFilters("filterB"));
            abstractTopic.updateEntryFilters();
            assertEquals(provider.loaded.getOrDefault("filterB", List.of()).size(), 0);
            verify(filterA, times(1)).close();
        } finally {
            FieldUtils.writeField(pulsar.getBrokerService(), "entryFilterProvider", oldProvider, true);
        }
    }

    @Test(timeOut = 300_000)
    public void testReplacedFiltersAreClosedWhenRefreshingADispatcherFails() throws Exception {
        final RecordingProvider provider = new RecordingProvider(conf);
        provider.setMockEntryFilters(
                new EntryFilterDefinition("filterA", null, EntryFilterTest.class.getName()),
                new EntryFilterDefinition("filterB", null, EntryFilterTest.class.getName()));
        final EntryFilterProvider oldProvider = pulsar.getBrokerService().getEntryFilterProvider();
        FieldUtils.writeField(pulsar.getBrokerService(), "entryFilterProvider", provider, true);
        try {
            final String topic = newTopicName();
            admin.topics().createNonPartitionedTopic(topic);
            final PersistentTopic persistentTopic =
                    (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).get().orElseThrow();
            admin.topicPolicies().setEntryFiltersPerTopic(topic, new EntryFilters("filterA"));
            Awaitility.await().untilAsserted(() -> assertEquals(provider.loaded.getOrDefault("filterA", List.of())
                    .size(), 1));
            final EntryFilter filterA = provider.loaded.get("filterA").get(0);

            // A subscription whose dispatcher cannot be resolved must neither abort the policy update nor keep the
            // replaced filters from being closed.
            final PersistentSubscription failing = mock(PersistentSubscription.class);
            when(failing.getName()).thenReturn("failing");
            when(failing.getDispatcher()).thenThrow(new IllegalStateException("expected"));
            persistentTopic.getSubscriptions().put("failing", failing);
            try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                    .subscriptionName("sub").subscribe();
                 Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create()) {
                admin.topicPolicies().setEntryFiltersPerTopic(topic, new EntryFilters("filterB"));
                Awaitility.await().untilAsserted(() -> assertEquals(provider.loaded.getOrDefault("filterB",
                        List.of()).size(), 1));
                final EntryFilter filterB = provider.loaded.get("filterB").get(0);

                Awaitility.await().atMost(120, TimeUnit.SECONDS).untilAsserted(() -> verify(filterA, times(1))
                        .close());
                verify(failing, atLeastOnce()).getDispatcher();
                clearInvocations(filterA, filterB);
                producer.send("after");
                assertNotNull(consumer.receive(10, TimeUnit.SECONDS));
                verify(filterA, never()).filterEntry(any(), any());
                verify(filterB, times(1)).filterEntry(any(), any());
            } finally {
                persistentTopic.getSubscriptions().remove("failing");
            }
        } finally {
            FieldUtils.writeField(pulsar.getBrokerService(), "entryFilterProvider", oldProvider, true);
        }
    }
}
