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

import static org.apache.pulsar.broker.BrokerTestUtil.spyWithClassAndConstructorArgs;
import static org.apache.pulsar.broker.BrokerTestUtil.spyWithClassAndConstructorArgsRecordingInvocations;
import static org.apache.pulsar.client.api.SubscriptionInitialPosition.Earliest;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.AssertJUnit.assertEquals;
import static org.testng.AssertJUnit.assertNotNull;
import static org.testng.AssertJUnit.assertNull;
import io.netty.buffer.ByteBuf;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import lombok.SneakyThrows;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.service.AbstractTopic;
import org.apache.pulsar.broker.service.BrokerTestBase;
import org.apache.pulsar.broker.service.Dispatcher;
import org.apache.pulsar.broker.service.EntryFilterSupport;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.testcontext.MockEntryFilterProvider;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.RawMessage;
import org.apache.pulsar.client.api.RawReader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.nar.NarClassLoader;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.stats.AnalyzeSubscriptionBacklogResult;
import org.apache.pulsar.compaction.Compactor;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
@CustomLog
public class FilterEntryTest extends BrokerTestBase {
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

    @Test
    public void testOverride() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topic).create();
        for (int i = 0; i < 10; i++) {
            producer.send("test");
        }

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                .getTopicReference(topic).get();

        // set topic level entry filters
        EntryFilter mockFilter = mock(EntryFilter.class);
        when(mockFilter.filterEntry(any(Entry.class), any(FilterContext.class))).thenReturn(
                EntryFilter.FilterResult.REJECT);
        setMockFilterToTopic(topicRef, List.of(mockFilter));

        EntryFilter mockFilter1 = mock(EntryFilter.class);
        when(mockFilter1.filterEntry(any(Entry.class), any(FilterContext.class))).thenReturn(
                EntryFilter.FilterResult.ACCEPT);
        setMockBrokerFilter(List.of(mockFilter1));

        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionInitialPosition(Earliest)
                .subscriptionName(subName).subscribe();

        int counter = 0;
        while (true) {
            Message<String> message = consumer.receive(1, TimeUnit.SECONDS);
            if (message != null) {
                counter++;
                consumer.acknowledge(message);
            } else {
                break;
            }
        }
        // All normal messages can be received
        assertEquals(0, counter);

        conf.setAllowOverrideEntryFilters(false);
        consumer.close();
        consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionInitialPosition(Earliest)
                .subscriptionName(subName + "1").subscribe();
        int counter1 = 0;
        while (true) {
            Message<String> message = consumer.receive(1, TimeUnit.SECONDS);
            if (message != null) {
                counter1++;
                consumer.acknowledge(message);
            } else {
                break;
            }
        }
        // All normal messages can be received
        assertEquals(10, counter1);
        conf.setAllowOverrideEntryFilters(false);
        consumer.close();
    }

    @Test
    public void testDynamicEntryFilterNamesAppliesToRunningTopicAndSubscription() throws Exception {
        @Cleanup
        final MockEntryFilterProvider testEntryFilterProvider = new MockEntryFilterProvider(conf);
        testEntryFilterProvider.setMockEntryFilters(new EntryFilterDefinition(
                "test",
                null,
                EntryFilterTest.class.getName()
        ));
        final EntryFilterProvider oldEntryFilterProvider = pulsar.getBrokerService().getEntryFilterProvider();
        FieldUtils.writeField(pulsar.getBrokerService(), "entryFilterProvider", testEntryFilterProvider, true);
        try {
            assertTrue(conf.getEntryFilterNames().isEmpty());
            String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
            String subName = "sub";
            // Load the topic and subscribe while no broker entry filter is configured.
            try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                    .subscriptionName(subName).subscribe();
                 Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                         .enableBatching(false).topic(topic).create()) {
                PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                        .getTopicReference(topic).get();
                assertEquals(0, topicRef.getEntryFilters().size());

                admin.brokers().updateDynamicConfiguration("entryFilterNames", "test");

                Awaitility.await().untilAsserted(() ->
                        assertEquals(List.of("test"), pulsar.getConfiguration().getEntryFilterNames()));
                Awaitility.await().untilAsserted(() -> {
                    PersistentTopic refreshedTopic = (PersistentTopic) pulsar.getBrokerService()
                            .getTopicReference(topic).get();
                    assertEquals(1, refreshedTopic.getEntryFilters().size());
                    assertEquals(EntryFilterTest.class,
                            ((EntryFilterWithClassLoader) refreshedTopic.getEntryFilters().get(0))
                                    .getEntryFilter().getClass());
                });

                // The already connected subscription must use the newly configured broker entry filter.
                producer.newMessage().property("REJECT", "").value("rejected").send();
                Awaitility.await().untilAsserted(() ->
                        assertEquals(1, topicRef.getFilteredEntriesCount()));
                assertNull(consumer.receive(200, TimeUnit.MILLISECONDS));
            }
        } finally {
            FieldUtils.writeField(pulsar.getBrokerService(),
                    "entryFilterProvider", oldEntryFilterProvider, true);
        }
    }

    @Test
    public void testDynamicEntryFilterNamesAppliesToTopicLoadedAfterTheUpdateStarted() throws Exception {
        @Cleanup
        final MockEntryFilterProvider testEntryFilterProvider = new MockEntryFilterProvider(conf);
        testEntryFilterProvider.setMockEntryFilters(new EntryFilterDefinition(
                "test",
                null,
                EntryFilterTest.class.getName()
        ));
        final EntryFilterProvider oldEntryFilterProvider = pulsar.getBrokerService().getEntryFilterProvider();
        FieldUtils.writeField(pulsar.getBrokerService(), "entryFilterProvider", testEntryFilterProvider, true);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        final Map<String, CompletableFuture<Optional<Topic>>> topics = pulsar.getBrokerService().getTopics();
        CompletableFuture<Optional<Topic>> loadedFuture = null;
        try {
            admin.topics().createNonPartitionedTopic(topic);
            loadedFuture = pulsar.getBrokerService().getTopic(topic, false);
            PersistentTopic topicRef = (PersistentTopic) loadedFuture.get().orElseThrow();
            assertEquals(0, topicRef.getEntryFilters().size());

            // Make the topic look like it is still loading while entryFilterNames is updated.
            final CompletableFuture<Optional<Topic>> loadingFuture = new CompletableFuture<>();
            topics.put(topic, loadingFuture);
            admin.brokers().updateDynamicConfiguration("entryFilterNames", "test");
            Awaitility.await().untilAsserted(() ->
                    assertEquals(1, testEntryFilterProvider.getBrokerEntryFilters().size()));
            assertEquals(0, topicRef.getEntryFilters().size());

            // The topic is updated when its loading completes.
            loadingFuture.complete(Optional.of(topicRef));
            Awaitility.await().untilAsserted(() -> assertEquals(1, topicRef.getEntryFilters().size()));
        } finally {
            if (loadedFuture != null) {
                topics.put(topic, loadedFuture);
            }
            FieldUtils.writeField(pulsar.getBrokerService(),
                    "entryFilterProvider", oldEntryFilterProvider, true);
        }
    }

    @Test
    public void testEntryFilterWithCompactor() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();

        List<String> messages = new ArrayList<>();
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topic).create();
        producer.newMessage().key("K1").value("V1").send();
        producer.newMessage().key("K2").value("V2").send();
        producer.newMessage().key("K3").value("V3").send();
        producer.newMessage().key("K4").value("V4").send();
        messages.add("V2");
        messages.add("V4");

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();

        // set topic level entry filters
        EntryFilter mockFilter = mock(EntryFilter.class);
        doAnswer(invocationOnMock -> {
            FilterContext filterContext = invocationOnMock.getArgument(1);
            String partitionKey = filterContext.getMsgMetadata().getPartitionKey();
            if (partitionKey.equals("K1") || partitionKey.equals("K3")) {
                return EntryFilter.FilterResult.REJECT;
            } else {
                return EntryFilter.FilterResult.ACCEPT;
            }
        }).when(mockFilter).filterEntry(any(Entry.class), any(FilterContext.class));
        setMockFilterToTopic(topicRef, List.of(mockFilter));

        List<String> results = new ArrayList<>();
        RawReader rawReader = RawReader.create(pulsarClient, topic, Compactor.COMPACTION_SUBSCRIPTION).get();
        while (true) {
            boolean hasMsg = rawReader.hasMessageAvailableAsync().get();
            if (hasMsg) {
                try (RawMessage m = rawReader.readNextAsync().get()) {
                    ByteBuf headersAndPayload = m.getHeadersAndPayload();
                    Commands.skipMessageMetadata(headersAndPayload);
                    byte[] bytes = new byte[headersAndPayload.readableBytes()];
                    headersAndPayload.readBytes(bytes);

                    results.add(new String(bytes));
                }
            } else {
                break;
            }
        }
        rawReader.closeAsync().get();

        Assert.assertEquals(messages, results);
    }

    @SneakyThrows
    private void setMockFilterToTopic(PersistentTopic topicRef, List<EntryFilter> mockFilter) {
        FieldUtils.writeField(topicRef, "entryFilters", Pair.of(null, mockFilter), true);
    }

    @SneakyThrows
    private void setMockBrokerFilter(List<EntryFilter> mockFilter) {
        FieldUtils.writeField(pulsar.getBrokerService().getEntryFilterProvider(),
                "brokerEntryFilters", mockFilter, true);
    }

    @Test
    public void testFilter() throws Exception {
        Map<String, String> map = new HashMap<>();
        map.put("1", "1");
        map.put("2", "2");
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionProperties(map)
                .isAckReceiptEnabled(true)
                .subscriptionName(subName).subscribe();
        // mock entry filters
        PersistentSubscription subscription = (PersistentSubscription) pulsar.getBrokerService()
                .getTopicReference(topic).get().getSubscription(subName);
        Dispatcher dispatcher = subscription.getDispatcher();
        Field field = EntryFilterSupport.class.getDeclaredField("entryFilters");
        field.setAccessible(true);
        Field hasFilterField = EntryFilterSupport.class.getDeclaredField("hasFilter");
        hasFilterField.setAccessible(true);
        NarClassLoader narClassLoader = mock(NarClassLoader.class);
        EntryFilter filter1 = new EntryFilterTest();
        EntryFilterWithClassLoader loader1 = spyWithClassAndConstructorArgsRecordingInvocations(
                EntryFilterWithClassLoader.class, filter1, narClassLoader, false);
        EntryFilter filter2 = new EntryFilter2Test();
        EntryFilterWithClassLoader loader2 = spyWithClassAndConstructorArgsRecordingInvocations(
                EntryFilterWithClassLoader.class, filter2, narClassLoader, false);
        field.set(dispatcher, List.of(loader1, loader2));
        hasFilterField.set(dispatcher, true);

        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topic).create();
        for (int i = 0; i < 10; i++) {
            producer.send("test");
        }

        verifyBacklog(topic, subName, 10, 10, 0, 10, 10, 0, 0, 0, 0);

        // All normal messages can be received
        for (int i = 0; i < 10; i++) {
            Message<String> message = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message);
            consumer.acknowledge(message);
        }

        // the acknowledgments are confirmed, so there is nothing left to deliver
        verifyBacklog(topic, subName, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        assertNull(consumer.receive(200, TimeUnit.MILLISECONDS));

        // stop the consumer
        consumer.close();

        MessageIdImpl lastMsgId = null;
        for (int i = 0; i < 10; i++) {
            lastMsgId = (MessageIdImpl) producer.newMessage().property("REJECT", "").value("1").send();
        }

        // analyze the subscription and predict that
        // 10 messages will be rejected by the filter
        verifyBacklog(topic, subName, 10, 10, 0, 0, 0, 10, 10, 0, 0);

        consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .isAckReceiptEnabled(true)
                .subscriptionProperties(map)
                .subscriptionName(subName)
                .subscribe();

        // REJECT messages are filtered out: the Filter acknowledges them on behalf of the Consumer.
        // Once all messages are acked (check the MarkDeletedPosition), nothing is left to deliver
        assertNotNull(lastMsgId);
        MessageIdImpl finalLastMsgId = lastMsgId;
        Awaitility.await().untilAsserted(() -> {
            Position position = subscription.getCursor().getMarkDeletedPosition();
            assertEquals(position.getLedgerId(), finalLastMsgId.getLedgerId());
            assertEquals(position.getEntryId(), finalLastMsgId.getEntryId());
        });
        assertNull(consumer.receive(200, TimeUnit.MILLISECONDS));

        // backlog is now zero again
        verifyBacklog(topic, subName, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        consumer.close();

        consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionProperties(map)
                .subscriptionName(subName).subscribe();
        for (int i = 0; i < 10; i++) {
            producer.newMessage().property(String.valueOf(i), String.valueOf(i)).value("1").send();
        }
        // the filters accept 2 of the messages, and reject (acknowledge) the other 8
        for (int i = 0; i < 2; i++) {
            Message<String> message = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message);
            consumer.acknowledge(message);
        }
        // once all of them are acknowledged, nothing is left to deliver
        Awaitility.await().untilAsserted(() -> assertEquals(0, subscription.getNumberOfEntriesInBacklog(true)));
        assertNull(consumer.receive(200, TimeUnit.MILLISECONDS));

        producer.close();
        consumer.close();

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                .getTopicReference(topic).get();
        setMockFilterToTopic(topicRef, List.of(loader1, loader2));

        cleanup();
        verify(loader1, times(1)).close();
        verify(loader2, times(1)).close();

    }

    @DataProvider(name = "topicProvider")
    public Object[][] topicProvider() {
        return new Object[][]{
                {"persistent://prop/ns-abc/topic" + UUID.randomUUID()},
                {"non-persistent://prop/ns-abc/topic" + UUID.randomUUID()},
        };
    }

    @Test(dataProvider = "topicProvider")
    public void testFilteredMsgCount(String topic) throws Throwable {
        String subName = "sub";

        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topic).create();
             Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                     .subscriptionName(subName).subscribe()) {

            // mock entry filters
            Subscription subscription = pulsar.getBrokerService()
                    .getTopicReference(topic).get().getSubscription(subName);
            Dispatcher dispatcher = subscription.getDispatcher();
            Field field = EntryFilterSupport.class.getDeclaredField("entryFilters");
            field.setAccessible(true);
            Field hasFilterField = EntryFilterSupport.class.getDeclaredField("hasFilter");
            hasFilterField.setAccessible(true);
            NarClassLoader narClassLoader = mock(NarClassLoader.class);
            EntryFilter filter1 = new EntryFilterTest();
            EntryFilterWithClassLoader loader1 = spyWithClassAndConstructorArgs(
                    EntryFilterWithClassLoader.class, filter1, narClassLoader, false);
            EntryFilter filter2 = new EntryFilter2Test();
            EntryFilterWithClassLoader loader2 = spyWithClassAndConstructorArgs(
                    EntryFilterWithClassLoader.class, filter2, narClassLoader, false);
            field.set(dispatcher, List.of(loader1, loader2));
            hasFilterField.set(dispatcher, true);

            for (int i = 0; i < 10; i++) {
                producer.send("test");
            }

            for (int i = 0; i < 10; i++) {
                assertNotNull(producer.newMessage().property("REJECT", "").value("1").send());
            }

            for (int i = 0; i < 10; i++) {
                Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
                assertNotNull(message);
                assertEquals(message.getValue(), "test");
                consumer.acknowledge(message);
            }

            // once the filter has rejected the other 10 messages, nothing more comes
            AbstractTopic abstractTopic = (AbstractTopic) subscription.getTopic();
            Awaitility.await().untilAsserted(() -> assertEquals(10, abstractTopic.getFilteredEntriesCount()));
            assertNull(consumer.receive(200, TimeUnit.MILLISECONDS));
            long filtered = abstractTopic.getFilteredEntriesCount();
            assertEquals(filtered, 10);
        }
    }

    @Override
    protected void customizeMainPulsarTestContextBuilder(PulsarTestContext.Builder pulsarTestContextBuilder) {
        // testEntryFilterRescheduleMessageDependingOnConsumerSharedSubscription behaviour depends on
        // threadpool sizes which get configured in
        // org.apache.pulsar.broker.testcontext.PulsarTestContext.Builder.defaultOverrideServiceConfiguration

        // the following test case fails completely unless numExecutorThreadPoolSize is set to 3
        pulsarTestContextBuilder.configOverride(conf -> conf.setNumExecutorThreadPoolSize(3));
    }

    // this test case is flaky and fails intermittently
    // the please check the above method and its comments for the details
    @Test(enabled = false)
    public void testEntryFilterRescheduleMessageDependingOnConsumerSharedSubscription() throws Throwable {
        assertTrue(pulsar.getConfiguration().isSubscriptionRedeliveryTrackerEnabled());

        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";

        Map<String, String> metadataConsumer1 = new HashMap<>();
        metadataConsumer1.put("matchValueAccept", "FOR-1");
        metadataConsumer1.put("matchValueReschedule", "FOR-2");

        Map<String, String> metadataConsumer2 = new HashMap<>();
        metadataConsumer2.put("matchValueAccept", "FOR-2");
        metadataConsumer2.put("matchValueReschedule", "FOR-1");
        final int numMessages = 200;

        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topic).create();
             Consumer<String> consumer1 = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                     .subscriptionType(SubscriptionType.Shared)
                     .properties(metadataConsumer1)
                     .consumerName("consumer1")
                     .receiverQueueSize(numMessages / 2)
                     .subscriptionName(subName)
                     .subscribe();
             Consumer<String> consumer2 = pulsarClient.newConsumer(Schema.STRING)
                     .subscriptionType(SubscriptionType.Shared)
                     .properties(metadataConsumer2)
                     .consumerName("consumer2")
                     .topic(topic)
                     .receiverQueueSize(numMessages / 2)
                     .subscriptionName(subName)
                     .subscribe()) {

            // mock entry filters
            PersistentSubscription subscription = (PersistentSubscription) pulsar.getBrokerService()
                    .getTopicReference(topic).get().getSubscription(subName);
            Dispatcher dispatcher = subscription.getDispatcher();
            Field field = EntryFilterSupport.class.getDeclaredField("entryFilters");
            field.setAccessible(true);
            Field hasFilterField = EntryFilterSupport.class.getDeclaredField("hasFilter");
            hasFilterField.setAccessible(true);
            NarClassLoader narClassLoader = mock(NarClassLoader.class);
            EntryFilter filter1 = new EntryFilterTest();
            EntryFilterWithClassLoader loader1 =
                    spyWithClassAndConstructorArgs(EntryFilterWithClassLoader.class, filter1, narClassLoader, false);
            EntryFilter filter2 = new EntryFilterTest();
            EntryFilterWithClassLoader loader2 =
                    spyWithClassAndConstructorArgs(EntryFilterWithClassLoader.class, filter2, narClassLoader, false);
            field.set(dispatcher, List.of(loader1, loader2));
            hasFilterField.set(dispatcher, true);

            for (int i = 0; i < numMessages; i++) {
                if (i % 2 == 0) {
                    String value = "consumer-1 " + ((i / 2) + 1);
                    producer.newMessage()
                            .property("FOR-1", "")
                            .property("debug", value)
                            .value(value)
                            .send();
                } else {
                    String value = "consumer-2 " + ((i + 1) / 2);
                    producer.newMessage()
                            .property("FOR-2", "")
                            .property("debug", value)
                            .value(value)
                            .send();
                }
            }
            CompletableFuture<Void> resultConsume1 = new CompletableFuture<>();
            pulsar.getExecutor().submit(() -> {
                try {
                    // assert that the consumer1 receive all the messages and that such messages
                    // are for consumer1
                    int counter = 0;
                    while (counter < numMessages / 2) {
                        Message<String> message = consumer1.receive(1, TimeUnit.MINUTES);
                        if (message != null) {
                            counter++;
                            log.info().attr("received1", message.getValue()).attr("properties", message.getProperties())
                                    .attr("counter", counter).log("received1");
                            assertTrue(message.getValue().startsWith("consumer-1 "), message.getValue());
                            consumer1.acknowledgeAsync(message);
                        } else {
                            resultConsume1.completeExceptionally(
                                    new Exception("consumer1 did not receive all the messages"));
                        }
                    }
                    resultConsume1.complete(null);
                } catch (Throwable err) {
                    resultConsume1.completeExceptionally(err);
                }
            });

            CompletableFuture<Void> resultConsume2 = new CompletableFuture<>();
            pulsar.getExecutor().submit(() -> {
                try {
                    // assert that the consumer2 receive all the messages and that such messages
                    // are for consumer2
                    int counter = 0;
                    while (counter < numMessages / 2) {
                        Message<String> message = consumer2.receive(1, TimeUnit.MINUTES);
                        if (message != null) {
                            counter++;
                            log.info().attr("received2", message.getValue()).attr("properties", message.getProperties())
                                    .attr("counter", counter).log("received2");
                            assertTrue(message.getValue().startsWith("consumer-2 "), message.getValue());
                            consumer2.acknowledgeAsync(message);
                        } else {
                            resultConsume2.completeExceptionally(
                                    new Exception("consumer2 did not receive all the messages"));
                        }
                    }
                    resultConsume2.complete(null);
                } catch (Throwable err) {
                    resultConsume2.completeExceptionally(err);
                }
            });
            resultConsume1.get(1, TimeUnit.MINUTES);
            resultConsume2.get(1, TimeUnit.MINUTES);
        }
    }

    private void verifyBacklog(String topic, String subscription,
                               int numEntries, int numMessages, int numMarkerMessages,
                               int numEntriesAccepted, int numMessagesAccepted,
                               int numEntriesRejected, int numMessagesRejected,
                               int numEntriesRescheduled, int numMessagesRescheduled
    ) throws Exception {
        AnalyzeSubscriptionBacklogResult a1 =
                admin.topics().analyzeSubscriptionBacklog(topic, subscription, Optional.empty());

        Assert.assertEquals(numEntries, a1.getEntries());
        Assert.assertEquals(numEntriesAccepted, a1.getFilterAcceptedEntries());
        Assert.assertEquals(numEntriesRejected, a1.getFilterRejectedEntries());
        Assert.assertEquals(numEntriesRescheduled, a1.getFilterRescheduledEntries());

        Assert.assertEquals(numMessages, a1.getMessages());
        Assert.assertEquals(numMarkerMessages, a1.getMarkerMessages());
        Assert.assertEquals(numMessagesAccepted, a1.getFilterAcceptedMessages());
        Assert.assertEquals(numMessagesRejected, a1.getFilterRejectedMessages());
        Assert.assertEquals(numMessagesRescheduled, a1.getFilterRescheduledMessages());
    }

    @DataProvider(name = "overrideBrokerEntryFilters")
    public static Object[][] overrideBrokerEntryFilters() {
        return new Object[][]{ {true}, {false} };
    }

    @Test(dataProvider = "overrideBrokerEntryFilters")
    public void testExecuteInOrder(boolean overrideBrokerEntryFilters) throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topic).create();
        for (int i = 0; i < 10; i++) {
            producer.send("test");
        }

        EntryFilter mockFilterReject = mock(EntryFilter.class);
        when(mockFilterReject.filterEntry(any(Entry.class), any(FilterContext.class))).thenReturn(
                EntryFilter.FilterResult.REJECT);
        EntryFilter mockFilterAccept = mock(EntryFilter.class);
        when(mockFilterAccept.filterEntry(any(Entry.class), any(FilterContext.class))).thenReturn(
                EntryFilter.FilterResult.ACCEPT);
        if (overrideBrokerEntryFilters) {
            setMockFilterToTopic((PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get(), List.of(mockFilterReject, mockFilterAccept));
        } else {
            setMockFilterToTopic((PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get(), List.of());
            setMockBrokerFilter(List.of(mockFilterReject, mockFilterAccept));
        }

        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionInitialPosition(Earliest)
                .subscriptionName(subName).subscribe();

        int counter = 0;
        while (true) {
            Message<String> message = consumer.receive(1, TimeUnit.SECONDS);
            if (message != null) {
                counter++;
                consumer.acknowledge(message);
            } else {
                break;
            }
        }
        // All normal messages can be received
        assertEquals(0, counter);
        consumer.close();
        verify(mockFilterReject, times(10))
                .filterEntry(any(Entry.class), any(FilterContext.class));
        verify(mockFilterAccept, never())
                .filterEntry(any(Entry.class), any(FilterContext.class));

        if (overrideBrokerEntryFilters) {
            setMockFilterToTopic((PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get(), List.of(mockFilterAccept, mockFilterReject));
        } else {
            setMockFilterToTopic((PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).get(), List.of());
            setMockBrokerFilter(List.of(mockFilterAccept, mockFilterReject));
        }

        @Cleanup
        Consumer<String> consumer2 = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionInitialPosition(Earliest)
                .subscriptionName(subName + "-2").subscribe();

        counter = 0;
        while (true) {
            Message<String> message = consumer2.receive(1, TimeUnit.SECONDS);
            if (message != null) {
                counter++;
                consumer2.acknowledge(message);
            } else {
                break;
            }
        }
        assertEquals(0, counter);
        verify(mockFilterReject, times(20))
                .filterEntry(any(Entry.class), any(FilterContext.class));
        verify(mockFilterAccept, times(10))
                .filterEntry(any(Entry.class), any(FilterContext.class));

    }

    @Test
    public void testAnalyzeBacklogDoesNotShareDispatcherFilterContext() throws Exception {
        conf.setAllowOverrideEntryFilters(true);
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        String subName = "sub";
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topic).create();

        // The dispatcher passes the consumer to the filters, the backlog analysis passes null
        Set<FilterContext> dispatchContexts = Collections.synchronizedSet(
                Collections.newSetFromMap(new IdentityHashMap<>()));
        Set<FilterContext> analyzeContexts = Collections.synchronizedSet(
                Collections.newSetFromMap(new IdentityHashMap<>()));
        EntryFilter recordingFilter = mock(EntryFilter.class);
        doAnswer(invocation -> {
            FilterContext context = invocation.getArgument(1);
            (context.getConsumer() != null ? dispatchContexts : analyzeContexts).add(context);
            return EntryFilter.FilterResult.ACCEPT;
        }).when(recordingFilter).filterEntry(any(Entry.class), any(FilterContext.class));
        setMockFilterToTopic((PersistentTopic) pulsar.getBrokerService()
                .getTopicReference(topic).get(), List.of(recordingFilter));

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName(subName).subscribe();
        for (int i = 0; i < 10; i++) {
            producer.send("test");
        }
        // Receive without acking, so the messages stay in the backlog for the analysis
        for (int i = 0; i < 10; i++) {
            assertNotNull(consumer.receive(5, TimeUnit.SECONDS));
        }

        verifyBacklog(topic, subName, 10, 10, 0, 10, 10, 0, 0, 0, 0);

        assertFalse(dispatchContexts.isEmpty());
        assertFalse(analyzeContexts.isEmpty());
        for (FilterContext context : analyzeContexts) {
            assertFalse(dispatchContexts.contains(context));
        }
    }

    @Test
    public void testEntryFiltersClosedWhenTopicDeleted() throws Exception {
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);
        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                .getTopicReference(topic).get();
        EntryFilter mockFilter = mock(EntryFilter.class);
        setMockFilterToTopic(topicRef, List.of(mockFilter));

        admin.topics().delete(topic);

        Awaitility.await().untilAsserted(() ->
                assertFalse(pulsar.getBrokerService().getTopicReference(topic).isPresent()));
        // the entry filters loaded by the deleted topic are closed
        verify(mockFilter, times(1)).close();
    }

    @Test
    public void testEntryFiltersClosedWhenNonPersistentTopicDeleted() throws Exception {
        String topic = "non-persistent://prop/ns-abc/topic" + UUID.randomUUID();
        // Creating a producer loads the non-persistent topic, which is dropped when it has no more clients.
        pulsarClient.newProducer().topic(topic).create().close();
        NonPersistentTopic topicRef = (NonPersistentTopic) pulsar.getBrokerService()
                .getTopicReference(topic).get();
        EntryFilter mockFilter = mock(EntryFilter.class);
        FieldUtils.writeField(topicRef, "entryFilters", Pair.of(null, List.of(mockFilter)), true);

        admin.topics().delete(topic);

        Awaitility.await().untilAsserted(() ->
                assertFalse(pulsar.getBrokerService().getTopicReference(topic).isPresent()));
        verify(mockFilter, times(1)).close();
    }

    @Test
    public void testEntryFiltersClosedOnceWhenTopicClosedThenDeleted() throws Exception {
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);
        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                .getTopicReference(topic).get();
        EntryFilter mockFilter = mock(EntryFilter.class);
        setMockFilterToTopic(topicRef, List.of(mockFilter));

        // The transferring close keeps the topic in the cache, the second close releases it
        topicRef.close(false, false).get(10, TimeUnit.SECONDS);
        verify(mockFilter, times(1)).close();
        topicRef.close(true, false).get(10, TimeUnit.SECONDS);

        verify(mockFilter, times(1)).close();
    }

    @Test
    public void testReplacedEntryFiltersClosedWhenTopicClosedAgain() throws Exception {
        String topic = "persistent://prop/ns-abc/topic" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);
        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService()
                .getTopicReference(topic).get();
        EntryFilter firstFilter = mock(EntryFilter.class);
        setMockFilterToTopic(topicRef, List.of(firstFilter));

        topicRef.close(false, false).get(10, TimeUnit.SECONDS);
        verify(firstFilter, times(1)).close();

        // The topic stays in the cache after the transferring close, so an update can replace the filters
        EntryFilter secondFilter = mock(EntryFilter.class);
        setMockFilterToTopic(topicRef, List.of(secondFilter));
        topicRef.close(true, false).get(10, TimeUnit.SECONDS);

        verify(firstFilter, times(1)).close();
        verify(secondFilter, times(1)).close();
    }
}
