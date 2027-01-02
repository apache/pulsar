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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.pulsar.common.protocol.Commands.serializeMetadataAndPayload;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelPromise;
import java.util.ArrayList;
import java.util.List;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.impl.EntryImpl;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.EntryBatchSizes;
import org.apache.pulsar.broker.service.HashRangeAutoSplitStickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.RedeliveryTracker;
import org.apache.pulsar.broker.service.StickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.policies.data.HierarchyTopicPolicies;
import org.apache.pulsar.common.protocol.Commands;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class NonPersistentStickyKeyDispatcherMultipleConsumersTest {

    private PulsarService pulsarMock;
    private BrokerService brokerMock;
    private NonPersistentTopic topicMock;
    private NonPersistentSubscription subscriptionMock;
    private ServiceConfiguration configMock;

    private NonPersistentStickyKeyDispatcherMultipleConsumers nonpersistentDispatcher;
    private StickyKeyConsumerSelector selector;

    final String topicName = "non-persistent://public/default/testTopic";

    @BeforeMethod
    public void setup() throws Exception {
        configMock = mock(ServiceConfiguration.class);
        doReturn(true).when(configMock).isSubscriptionRedeliveryTrackerEnabled();
        doReturn(100).when(configMock).getDispatcherMaxReadBatchSize();
        doReturn(true).when(configMock).isSubscriptionKeySharedUseConsistentHashing();
        doReturn(1).when(configMock).getSubscriptionKeySharedConsistentHashingReplicaPoints();

        pulsarMock = mock(PulsarService.class);
        doReturn(configMock).when(pulsarMock).getConfiguration();

        brokerMock = mock(BrokerService.class);
        doReturn(pulsarMock).when(brokerMock).pulsar();

        HierarchyTopicPolicies topicPolicies = new HierarchyTopicPolicies();
        topicPolicies.getMaxConsumersPerSubscription().updateBrokerValue(0);

        topicMock = mock(NonPersistentTopic.class);
        doReturn(brokerMock).when(topicMock).getBrokerService();
        doReturn(topicName).when(topicMock).getName();
        doReturn(topicPolicies).when(topicMock).getHierarchyTopicPolicies();

        subscriptionMock = mock(NonPersistentSubscription.class);
        selector = new HashRangeAutoSplitStickyKeyConsumerSelector();
        nonpersistentDispatcher = new NonPersistentStickyKeyDispatcherMultipleConsumers(
            topicMock, subscriptionMock, selector);
    }

    @Test(timeOut = 10000)
    public void testAddConsumerWhenClosed() throws Exception {
        nonpersistentDispatcher.close().get();
        Consumer consumer = mock(Consumer.class);
        nonpersistentDispatcher.addConsumer(consumer);
        verify(consumer, times(1)).disconnect();
        assertEquals(0, nonpersistentDispatcher.getConsumers().size());
        assertTrue(selector.getConsumerKeyHashRanges().isEmpty());
    }

    @Test(timeOut = 10000)
    public void testTotalAvailablePermitsWhenRemoveConsumer() throws Exception {
        final int permits = 10;
        // add 2 consumers to dispatcher
        Consumer consumerMock = mock(Consumer.class);
        when(consumerMock.getAvailablePermits()).thenReturn(permits);
        nonpersistentDispatcher.addConsumer(consumerMock);
        Consumer consumerMock2 = mock(Consumer.class);
        when(consumerMock2.getAvailablePermits()).thenReturn(permits);
        when(consumerMock2.isWritable()).thenReturn(true);
        nonpersistentDispatcher.addConsumer(consumerMock2);

        // add 10 flow permits to the dispatcher, so TOTAL_AVAILABLE_PERMITS_UPDATER will be 10
        nonpersistentDispatcher.consumerFlow(consumerMock2, permits);
        assertEquals(NonPersistentDispatcherMultipleConsumers
                        .TOTAL_AVAILABLE_PERMITS_UPDATER.get(nonpersistentDispatcher), 10);
        // add another 10 flow permits to the dispatcher, so TOTAL_AVAILABLE_PERMITS_UPDATER will be 20
        nonpersistentDispatcher.consumerFlow(consumerMock, permits);
        assertEquals(NonPersistentDispatcherMultipleConsumers.
                        TOTAL_AVAILABLE_PERMITS_UPDATER.get(nonpersistentDispatcher), 20);
        // remove one consumer, so the TOTAL_AVAILABLE_PERMITS_UPDATER of the dispatcher will be reduced to 10
        nonpersistentDispatcher.removeConsumer(consumerMock);
        assertEquals(NonPersistentDispatcherMultipleConsumers.
                TOTAL_AVAILABLE_PERMITS_UPDATER.get(nonpersistentDispatcher), 10);
    }

    @Test(timeOut = 10000)
    @SuppressWarnings("unchecked")
    public void testSendMessage() throws BrokerServiceException {
        Consumer consumerMock = mock(Consumer.class);
        when(consumerMock.getAvailablePermits()).thenReturn(1000);
        when(consumerMock.isWritable()).thenReturn(true);
        nonpersistentDispatcher.addConsumer(consumerMock);

        List<Entry> entries = new ArrayList<>();
        entries.add(createEntry(1));
        entries.add(createEntry(2));
        doAnswer(invocationOnMock -> {
            ChannelPromise mockPromise = mock(ChannelPromise.class);
            List<Entry> receivedEntries = invocationOnMock.getArgument(0, List.class);
            for (int index = 1; index <= receivedEntries.size(); index++) {
                Entry entry = receivedEntries.get(index - 1);
                assertEquals(entry.getLedgerId(), 1);
                assertEquals(entry.getEntryId(), index);
                ByteBuf byteBuf = entry.getDataBuffer();
                MessageMetadata messageMetadata = Commands.parseMessageMetadata(byteBuf);
                assertEquals(byteBuf.toString(UTF_8), "message" + index);
            }
            receivedEntries.forEach(Entry::release);
            invocationOnMock.getArgument(2, EntryBatchSizes.class).recyle();
            return mockPromise;
        }).when(consumerMock).sendMessages(any(List.class), any(List.class), any(EntryBatchSizes.class), any(),
                anyInt(), anyLong(), anyLong(), any(RedeliveryTracker.class), anyLong());
        try {
            nonpersistentDispatcher.sendMessages(entries);
        } catch (Exception e) {
            fail("Failed to sendMessages.", e);
        }
        verify(consumerMock, times(1)).sendMessages(any(List.class), any(List.class), any(EntryBatchSizes.class),
                eq(null), anyInt(), anyLong(), anyLong(), any(RedeliveryTracker.class), anyLong());
    }

    @DataProvider
    public Object[][] blockedConsumers() {
        return new Object[][] {
                {0, true},
                {2, false}
        };
    }

    @Test(dataProvider = "blockedConsumers", timeOut = 10000)
    public void testSendMessageRespectFlowControl(int permits, boolean writable) {
        Consumer consumer = mock(Consumer.class);
        when(consumer.getAvailablePermits()).thenReturn(permits);
        when(consumer.isWritable()).thenReturn(writable);
        nonpersistentDispatcher.addConsumer(consumer).join();
        nonpersistentDispatcher.consumerFlow(consumer, permits);

        EntryImpl first = createEntry(1);
        EntryImpl second = createEntry(2);
        nonpersistentDispatcher.sendMessages(List.of(first, second));

        verify(consumer, never()).sendMessages(any(), any(), any(), any(),
                anyInt(), anyLong(), anyLong(), any(), anyLong());
        assertEquals(first.refCnt(), 0);
        assertEquals(second.refCnt(), 0);
        assertEquals(nonpersistentDispatcher.getMessageDropRate().getTotalValue(), 2);
        assertEquals(NonPersistentDispatcherMultipleConsumers.TOTAL_AVAILABLE_PERMITS_UPDATER
                .get(nonpersistentDispatcher), permits);
    }

    @Test(dataProvider = "blockedConsumers", timeOut = 10000)
    public void testRejectedEntryWithBlockedConsumer(int permits, boolean writable) {
        EntryFilter filter = mock(EntryFilter.class);
        when(filter.filterEntry(any(), any())).thenReturn(EntryFilter.FilterResult.REJECT);
        when(subscriptionMock.getTopic()).thenReturn(topicMock);
        when(configMock.isAllowOverrideEntryFilters()).thenReturn(true);
        when(topicMock.getEntryFilters()).thenReturn(List.of(filter));
        var dispatcher = new NonPersistentStickyKeyDispatcherMultipleConsumers(topicMock, subscriptionMock, selector);
        Consumer consumer = mock(Consumer.class);
        when(consumer.getAvailablePermits()).thenReturn(permits);
        when(consumer.isWritable()).thenReturn(writable);
        dispatcher.addConsumer(consumer).join();
        dispatcher.consumerFlow(consumer, permits);

        // NonPersistentTopic publishes one entry at a time. REJECT has already released it before flow control.
        EntryImpl entry = createEntry(1);
        dispatcher.sendMessages(List.of(entry));

        verify(consumer, never()).sendMessages(any(), any(), any(), any(),
                anyInt(), anyLong(), anyLong(), any(), anyLong());
        assertEquals(entry.refCnt(), 0);
        assertEquals(dispatcher.getFilterRejectedMsgCount(), 1);
        assertEquals(dispatcher.getMessageDropRate().getTotalValue(), 0);
    }

    /**
     * A {@link BrokerInterceptor} that throws while the entries are filtered must not escape the dispatcher: the
     * entries are released and counted as dropped, and nothing is sent to the consumer.
     *
     * @see <a href="https://github.com/apache/pulsar/issues/28189">pulsar#28189</a>
     */
    @Test(timeOut = 10000)
    @SuppressWarnings("unchecked")
    public void testSendMessageReleasesEntriesWhenFilteringFails() throws BrokerServiceException {
        BrokerInterceptor interceptor = mock(BrokerInterceptor.class);
        doThrow(new RuntimeException("test interceptor exception")).when(interceptor)
                .beforeSendMessage(any(Subscription.class), any(Entry.class), any(), any(MessageMetadata.class));
        doReturn(interceptor).when(subscriptionMock).interceptor();

        Consumer consumerMock = mock(Consumer.class);
        when(consumerMock.getAvailablePermits()).thenReturn(1000);
        when(consumerMock.isWritable()).thenReturn(true);
        nonpersistentDispatcher.addConsumer(consumerMock);

        EntryImpl entry1 = createEntry(1);
        EntryImpl entry2 = createEntry(2);
        List<Entry> entries = new ArrayList<>();
        entries.add(entry1);
        entries.add(entry2);

        // The exception of the interceptor must not reach the caller, which runs on the connection of the producer.
        nonpersistentDispatcher.sendMessages(entries);

        assertEquals(entry1.refCnt(), 0, "The entry should have been released");
        assertEquals(entry2.refCnt(), 0, "The entry should have been released");
        assertEquals(nonpersistentDispatcher.getMessageDropRate().getTotalValue(), 2,
                "The dropped messages should be counted");
        verify(consumerMock, never()).sendMessages(any(List.class), any(List.class), any(EntryBatchSizes.class),
                any(), anyInt(), anyLong(), anyLong(), any(RedeliveryTracker.class), anyLong());
    }

    private static EntryImpl createEntry(int sequenceId) {
        MessageMetadata messageMetadata = new MessageMetadata()
                .setSequenceId(sequenceId)
                .setProducerName("testProducer")
                .setPartitionKey("testKey")
                .setPartitionKeyB64Encoded(false)
                .setPublishTime(System.currentTimeMillis());
        @Cleanup("release")
        ByteBuf payload = Unpooled.copiedBuffer("message" + sequenceId, UTF_8);
        @Cleanup("release")
        ByteBuf data = serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, messageMetadata, payload);
        return EntryImpl.create(1, sequenceId, data);
    }
}
