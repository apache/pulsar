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

import static java.util.Collections.emptyMap;
import static org.apache.pulsar.client.api.MessageId.latest;
import static org.apache.pulsar.common.api.proto.CommandSubscribe.SubType.Exclusive;
import static org.apache.pulsar.common.api.proto.KeySharedMode.AUTO_SPLIT;
import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import java.net.SocketAddress;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.KeySharedMeta;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class ConsumerTest {
    private Consumer consumer;
    private Subscription subscription;
    private ServerCnx cnx;
    private final ConsumerStatsImpl stats = new ConsumerStatsImpl();

    @BeforeMethod
    public void beforeMethod() {
        subscription = mock(Subscription.class);
        cnx = mock(ServerCnx.class);
        SocketAddress address = mock(SocketAddress.class);
        Topic topic = mock(Topic.class);
        BrokerService brokerService = mock(BrokerService.class);
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = mock(ServiceConfiguration.class);

        when(cnx.clientAddress()).thenReturn(address);
        when(subscription.getTopic()).thenReturn(topic);
        when(topic.getBrokerService()).thenReturn(brokerService);
        when(brokerService.getPulsar()).thenReturn(pulsarService);
        when(pulsarService.getConfiguration()).thenReturn(serviceConfiguration);

        consumer =
                new Consumer(subscription, Exclusive, "topic", 1, 0, "Cons1", true, cnx, "myrole-1", emptyMap(), false,
                        new KeySharedMeta().setKeySharedMode(AUTO_SPLIT), latest, DEFAULT_CONSUMER_EPOCH);
    }

    @Test
    public void testCompactedTransactionAckKeepsUnreadTrimmedPosition() {
        var compactedSubscription = mock(PersistentSubscription.class);
        var cursor = mock(ManagedCursor.class);
        var ledger = mock(ManagedLedger.class);
        BrokerService brokerService = subscription.getTopic().getBrokerService();
        PulsarService pulsar = brokerService.getPulsar();
        ServiceConfiguration config = pulsar.getConfiguration();
        when(pulsar.getConfig()).thenReturn(config);
        when(config.isTransactionCoordinatorEnabled()).thenReturn(true);
        var topic = mock(PersistentTopic.class);
        when(topic.getBrokerService()).thenReturn(brokerService);
        when(compactedSubscription.getTopic()).thenReturn(topic);
        when(compactedSubscription.getCursor()).thenReturn(cursor);
        when(cursor.getManagedLedger()).thenReturn(ledger);
        when(ledger.getFirstPosition()).thenReturn(PositionFactory.create(2, -1));
        when(cursor.isMessageDeleted(PositionFactory.create(1, 0))).thenReturn(true);
        when(compactedSubscription.transactionIndividualAcknowledge(any(), any()))
                .thenReturn(CompletableFuture.completedFuture(null));
        var compactedConsumer = new Consumer(compactedSubscription, Exclusive, "topic", 2, 0, "reader", false, cnx,
                "myrole-1", emptyMap(), true, null, latest, DEFAULT_CONSUMER_EPOCH);
        var ack = new CommandAck().setConsumerId(2).setAckType(CommandAck.AckType.Individual)
                .setTxnidMostBits(1).setTxnidLeastBits(2);
        ack.addMessageId().setLedgerId(1).setEntryId(0);
        ack.addMessageId().setLedgerId(1).setEntryId(1);
        ack.addMessageId().setLedgerId(2).setEntryId(0);

        assertThat(compactedConsumer.messageAcked(ack)).isCompletedWithValue(null);

        ArgumentCaptor<List<MutablePair<Position, Integer>>> positions = ArgumentCaptor.captor();
        verify(compactedSubscription).transactionIndividualAcknowledge(eq(new TxnID(1, 2)), positions.capture());
        assertThat(positions.getValue()).extracting(MutablePair::getLeft)
                .containsExactly(PositionFactory.create(1, 1), PositionFactory.create(2, 0));
    }

    @Test
    public void testGetMsgOutCounter() {
        stats.msgOutCounter = 1L;
        consumer.updateStats(stats);
        assertEquals(consumer.getMsgOutCounter(), 1L);
    }

    @Test
    public void testGetBytesOutCounter() {
        stats.bytesOutCounter = 1L;
        consumer.updateStats(stats);
        assertEquals(consumer.getBytesOutCounter(), 1L);
    }
}
