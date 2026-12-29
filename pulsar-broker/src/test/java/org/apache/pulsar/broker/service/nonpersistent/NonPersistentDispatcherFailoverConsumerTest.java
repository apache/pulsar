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

import static org.apache.pulsar.common.protocol.Commands.DEFAULT_CONSUMER_EPOCH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.PulsarCommandSenderImpl;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandActiveConsumerChange;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.ProtocolVersion;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.stats.ConsumerStatsImpl;
import org.apache.pulsar.common.semaphore.AsyncDualMemoryLimiter;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Verifies non-persistent Failover subscriptions notify clients of active-consumer changes.
 */
@Test(groups = "broker")
public class NonPersistentDispatcherFailoverConsumerTest {

    private static final String TOPIC_NAME = "non-persistent://prop/ns-abc/failover-notify";

    private record ActiveChange(long consumerId, boolean isActive) {
    }

    private record TestDispatcher(NonPersistentTopic topic, NonPersistentSubscription sub,
                                  NonPersistentDispatcherSingleActiveConsumer dispatcher) {
    }

    private PulsarTestContext pulsarTestContext;
    private ServerCnx serverCnx;
    private LinkedBlockingQueue<ActiveChange> consumerChanges;

    @BeforeMethod
    public void setup() throws Exception {
        ServiceConfiguration svcConfig = new ServiceConfiguration();
        svcConfig.setBrokerShutdownTimeoutMs(0L);
        svcConfig.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(1.0d));
        svcConfig.setClusterName("pulsar-cluster");
        svcConfig.setSystemTopicEnabled(false);
        svcConfig.setTopicLevelPoliciesEnabled(false);
        svcConfig.setActiveConsumerFailoverDelayTimeMillis(0);
        pulsarTestContext = PulsarTestContext.builderForNonStartableContext()
                .config(svcConfig)
                .spyByDefault()
                .build();

        consumerChanges = new LinkedBlockingQueue<>();
        ChannelHandlerContext channelCtx = mock(ChannelHandlerContext.class);
        Channel channel = mock(Channel.class);
        when(channelCtx.channel()).thenReturn(channel);
        doAnswer(invocationOnMock -> {
            ByteBuf buf = invocationOnMock.getArgument(0);
            ByteBuf cmdBuf = buf.retainedSlice(4, buf.writerIndex() - 4);
            try {
                int cmdSize = (int) cmdBuf.readUnsignedInt();
                BaseCommand cmd = new BaseCommand();
                cmd.parseFrom(cmdBuf, cmdSize);
                if (cmd.hasActiveConsumerChange()) {
                    CommandActiveConsumerChange change = cmd.getActiveConsumerChange();
                    consumerChanges.put(new ActiveChange(change.getConsumerId(), change.isIsActive()));
                }
            } finally {
                cmdBuf.release();
                buf.release();
            }
            return null;
        }).when(channelCtx).writeAndFlush(any(), any());

        AsyncDualMemoryLimiter maxTopicListInFlightLimiter = mock(AsyncDualMemoryLimiter.class);
        serverCnx = createServerCnx(channelCtx, maxTopicListInFlightLimiter);

        NamespaceService nsSvc = pulsarTestContext.getPulsarService().getNamespaceService();
        doReturn(true).when(nsSvc).isServiceUnitOwned(any(NamespaceBundle.class));
        doReturn(CompletableFuture.completedFuture(mock(NamespaceBundle.class))).when(nsSvc).getBundleAsync(any());
        doReturn(CompletableFuture.completedFuture(true)).when(nsSvc).checkBundleOwnership(any(), any());
    }

    @AfterMethod(alwaysRun = true)
    public void shutdown() throws Exception {
        if (pulsarTestContext != null) {
            pulsarTestContext.close();
            pulsarTestContext = null;
        }
    }

    private ServerCnx createServerCnx(ChannelHandlerContext channelCtx,
                                      AsyncDualMemoryLimiter maxTopicListInFlightLimiter) {
        ServerCnx cnx = pulsarTestContext.createServerCnxSpy();
        doReturn(true).when(cnx).isActive();
        doReturn(true).when(cnx).isWritable();
        doReturn(new InetSocketAddress("localhost", 1234)).when(cnx).clientAddress();
        when(cnx.getRemoteEndpointProtocolVersion()).thenReturn(ProtocolVersion.v12.getValue());
        when(cnx.ctx()).thenReturn(channelCtx);
        doReturn(CompletableFuture.completedFuture(Optional.of(true))).when(cnx).checkConnectionLiveness();
        doReturn(new PulsarCommandSenderImpl(null, cnx, maxTopicListInFlightLimiter)).when(cnx).getCommandSender();
        return cnx;
    }

    private TestDispatcher newDispatcher(SubType subType) {
        NonPersistentTopic topic = new NonPersistentTopic(TOPIC_NAME, pulsarTestContext.getBrokerService());
        NonPersistentSubscription sub = new NonPersistentSubscription(topic, "sub-1", Collections.emptyMap());
        return new TestDispatcher(topic, sub,
                new NonPersistentDispatcherSingleActiveConsumer(subType, 0, topic, sub));
    }

    private Consumer newConsumer(TestDispatcher td, SubType subType, long consumerId, String consumerName) {
        return newConsumer(td, subType, consumerId, 0, consumerName, serverCnx);
    }

    private Consumer newConsumer(TestDispatcher td, SubType subType, long consumerId, int priorityLevel,
                                 String consumerName, ServerCnx cnx) {
        return new Consumer(td.sub(), subType, td.topic().getName(), consumerId, priorityLevel, consumerName,
                true, cnx, "myrole-1", Collections.emptyMap(), false, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH);
    }

    private List<ActiveChange> takeExactChanges(int expected) {
        List<ActiveChange> actual = new ArrayList<>();
        consumerChanges.drainTo(actual);
        assertEquals(actual.size(), expected, "unexpected ActiveConsumerChange notifications: " + actual);
        return actual;
    }

    private void assertNoActiveConsumerChanges() {
        assertTrue(consumerChanges.isEmpty(),
                "unexpected ActiveConsumerChange notifications: " + consumerChanges);
    }

    @DataProvider
    public Object[][] consistentHashingModes() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "consistentHashingModes", timeOut = 10000)
    public void testUnpartitionedSameNameSelectionIgnoresInstanceIds(boolean consistentHashing) throws Exception {
        pulsarTestContext.getPulsarService().getConfiguration().setActiveConsumerFailoverConsistentHashing(
                consistentHashing);
        doReturn(new PartitionedTopicMetadata(0)).when(pulsarTestContext.getBrokerService())
                .fetchPartitionedTopicMetadataIfCachedAndAsyncLoad(any(TopicName.class));
        long selectedWithoutIds = selectUnpartitionedSameNameConsumer(null, null);
        assertEquals(selectUnpartitionedSameNameConsumer("c", "a"), selectedWithoutIds);
        assertEquals(selectUnpartitionedSameNameConsumer("a", "c"), selectedWithoutIds);
    }

    private long selectUnpartitionedSameNameConsumer(String incumbentId, String joinerId) throws Exception {
        NonPersistentTopic topic = new NonPersistentTopic(TOPIC_NAME, pulsarTestContext.getBrokerService());
        NonPersistentSubscription sub = new NonPersistentSubscription(topic, "sub-1", Collections.emptyMap());
        Consumer incumbent = new Consumer(sub, SubType.Failover, TOPIC_NAME, 1, 0, "worker", true, serverCnx,
                "role", Collections.emptyMap(), false, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH,
                null, incumbentId);
        Consumer joiner = new Consumer(sub, SubType.Failover, TOPIC_NAME, 2, 0, "worker", true, serverCnx,
                "role", Collections.emptyMap(), false, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH,
                null, joinerId);
        sub.addConsumer(incumbent).get();
        var dispatcher = (NonPersistentDispatcherSingleActiveConsumer) sub.getDispatcher();
        try {
            assertSame(dispatcher.getActiveConsumer(), incumbent);
            sub.addConsumer(joiner).get();
            return dispatcher.getActiveConsumer().consumerId();
        } finally {
            for (Consumer consumer : List.copyOf(dispatcher.getConsumers())) {
                dispatcher.removeConsumer(consumer);
            }
            dispatcher.close().get();
        }
    }

    @Test(timeOut = 10000)
    public void testSameNameConsumersRemainDistinctInHashRingFallback() throws Exception {
        pulsarTestContext.getPulsarService().getConfiguration().setActiveConsumerFailoverConsistentHashing(true);
        doReturn(new PartitionedTopicMetadata(0)).when(pulsarTestContext.getBrokerService())
                .fetchPartitionedTopicMetadataIfCachedAndAsyncLoad(any(TopicName.class));
        Set<Long> owners = new HashSet<>();
        for (int partition = 0; partition < 32; partition++) {
            NonPersistentTopic topic = new NonPersistentTopic(TOPIC_NAME + "-partition-" + partition,
                    pulsarTestContext.getBrokerService());
            NonPersistentSubscription sub = new NonPersistentSubscription(topic, "sub-1", Collections.emptyMap());
            var dispatcher = new NonPersistentDispatcherSingleActiveConsumer(SubType.Failover, partition, topic, sub);
            Consumer first = new Consumer(sub, SubType.Failover, topic.getName(), 1, 0, "worker", true, serverCnx,
                    "role", Collections.emptyMap(), false, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH,
                    null, "000000000000000100000000000000000001");
            Consumer second = new Consumer(sub, SubType.Failover, topic.getName(), 2, 0, "worker", true, serverCnx,
                    "role", Collections.emptyMap(), false, null, MessageId.latest, DEFAULT_CONSUMER_EPOCH,
                    null, "000000000000000200000000000000000002");
            try {
                dispatcher.addConsumer(first).get();
                dispatcher.addConsumer(second).get();
                owners.add(dispatcher.getActiveConsumer().consumerId());
            } finally {
                dispatcher.removeConsumer(first);
                dispatcher.removeConsumer(second);
                dispatcher.close().get();
            }
        }
        assertThat(owners).containsExactlyInAnyOrder(1L, 2L);
    }

    @Test(timeOut = 10000)
    public void testFailoverSubscriptionMatchesNonPartitionedDispatcherElection() throws Exception {
        var nonPersistentTopic = new NonPersistentTopic(TOPIC_NAME, pulsarTestContext.getBrokerService());
        Subscription referenceSubscription =
                new NonPersistentSubscription(nonPersistentTopic, "reference", Collections.emptyMap());
        var referenceDispatcher = new NonPersistentDispatcherSingleActiveConsumer(
                SubType.Failover, -1, nonPersistentTopic, referenceSubscription);
        Subscription subscription = new NonPersistentSubscription(nonPersistentTopic, "sub-1", Collections.emptyMap());
        long consumerId = 1;
        List<String> consumerNames = List.of("Cons1", "Cons2");
        for (String consumerName : consumerNames) {
            referenceDispatcher.addConsumer(newFailoverConsumer(referenceSubscription, consumerId++, consumerName))
                    .get();
            subscription.addConsumer(newFailoverConsumer(subscription, consumerId++, consumerName)).get();
        }

        var subscriptionDispatcher = (NonPersistentDispatcherSingleActiveConsumer) subscription.getDispatcher();
        String expectedActiveConsumerName = referenceDispatcher.getActiveConsumer().consumerName();
        assertThat(expectedActiveConsumerName)
                .as("The test inputs must distinguish consistent hashing from the old partition-0 election")
                .isNotEqualTo(Collections.min(consumerNames));
        assertThat(subscriptionDispatcher.getActiveConsumer().consumerName())
                .as("Failover subscription on %s should elect the same consumer as the non-partitioned dispatcher",
                        TOPIC_NAME)
                .isEqualTo(expectedActiveConsumerName);
    }

    private Consumer newFailoverConsumer(Subscription subscription, long consumerId, String consumerName) {
        return new Consumer(subscription, SubType.Failover, subscription.getTopicName(), consumerId, 0, consumerName,
                true, serverCnx, "myrole-1", Collections.emptyMap(), false, null, MessageId.latest,
                DEFAULT_CONSUMER_EPOCH);
    }

    @Test(timeOut = 10000)
    public void testFailoverSubscriptionStats() throws Exception {
        var topic = new NonPersistentTopic(TOPIC_NAME, pulsarTestContext.getBrokerService());
        var properties = Map.of("key", "value");
        var subscription = new NonPersistentSubscription(topic, "sub-1", properties);
        Consumer first = newFailoverConsumer(subscription, 1, "Cons1");
        Consumer second = newFailoverConsumer(subscription, 2, "Cons2");
        subscription.addConsumer(first).get();
        var dispatcher = (NonPersistentDispatcherSingleActiveConsumer) subscription.getDispatcher();
        try {
            subscription.addConsumer(second).get();
            var consumerStats = new ConsumerStatsImpl();
            consumerStats.lastConsumedTimestamp = 200;
            first.updateStats(consumerStats);
            consumerStats.lastConsumedTimestamp = 100;
            second.updateStats(consumerStats);

            var stats = subscription.getStats(GetStatsOptions.builder().excludeConsumers(true).build());
            assertSoftly(softly -> {
                softly.assertThat(stats.getConsumers()).isEmpty();
                softly.assertThat(stats.getLastConsumedTimestamp()).isEqualTo(200);
                softly.assertThat(stats.getSubscriptionProperties()).isEqualTo(properties);
                softly.assertThat(stats.getActiveConsumerName())
                        .isEqualTo(dispatcher.getActiveConsumer().consumerName());
            });

            consumerStats.lastConsumedTimestamp = 300;
            second.updateStats(consumerStats);
            assertThat(subscription.getStats(GetStatsOptions.builder().build()).getLastConsumedTimestamp())
                    .isEqualTo(300);
        } finally {
            for (Consumer consumer : List.copyOf(dispatcher.getConsumers())) {
                dispatcher.removeConsumer(consumer);
            }
            dispatcher.close().get();
        }
    }

    @Test(timeOut = 10000)
    public void testActiveConsumerChangeNotifications() throws Exception {
        TestDispatcher td = newDispatcher(SubType.Failover);
        NonPersistentDispatcherSingleActiveConsumer dispatcher = td.dispatcher();
        assertFalse(dispatcher.isConsumerConnected());

        Consumer consumer1 = newConsumer(td, SubType.Failover, 1, "Cons1");
        dispatcher.addConsumer(consumer1).get();
        assertSame(dispatcher.getActiveConsumer(), consumer1);
        assertEquals(takeExactChanges(1), List.of(new ActiveChange(1, true)));

        Consumer consumer2 = newConsumer(td, SubType.Failover, 2, "Cons2");
        dispatcher.addConsumer(consumer2).get();
        assertSame(dispatcher.getActiveConsumer(), consumer1);
        assertEquals(takeExactChanges(1), List.of(new ActiveChange(2, false)));

        Consumer consumer0 = newConsumer(td, SubType.Failover, 0, "Cons0");
        dispatcher.addConsumer(consumer0).get();
        assertSame(dispatcher.getActiveConsumer(), consumer0);
        // consumers is sorted by name before notify, so Cons0, Cons1, Cons2.
        assertEquals(takeExactChanges(3), List.of(
                new ActiveChange(0, true),
                new ActiveChange(1, false),
                new ActiveChange(2, false)));

        dispatcher.removeConsumer(consumer0);
        assertSame(dispatcher.getActiveConsumer(), consumer1);
        assertEquals(takeExactChanges(2), List.of(
                new ActiveChange(1, true),
                new ActiveChange(2, false)));

        dispatcher.removeConsumer(consumer2);
        assertSame(dispatcher.getActiveConsumer(), consumer1);
        assertNoActiveConsumerChanges();

        dispatcher.removeConsumer(consumer1);
        assertFalse(dispatcher.isConsumerConnected());
        assertNoActiveConsumerChanges();
    }

    @Test(timeOut = 10000)
    public void testAddConsumerWhenClosed() throws Exception {
        NonPersistentDispatcherSingleActiveConsumer dispatcher = newDispatcher(SubType.Failover).dispatcher();
        dispatcher.close().get();

        Consumer consumer = mock(Consumer.class);
        dispatcher.addConsumer(consumer).get();
        verify(consumer, times(1)).disconnect();
        assertEquals(dispatcher.getConsumers().size(), 0);
        assertNoActiveConsumerChanges();
    }

    @Test(timeOut = 10000)
    public void testHigherPriorityConsumerBecomesActive() throws Exception {
        TestDispatcher td = newDispatcher(SubType.Failover);
        NonPersistentDispatcherSingleActiveConsumer dispatcher = td.dispatcher();

        Consumer consumer1 = newConsumer(td, SubType.Failover, 1, 1, "Cons1", serverCnx);
        dispatcher.addConsumer(consumer1).get();
        assertEquals(takeExactChanges(1), List.of(new ActiveChange(1, true)));

        Consumer consumer2 = newConsumer(td, SubType.Failover, 2, 1, "Cons2", serverCnx);
        dispatcher.addConsumer(consumer2).get();
        assertEquals(takeExactChanges(1), List.of(new ActiveChange(2, false)));

        Consumer consumer3 = newConsumer(td, SubType.Failover, 3, 0, "Cons3", serverCnx);
        dispatcher.addConsumer(consumer3).get();
        assertSame(dispatcher.getActiveConsumer(), consumer3);
        assertEquals(takeExactChanges(3), List.of(
                new ActiveChange(3, true),
                new ActiveChange(1, false),
                new ActiveChange(2, false)));
    }
}
