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

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import io.netty.channel.Channel;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.service.persistent.AbstractPersistentDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.persistent.PersistentDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.persistent.PersistentDispatcherMultipleConsumersClassic;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.KeySharedPolicy;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.awaitility.Awaitility;
import org.testng.SkipException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Factory;
import org.testng.annotations.Test;

/**
 * Consumer removal must debit both subscription and broker unacknowledged-message counters exactly once.
 * Each dispatcher variant owns its broker so configuration changes cannot affect the shared test cluster.
 */
@Test(groups = "broker-api")
public class SharedSubscriptionUnackedMessagesAccountingTest extends ProducerConsumerBase {
    private static final String SUBSCRIPTION = "shared-churn-sub";
    private static final int UNACKED_MESSAGES = 10;
    private final boolean classic;

    @Factory
    public static Object[] createTestInstances() {
        return new Object[] {new SharedSubscriptionUnackedMessagesAccountingTest(false),
                new SharedSubscriptionUnackedMessagesAccountingTest(true)};
    }

    public SharedSubscriptionUnackedMessagesAccountingTest(boolean classic) {
        this.classic = classic;
    }

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        conf.setSubscriptionSharedUseClassicPersistentImplementation(classic);
        conf.setMaxUnackedMessagesPerBroker(1000);
    }

    @Override
    @BeforeMethod
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @Override
    @AfterMethod(alwaysRun = true)
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 60_000)
    public void testRemovingSameConsumerTwiceDebitsUnackedMessagesOnce() throws Exception {
        String topicName = newTopicName();
        admin.topics().createNonPartitionedTopic(topicName);
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topicName).enableBatching(false).create();
             org.apache.pulsar.client.api.Consumer<String> departing = pulsarClient.newConsumer(Schema.STRING)
                     .topic(topicName)
                     .subscriptionName(SUBSCRIPTION)
                     .subscriptionType(SubscriptionType.Shared)
                     .consumerName("departing")
                     .receiverQueueSize(5)
                     .subscribe()) {
            for (int i = 0; i < UNACKED_MESSAGES; i++) {
                producer.send("unacked-" + i);
            }
            for (int i = 0; i < UNACKED_MESSAGES; i++) {
                assertThat(departing.receive(2, TimeUnit.SECONDS))
                        .as("delivery %s to leave unacknowledged", i).isNotNull();
            }

            BrokerService brokerService = pulsar.getBrokerService();
            PersistentTopic topic = (PersistentTopic) brokerService.getTopicReference(topicName).orElseThrow();
            AbstractPersistentDispatcherMultipleConsumers dispatcher =
                    (AbstractPersistentDispatcherMultipleConsumers) topic.getSubscription(SUBSCRIPTION).getDispatcher();
            assertThat(dispatcher).as("configured dispatcher implementation").isInstanceOf(classic
                    ? PersistentDispatcherMultipleConsumersClassic.class : PersistentDispatcherMultipleConsumers.class);
            Consumer brokerConsumer = dispatcher.getConsumers().get(0);

            // Serialize with dispatch so both aggregate credits have completed before checking their values.
            synchronized (dispatcher) {
                assertThat(brokerConsumer.getUnackedMessages()).as("departing consumer balance")
                        .isEqualTo(UNACKED_MESSAGES);
                assertThat(dispatcher.getTotalUnackedMessages()).as("subscription balance before removal")
                        .isEqualTo(UNACKED_MESSAGES);
                assertThat(brokerService.getTotalUnackedMessages()).as("broker balance before removal")
                        .isEqualTo(UNACKED_MESSAGES);

                // With no survivor there is no replay to race with these assertions. Checking the broker as well
                // also rejects a fix that merely resets the subscription counter when the last consumer leaves.
                dispatcher.removeConsumer(brokerConsumer);
                assertUnackedMessagesCleared(dispatcher, brokerService, "first removal");
                dispatcher.removeConsumer(brokerConsumer);
                assertUnackedMessagesCleared(dispatcher, brokerService, "repeated removal");
            }
        }
    }

    // The classic dispatcher debits the consumer's unacked count on removal and doesn't drain its pending acks.
    private void skipIfClassic() {
        if (classic) {
            throw new SkipException("Not applicable to the classic dispatcher");
        }
    }

    // Repro for apache/pulsar#27556: last consumer removed, client still connected and acks afterwards.
    @Test(timeOut = 60_000)
    public void testAckAfterLastConsumerRemovedDoesNotDebitTwice() throws Exception {
        skipIfClassic();
        String topicName = newTopicName();
        admin.topics().createNonPartitionedTopic(topicName);
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topicName).enableBatching(false).create();
             var client = pulsarClient.newConsumer(Schema.STRING)
                     .topic(topicName)
                     .subscriptionName("ack-after-last-removed-sub")
                     .subscriptionType(SubscriptionType.Shared)
                     .consumerName("last")
                     .isAckReceiptEnabled(true)
                     .receiverQueueSize(10)
                     .subscribe()) {
            for (int i = 0; i < 10; i++) {
                producer.send("m-" + i);
            }
            Message<String> firstReceived = null;
            for (int i = 0; i < 5; i++) {
                Message<String> msg = client.receive(5, TimeUnit.SECONDS);
                assertThat(msg).as("delivery %s", i).isNotNull();
                if (firstReceived == null) {
                    firstReceived = msg;
                }
            }

            BrokerService brokerService = pulsar.getBrokerService();
            PersistentTopic topic = (PersistentTopic) brokerService.getTopicReference(topicName).orElseThrow();
            AbstractPersistentDispatcherMultipleConsumers dispatcher =
                    (AbstractPersistentDispatcherMultipleConsumers) topic
                            .getSubscription("ack-after-last-removed-sub").getDispatcher();
            Consumer brokerConsumer = dispatcher.getConsumers().get(0);

            dispatcher.removeConsumer(brokerConsumer);
            assertEquals(dispatcher.getTotalUnackedMessages(), 0);
            assertEquals(brokerService.getTotalUnackedMessages(), 0);

            try {
                client.acknowledgeAsync(firstReceived).get(5, TimeUnit.SECONDS);
            } catch (Exception ignored) {
                // the ack may be rejected or time out; only the resulting counters matter
            }

            Awaitility.await().pollDelay(1, TimeUnit.SECONDS).atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertEquals(dispatcher.getTotalUnackedMessages(), 0);
                assertEquals(brokerService.getTotalUnackedMessages(), 0);
            });
        }
    }

    // Reproduces the race window of apache/pulsar#27556: removal of a non-last consumer runs between the two
    // steps of an ack (pending-ack removal, then the unacked-count debit). The debit must happen only once.
    @Test(timeOut = 60_000)
    public void testAckRacingNonLastConsumerRemovalDebitsOnce() throws Exception {
        skipIfClassic();
        String topicName = newTopicName();
        String subscriptionName = "ack-racing-non-last-removal-sub";
        admin.topics().createNonPartitionedTopic(topicName);
        ConsumerBuilder<String> builder = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .receiverQueueSize(10);
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topicName).enableBatching(false).create();
             var clientA = builder.clone().consumerName("consumer-a").subscribe();
             var clientB = builder.clone().consumerName("consumer-b").subscribe()) {
            for (int i = 0; i < 20; i++) {
                producer.send("m-" + i);
            }
            for (int i = 0; i < 3; i++) {
                assertThat(clientA.receive(5, TimeUnit.SECONDS)).as("delivery to A %s", i).isNotNull();
                assertThat(clientB.receive(5, TimeUnit.SECONDS)).as("delivery to B %s", i).isNotNull();
            }

            BrokerService brokerService = pulsar.getBrokerService();
            PersistentTopic topic = (PersistentTopic) brokerService.getTopicReference(topicName).orElseThrow();
            Subscription subscription = topic.getSubscription(subscriptionName);
            PersistentDispatcherMultipleConsumers dispatcher =
                    (PersistentDispatcherMultipleConsumers) subscription.getDispatcher();
            Consumer brokerA = subscription.getConsumers().stream()
                    .filter(c -> "consumer-a".equals(c.consumerName())).findFirst().orElseThrow();
            Consumer brokerB = subscription.getConsumers().stream()
                    .filter(c -> "consumer-b".equals(c.consumerName())).findFirst().orElseThrow();
            long[] acked = {-1, -1};
            brokerA.getPendingAcks().forEach((ledgerId, entryId, remainingUnacked, stickyKeyHash) -> {
                acked[0] = ledgerId;
                acked[1] = entryId;
            });
            assertThat(acked[0]).as("pending ack of A").isGreaterThanOrEqualTo(0);

            // Holding the dispatcher monitor keeps dispatch, including the replay of A's drained entries to B,
            // from changing any counter while the interleaving runs.
            synchronized (dispatcher) {
                int removed = brokerA.removePendingAckAndGet(acked[0], acked[1]).leftInt();
                dispatcher.removeConsumer(brokerA);
                brokerA.decrementUnackedMessagesAndReconcileBlockedStateForTesting(removed);

                assertThat(dispatcher.getTotalUnackedMessages()).as("subscription balance")
                        .isEqualTo(brokerB.getUnackedMessages());
                assertThat(brokerService.getTotalUnackedMessages()).as("broker balance")
                        .isEqualTo(brokerB.getUnackedMessages());
            }
        }
    }

    // An entry that the pending acks map refuses (for example a Key_Shared hash that is still draining) is skipped,
    // never sent, and never enters the map, so nothing would ever debit it. It must not be counted as unacked.
    @Test(timeOut = 60_000)
    public void testEntriesRefusedByPendingAcksAreNotCountedAsUnacked() throws Exception {
        String topicName = newTopicName();
        String subscriptionName = "refused-pending-acks-sub";
        admin.topics().createNonPartitionedTopic(topicName);
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topicName).enableBatching(false).create();
             var client = pulsarClient.newConsumer(Schema.STRING)
                     .topic(topicName)
                     .subscriptionName(subscriptionName)
                     .subscriptionType(SubscriptionType.Shared)
                     .receiverQueueSize(10)
                     .subscribe()) {
            BrokerService brokerService = pulsar.getBrokerService();
            PersistentTopic topic = (PersistentTopic) brokerService.getTopicReference(topicName).orElseThrow();
            Subscription subscription = topic.getSubscription(subscriptionName);
            AbstractPersistentDispatcherMultipleConsumers dispatcher =
                    (AbstractPersistentDispatcherMultipleConsumers) subscription.getDispatcher();
            Consumer brokerConsumer = dispatcher.getConsumers().get(0);
            // The client's initial flow command arrives asynchronously, wait for it before taking the baseline.
            Awaitility.await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertEquals(brokerConsumer.getAvailablePermits(), 10));
            int permitsBefore = brokerConsumer.getAvailablePermits();

            brokerConsumer.setPendingAcksAddHandler((c, ledgerId, entryId, stickyKeyHash) -> false);
            for (int i = 0; i < 5; i++) {
                producer.send("m-" + i);
            }

            // The dispatcher consumes permits for the skipped entries even though nothing is sent.
            Awaitility.await().atMost(10, TimeUnit.SECONDS)
                    .untilAsserted(() -> assertThat(brokerConsumer.getAvailablePermits()).isLessThan(permitsBefore));

            // Dispatch holds the dispatcher monitor while it counts, so this waits for it to finish.
            synchronized (dispatcher) {
                assertEquals(brokerConsumer.getPendingAcks().size(), 0);
                assertEquals(brokerConsumer.getUnackedMessages(), 0);
                assertEquals(dispatcher.getTotalUnackedMessages(), 0);
                assertEquals(brokerService.getTotalUnackedMessages(), 0);
            }
        }
    }

    @DataProvider
    public Object[][] subscriptionTypes() {
        return new Object[][] {
                {SubscriptionType.Shared, null},
                {SubscriptionType.Key_Shared, KeySharedPolicy.autoSplitHashRange()},
                {SubscriptionType.Key_Shared, KeySharedPolicy.stickyHashRange().ranges(Range.of(0, 65535))}};
    }

    @Test(dataProvider = "subscriptionTypes", timeOut = 60_000)
    public void testStaleRemovalDoesNotRemoveEqualReplacement(SubscriptionType subscriptionType,
                                                            KeySharedPolicy keySharedPolicy) throws Exception {
        String topicName = newTopicName();
        ConsumerBuilder<String> consumerBuilder = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName).subscriptionName(SUBSCRIPTION).subscriptionType(subscriptionType)
                .consumerName("replacement-test");
        if (keySharedPolicy != null) {
            consumerBuilder.keySharedPolicy(keySharedPolicy);
        }
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                     .topic(topicName).enableBatching(false).create();
             org.apache.pulsar.client.api.Consumer<String> client = consumerBuilder.subscribe()) {
            producer.send("unacked");
            assertThat(client.receive(5, TimeUnit.SECONDS)).isNotNull();
            BrokerService brokerService = pulsar.getBrokerService();
            PersistentTopic topic = (PersistentTopic) brokerService.getTopicReference(topicName).orElseThrow();
            AbstractPersistentDispatcherMultipleConsumers dispatcher =
                    (AbstractPersistentDispatcherMultipleConsumers) topic.getSubscription(SUBSCRIPTION).getDispatcher();
            Consumer original = dispatcher.getConsumers().get(0);
            synchronized (dispatcher) {
                assertThat(original.getUnackedMessages()).isEqualTo(1);
                dispatcher.removeConsumer(original);
                assertUnackedMessagesCleared(dispatcher, brokerService, "original removal");
            }
            // Use the production subscribe path and the same live connection/protocol identity. No mocked
            // consumer or manually populated dispatcher collections are needed to create the replacement.
            Consumer replacement = topic.subscribe(SubscriptionOption.builder()
                    .cnx(original.cnx()).consumerId(original.consumerId()).consumerName(original.consumerName())
                    .subscriptionName(SUBSCRIPTION).subType(original.subType()).isDurable(true)
                    .startMessageId(MessageId.latest).initialPosition(InitialPosition.Latest)
                    .metadata(Collections.emptyMap()).subscriptionProperties(Optional.empty())
                    .keySharedMeta(original.getKeySharedMeta())
                    .build()).get(10, TimeUnit.SECONDS);
            try {
                assertThat(replacement).isNotSameAs(original).isEqualTo(original);
                assertThat(replacement.hashCode()).isEqualTo(original.hashCode());
                synchronized (dispatcher) {
                    dispatcher.removeConsumer(original);
                    assertThat(dispatcher.getConsumers()).singleElement().isSameAs(replacement);
                    assertUnackedMessagesCleared(dispatcher, brokerService, "stale removal");
                }
                // This also checks Key_Shared selector membership, not just the consumer list.
                replacement.flowPermits(1);
                assertThat(client.receive(5, TimeUnit.SECONDS)).as("replacement receives replay").isNotNull();
                synchronized (dispatcher) {
                    assertThat(replacement.getUnackedMessages()).isEqualTo(1);
                    assertThat(dispatcher.getTotalUnackedMessages()).isEqualTo(1);
                    assertThat(brokerService.getTotalUnackedMessages()).isEqualTo(1);
                }
            } finally {
                replacement.close();
            }
            assertUnackedMessagesCleared(dispatcher, brokerService, "replacement removal");
        }
    }

    @Test(timeOut = 60_000)
    public void testCloseCleansUpStickyAdditionCompletedAfterRemoval() throws Exception {
        String topicName = newTopicName();
        try (PulsarClient otherClient = newPulsarClient(pulsar.getBrokerServiceUrl(), 0);
             Producer<String> producer = otherClient.newProducer(Schema.STRING)
                     .topic(topicName).enableBatching(false).create();
             org.apache.pulsar.client.api.Consumer<String> client = pulsarClient.newConsumer(Schema.STRING)
                     .topic(topicName).subscriptionName(SUBSCRIPTION).subscriptionType(SubscriptionType.Key_Shared)
                     .keySharedPolicy(KeySharedPolicy.stickyHashRange().ranges(Range.of(0, 65535))).subscribe()) {
            PersistentTopic topic =
                    (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).orElseThrow();
            AbstractPersistentDispatcherMultipleConsumers dispatcher =
                    (AbstractPersistentDispatcherMultipleConsumers) topic.getSubscription(SUBSCRIPTION).getDispatcher();
            StickyKeyConsumerSelector selector = ((StickyKeyDispatcher) dispatcher).getSelector();
            Consumer original = dispatcher.getConsumers().get(0);
            ServerCnx originalCnx = (ServerCnx) original.cnx();
            Channel channel = originalCnx.ctx().channel();
            // Drain the initial FLOW so it cannot complete the liveness check instead of the held PONG.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> original.getAvailablePermits() > 0);
            // Hold the real liveness response without blocking the event loop or mocking the selector.
            channel.eventLoop().submit(() -> channel.config().setAutoRead(false)).get(10, TimeUnit.SECONDS);
            try {
                CompletableFuture<Consumer> adding = topic.subscribe(SubscriptionOption.builder()
                        .cnx(topic.getProducers().values().iterator().next().getCnx())
                        .consumerId(1234).consumerName("pending-sticky")
                        .subscriptionName(SUBSCRIPTION).subType(original.subType()).isDurable(true)
                        .startMessageId(MessageId.latest).initialPosition(InitialPosition.Latest)
                        .metadata(Collections.emptyMap()).subscriptionProperties(Optional.empty())
                        .keySharedMeta(original.getKeySharedMeta()).build());
                // Wait for the liveness request on its owning event loop. The second consumer is already
                // registered in the dispatcher, but its selector addition must still be outstanding.
                originalCnx.ctx().executor().submit(() ->
                        assertThat(originalCnx.connectionCheckInProgress).isNotNull().isNotDone())
                        .get(10, TimeUnit.SECONDS);
                assertThat(adding).isNotDone();
                assertThat(dispatcher.getConsumers()).hasSize(2);
                Consumer pending = dispatcher.getConsumers().stream()
                        .filter(c -> c != original).findFirst().orElseThrow();
                assertThat(pending.cnx()).isNotSameAs(originalCnx);
                assertThat(selector.select(0)).isSameAs(original);

                // Consumer.close is also used when cursor reset disconnects consumers while subscribe is pending.
                pending.close();
                original.close();
                assertThat(dispatcher.getConsumers()).isEmpty();
                assertThat(selector.select(0)).isNull();
                channel.eventLoop().submit(() -> channel.config().setAutoRead(true)).get(10, TimeUnit.SECONDS);
                assertThat(adding.get(10, TimeUnit.SECONDS)).isSameAs(pending);
                assertThat(selector.select(0)).as("late addition installed the removed consumer").isSameAs(pending);

                // ServerCnx repeats close when subscribe completes after the client has already timed out.
                pending.close();
                assertThat(selector.getConsumerKeyHashRanges()).as("no orphan range after repeated close").isEmpty();
                try (org.apache.pulsar.client.api.Consumer<String> successor = pulsarClient.newConsumer(Schema.STRING)
                        .topic(topicName).subscriptionName(SUBSCRIPTION).subscriptionType(SubscriptionType.Key_Shared)
                        .keySharedPolicy(KeySharedPolicy.stickyHashRange().ranges(Range.of(0, 65535)))
                        .subscribeAsync().get(10, TimeUnit.SECONDS)) {
                    producer.send("after-cleanup");
                    assertThat(successor.receive(5, TimeUnit.SECONDS)).isNotNull();
                }
            } finally {
                channel.eventLoop().submit(() -> channel.config().setAutoRead(true)).get(10, TimeUnit.SECONDS);
            }
        }
    }

    private void assertUnackedMessagesCleared(AbstractPersistentDispatcherMultipleConsumers dispatcher,
                                              BrokerService brokerService, String removal) {
        assertThat(dispatcher.getTotalUnackedMessages()).as("subscription balance after %s", removal).isZero();
        assertThat(brokerService.getTotalUnackedMessages()).as("broker balance after %s", removal).isZero();
    }
}
