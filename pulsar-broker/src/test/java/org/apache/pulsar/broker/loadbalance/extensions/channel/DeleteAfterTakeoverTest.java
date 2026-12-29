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
package org.apache.pulsar.broker.loadbalance.extensions.channel;

import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Owned;
import static org.assertj.core.api.Assertions.assertThat;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.MultiBrokerBaseTest;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A broker loses its registration, and the leader gives its bundles to another broker. The first broker registers
 * again, but hasn't received the new owner yet. A delete that reaches it must not delete a topic that the new owner
 * serves.
 */
@Test(groups = "broker")
public class DeleteAfterTakeoverTest extends MultiBrokerBaseTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    // How long the ownership check of a delete waits: half of the metadata store operation timeout.
    private static final Duration CHECK_TIMEOUT = Duration.ofSeconds(10);

    @Override
    protected int numberOfAdditionalBrokers() {
        return 1;
    }

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        configureBroker(conf);
    }

    @Override
    protected ServiceConfiguration createConfForAdditionalBroker(int additionalBrokerIndex) {
        ServiceConfiguration configuration = super.createConfForAdditionalBroker(additionalBrokerIndex);
        configureBroker(configuration);
        return configuration;
    }

    private static void configureBroker(ServiceConfiguration configuration) {
        configuration.setLoadManagerClassName(ExtensibleLoadManagerImpl.class.getName());
        configuration.setLoadBalancerSheddingEnabled(false);
        configuration.setLoadBalancerAutoBundleSplitEnabled(false);
        configuration.setBrokerDeleteInactiveTopicsEnabled(false);
        configuration.setMetadataStoreOperationTimeoutSeconds((int) CHECK_TIMEOUT.toSeconds() * 2);
    }

    @DataProvider
    public Object[][] deletes() {
        // force, and whether the former owner receives the new owner while the delete waits for it
        return new Object[][] {{false, false}, {true, false}, {false, true}, {true, true}};
    }

    @Test(dataProvider = "deletes", timeOut = 180_000)
    public void testDeleteOnFormerOwnerThatHasNotReceivedTheNewOwner(boolean force, boolean receivedDuringDelete)
            throws Exception {
        List<PulsarService> brokers = getAllBrokers();
        String leaderId = ServiceUnitStateChannelImpl.get(pulsar).getChannelOwnerAsync()
                .get(10, TimeUnit.SECONDS).orElseThrow();
        // Only the leader reacts to a lost registration, so the bundles of the other broker are taken over.
        int newIndex = brokers.get(0).getBrokerId().equals(leaderId) ? 0 : 1;
        int formerIndex = 1 - newIndex;
        PulsarService newOwner = brokers.get(newIndex);
        PulsarService formerOwner = brokers.get(formerIndex);
        ServiceUnitStateChannelImpl newChannel = channelOf(newOwner);
        ServiceUnitStateChannelImpl formerChannel = channelOf(formerOwner);

        // The channel's own topic stays available during the takeover.
        moveChannelTopicTo(newOwner);
        String topic = "persistent://" + newNamespace("takeover") + "/topic";
        TopicName topicName = TopicName.get(topic);
        String schemaPath = "/schemas/" + topicName.getSchemaName();
        NamespaceBundle bundle = formerOwner.getNamespaceService().getBundle(topicName);
        newChannel.publishAssignEventAsync(bundle.toString(), formerOwner.getBrokerId());
        awaitOwner(newChannel, bundle, formerOwner);
        awaitOwner(formerChannel, bundle, formerOwner);
        try (Producer<String> producer = getAllClients().get(formerIndex).newProducer(Schema.STRING).topic(topic)
                .create()) {
            producer.send("before the takeover");
        }
        // The topic is not loaded on the former owner, which keeps the bundle.
        formerOwner.getBrokerService().getTopicReference(topic).orElseThrow().close(false)
                .get(10, TimeUnit.SECONDS);
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                assertThat(formerOwner.getBrokerService().getTopics()).doesNotContainKey(topic));

        NamespaceBundle otherBundle = formerOwner.getNamespaceService()
                .getBundle(TopicName.get("persistent://" + newNamespace("hold") + "/topic"));
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch releaseView = new CountDownLatch(1);
        AtomicBoolean viewReleased = new AtomicBoolean();
        // A slow listener on the thread that reads the channel's topic: the view gets nothing after this event.
        formerChannel.listen((serviceUnit, data, error) -> {
            if (serviceUnit.equals(otherBundle.toString()) && data != null && data.state() == Owned) {
                held.countDown();
                try {
                    releaseView.await(120, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    viewReleased.set(true);
                }
            }
        });
        String registrationPath = LoadManager.LOADBALANCE_BROKERS_ROOT + "/" + formerOwner.getBrokerId();
        AtomicBoolean registrationFails = new AtomicBoolean(true);
        Producer<String> producer = null;
        try {
            newChannel.publishAssignEventAsync(otherBundle.toString(), newOwner.getBrokerId());
            assertThat(held.await(30, TimeUnit.SECONDS)).as("the view of the former owner is held").isTrue();

            // Each failure is used once, and the broker goes on trying to register.
            for (int i = 0; i < 1000; i++) {
                mockZooKeeper.failConditional(KeeperException.Code.CONNECTIONLOSS, (op, path) ->
                        registrationFails.get() && path.equals(registrationPath)
                                && (op == MockZooKeeper.Op.CREATE || op == MockZooKeeper.Op.SET));
            }
            newOwner.getLocalMetadataStore().delete(registrationPath, Optional.empty()).get(10, TimeUnit.SECONDS);

            Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                ServiceUnitStateData data = newChannel.getTableView().get(bundle.toString());
                assertThat(data.state()).isEqualTo(Owned);
                assertThat(data.dstBroker()).as("the owner after the takeover").isEqualTo(newOwner.getBrokerId());
            });
            // Not registered: the check for a deletion refuses, whatever the view says.
            Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(formerChannel.isOwnedInLocalView(bundle.toString())).isFalse());
            producer = getAllClients().get(newIndex).newProducer(Schema.STRING).topic(topic).create();
            producer.send("on the new owner");
            PersistentTopic newTopic =
                    (PersistentTopic) newOwner.getBrokerService().getTopicReference(topic).orElseThrow();
            long newLedgerId = ((ManagedLedgerImpl) newTopic.getManagedLedger()).getLedgersInfo().lastKey();

            registrationFails.set(false);
            Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                    assertThat(ExtensibleLoadManagerImpl.get(formerOwner).getBrokerRegistry().isRegistered())
                            .as("the former owner is registered again").isTrue());
            assertThat(formerChannel.isOwnedInLocalView(bundle.toString()))
                    .as("the former owner still finds itself as the owner").isTrue();
            assertThat(formerOwner.getBrokerService().getTopics()).doesNotContainKey(topic);

            long start = System.nanoTime();
            CompletableFuture<Void> deletion = formerOwner.getBrokerService().deleteTopic(topic, force);
            SoftAssertions softly = new SoftAssertions();
            softly.assertThat(isDoneWithin(deletion, Duration.ofSeconds(1)))
                    .as("whether the delete goes on without the state that the view has not received").isFalse();
            if (receivedDuringDelete) {
                releaseView.countDown();
            }
            Throwable deletionError = deletion.handle((__, error) -> error).get(30, TimeUnit.SECONDS);
            Duration elapsed = Duration.ofNanos(System.nanoTime() - start);
            if (receivedDuringDelete) {
                // So the delete didn't end because of the timeout.
                softly.assertThat(elapsed).as("the duration of the delete").isLessThan(CHECK_TIMEOUT);
                Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                        assertThat(formerChannel.getTableView().get(bundle.toString()).dstBroker())
                                .as("the owner in the view of the former owner").isEqualTo(newOwner.getBrokerId()));
            } else {
                softly.assertThat(elapsed).as("the duration of the delete").isGreaterThanOrEqualTo(CHECK_TIMEOUT);
                softly.assertThat(viewReleased).as("the view got nothing until the delete ended").isFalse();
            }
            softly.assertThat(FutureUtil.unwrapCompletionException(deletionError))
                    .as("the error of the delete on the former owner")
                    .isInstanceOf(ServiceUnitNotReadyException.class)
                    .hasMessageContaining(receivedDuringDelete ? "This broker does not own the topic"
                            : "Could not confirm that this broker owns the topic");
            softly.assertThat(newOwner.getPulsarResources().getTopicResources().persistentTopicExists(topicName)
                    .get(10, TimeUnit.SECONDS)).as("the managed ledger that the new owner uses").isTrue();
            softly.assertThat(newOwner.getLocalMetadataStore().exists(schemaPath).get(10, TimeUnit.SECONDS))
                    .as("the schema that the new owner uses").isTrue();
            softly.assertThat(mockBookKeeper.getLedgers()).as("the ledgers, with the one that the new owner writes to")
                    .contains(newLedgerId);
            softly.assertAll();
            producer.send("after the refused delete");
        } finally {
            registrationFails.set(false);
            releaseView.countDown();
            if (producer != null) {
                producer.closeAsync();
            }
        }
    }

    private static boolean isDoneWithin(CompletableFuture<?> future, Duration duration) throws InterruptedException {
        try {
            future.get(duration.toMillis(), TimeUnit.MILLISECONDS);
            return true;
        } catch (TimeoutException e) {
            return false;
        } catch (ExecutionException e) {
            return true;
        }
    }

    private String newNamespace(String name) throws Exception {
        String namespace = "public/" + name + "-" + UUID.randomUUID();
        admin.namespaces().createNamespace(namespace, 1);
        return namespace;
    }

    private void moveChannelTopicTo(PulsarService broker) throws Exception {
        NamespaceBundle bundle = broker.getNamespaceService()
                .getBundle(TopicName.get(ServiceUnitStateTableViewImpl.TOPIC));
        ServiceUnitStateChannelImpl channel = channelOf(broker);
        ServiceUnitStateData data = channel.getTableView().get(bundle.toString());
        if (data != null && data.state() == Owned && !broker.getBrokerId().equals(data.dstBroker())) {
            broker.getNamespaceService().unloadNamespaceBundle(bundle, Optional.of(broker.getBrokerId()))
                    .get(30, TimeUnit.SECONDS);
            awaitOwner(channel, bundle, broker);
        }
    }

    private static void awaitOwner(ServiceUnitStateChannelImpl channel, NamespaceBundle bundle, PulsarService owner) {
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> {
            ServiceUnitStateData data = channel.getTableView().get(bundle.toString());
            assertThat(data).isNotNull();
            assertThat(data.state()).isEqualTo(Owned);
            assertThat(data.dstBroker()).isEqualTo(owner.getBrokerId());
        });
    }

    private static ServiceUnitStateChannelImpl channelOf(PulsarService broker) {
        return (ServiceUnitStateChannelImpl) ServiceUnitStateChannelImpl.get(broker);
    }
}
