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

import static org.assertj.core.api.Assertions.assertThat;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImplBaseTest;
import org.apache.pulsar.broker.loadbalance.extensions.models.Unload;
import org.apache.pulsar.broker.service.AbstractTopic;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.TopicName;
import org.awaitility.Awaitility;
import org.testng.annotations.Factory;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TransferBackToSourceTest extends ExtensibleLoadManagerImplBaseTest {

    @Factory(dataProvider = "serviceUnitStateTableViewClassName")
    public TransferBackToSourceTest(String serviceUnitStateTableViewClassName) {
        super("public/test", serviceUnitStateTableViewClassName);
    }

    private void awaitState(NamespaceBundle bundle, ServiceUnitState state, String dstBroker) {
        Awaitility.await().atMost(60, TimeUnit.SECONDS).untilAsserted(() -> {
            ServiceUnitStateData data = channel1.getTableView().get(bundle.toString());
            assertThat(data).isNotNull();
            assertThat(data.state()).isEqualTo(state);
            assertThat(data.dstBroker()).isEqualTo(dstBroker);
        });
    }

    private NamespaceBundle moveBundleToBroker1(String topic) throws Exception {
        NamespaceBundle bundle = getBundleAsync(pulsar1, TopicName.get(topic)).get();
        if (!channel1.isOwner(bundle.toString())) {
            admin.namespaces().unloadNamespaceBundle(defaultTestNamespace, bundle.getBundleRange(),
                    pulsar1.getBrokerId());
        }
        awaitState(bundle, ServiceUnitState.Owned, pulsar1.getBrokerId());
        return bundle;
    }

    /**
     * Publishes what the leader publishes when it gives the bundle back to broker 1.
     */
    private void publishForcedOwnedWithoutSource(NamespaceBundle bundle) throws Exception {
        ServiceUnitStateTableView tableView = channel1.getTableView();
        long versionId = tableView.get(bundle.toString()).versionId() + 1;
        tableView.put(bundle.toString(), new ServiceUnitStateData(
                ServiceUnitState.Owned, pulsar1.getBrokerId(), true, versionId)).get(30, TimeUnit.SECONDS);
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(tableView.get(bundle.toString()).versionId()).isEqualTo(versionId));
    }

    private void sendAndConsume(Producer<byte[]> producer, Consumer<byte[]> consumer, String content)
            throws Exception {
        assertThat(producer.sendAsync(content.getBytes()))
                .describedAs("send '%s'", content)
                .succeedsWithin(Duration.ofSeconds(60));
        Message<byte[]> message = consumer.receive(30, TimeUnit.SECONDS);
        assertThat(message).describedAs("message '%s'", content).isNotNull();
        assertThat(new String(message.getData())).isEqualTo(content);
        consumer.acknowledge(message);
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(admin.topics().getStats(producer.getTopic()).getSubscriptions()
                        .get(consumer.getSubscription()).getMsgBacklog())
                        .describedAs("backlog after acknowledging '%s'", content)
                        .isZero());
    }

    @Test(timeOut = 180_000)
    public void testHealthyTopicStaysOpenWhenThereWasNoTransfer() throws Exception {
        String topic = "persistent://" + defaultTestNamespace + "/no-transfer";
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
             Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe()) {
            NamespaceBundle bundle = moveBundleToBroker1(topic);
            sendAndConsume(producer, consumer, "before");
            Topic loadedTopic = pulsar1.getBrokerService().getTopicReference(topic).orElseThrow();

            publishForcedOwnedWithoutSource(bundle);

            Awaitility.await().during(3, TimeUnit.SECONDS).atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(pulsar1.getBrokerService().getTopicReference(topic)).containsSame(loadedTopic);
                assertThat(producer.isConnected()).isTrue();
                assertThat(consumer.isConnected()).isTrue();
            });
            sendAndConsume(producer, consumer, "after");
        }
    }

    @Test(timeOut = 180_000)
    public void testTopicThatFinishesLoadingAfterSourceGetsBundleBack() throws Exception {
        String topic = "persistent://" + defaultTestNamespace + "/loading";
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
             Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe()) {
            NamespaceBundle bundle = moveBundleToBroker1(topic);
            sendAndConsume(producer, consumer, "before");
            // Make the topic look like it is still loading, so that the first close of the transfer waits for it
            var topics = pulsar1.getBrokerService().getTopics();
            Optional<Topic> loadedTopic = topics.get(topic).get();
            CompletableFuture<Optional<Topic>> loadingFuture = new CompletableFuture<>();
            ((AbstractTopic) loadedTopic.orElseThrow()).setCreateFuture(loadingFuture);
            topics.put(topic, loadingFuture);

            channel1.publishUnloadEventAsync(new Unload(pulsar1.getBrokerId(), bundle.toString(),
                    Optional.of(pulsar2.getBrokerId()))).get(30, TimeUnit.SECONDS);
            awaitState(bundle, ServiceUnitState.Releasing, pulsar2.getBrokerId());
            publishForcedOwnedWithoutSource(bundle);
            loadingFuture.complete(loadedTopic);

            sendAndConsume(producer, consumer, "after");
        }
    }

    // It closes broker 2, so it has to run after the other tests
    @Test(timeOut = 180_000, priority = 1)
    public void testConnectedClientsWorkAfterSourceGetsBundleBack() throws Exception {
        String topic = "persistent://" + defaultTestNamespace + "/transfer-back-to-source";
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
             Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe()) {
            NamespaceBundle bundle = moveBundleToBroker1(topic);
            sendAndConsume(producer, consumer, "before");

            // Broker 2 starts to shut down, so it ignores the bundle that it is given now
            channel2.disable();
            admin.namespaces().unloadNamespaceBundleAsync(defaultTestNamespace, bundle.getBundleRange(),
                    pulsar2.getBrokerId());
            awaitState(bundle, ServiceUnitState.Assigning, pulsar2.getBrokerId());
            additionalPulsarTestContext.close();
            additionalPulsarTestContext = null;
            awaitState(bundle, ServiceUnitState.Owned, pulsar1.getBrokerId());

            sendAndConsume(producer, consumer, "after");
        }
    }
}
