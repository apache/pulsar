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
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.MultiBrokerBaseTest;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/**
 * A topic delete on the extensible load manager must not take the answer of an owner lookup that started before the
 * topic's bundle moved to another broker.
 *
 * <p>The test does not transfer a bundle. It sets up, on one broker, what the former owner of a transferred bundle
 * holds until its channel handles the last event of the transfer: a view that names the new owner, and the owner
 * lookup from before the transfer. For that it uses the package-private test accessors of
 * {@link ServiceUnitStateChannelImpl}, so it is in this package.
 *
 * <p>It starts a broker of its own because the shared test cluster runs the modular load manager.
 */
@Test(groups = "broker")
public class TopicDeleteWithPendingOwnerLookupTest extends MultiBrokerBaseTest {

    @Override
    protected int numberOfAdditionalBrokers() {
        return 0;
    }

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        conf.setLoadManagerClassName(ExtensibleLoadManagerImpl.class.getName());
        // Only the test changes what the broker sees of the bundle's ownership.
        conf.setLoadBalancerSheddingEnabled(false);
        conf.setLoadBalancerAutoBundleSplitEnabled(false);
    }

    @Test(timeOut = 60_000)
    public void testDeleteDoesNotWaitForOwnerLookupFromBeforeTransfer() throws Exception {
        String topic = "persistent://public/default/delete-with-pending-owner-lookup-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(topic);
        String schemaPath = "/schemas/" + topicName.getSchemaName();
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create()) {
            producer.send("stored with a schema");
        }
        // A close of the topic alone: the broker keeps the bundle, and only the topic's metadata is left.
        PersistentTopic loaded = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        loaded.close().get(10, TimeUnit.SECONDS);
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(pulsar.getBrokerService().getTopics()).as("the topic cache after the topic's close")
                        .doesNotContainKey(topic));
        NamespaceBundle bundleUnit = pulsar.getNamespaceService().getBundle(topicName);
        String bundle = bundleUnit.toString();
        assertThat(ExtensibleLoadManagerImpl.get(pulsar).checkOwnershipAsync(Optional.of(topicName), bundleUnit))
                .as("whether the broker owns the topic's bundle").succeedsWithin(Duration.ofSeconds(10))
                .isEqualTo(true);
        ServiceUnitStateChannelImpl channel = (ServiceUnitStateChannelImpl) ServiceUnitStateChannelImpl.get(pulsar);

        // What the former owner of a transferred bundle holds until its channel handles the last event of the
        // transfer: the view names the new owner, and an owner lookup that started before the transfer is in flight.
        CompletableFuture<String> lookupFromBeforeTransfer = new CompletableFuture<>();
        ServiceUnitStateTableView view = channel.getTableView();
        // Stubbed before the channel gets it: other threads call the channel's view.
        ServiceUnitStateTableView viewAfterTransfer = spy(view);
        doReturn(new ServiceUnitStateData(Owned, "another-broker", pulsar.getBrokerId(), 2))
                .when(viewAfterTransfer).get(bundle);
        channel.getOwnerRequests().put(bundle, lookupFromBeforeTransfer);
        channel.setTableView(viewAfterTransfer);
        try {
            assertDeleteIsRefused(topic, "while the owner lookup from before the transfer is in flight");
            assertThat(lookupFromBeforeTransfer).as("the owner lookup, which the delete must not wait for")
                    .isNotDone();

            // The lookup answers the former owner, as it does once it has read the registration of that broker. The
            // test leaves the answered lookup in the channel, so this delete meets an answer from before the transfer
            // that the channel has not removed yet.
            lookupFromBeforeTransfer.complete(pulsar.getBrokerId());
            assertDeleteIsRefused(topic, "after the owner lookup from before the transfer answered this broker");
        } finally {
            channel.setTableView(view);
            channel.getOwnerRequests().remove(bundle, lookupFromBeforeTransfer);
            lookupFromBeforeTransfer.complete(pulsar.getBrokerId());
        }
        assertThat(pulsar.getPulsarResources().getTopicResources().persistentTopicExists(topicName)
                .get(10, TimeUnit.SECONDS))
                .as("whether the topic's managed ledger exists after the refused deletes").isTrue();
        assertThat(pulsar.getLocalMetadataStore().exists(schemaPath).get(10, TimeUnit.SECONDS))
                .as("whether the topic's schema exists after the refused deletes").isTrue();

        // The broker's own view names the broker as the owner, so the same delete goes through.
        pulsar.getBrokerService().deleteTopic(topic, false).get(10, TimeUnit.SECONDS);
        assertThat(pulsar.getPulsarResources().getTopicResources().persistentTopicExists(topicName)
                .get(10, TimeUnit.SECONDS))
                .as("whether the topic's managed ledger exists after the delete on the owner").isFalse();
    }

    private void assertDeleteIsRefused(String topic, String when) {
        CompletableFuture<Throwable> deletionError =
                pulsar.getBrokerService().deleteTopic(topic, false).handle((ignored, error) -> error);
        assertThat(deletionError)
                .as("the delete on a broker whose view names another owner, %s", when)
                .succeedsWithin(Duration.ofSeconds(10));
        assertThat(FutureUtil.unwrapCompletionException(deletionError.join()))
                .as("the error of the delete on a broker whose view names another owner, %s", when)
                .isInstanceOf(ServiceUnitNotReadyException.class);
    }
}
