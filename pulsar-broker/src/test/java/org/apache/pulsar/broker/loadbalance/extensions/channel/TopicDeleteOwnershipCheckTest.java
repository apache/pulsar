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
import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitState.Releasing;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.MultiBrokerBaseTest;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LoadManager;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerWrapper;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicFencedException;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The ownership check of a topic delete on the extensible load manager.
 *
 * <p>The tests do not transfer a bundle. They set up the view and the owner lookups of one broker's service unit
 * state channel with the package-private test accessors of {@link ServiceUnitStateChannelImpl}, so they are in this
 * package.
 *
 * <p>The class starts a broker of its own because the shared test cluster runs the modular load manager.
 */
@Test(groups = "broker")
public class TopicDeleteOwnershipCheckTest extends MultiBrokerBaseTest {

    // No broker is registered under these names.
    private static final String ANOTHER_BROKER = "another-broker:8080";
    private static final String THIRD_BROKER = "third-broker:8080";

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

    /**
     * A topic delete must not take the answer of an owner lookup that started before the topic's bundle moved to
     * another broker.
     */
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
            // test leaves the answered lookup in the channel: a delete that asked an owner lookup now would get this
            // broker as the owner.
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

    /** Only an ownership that can't be confirmed gets an error of its own. */
    @Test(timeOut = 60_000)
    public void testDeleteFailsWithTheErrorOfTheLoadManager() throws Exception {
        String topic = "persistent://public/default/delete-with-failing-load-manager-" + UUID.randomUUID();
        AtomicReference<LoadManager> loadManager = pulsar.getLoadManager();
        LoadManager original = loadManager.get();
        IllegalStateException failure = new IllegalStateException("injected");
        // Stubbed before the broker gets it: other threads call the load manager.
        ExtensibleLoadManagerImpl failing = spy(ExtensibleLoadManagerImpl.get(pulsar));
        doReturn(CompletableFuture.failedFuture(failure)).when(failing).checkOwnershipForDeletionAsync(any(), any());
        loadManager.set(new ExtensibleLoadManagerWrapper(failing));
        try {
            CompletableFuture<Throwable> deletionError =
                    pulsar.getBrokerService().deleteTopic(topic, false).handle((ignored, error) -> error);
            assertThat(FutureUtil.unwrapCompletionException(deletionError.get(10, TimeUnit.SECONDS)))
                    .as("the error of the delete").isSameAs(failure);
        } finally {
            loadManager.set(original);
        }
    }

    /** A delete that waited for the topic's close keeps the error of the fenced topic. */
    @Test(timeOut = 60_000)
    public void testDeleteAfterCloseWithUnconfirmedOwnershipFailsAsFenced() throws Exception {
        String topic = "persistent://public/default/delete-after-close-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(topic);
        admin.topics().createNonPartitionedTopic(topic);
        PersistentTopic loaded = (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic)
                .get(10, TimeUnit.SECONDS).orElseThrow();
        loaded.close(false).get(10, TimeUnit.SECONDS);
        var topics = pulsar.getBrokerService().getTopics();
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(topics).as("the topic cache after the topic's close").doesNotContainKey(topic));

        // The topic as a delete finds it during a close: in the cache, and fenced
        TopicFencedException fenced = new TopicFencedException("the topic is being closed");
        CompletableFuture<Void> close = new CompletableFuture<>();
        PersistentTopic closing = spy(loaded);
        doReturn(CompletableFuture.failedFuture(fenced)).when(closing).deleteForcefully();
        doReturn(close).when(closing).getCloseFuture();
        String bundle = bundleOf(topicName);
        ServiceUnitStateChannelImpl channel = (ServiceUnitStateChannelImpl) ServiceUnitStateChannelImpl.get(pulsar);
        ServiceUnitStateTableView view = channel.getTableView();
        // Stubbed before the channel gets it: other threads call the channel's view.
        ServiceUnitStateTableView failingView = spy(view);
        doReturn(CompletableFuture.failedFuture(new TimeoutException("injected")))
                .when(failingView).getLatestAsync(eq(bundle), any());
        channel.setTableView(failingView);
        topics.put(topic, CompletableFuture.completedFuture(Optional.of(closing)));
        try {
            CompletableFuture<Throwable> deletionError =
                    pulsar.getBrokerService().deleteTopic(topic, true).handle((ignored, error) -> error);
            assertThat(deletionError).as("the delete, which waits for the close").isNotDone();
            topics.remove(topic);
            close.complete(null);
            assertThat(FutureUtil.unwrapCompletionException(deletionError.get(10, TimeUnit.SECONDS)))
                    .as("the error of the delete").isSameAs(fenced);
            verify(failingView).getLatestAsync(eq(bundle), any());
        } finally {
            topics.remove(topic);
            channel.setTableView(view);
        }
        assertThat(pulsar.getPulsarResources().getTopicResources().persistentTopicExists(topicName)
                .get(10, TimeUnit.SECONDS))
                .as("whether the managed ledger exists after the refused delete").isTrue();
        pulsar.getBrokerService().deleteTopic(topic, true).get(30, TimeUnit.SECONDS);
    }

    @DataProvider
    public Object[][] withSubscription() {
        return new Object[][] {{false}, {true}};
    }

    /** A fenced managed ledger can mean that another broker has opened it: the topic is still loaded here. */
    @Test(dataProvider = "withSubscription", timeOut = 60_000)
    public void testDeleteOfTopicWithFencedLedgerChecksOwnership(boolean withSubscription) throws Exception {
        String topic = "persistent://public/default/delete-fenced-" + UUID.randomUUID();
        TopicName topicName = TopicName.get(topic);
        admin.topics().createNonPartitionedTopic(topic);
        if (withSubscription) {
            admin.topics().createSubscription(topic, "sub", MessageId.earliest);
        }
        PersistentTopic loaded = (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic)
                .get(10, TimeUnit.SECONDS).orElseThrow();
        ((ManagedLedgerImpl) loaded.getManagedLedger()).setFenced();
        String bundle = pulsar.getNamespaceService().getBundle(topicName).toString();
        ServiceUnitStateChannelImpl channel = (ServiceUnitStateChannelImpl) ServiceUnitStateChannelImpl.get(pulsar);
        ServiceUnitStateTableView view = channel.getTableView();
        ServiceUnitStateTableView viewAfterTransfer = spy(view);
        doReturn(new ServiceUnitStateData(Owned, ANOTHER_BROKER, pulsar.getBrokerId(), 2))
                .when(viewAfterTransfer).get(bundle);
        channel.setTableView(viewAfterTransfer);
        try {
            assertThat(pulsar.getBrokerService().deleteTopic(topic, true)).failsWithin(Duration.ofSeconds(30))
                    .withThrowableOfType(ExecutionException.class);
        } finally {
            channel.setTableView(view);
        }
        assertThat(pulsar.getPulsarResources().getTopicResources().persistentTopicExists(topicName)
                .get(10, TimeUnit.SECONDS))
                .as("whether the managed ledger exists after the refused delete").isTrue();
        assertThat(pulsar.getLocalMetadataStore()
                .exists("/managed-ledgers/" + topicName.getPersistenceNamingEncoding() + "/sub")
                .get(10, TimeUnit.SECONDS))
                .as("whether the cursor exists after the refused delete").isEqualTo(withSubscription);

        pulsar.getBrokerService().deleteTopic(topic, true).get(30, TimeUnit.SECONDS);
        assertThat(pulsar.getPulsarResources().getTopicResources().persistentTopicExists(topicName)
                .get(10, TimeUnit.SECONDS))
                .as("whether the managed ledger exists after the delete on the owner").isFalse();
    }

    /**
     * The load manager's internal topics belong to the channel owner. A heartbeat namespace belongs to the broker it
     * is named after, and so does an SLA monitor namespace while that broker is active. The view's entry for the
     * bundle does not count for them, so the view says the opposite here.
     *
     * <p>The one broker of the test is the channel owner, so no broker here is refused an internal topic.
     */
    @Test(timeOut = 60_000)
    public void testOwnershipOfInternalTopicsAndPinnedNamespacesForDeletion() throws Exception {
        ServiceUnitStateChannelImpl channel = (ServiceUnitStateChannelImpl) ServiceUnitStateChannelImpl.get(pulsar);
        String brokerId = pulsar.getBrokerId();
        ServiceConfiguration config = pulsar.getConfiguration();
        TopicName internalTopic = TopicName.get(ServiceUnitStateTableViewImpl.TOPIC);
        TopicName ownHeartbeatTopic = topicIn(NamespaceService.getHeartbeatNamespace(brokerId, config));
        TopicName ownSlaMonitorTopic = topicIn(NamespaceService.getSLAMonitorNamespace(brokerId, config));
        TopicName otherHeartbeatTopic = topicIn(NamespaceService.getHeartbeatNamespace(ANOTHER_BROKER, config));
        TopicName inactiveSlaMonitorTopic = topicIn(NamespaceService.getSLAMonitorNamespace(ANOTHER_BROKER, config));
        TopicName inactiveSlaMonitorTopic2 = topicIn(NamespaceService.getSLAMonitorNamespace(THIRD_BROKER, config));
        // The only broker is the channel owner.
        Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(channel.getChannelOwnerAsync()).as("the channel owner")
                        .succeedsWithin(Duration.ofSeconds(10)).isEqualTo(Optional.of(brokerId)));

        // Read before the stubbing starts: the broker of the test is a Mockito spy too.
        String internalBundle = bundleOf(internalTopic);
        String ownHeartbeatBundle = bundleOf(ownHeartbeatTopic);
        String ownSlaMonitorBundle = bundleOf(ownSlaMonitorTopic);
        String otherHeartbeatBundle = bundleOf(otherHeartbeatTopic);
        String inactiveSlaMonitorBundle = bundleOf(inactiveSlaMonitorTopic);
        String inactiveSlaMonitorBundle2 = bundleOf(inactiveSlaMonitorTopic2);
        ServiceUnitStateTableView view = channel.getTableView();
        // Stubbed before the channel gets it: other threads call the channel's view.
        ServiceUnitStateTableView oppositeView = spy(view);
        ServiceUnitStateData ownedByAnother = new ServiceUnitStateData(Owned, ANOTHER_BROKER, brokerId, 2);
        ServiceUnitStateData ownedByThis = new ServiceUnitStateData(Owned, brokerId, 2);
        // Other topics of the system namespace can be in the bundle of the internal topic. An owner lookup for a
        // bundle that is Releasing to another broker answers that broker at once. So a lookup from another thread
        // does not wait, and an internal topic that followed its bundle would not be this broker's.
        doReturn(new ServiceUnitStateData(Releasing, ANOTHER_BROKER, brokerId, 2))
                .when(oppositeView).get(internalBundle);
        doReturn(ownedByAnother).when(oppositeView).get(ownHeartbeatBundle);
        doReturn(ownedByAnother).when(oppositeView).get(ownSlaMonitorBundle);
        doReturn(ownedByThis).when(oppositeView).get(otherHeartbeatBundle);
        doReturn(ownedByThis).when(oppositeView).get(inactiveSlaMonitorBundle);
        doReturn(ownedByAnother).when(oppositeView).get(inactiveSlaMonitorBundle2);
        channel.setTableView(oppositeView);
        try {
            assertOwnershipForDeletion(internalTopic, false, true, "an internal topic");
            assertOwnershipForDeletion(ownHeartbeatTopic, false, true, "the broker's heartbeat namespace");
            assertOwnershipForDeletion(ownSlaMonitorTopic, false, true, "the broker's SLA monitor namespace");
            assertOwnershipForDeletion(otherHeartbeatTopic, true, false, "another broker's heartbeat namespace");
            // No broker is registered under the names, so these two are checked like an ordinary bundle.
            assertOwnershipForDeletion(inactiveSlaMonitorTopic, true, true,
                    "the SLA monitor namespace of a broker that is not active, with the bundle owned in the view");
            assertOwnershipForDeletion(inactiveSlaMonitorTopic2, false, false,
                    "the SLA monitor namespace of a broker that is not active, with the bundle not owned in the view");
        } finally {
            channel.setTableView(view);
        }
    }

    private static TopicName topicIn(NamespaceName namespace) {
        return TopicName.get("persistent", namespace, "topic");
    }

    private String bundleOf(TopicName topic) {
        return pulsar.getNamespaceService().getBundle(topic).toString();
    }

    private void assertOwnershipForDeletion(TopicName topic, boolean ownedInView, boolean owned, String what) {
        NamespaceBundle bundle = pulsar.getNamespaceService().getBundle(topic);
        assertThat(ServiceUnitStateChannelImpl.get(pulsar).isOwnedInLocalView(bundle.toString()))
                .as("whether the channel finds the bundle of %s owned by this broker in its view", what)
                .isEqualTo(ownedInView);
        String description = String.format("whether this broker owns %s, for a delete", what);
        assertThat(ExtensibleLoadManagerImpl.get(pulsar).checkOwnershipForDeletionAsync(topic, bundle))
                .as(description).succeedsWithin(Duration.ofSeconds(10)).as(description).isEqualTo(owned);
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
