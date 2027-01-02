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
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.testng.AssertJUnit.assertEquals;
import static org.testng.AssertJUnit.assertFalse;
import static org.testng.AssertJUnit.assertNotNull;
import static org.testng.AssertJUnit.assertNull;
import static org.testng.AssertJUnit.assertSame;
import static org.testng.AssertJUnit.assertTrue;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.systopic.NamespaceEventsSystemTopicFactory;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.events.ActionType;
import org.apache.pulsar.common.events.EventType;
import org.apache.pulsar.common.events.PulsarEvent;
import org.apache.pulsar.common.events.TopicPoliciesEvent;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.utils.TestLogAppender;
import org.assertj.core.api.Assertions;
import org.awaitility.Awaitility;
import org.jspecify.annotations.Nullable;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
@CustomLog
public class SystemTopicBasedTopicPoliciesServiceTest extends MockedPulsarServiceBaseTest {

    private static final String NAMESPACE1 = "system-topic/namespace-1";
    private static final String NAMESPACE2 = "system-topic/namespace-2";
    private static final String NAMESPACE3 = "system-topic/namespace-3";

    private static final String NAMESPACE4 = "system-topic/namespace-4";

    private static final String NAMESPACE5 = "system-topic/namespace-5";

    private static final TopicName TOPIC1 = TopicName.get("persistent", NamespaceName.get(NAMESPACE1), "topic-1");
    private static final TopicName TOPIC2 = TopicName.get("persistent", NamespaceName.get(NAMESPACE1), "topic-2");
    private static final TopicName TOPIC3 = TopicName.get("persistent", NamespaceName.get(NAMESPACE2), "topic-1");
    private static final TopicName TOPIC4 = TopicName.get("persistent", NamespaceName.get(NAMESPACE2), "topic-2");
    private static final TopicName TOPIC5 = TopicName.get("persistent", NamespaceName.get(NAMESPACE3), "topic-1");
    private static final TopicName TOPIC6 = TopicName.get("persistent", NamespaceName.get(NAMESPACE3), "topic-2");

    private SystemTopicBasedTopicPoliciesService systemTopicBasedTopicPoliciesService;

    @BeforeMethod(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        prepareData();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testConcurrentlyRegisterUnregisterListeners() throws ExecutionException, InterruptedException {
        TopicName topicName = TopicName.get("test");
        class TopicPolicyListenerImpl implements TopicPolicyListener {

            @Override
            public void onUpdate(TopicPolicies data) {
                //no op.
            }
        }

        CompletableFuture<Void> f = CompletableFuture.completedFuture(null).thenRunAsync(() -> {
            for (int i = 0; i < 100; i++) {
                TopicPolicyListener listener = new TopicPolicyListenerImpl();
                systemTopicBasedTopicPoliciesService.registerListenerAsync(topicName, listener);
                Assert.assertNotNull(systemTopicBasedTopicPoliciesService.listeners.get(topicName));
                Assert.assertTrue(systemTopicBasedTopicPoliciesService.listeners.get(topicName).size() >= 1);
                systemTopicBasedTopicPoliciesService.unregisterListener(topicName, listener);
            }
        });

        for (int i = 0; i < 100; i++) {
            TopicPolicyListener listener = new TopicPolicyListenerImpl();
            systemTopicBasedTopicPoliciesService.registerListenerAsync(topicName, listener);
            Assert.assertNotNull(systemTopicBasedTopicPoliciesService.listeners.get(topicName));
            Assert.assertTrue(systemTopicBasedTopicPoliciesService.listeners.get(topicName).size() >= 1);
            systemTopicBasedTopicPoliciesService.unregisterListener(topicName, listener);
        }

        f.get();
        //Some system topics will be added to the listeners. Just check if it contains topicName.
        Assert.assertFalse(systemTopicBasedTopicPoliciesService.listeners.containsKey(topicName));
    }

    @Test
    public void testListenerNotificationRunsOffSharedReaderThread() throws Exception {
        // Regression test for #26037: topic-policy listener callbacks must not run on the single,
        // process-wide shared "broker-client-shared-internal-executor" reader thread. A slow or blocking
        // onUpdate there serializes — and can stall — topic-policy loading for every namespace. The
        // notification must instead be dispatched to the per-topic ordered executor ("broker-topic-workers").

        // Initialize the policy cache and start the change-events reader for the namespace.
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC1, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(10)).get();
        Awaitility.await().untilAsserted(() -> Assert.assertTrue(systemTopicBasedTopicPoliciesService
                .getPoliciesCacheInit(TOPIC1.getNamespaceObject()).isDone()));

        // Register a listener that records the thread its onUpdate runs on.
        CompletableFuture<String> onUpdateThreadName = new CompletableFuture<>();
        TopicPolicyListener listener = data -> onUpdateThreadName.complete(Thread.currentThread().getName());
        systemTopicBasedTopicPoliciesService.registerListenerAsync(TOPIC1, listener).get();

        // A live policy update flows through readMorePoliciesAsync -> notifyListener -> listener.onUpdate.
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC1, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(20)).get();

        String threadName = onUpdateThreadName.get(30, TimeUnit.SECONDS);
        assertFalse("listener.onUpdate must not run on the shared broker-client reader thread, but ran on: "
                        + threadName,
                threadName.contains("broker-client-shared-internal-executor"));
        assertTrue("listener.onUpdate should run on the per-topic ordered executor, but ran on: " + threadName,
                threadName.contains("broker-topic-workers"));
    }

    @Test
    public void testGetPolicy() throws Exception {

        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC1, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(10)).get();

        // Wait for all topic policies updated.
        Awaitility.await().untilAsserted(() ->
                Assert.assertTrue(systemTopicBasedTopicPoliciesService
                        .getPoliciesCacheInit(TOPIC1.getNamespaceObject()).isDone()));

        // Assert broker is cache all topic policies
        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(TopicPolicyTestUtils.getTopicPolicies(systemTopicBasedTopicPoliciesService, TOPIC1)
                        .getMaxConsumerPerTopic().intValue(), 10));

        // Update policy for TOPIC1
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC1, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(1)).get();

        // Update policy for TOPIC2
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC2, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(2)).get();

        // Update policy for TOPIC3
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC3, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(3)).get();

        // Update policy for TOPIC4
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC4, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(4)).get();

        // Update policy for TOPIC5
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC5, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(5)).get();

        // Update policy for TOPIC6
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC6, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(6)).get();

        Awaitility.await().untilAsserted(() -> {
            TopicPolicies policiesGet1 = TopicPolicyTestUtils.getTopicPolicies(systemTopicBasedTopicPoliciesService,
                    TOPIC1);
            TopicPolicies policiesGet2 = TopicPolicyTestUtils.getTopicPolicies(systemTopicBasedTopicPoliciesService,
                    TOPIC2);
            TopicPolicies policiesGet3 = TopicPolicyTestUtils.getTopicPolicies(systemTopicBasedTopicPoliciesService,
                    TOPIC3);
            TopicPolicies policiesGet4 = TopicPolicyTestUtils.getTopicPolicies(systemTopicBasedTopicPoliciesService,
                    TOPIC4);
            TopicPolicies policiesGet5 = TopicPolicyTestUtils.getTopicPolicies(systemTopicBasedTopicPoliciesService,
                    TOPIC5);
            TopicPolicies policiesGet6 = TopicPolicyTestUtils.getTopicPolicies(systemTopicBasedTopicPoliciesService,
                    TOPIC6);

            Assert.assertEquals(policiesGet1.getMaxConsumerPerTopic(), 1);
            Assert.assertEquals(policiesGet2.getMaxConsumerPerTopic(), 2);
            Assert.assertEquals(policiesGet3.getMaxConsumerPerTopic(), 3);
            Assert.assertEquals(policiesGet4.getMaxConsumerPerTopic(), 4);
            Assert.assertEquals(policiesGet5.getMaxConsumerPerTopic(), 5);
            Assert.assertEquals(policiesGet6.getMaxConsumerPerTopic(), 6);
        });

        // Remove reader cache will remove policies cache
        Assert.assertEquals(systemTopicBasedTopicPoliciesService.getPoliciesCacheSize(), 6);

        // Check reader cache is correct.
        Assert.assertTrue(systemTopicBasedTopicPoliciesService.checkReaderIsCached(
                NamespaceName.get(NAMESPACE1)));
        Assert.assertTrue(systemTopicBasedTopicPoliciesService.checkReaderIsCached(
                NamespaceName.get(NAMESPACE2)));
        Assert.assertTrue(systemTopicBasedTopicPoliciesService.checkReaderIsCached(
                NamespaceName.get(NAMESPACE3)));

        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC1, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(101));
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC2, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(102));
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC2, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(103));
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC1, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(104));
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC2, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(105));
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC1, false, false, topicPolicies ->
                topicPolicies.setMaxConsumerPerTopic(106));

        // reader for NAMESPACE1 will back fill the reader cache
        Awaitility.await().untilAsserted(() -> {
            TopicPolicies policiesGet1 =
                    TopicPolicyTestUtils.getTopicPolicies(systemTopicBasedTopicPoliciesService, TOPIC1);
            TopicPolicies policiesGet2 =
                    TopicPolicyTestUtils.getTopicPolicies(systemTopicBasedTopicPoliciesService, TOPIC2);
            Assert.assertEquals(policiesGet1.getMaxConsumerPerTopic(), 106);
            Assert.assertEquals(policiesGet2.getMaxConsumerPerTopic(), 105);
        });

        // Check reader cache is correct.
        Assert.assertTrue(systemTopicBasedTopicPoliciesService.checkReaderIsCached(
                NamespaceName.get(NAMESPACE2)));
        Assert.assertTrue(systemTopicBasedTopicPoliciesService.checkReaderIsCached(
                NamespaceName.get(NAMESPACE1)));
        Assert.assertTrue(systemTopicBasedTopicPoliciesService.checkReaderIsCached(
                NamespaceName.get(NAMESPACE3)));

        TopicPolicies policies1 = TopicPolicyTestUtils.getTopicPolicies(systemTopicBasedTopicPoliciesService, TOPIC1);
        // Check get without cache
        TopicPolicies policiesGet1 = TopicPolicyTestUtils.getTopicPoliciesBypassCache(
                systemTopicBasedTopicPoliciesService, TOPIC1, false).orElseThrow();
        Assert.assertEquals(policies1, policiesGet1);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testCacheCleanup() throws Exception {
        final String topic = "persistent://" + NAMESPACE1 + "/test" + UUID.randomUUID();
        TopicName topicName = TopicName.get(topic);
        admin.topics().createPartitionedTopic(topic, 3);
        pulsarClient.newProducer().topic(topic).create().close();
        admin.topics().setMaxConsumers(topic, 1000);
        Awaitility.await().untilAsserted(() ->
                assertNotNull(admin.topics().getMaxConsumers(topic)));
        Map<TopicName, TopicPolicies> map = systemTopicBasedTopicPoliciesService.getPoliciesCache();
        Map<TopicName, List<TopicPolicyListener>> listMap =
                systemTopicBasedTopicPoliciesService.getListeners();
        assertNotNull(map.get(topicName));
        assertEquals(map.get(topicName).getMaxConsumerPerTopic().intValue(), 1000);
        assertNotNull(listMap.get(topicName).get(0));

        admin.topics().deletePartitionedTopic(topic, true);
        admin.namespaces().unload(NAMESPACE1);
        assertNull(map.get(topicName));
        assertNull(listMap.get(topicName));
    }

    @Test
    public void testListenerCleanupByPartition() throws Exception {
        final String topic = "persistent://" + NAMESPACE1 + "/test" + UUID.randomUUID();
        TopicName topicName = TopicName.get(topic);
        admin.topics().createPartitionedTopic(topic, 3);
        pulsarClient.newProducer().topic(topic).create().close();

        Map<TopicName, List<TopicPolicyListener>> listMap =
                systemTopicBasedTopicPoliciesService.getListeners();
        Awaitility.await().untilAsserted(() -> {
            // all 3 topic partition have registered the topic policy listeners.
            assertEquals(listMap.get(topicName).size(), 3);
        });

        admin.topics().unload(topicName.getPartition(0).toString());
        assertEquals(listMap.get(topicName).size(), 2);
        admin.topics().unload(topicName.getPartition(1).toString());
        assertEquals(listMap.get(topicName).size(), 1);
        admin.topics().unload(topicName.getPartition(2).toString());
        assertNull(listMap.get(topicName));
    }

    @Test
    public void testPolicyUpdateEventIsAppliedOnlyToTopicsOfItsNamespace() throws Exception {
        SystemTopicBasedTopicPoliciesService service = systemTopicBasedTopicPoliciesService;
        List<TopicPolicies> updates = setPoliciesAndListenToTopicOfNamespace2();
        service.updateTopicPoliciesAsync(TOPIC1, false, false, policies -> policies.setMaxConsumerPerTopic(1))
                .get();

        // Events for a topic of NAMESPACE2 in the __change_events topic of NAMESPACE1, read by its running reader:
        // one with the key of the topic it names, and one with the key of a topic of NAMESPACE1.
        writeEvent(TOPIC1.getNamespaceObject(), TOPIC3.toString(), TOPIC3, ActionType.UPDATE,
                localPoliciesWithMaxConsumers(30));
        writeEvent(TOPIC1.getNamespaceObject(), TOPIC2.toString(), TOPIC3, ActionType.UPDATE,
                localPoliciesWithMaxConsumers(31));
        awaitEventsRead(TOPIC1);

        assertMaxConsumers(TOPIC3, 3);
        Assertions.assertThat(updates).isEmpty();
    }

    @Test
    public void testPolicyDeleteEventIsAppliedOnlyToTopicsOfItsNamespace() throws Exception {
        SystemTopicBasedTopicPoliciesService service = systemTopicBasedTopicPoliciesService;
        List<TopicPolicies> updates = setPoliciesAndListenToTopicOfNamespace2();
        service.updateTopicPoliciesAsync(TOPIC1, false, false, policies -> policies.setMaxConsumerPerTopic(1))
                .get();

        // A deletion keyed by a topic of NAMESPACE2, and a DELETE event in the format written before deletions were
        // written as tombstones, in the __change_events topic of NAMESPACE1.
        writeEvent(TOPIC1.getNamespaceObject(), TOPIC3, ActionType.DELETE, null);
        writeEvent(TOPIC1.getNamespaceObject(), TOPIC3, ActionType.DELETE, localPoliciesWithMaxConsumers(3));
        awaitEventsRead(TOPIC1);
        // The broker writes the deletions of NAMESPACE2 with the writer that this update uses, so any deletion it
        // has written for TOPIC3 is read before this update completes.
        awaitEventsRead(TOPIC4);

        assertMaxConsumers(TOPIC3, 3);
        Assertions.assertThat(updates).isEmpty();
        Assertions.assertThat(TopicPolicyTestUtils.getTopicPoliciesBypassCache(service, TOPIC3, false))
                .hasValueSatisfying(policies -> Assertions.assertThat(policies.getMaxConsumerPerTopic()).isEqualTo(3));
    }

    @Test
    public void testPolicyEventIsAppliedOnlyToTopicsOfItsNamespaceWhenCacheIsInitialized() throws Exception {
        SystemTopicBasedTopicPoliciesService service = systemTopicBasedTopicPoliciesService;
        NamespaceName namespace = TOPIC5.getNamespaceObject();
        TopicName otherTopicOfNamespace2 = TopicName.get("persistent", NamespaceName.get(NAMESPACE2), "topic-3");
        service.prepareInitPoliciesCacheAsync(namespace).get();
        writeEvent(namespace, TOPIC4, ActionType.UPDATE, localPoliciesWithMaxConsumers(40));
        writeEvent(namespace, TOPIC3, ActionType.DELETE, null);
        writeEvent(namespace, otherTopicOfNamespace2, ActionType.DELETE, localPoliciesWithMaxConsumers(6));
        writeEvent(namespace, TOPIC5, ActionType.UPDATE, localPoliciesWithMaxConsumers(5));
        awaitEventsRead(TOPIC6);
        // Set after the running reader of NAMESPACE3 has read the events above, so that the policies are as set
        // whatever that reader did with the events.
        service.updateTopicPoliciesAsync(TOPIC3, false, false, policies -> policies.setMaxConsumerPerTopic(3))
                .get();
        service.updateTopicPoliciesAsync(TOPIC4, false, false, policies -> policies.setMaxConsumerPerTopic(4))
                .get();
        service.updateTopicPoliciesAsync(otherTopicOfNamespace2, false, false,
                policies -> policies.setMaxConsumerPerTopic(6)).get();
        assertMaxConsumers(TOPIC3, 3);
        assertMaxConsumers(TOPIC4, 4);
        assertMaxConsumers(otherTopicOfNamespace2, 6);

        // The events above are read again from the start of the topic when the policies cache of NAMESPACE3 is
        // initialized next.
        CompletableFuture<Void> previousInit = service.getPoliciesCacheInit(namespace);
        assertNotNull(previousInit);
        admin.namespaces().unload(namespace.toString());
        Awaitility.await().until(() -> service.getPoliciesCacheInit(namespace) != previousInit);
        service.prepareInitPoliciesCacheAsync(namespace).get(30, TimeUnit.SECONDS);
        CompletableFuture<Void> init = service.getPoliciesCacheInit(namespace);
        Assertions.assertThat(init).isNotNull().isNotSameAs(previousInit);
        init.get();
        awaitEventsRead(TOPIC4);

        assertMaxConsumers(TOPIC5, 5);
        assertMaxConsumers(TOPIC4, 4);
        assertMaxConsumers(TOPIC3, 3);
        assertMaxConsumers(otherTopicOfNamespace2, 6);
    }

    /**
     * Sets the local policies of {@code TOPIC3}, a topic of NAMESPACE2, and returns the policies that its listener
     * gets from then on.
     */
    private List<TopicPolicies> setPoliciesAndListenToTopicOfNamespace2() throws Exception {
        List<TopicPolicies> updates = new CopyOnWriteArrayList<>();
        systemTopicBasedTopicPoliciesService.registerListenerAsync(TOPIC3, updates::add).get();
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TOPIC3, false, false,
                policies -> policies.setMaxConsumerPerTopic(3)).get();
        Awaitility.await().untilAsserted(() -> Assertions.assertThat(updates).hasSize(1));
        updates.clear();
        return updates;
    }

    /**
     * Waits until the reader of the namespace of {@code topicName} has read the events written before, by updating
     * a policy of {@code topicName} that the tests do not check, which completes once the reader has read the
     * update, and until the listener notifications of {@code TOPIC3} dispatched until then have run.
     */
    private void awaitEventsRead(TopicName topicName) throws Exception {
        systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(topicName, false, false,
                policies -> policies.setMaxProducerPerTopic(100)).get();
        CompletableFuture.runAsync(() -> { },
                pulsar.getBrokerService().getTopicPoliciesNotifyThread(TOPIC3)).get();
    }

    private void assertMaxConsumers(TopicName topicName, int maxConsumers) throws Exception {
        Assertions.assertThat(TopicPolicyTestUtils.getTopicPolicies(systemTopicBasedTopicPoliciesService, topicName))
                .describedAs("local policies of %s", topicName)
                .isNotNull()
                .extracting(TopicPolicies::getMaxConsumerPerTopic)
                .isEqualTo(maxConsumers);
    }

    private static TopicPolicies localPoliciesWithMaxConsumers(int maxConsumers) {
        TopicPolicies policies = new TopicPolicies();
        policies.setIsGlobal(false);
        policies.setMaxConsumerPerTopic(maxConsumers);
        return policies;
    }

    private void writeEvent(NamespaceName namespace, TopicName topicName, ActionType actionType,
                            @Nullable TopicPolicies policies) throws Exception {
        writeEvent(namespace, topicName.toString(), topicName, actionType, policies);
    }

    /**
     * Writes a local policy event for {@code topicName} with the message key {@code key} to the
     * {@code __change_events} topic of {@code namespace}. A {@code DELETE} without policies writes the tombstone of a
     * deletion.
     */
    private void writeEvent(NamespaceName namespace, String key, TopicName topicName, ActionType actionType,
                            @Nullable TopicPolicies policies) throws Exception {
        PulsarEvent event = PulsarEvent.builder()
                .replicateTo(new HashSet<>(Set.of(conf.getClusterName())))
                .actionType(actionType)
                .eventType(EventType.TOPIC_POLICY)
                .topicPoliciesEvent(TopicPoliciesEvent.builder()
                        .domain(topicName.getDomain().toString())
                        .tenant(topicName.getTenant())
                        .namespace(topicName.getNamespaceObject().getLocalName())
                        .topic(topicName.getLocalName())
                        .policies(policies)
                        .build())
                .build();
        @Cleanup
        SystemTopicClient.Writer<PulsarEvent> writer = new NamespaceEventsSystemTopicFactory(pulsar.getClient())
                .createTopicPoliciesSystemTopicClient(namespace).newWriter();
        if (actionType == ActionType.DELETE && policies == null) {
            writer.delete(key, event);
        } else {
            writer.write(key, event);
        }
    }

    private void prepareData() throws PulsarAdminException {
        admin.clusters().createCluster("test", ClusterData.builder()
                .serviceUrl(brokerUrl.toString()).build());
        admin.tenants().createTenant("system-topic",
                new TenantInfoImpl(new HashSet<>(), Set.of("test")));
        admin.namespaces().createNamespace(NAMESPACE1);
        admin.namespaces().createNamespace(NAMESPACE2);
        admin.namespaces().createNamespace(NAMESPACE3);
        admin.lookups().lookupTopic(TOPIC1.toString());
        admin.lookups().lookupTopic(TOPIC2.toString());
        admin.lookups().lookupTopic(TOPIC3.toString());
        admin.lookups().lookupTopic(TOPIC4.toString());
        admin.lookups().lookupTopic(TOPIC5.toString());
        admin.lookups().lookupTopic(TOPIC6.toString());
        systemTopicBasedTopicPoliciesService = (SystemTopicBasedTopicPoliciesService) pulsar.getTopicPoliciesService();
    }

    @Test
    public void testHandleNamespaceBeingDeleted() throws Exception {
        SystemTopicBasedTopicPoliciesService service =
                (SystemTopicBasedTopicPoliciesService) pulsar.getTopicPoliciesService();
        pulsar.getPulsarResources().getNamespaceResources().setPolicies(NamespaceName.get(NAMESPACE1),
                old -> {
                    old.deleted = true;
                    return old;
        });
        service.deleteTopicPoliciesAsync(TOPIC1).get();
    }

    @Test(timeOut = 120_000)
    public void testGetTopicPoliciesWhileNamespaceIsUnloaded() throws Exception {
        // A namespace unload is what drops a namespace's cached topic policies in a broker: the policies are loaded
        // again by a new __change_events reader when the namespace is served again. Reads that run while the
        // namespace is unloaded over and over may fail with a retriable error while it is not served, but they must
        // never answer "no policies" (or other policies) for a topic that has a policy. The exact interleaving of a
        // read with the replacement of the cache is pinned by
        // testGetTopicPoliciesWhenBundleBounceReplacesPolicyCacheGeneration.
        final String topic = "persistent://" + NAMESPACE1 + "/test" + UUID.randomUUID();
        final TopicName topicName = TopicName.get(topic);
        admin.topics().createNonPartitionedTopic(topic);
        admin.topicPolicies().setMaxConsumersPerSubscription(topic, 1);
        final TopicPoliciesService service = pulsar.getTopicPoliciesService();
        Awaitility.await().untilAsserted(() -> Assertions.assertThat(
                TopicPolicyTestUtils.getTopicPolicies(service, topicName)).isNotNull());

        final int unloads = 10;
        final AtomicBoolean unloading = new AtomicBoolean(true);
        // The unloads block, so they don't run on the common pool, which can have a single worker and which the
        // broker also uses
        @Cleanup("shutdownNow")
        final ExecutorService unloadExecutor = Executors.newSingleThreadExecutor();
        final CompletableFuture<Void> unloader = CompletableFuture.runAsync(() -> {
            try {
                for (int i = 0; i < unloads; i++) {
                    admin.namespaces().unload(NAMESPACE1);
                }
            } catch (PulsarAdminException e) {
                throw new CompletionException(e);
            } finally {
                unloading.set(false);
            }
        }, unloadExecutor);
        final List<String> wrongAnswers = new ArrayList<>();
        final List<String> errors = new ArrayList<>();
        int answered = 0;
        while (unloading.get()) {
            try {
                final Optional<TopicPolicies> policies =
                        service.getTopicPoliciesAsync(topicName, TopicPoliciesService.GetType.LOCAL_ONLY)
                                .get(30, TimeUnit.SECONDS);
                if (policies.isEmpty()
                        || !Integer.valueOf(1).equals(policies.get().getMaxConsumersPerSubscription())) {
                    wrongAnswers.add(String.valueOf(policies));
                } else {
                    answered++;
                }
            } catch (ExecutionException e) {
                // Not served at this moment (the namespace is being unloaded); a caller retries.
                errors.add(String.valueOf(e.getCause()));
            }
        }
        unloader.get(60, TimeUnit.SECONDS);

        Assertions.assertThat(wrongAnswers)
                .describedAs("reads answered without the topic's policy while its namespace was unloaded")
                .isEmpty();
        Assertions.assertThat(answered)
                .describedAs("no read was answered while the namespace was unloaded, so the assertion above holds"
                        + " vacuously; errors: %s", errors)
                .isPositive();
        // Served again once the unloads are over.
        Awaitility.await().untilAsserted(() -> Assertions.assertThat(
                TopicPolicyTestUtils.getTopicPolicies(service, topicName).getMaxConsumersPerSubscription())
                .isEqualTo(1));
    }

    @Test
    public void testWriterCache() throws Exception {
        admin.namespaces().createNamespace(NAMESPACE4);
        for (int i = 1; i <= 5; i++) {
            final String topicName = "persistent://" + NAMESPACE4 + "/testWriterCache" + i;
            admin.topics().createNonPartitionedTopic(topicName);
            pulsarClient.newProducer(Schema.STRING).topic(topicName).create().close();
        }
        @Cleanup("shutdown")
        ExecutorService executorService = Executors.newFixedThreadPool(5);
        for (int i = 1; i <= 5; i++) {
            int finalI = i;
            executorService.execute(() -> {
                final String topicName = "persistent://" + NAMESPACE4 + "/testWriterCache" + finalI;
                try {
                    admin.topicPolicies().setMaxConsumers(topicName, 2);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
        }
        SystemTopicBasedTopicPoliciesService service =
                (SystemTopicBasedTopicPoliciesService) pulsar.getTopicPoliciesService();
        Assert.assertNotNull(service.getWriterCaches().synchronous().get(NamespaceName.get(NAMESPACE4)));
        for (int i = 1; i <= 5; i++) {
            final String topicName = "persistent://" + NAMESPACE4 + "/testWriterCache" + i;
            admin.topics().delete(topicName);
        }
        admin.namespaces().deleteNamespace(NAMESPACE4);
        Assert.assertNull(service.getWriterCaches().synchronous().getIfPresent(NamespaceName.get(NAMESPACE4)));
    }

    @Test
    public void testPrepareInitPoliciesCacheAsyncWhenNamespaceBeingDeleted() throws Exception {
        SystemTopicBasedTopicPoliciesService service =
                (SystemTopicBasedTopicPoliciesService) pulsar.getTopicPoliciesService();
        admin.namespaces().createNamespace(NAMESPACE5);

        NamespaceName namespaceName = NamespaceName.get(NAMESPACE5);
        pulsar.getPulsarResources().getNamespaceResources().setPolicies(namespaceName,
                old -> {
                    old.deleted = true;
                    return old;
                });

        assertNull(service.getPoliciesCacheInit(namespaceName));
        service.prepareInitPoliciesCacheAsync(namespaceName).get();
        admin.namespaces().deleteNamespace(NAMESPACE5);
    }

    @Test
    public void testCreateNamespaceEventsSystemTopicFactoryException() throws Exception {
        final String namespace = "system-topic/namespace-6";

        admin.namespaces().createNamespace(namespace);

        TopicName topicName = TopicName.get("persistent", NamespaceName.get(namespace), "topic-1");

        SystemTopicBasedTopicPoliciesService service =
            Mockito.spy((SystemTopicBasedTopicPoliciesService) pulsar.getTopicPoliciesService());

        // inject exception when create NamespaceEventsSystemTopicFactory
        Mockito.doThrow(new RuntimeException("test exception")).when(service)
            .getNamespaceEventsSystemTopicFactory();

        CompletableFuture<Optional<TopicPolicies>> topicPoliciesFuture;
        Optional<TopicPolicies> topicPoliciesOptional;
        try {
            topicPoliciesFuture =
            service.getTopicPoliciesAsync(topicName, TopicPoliciesService.GetType.LOCAL_ONLY);
            topicPoliciesOptional = topicPoliciesFuture.join();
            Assert.fail();
        } catch (Exception e) {
            Assert.assertTrue(e.getCause().getMessage().contains("test exception"));
        }

        Mockito.reset(service);

        service.updateTopicPoliciesAsync(topicName, false, false, topicPolicies ->
            topicPolicies.setMaxConsumerPerTopic(10)).get();

        topicPoliciesFuture =
            service.getTopicPoliciesAsync(topicName, TopicPoliciesService.GetType.LOCAL_ONLY);
        topicPoliciesOptional = topicPoliciesFuture.join();

        Assert.assertNotNull(topicPoliciesOptional);
        Assert.assertTrue(topicPoliciesOptional.isPresent());

        TopicPolicies topicPolicies = topicPoliciesOptional.get();
        Assert.assertNotNull(topicPolicies);
        Assert.assertEquals(topicPolicies.getMaxConsumerPerTopic(), 10);
    }

    @Test
    public void testPrepareInitPoliciesCacheAsyncThrowExceptionAfterCreateReader() throws Exception {
        // catch the log output
        @Cleanup
        TestLogAppender testLogAppender = TestLogAppender.create(log);

        // create namespace-5 and topic
        pulsar.getTopicPoliciesService().close();
        SystemTopicBasedTopicPoliciesService spyService =
                Mockito.spy(new SystemTopicBasedTopicPoliciesService(pulsar));
        FieldUtils.writeField(pulsar, "topicPoliciesService", spyService, true);

        admin.namespaces().createNamespace(NAMESPACE5);
        final String topic = "persistent://" + NAMESPACE5 + "/test" + UUID.randomUUID();
        admin.topics().createPartitionedTopic(topic, 1);

        CompletableFuture<Void> future = spyService.getPoliciesCacheInit(NamespaceName.get(NAMESPACE5));
        Assert.assertNull(future);

        // mock readerCache and new a reader, then put this reader in readerCache.
        // when new reader, would trigger __change_event topic of namespace-5 created
        // and would trigger prepareInitPoliciesCacheAsync()
        ConcurrentHashMap<NamespaceName, CompletableFuture<SystemTopicClient.Reader<PulsarEvent>>>
                spyReaderCaches = new ConcurrentHashMap<>();
        CompletableFuture<SystemTopicClient.Reader<PulsarEvent>> readerCompletableFuture =
                spyService.createSystemTopicClient(NamespaceName.get(NAMESPACE5));
        spyReaderCaches.put(NamespaceName.get(NAMESPACE5), readerCompletableFuture);
        FieldUtils.writeDeclaredField(spyService, "readerCaches", spyReaderCaches, true);

        // set topic policy. create producer for __change_event topic
        admin.topicPolicies().setMaxConsumersPerSubscription(topic, 1);
        future = spyService.getPoliciesCacheInit(NamespaceName.get(NAMESPACE5));
        Assert.assertNotNull(future);

        // trigger close reader of __change_event directly, simulate that reader
        // is closed for some reason, such as topic unload or broker restart.
        // since prepareInitPoliciesCacheAsync() has been executed, it would go into readMorePoliciesAsync(),
        // throw exception, output "Closing the topic policies reader for" and do cleanPoliciesCacheInitMap()
        SystemTopicClient.Reader<PulsarEvent> reader = readerCompletableFuture.get();
        reader.close();
        log.info("successfully close spy reader");
        Awaitility.await().untilAsserted(() -> {
            boolean logFound = testLogAppender.getEvents().stream().anyMatch(logEvent ->
                    logEvent.getMessage().toString().contains("Closing the topic policies reader for"));
            assertTrue(logFound);
        });

        // The reader.close() above drives readMorePoliciesAsync() into cleanPoliciesCacheInitMap(), which logs
        // "Closing the topic policies reader for" and removes the namespace from policyCacheInitMap and readerCaches.
        // Now exercise a follow-up prepareInitPoliciesCacheAsync() that reuses a closed reader and must fail in
        // initPolicesCache(). Two timing hazards made this flaky (#25081), so both are pinned deterministically:
        //  1) A real closed reader's hasMoreEventsAsync() (Reader.hasMessageAvailableAsync()) can answer from cached
        //     state instead of failing with AlreadyClosedException, in which case initPolicesCache() reaches the end
        //     of the topic and completes successfully and the expected exception never happens. Use a spy whose
        //     hasMoreEventsAsync() always fails with AlreadyClosedException.
        //  2) A background topic load can re-run prepareInitPoliciesCacheAsync() for the namespace and leave a
        //     completed init future behind; the next call would then short-circuit through the existing-future
        //     branch and never re-initialize. Drop any init future right before the call so it re-initializes, and
        //     stub createSystemTopicClient() so every reader created for this namespace is the failing spy — then
        //     whichever initialization wins the race fails in the same (asserted) way.
        SystemTopicClient.Reader<PulsarEvent> closedReader = Mockito.spy(reader);
        Mockito.doReturn(CompletableFuture.failedFuture(
                        new PulsarClientException.AlreadyClosedException("Reader is already closed")))
                .when(closedReader).hasMoreEventsAsync();
        Mockito.doReturn(CompletableFuture.completedFuture(closedReader))
                .when(spyService).createSystemTopicClient(NamespaceName.get(NAMESPACE5));
        spyReaderCaches.put(NamespaceName.get(NAMESPACE5), CompletableFuture.completedFuture(closedReader));
        FieldUtils.writeDeclaredField(spyService, "readerCaches", spyReaderCaches, true);
        spyService.policyCacheInitMap.remove(NamespaceName.get(NAMESPACE5));

        CompletableFuture<Boolean> prepareFuture = new CompletableFuture<>();
        try {
            prepareFuture = spyService.prepareInitPoliciesCacheAsync(NamespaceName.get(NAMESPACE5));
            prepareFuture.get();
            Assert.fail();
        } catch (Exception e) {
            // that is ok
        }

        // since prepareInitPoliciesCacheAsync() throw exception when initPolicesCache(),
        // would clean readerCache and policyCacheInitMap.
        Assert.assertTrue(prepareFuture.isCompletedExceptionally());
        Awaitility.await().untilAsserted(() -> {
            CompletableFuture<Void> future1 = spyService.getPoliciesCacheInit(NamespaceName.get(NAMESPACE5));
            Assert.assertNull(future1);
            CompletableFuture<SystemTopicClient.Reader<PulsarEvent>> readerCompletableFuture1 =
                    spyReaderCaches.get(NamespaceName.get(NAMESPACE5));
            Assert.assertNull(readerCompletableFuture1);
        });

        // Cleanup must run exactly once per trigger and not repeat recursively (in older code it ran 3 times).
        // Two failures are triggered here, and both tear down through the identity-guarded cleanupFailedPolicyCacheInit
        // (2x): the reader.close() above drives readMorePoliciesAsync's AlreadyClosed branch into it, and the second
        // prepareInitPoliciesCacheAsync fails in initPolicesCache and is torn down by it as well. The namespace-keyed
        // cleanPoliciesCacheInitMap must not be reached from the reader-close path, otherwise a superseded reader could
        // clobber a newer generation's init future.
        boolean logFound = testLogAppender.getEvents().stream().anyMatch(logEvent ->
                logEvent.getMessage().toString().contains("Failed to create reader on __change_events topic"));
        assertFalse(logFound);
        boolean logFound2 = testLogAppender.getEvents().stream().anyMatch(logEvent ->
                logEvent.getMessage().toString().contains("Failed to check the move events for the system topic"));
        assertTrue(logFound2);
        verify(spyService, times(0)).cleanPoliciesCacheInitMap(any());
        verify(spyService, times(2)).cleanupFailedPolicyCacheInit(any(), any());

        // make sure not occur Recursive update
        boolean logFound3 = testLogAppender.getEvents().stream().anyMatch(logEvent ->
                logEvent.getMessage().toString().contains("Recursive update"));
        assertFalse(logFound3);
    }

    @Test
    public void testPrepareInitPoliciesCacheAsyncThrowExceptionInCreateReader() throws Exception {
        // catch the log output
        @Cleanup
        TestLogAppender testLogAppender = TestLogAppender.create(log);

        // create namespace-5 and topic
        pulsar.getTopicPoliciesService().close();
        SystemTopicBasedTopicPoliciesService spyService =
                Mockito.spy(new SystemTopicBasedTopicPoliciesService(pulsar));
        FieldUtils.writeField(pulsar, "topicPoliciesService", spyService, true);

        admin.namespaces().createNamespace(NAMESPACE5);
        final String topic = "persistent://" + NAMESPACE5 + "/test" + UUID.randomUUID();
        admin.topics().createPartitionedTopic(topic, 1);

        CompletableFuture<Void> future = spyService.getPoliciesCacheInit(NamespaceName.get(NAMESPACE5));
        Assert.assertNull(future);

        // mock readerCache and put a failed readerCreateFuture in readerCache.
        // simulate that when trigger prepareInitPoliciesCacheAsync(),
        // it would use this failed readerFuture and go into corresponding logic
        ConcurrentHashMap<NamespaceName, CompletableFuture<SystemTopicClient.Reader<PulsarEvent>>>
                spyReaderCaches = new ConcurrentHashMap<>();
        CompletableFuture<SystemTopicClient.Reader<PulsarEvent>> readerCompletableFuture = new CompletableFuture<>();
        readerCompletableFuture.completeExceptionally(new Exception("create reader fail"));
        spyReaderCaches.put(NamespaceName.get(NAMESPACE5), readerCompletableFuture);
        FieldUtils.writeDeclaredField(spyService, "readerCaches", spyReaderCaches, true);

        // trigger prepareInitPoliciesCacheAsync()
        CompletableFuture<Boolean> prepareFuture = new CompletableFuture<>();
        try {
            prepareFuture = spyService.prepareInitPoliciesCacheAsync(NamespaceName.get(NAMESPACE5));
            prepareFuture.get();
            Assert.fail();
        } catch (Exception e) {
            // that is ok
        }

        // since prepareInitPoliciesCacheAsync() throw exception when createReader,
        // would clean readerCache and policyCacheInitMap.
        Assert.assertTrue(prepareFuture.isCompletedExceptionally());
        Awaitility.await().untilAsserted(() -> {
            CompletableFuture<Void> future1 = spyService.getPoliciesCacheInit(NamespaceName.get(NAMESPACE5));
            Assert.assertNull(future1);
            CompletableFuture<SystemTopicClient.Reader<PulsarEvent>> readerCompletableFuture1 =
                    spyReaderCaches.get(NamespaceName.get(NAMESPACE5));
            Assert.assertNull(readerCompletableFuture1);
        });

        // Reader creation fails, so the single cleanup runs once via the identity-guarded
        // cleanupFailedPolicyCacheInit (the reader-creation-failure branch no longer goes through
        // cleanPoliciesCacheInitMap), and must not run more than once.
        boolean logFound = testLogAppender.getEvents().stream().anyMatch(logEvent ->
                logEvent.getMessage().toString().contains("Failed to create reader on __change_events topic"));
        assertTrue(logFound);
        boolean logFound2 = testLogAppender.getEvents().stream().anyMatch(logEvent ->
                logEvent.getMessage().toString().contains("Failed to check the move events for the system topic")
                        || logEvent.getMessage().toString().contains("Failed to read event from the system topic"));
        assertFalse(logFound2);
        verify(spyService, times(1)).cleanupFailedPolicyCacheInit(any(), any());
        verify(spyService, times(0)).cleanPoliciesCacheInitMap(any());
    }

    @Test(timeOut = 60_000)
    public void testPrepareInitPoliciesCacheAsyncTimesOutWhenReaderStuck() throws Exception {
        // Bound the policy-cache initialization to a short timeout for the test.
        pulsar.getConfiguration().setTopicPoliciesCacheInitTimeoutSeconds(3);

        pulsar.getTopicPoliciesService().close();
        SystemTopicBasedTopicPoliciesService spyService =
                Mockito.spy(new SystemTopicBasedTopicPoliciesService(pulsar));
        FieldUtils.writeField(pulsar, "topicPoliciesService", spyService, true);

        admin.namespaces().createNamespace(NAMESPACE5);
        final NamespaceName namespace = NamespaceName.get(NAMESPACE5);

        // Create a real __change_events reader, then spy it so that it reports more events but never delivers one —
        // i.e. a reader that reconnected but is stuck (issue #25294). initPolicesCache would otherwise never complete.
        SystemTopicClient.Reader<PulsarEvent> stuckReader = Mockito.spy(spyService.createSystemTopicClient(namespace)
                .get(30, TimeUnit.SECONDS));
        Mockito.doReturn(CompletableFuture.completedFuture(true)).when(stuckReader).hasMoreEventsAsync();
        Mockito.doReturn(new CompletableFuture<Message<PulsarEvent>>()).when(stuckReader).readNextAsync();
        Mockito.doReturn(CompletableFuture.completedFuture(stuckReader))
                .when(spyService).createSystemTopicClient(namespace);

        // Without the timeout the returned future never completes and topic loading for the namespace hangs forever.
        CompletableFuture<Boolean> prepareFuture = spyService.prepareInitPoliciesCacheAsync(namespace);
        try {
            prepareFuture.get(15, TimeUnit.SECONDS);
            Assert.fail("Expected the topic policies cache initialization to time out");
        } catch (ExecutionException e) {
            assertTrue("Expected a TimeoutException cause but got " + e.getCause(),
                    e.getCause() instanceof TimeoutException);
        }

        // The poisoned cache entry must be cleared and the stuck reader closed so a subsequent load can retry with a
        // fresh reader instead of being pinned until the broker restarts.
        Awaitility.await().untilAsserted(() -> assertNull(spyService.getPoliciesCacheInit(namespace)));
        Mockito.verify(stuckReader, Mockito.atLeastOnce()).closeAsync();
    }

    @Test(timeOut = 60_000)
    public void testFailedInitClosesReaderWhetherOrNotBrokerOwnsBundleOfNamespace() throws Exception {
        final NamespaceName ownedNamespace = NamespaceName.get(NAMESPACE4);
        final NamespaceName unownedNamespace = NamespaceName.get(NAMESPACE5);
        admin.namespaces().createNamespace(NAMESPACE4);
        admin.namespaces().createNamespace(NAMESPACE5);

        // In both namespaces the first read of __change_events fails, and no real reader is created, so only the
        // lookup below can make this broker the owner of a bundle.
        pulsar.getTopicPoliciesService().close();
        SystemTopicBasedTopicPoliciesService spyService =
                Mockito.spy(new SystemTopicBasedTopicPoliciesService(pulsar));
        SystemTopicClient.Reader<PulsarEvent> laggingReader = readerWhoseFirstReadFails(ownedNamespace);
        SystemTopicClient.Reader<PulsarEvent> leakedReader = readerWhoseFirstReadFails(unownedNamespace);
        Mockito.doReturn(CompletableFuture.completedFuture(laggingReader))
                .when(spyService).createSystemTopicClient(ownedNamespace);
        Mockito.doReturn(CompletableFuture.completedFuture(leakedReader))
                .when(spyService).createSystemTopicClient(unownedNamespace);
        pulsar.setTopicPoliciesService(spyService);
        spyService.start(pulsar);

        // The lookup makes this broker the owner of NAMESPACE4's bundle, and loading the bundle initializes the
        // policy cache. The retry that the next topic load makes must get a new reader, which reads the topic from
        // the start: the reader of the failed initialization would continue from its position, and after a
        // reconnect into a newer compaction of the topic it would miss the deletions compacted away meanwhile.
        admin.lookups().lookupTopic("persistent://" + NAMESPACE4 + "/topic");
        Mockito.verify(laggingReader, Mockito.timeout(30_000).atLeastOnce()).hasMoreEventsAsync();
        Awaitility.await().untilAsserted(() -> Assertions.assertThat(spyService.getPoliciesCacheInit(ownedNamespace))
                .describedAs("the failed initialization of %s must not stay registered", ownedNamespace)
                .isNull());
        Awaitility.await().untilAsserted(() -> Assertions.assertThat(spyService.getReaderCaches())
                .describedAs("a broker that serves the namespace must not keep the reader for the retry")
                .doesNotContainKey(ownedNamespace));
        Mockito.verify(laggingReader, Mockito.timeout(30_000).atLeastOnce()).closeAsync();

        // Nothing looked a topic up in NAMESPACE5, so this broker owns none of its bundles, and a policy read
        // reaches it all the same, as it can during a bundle move. No topic load retries the initialization and no
        // bundle unload follows, so nothing but the failure itself can close the reader.
        Assertions.assertThat(spyService.getTopicPoliciesAsync(
                        TopicName.get("persistent://" + NAMESPACE5 + "/topic"),
                        TopicPoliciesService.GetType.LOCAL_ONLY))
                .describedAs("the policy read must report the failed initialization")
                .failsWithin(30, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() -> Assertions.assertThat(spyService.getReaderCaches())
                .describedAs("the reader stays cached and subscribed, and nothing reads from it or closes it until"
                        + " the broker restarts")
                .doesNotContainKey(unownedNamespace));
        Mockito.verify(leakedReader).closeAsync();
    }

    @Test(timeOut = 60_000)
    public void testReaderIsKeptAsLongAsBrokerOwnsBundleOfNamespace() throws Exception {
        final NamespaceName namespace = NamespaceName.get(NAMESPACE4);
        admin.namespaces().createNamespace(NAMESPACE4, 2);
        List<NamespaceBundle> bundles =
                pulsar.getNamespaceService().getNamespaceBundleFactory().getBundles(namespace).getBundles();
        // The service isn't started, so it gets only the bundle events of this test
        @Cleanup
        SystemTopicBasedTopicPoliciesService service =
                Mockito.spy(new SystemTopicBasedTopicPoliciesService(pulsar));
        SystemTopicClient.Reader<PulsarEvent> firstReader = readerOfEmptyTopic(namespace);
        SystemTopicClient.Reader<PulsarEvent> secondReader = readerOfEmptyTopic(namespace);
        Mockito.doReturn(CompletableFuture.completedFuture(firstReader))
                .doReturn(CompletableFuture.completedFuture(secondReader))
                .when(service).createSystemTopicClient(namespace);

        // A bundle that is reported as unloaded twice must not count for the other bundle too
        service.addOwnedNamespaceBundleAsync(bundles.get(0));
        service.addOwnedNamespaceBundleAsync(bundles.get(1));
        Awaitility.await().untilAsserted(() -> Assertions.assertThat(service.getPoliciesCacheInit(namespace))
                .isCompleted());
        service.removeOwnedNamespaceBundleAsync(bundles.get(0));
        service.removeOwnedNamespaceBundleAsync(bundles.get(0));
        Assertions.assertThat(service.getReaderCaches())
                .describedAs("the broker still owns a bundle of the namespace")
                .containsKey(namespace);
        Mockito.verify(firstReader, Mockito.never()).closeAsync();
        service.removeOwnedNamespaceBundleAsync(bundles.get(1));
        Assertions.assertThat(service.getReaderCaches())
                .describedAs("the broker owns no bundle of the namespace")
                .doesNotContainKey(namespace);
        Mockito.verify(firstReader).closeAsync();

        // A bundle that is reported as loaded twice, as after an aborted transfer, is unloaded only once
        service.addOwnedNamespaceBundleAsync(bundles.get(0));
        service.addOwnedNamespaceBundleAsync(bundles.get(0));
        Awaitility.await().untilAsserted(() -> Assertions.assertThat(service.getPoliciesCacheInit(namespace))
                .isCompleted());
        service.removeOwnedNamespaceBundleAsync(bundles.get(0));
        Assertions.assertThat(service.getReaderCaches())
                .describedAs("the broker owns no bundle of the namespace")
                .doesNotContainKey(namespace);
        Mockito.verify(secondReader).closeAsync();
    }

    @SuppressWarnings("unchecked")
    private static SystemTopicClient.Reader<PulsarEvent> readerOfEmptyTopic(NamespaceName namespace) {
        SystemTopicClient<PulsarEvent> systemTopic = Mockito.mock(SystemTopicClient.class);
        Mockito.doReturn(TopicName.get("persistent", namespace, SystemTopicNames.NAMESPACE_EVENTS_LOCAL_NAME))
                .when(systemTopic).getTopicName();
        SystemTopicClient.Reader<PulsarEvent> reader = Mockito.mock(SystemTopicClient.Reader.class);
        Mockito.doReturn(systemTopic).when(reader).getSystemTopic();
        Mockito.doReturn(CompletableFuture.completedFuture(false)).when(reader).hasMoreEventsAsync();
        Mockito.doReturn(new CompletableFuture<>()).when(reader).readNextAsync();
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(reader).closeAsync();
        return reader;
    }

    /** A reader that fails the way a disconnect during {@code getLastMessageId} does: not with AlreadyClosed. */
    @SuppressWarnings("unchecked")
    private static SystemTopicClient.Reader<PulsarEvent> readerWhoseFirstReadFails(NamespaceName namespace) {
        SystemTopicClient<PulsarEvent> systemTopic = Mockito.mock(SystemTopicClient.class);
        Mockito.doReturn(TopicName.get("persistent", namespace, SystemTopicNames.NAMESPACE_EVENTS_LOCAL_NAME))
                .when(systemTopic).getTopicName();
        SystemTopicClient.Reader<PulsarEvent> reader = Mockito.mock(SystemTopicClient.Reader.class);
        Mockito.doReturn(systemTopic).when(reader).getSystemTopic();
        Mockito.doReturn(CompletableFuture.failedFuture(
                        new PulsarClientException("Disconnected while getting the last message id")))
                .when(reader).hasMoreEventsAsync();
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(reader).closeAsync();
        return reader;
    }

    @Test
    public void testCleanPoliciesCacheInitMapCompletesPendingInitFuture() {
        SystemTopicBasedTopicPoliciesService service =
                (SystemTopicBasedTopicPoliciesService) pulsar.getTopicPoliciesService();
        final NamespaceName namespace = NamespaceName.get(NAMESPACE1);

        // Dropping the cached init future (e.g. on a namespace-bundle unload) must complete it so the topic loads
        // awaiting it fail fast and retry, instead of hanging until the broker restarts (issue #25294).
        CompletableFuture<Void> pendingInitFuture = new CompletableFuture<>();
        service.policyCacheInitMap.put(namespace, pendingInitFuture);
        service.cleanPoliciesCacheInitMap(namespace);
        assertTrue(pendingInitFuture.isCompletedExceptionally());
        assertNull(service.getPoliciesCacheInit(namespace));

        // An already-completed init future must not be overwritten/disturbed.
        CompletableFuture<Void> alreadyDone = CompletableFuture.completedFuture(null);
        service.policyCacheInitMap.put(namespace, alreadyDone);
        service.cleanPoliciesCacheInitMap(namespace);
        assertFalse(alreadyDone.isCompletedExceptionally());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testCleanupFailedPolicyCacheInitIsIdentityGuarded() {
        SystemTopicBasedTopicPoliciesService service =
                (SystemTopicBasedTopicPoliciesService) pulsar.getTopicPoliciesService();
        final NamespaceName namespace = NamespaceName.get(NAMESPACE1);

        // A newer init attempt (B) already owns the namespace with a fresh future and reader.
        CompletableFuture<Void> newerInitFuture = new CompletableFuture<>();
        SystemTopicClient.Reader<PulsarEvent> newerReader = Mockito.mock(SystemTopicClient.Reader.class);
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(newerReader).closeAsync();
        service.policyCacheInitMap.put(namespace, newerInitFuture);
        service.getReaderCaches().put(namespace, CompletableFuture.completedFuture(newerReader));
        final TopicName cachedTopic = TopicName.get("persistent", namespace, "identity-guarded-cleanup");
        service.policiesCache.put(cachedTopic, new TopicPolicies());

        // A stale init attempt (A) whose reader was already torn down (e.g. by the timeout cleanup) fires its failure
        // callback late. Cleaning it up by identity must be a no-op: it must not clobber B's future, close B's reader
        // or drop the policies B's reader has cached (issue #25294 follow-up).
        CompletableFuture<Void> staleInitFuture = new CompletableFuture<>();
        service.cleanupFailedPolicyCacheInit(namespace, staleInitFuture);
        assertSame(newerInitFuture, service.getPoliciesCacheInit(namespace));
        assertFalse(newerInitFuture.isDone());
        assertNotNull(service.getReaderCaches().get(namespace));
        Mockito.verify(newerReader, Mockito.never()).closeAsync();
        Assertions.assertThat(service.policiesCache)
                .describedAs("a stale cleanup must not drop the policies the newer attempt's reader has cached")
                .containsKey(cachedTopic);

        // Cleaning up the owning attempt does drop its future and close its reader.
        service.cleanupFailedPolicyCacheInit(namespace, newerInitFuture);
        assertNull(service.getPoliciesCacheInit(namespace));
        assertTrue(newerInitFuture.isCompletedExceptionally());
        assertNull(service.getReaderCaches().get(namespace));
        Mockito.verify(newerReader, Mockito.times(1)).closeAsync();
        Assertions.assertThat(service.policiesCache)
                .describedAs("the cleanup of the owning attempt must drop the policies its reader has cached")
                .doesNotContainKey(cachedTopic);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testClosedSupersededReaderDoesNotAbortReloadedInit() throws Exception {
        // Reproduces the race behind the flaky AdminApi2Test.testGetInternalStatsWithProperties: a namespace unload
        // closes the __change_events reader while a reload (e.g. getTopic right after unload) installs a fresh reader
        // and init future for the same namespace. The old reader's close only surfaces later, on the pulsar-client
        // executor, as an AlreadyClosedException in readMorePoliciesAsync. That late cleanup must NOT clobber the newer
        // generation and abort its init future ("...aborted because the cached state was cleared"), which would fail
        // the reloading topic load.
        @Cleanup
        TestLogAppender testLogAppender = TestLogAppender.create(log);

        pulsar.getTopicPoliciesService().close();
        SystemTopicBasedTopicPoliciesService spyService =
                Mockito.spy(new SystemTopicBasedTopicPoliciesService(pulsar));
        FieldUtils.writeField(pulsar, "topicPoliciesService", spyService, true);

        final NamespaceName namespace = NamespaceName.get(NAMESPACE5);
        admin.namespaces().createNamespace(NAMESPACE5);

        // A real reader, spied so its background read loop is fully controllable: it reports "no more events" so the
        // initialization completes and readMorePoliciesAsync starts, then parks on a read future we complete by hand.
        SystemTopicClient.Reader<PulsarEvent> oldReader =
                Mockito.spy(spyService.createSystemTopicClient(namespace).get(30, TimeUnit.SECONDS));
        CompletableFuture<Message<PulsarEvent>> parkedRead = new CompletableFuture<>();
        Mockito.doReturn(CompletableFuture.completedFuture(false)).when(oldReader).hasMoreEventsAsync();
        Mockito.doReturn(parkedRead).when(oldReader).readNextAsync();
        Mockito.doReturn(CompletableFuture.completedFuture(oldReader))
                .when(spyService).createSystemTopicClient(namespace);
        spyService.getReaderCaches().put(namespace, CompletableFuture.completedFuture(oldReader));

        // Drive initialization: readMorePoliciesAsync(oldReader, <old init future>) is now looping, parked on
        // parkedRead, having registered its whenComplete callback.
        assertTrue(spyService.prepareInitPoliciesCacheAsync(namespace).get(30, TimeUnit.SECONDS));
        Mockito.verify(oldReader, Mockito.atLeastOnce()).readNextAsync();

        // Simulate the concurrent unload+reload having already replaced the generation: a fresh reader and a fresh,
        // still-pending init future that a reloading topic is awaiting.
        SystemTopicClient.Reader<PulsarEvent> reloadReader = Mockito.mock(SystemTopicClient.Reader.class);
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(reloadReader).closeAsync();
        CompletableFuture<SystemTopicClient.Reader<PulsarEvent>> reloadReaderFuture =
                CompletableFuture.completedFuture(reloadReader);
        CompletableFuture<Void> reloadInitFuture = new CompletableFuture<>();
        spyService.getReaderCaches().put(namespace, reloadReaderFuture);
        spyService.policyCacheInitMap.put(namespace, reloadInitFuture);

        // The old reader finally observes it was closed; this runs readMorePoliciesAsync's AlreadyClosed cleanup
        // synchronously on this thread.
        parkedRead.completeExceptionally(new PulsarClientException.AlreadyClosedException("reader is already closed"));

        // The cleanup ran (it logged), but being identity-guarded on the init future it left the newer generation
        // untouched. Before the fix it cleared readerCaches/policyCacheInitMap by namespace key and aborted the reload.
        assertTrue(testLogAppender.getEvents().stream().anyMatch(e ->
                e.getMessage().toString().contains("Closing the topic policies reader for")));
        assertFalse("the reload's init future must not be aborted by the superseded reader's late close",
                reloadInitFuture.isCompletedExceptionally());
        assertFalse(reloadInitFuture.isDone());
        assertSame("the reload's reader must remain cached", reloadReaderFuture,
                spyService.getReaderCaches().get(namespace));
        assertSame(reloadInitFuture, spyService.getPoliciesCacheInit(namespace));
        Mockito.verify(reloadReader, Mockito.never()).closeAsync();
    }

    @Test
    public void testReplayTopicPolicyListenersNotifiesOnlyNamespaceScopedLocalAndGlobalPolicies() throws Exception {
        SystemTopicBasedTopicPoliciesService service =
                (SystemTopicBasedTopicPoliciesService) pulsar.getTopicPoliciesService();
        final NamespaceName namespaceA = NamespaceName.get(NAMESPACE1);
        final NamespaceName namespaceB = NamespaceName.get(NAMESPACE2);
        final TopicName localTopicA = TopicName.get("persistent", namespaceA, "replay-local-a");
        final TopicName globalTopicA = TopicName.get("persistent", namespaceA, "replay-global-a");
        final TopicName topicB = TopicName.get("persistent", namespaceB, "replay-b");

        // Seed the caches: namespace A has one topic with a cached local policy and another with a cached global
        // policy; namespace B has a topic with a cached local policy that must not be replayed for namespace A.
        service.policiesCache.put(localTopicA, TopicPolicies.builder().isGlobal(false).build());
        service.globalPoliciesCache.put(globalTopicA, TopicPolicies.builder().isGlobal(true).build());
        service.policiesCache.put(topicB, TopicPolicies.builder().isGlobal(false).build());

        final Map<TopicName, List<TopicPolicies>> received = new ConcurrentHashMap<>();
        for (TopicName topicName : List.of(localTopicA, globalTopicA, topicB)) {
            final List<TopicPolicies> updates = new CopyOnWriteArrayList<>();
            received.put(topicName, updates);
            service.registerListenerAsync(topicName, updates::add).get();
        }

        service.replayTopicPolicyListeners(namespaceA).get(30, TimeUnit.SECONDS);

        // Only namespace A's topics are notified, once each, and both the local and the global cache are replayed.
        Assertions.assertThat(received.get(localTopicA)).hasSize(1);
        Assertions.assertThat(received.get(globalTopicA)).hasSize(1);
        // Namespace B is left untouched. The pre-fix code iterated the whole cache and replayed every namespace.
        Assertions.assertThat(received.get(topicB)).isEmpty();
    }

    @Test
    public void testTopicPolicyListenerReplayDisabledByDefault() {
        Assertions.assertThat(new ServiceConfiguration().isTopicPolicyListenerReplayEnabled()).isFalse();
    }

    @Test
    public void testChangeEventsTopicPolicyLoadDoesNotRecurse() throws Exception {
        SystemTopicBasedTopicPoliciesService service =
                (SystemTopicBasedTopicPoliciesService) pulsar.getTopicPoliciesService();
        final String namespaceStr = "system-topic/change-events-recursion";
        admin.namespaces().createNamespace(namespaceStr);
        final NamespaceName namespace = NamespaceName.get(namespaceStr);
        final TopicName changeEvents =
                TopicName.get("persistent", namespace, SystemTopicNames.NAMESPACE_EVENTS_LOCAL_NAME);

        // The __change_events system topic must not load topic-level policies: that would create a policy-cache
        // reader on __change_events while __change_events is still loading -- a recursive, deadlocking dependency.
        // isSelf() guards getTopicPoliciesAsync so it returns empty for the __change_events topic without ever
        // creating a reader. AbstractTopic#initTopicPolicy (now called for persistent AND non-persistent topics)
        // relies on this short-circuit when a __change_events topic itself is loaded.
        Assertions.assertThat(service.getTopicPoliciesAsync(changeEvents, TopicPoliciesService.GetType.LOCAL_ONLY)
                .get(30, TimeUnit.SECONDS)).isEmpty();
        Assertions.assertThat(service.getTopicPoliciesAsync(changeEvents, TopicPoliciesService.GetType.GLOBAL_ONLY)
                .get(30, TimeUnit.SECONDS)).isEmpty();
        // No policy-cache reader was created as a side effect, which is what would recurse.
        Assertions.assertThat(service.getReaderCaches()).doesNotContainKey(namespace);
    }

    @Test(timeOut = 120_000)
    public void testGetTopicPoliciesWhenBundleBounceReplacesPolicyCacheGeneration() throws Exception {
        // getTopicPoliciesAsync awaits prepareInitPoliciesCacheAsync (which really does wait for the namespace's
        // __change_events reader to drain), then hops threads and re-derives that guarantee from policyCacheInitMap.
        // A namespace-bundle bounce landing inside the hop wipes the cached policies and installs a new, still-loading
        // generation, so the re-derivation must not accept the mere presence of an init future: the read has to retry
        // instead of serving the wiped cache of a generation nobody awaited.
        //
        // The fixture makes that interleaving exact rather than likely: the read is held until the replacement
        // generation is installed with its reader gated -- the wipe closed the old reader and the new one has read
        // nothing, so the caches hold nothing for the namespace -- and the gate is released only once the read has
        // been observed to retry or to answer. Neither the outcome nor the counters below therefore depend on how
        // fast that reader is.
        pulsar.getTopicPoliciesService().close();
        StaleCacheGenerationInjectingTopicPoliciesService injectingService =
                new StaleCacheGenerationInjectingTopicPoliciesService(pulsar);
        pulsar.setTopicPoliciesService(injectingService);
        // Unlike the spies installed elsewhere in this class, the replacement has to receive the bundle-ownership
        // callbacks the production service receives, so it is started as PulsarService starts the original.
        injectingService.start(pulsar);

        admin.namespaces().createNamespace(NAMESPACE5);
        final NamespaceName namespace = NamespaceName.get(NAMESPACE5);
        final TopicName topicName = TopicName.get("persistent://" + NAMESPACE5 + "/test" + UUID.randomUUID());
        admin.topics().createNonPartitionedTopic(topicName.toString());
        admin.topicPolicies().setMaxConsumersPerSubscription(topicName.toString(), 1);

        // The stale read is only reachable for a caller that awaited a COMPLETE generation, so let generation 1
        // finish loading the policy before arming.
        injectingService.awaitGenerationLoaded(namespace, topicName);

        // The budget is capped so a broker that retries out of the stale read converges: each retry opens at most one
        // further window, and once the budget is gone no further window opens.
        injectingService.arm(namespace, 4);
        final Optional<TopicPolicies> policies;
        try {
            policies = injectingService.getTopicPoliciesAsync(topicName, TopicPoliciesService.GetType.LOCAL_ONLY)
                    .get(60, TimeUnit.SECONDS);
        } finally {
            injectingService.disarm();
        }

        Assertions.assertThat(injectingService.staleWindowCount())
                .describedAs("no stale-read window was opened, so the read never ran in the interleaving under test"
                        + " and the assertions below would hold vacuously")
                .isPositive();
        Assertions.assertThat(policies)
                .describedAs("getTopicPoliciesAsync returned Optional.empty() for a topic that has a policy: a"
                        + " namespace-bundle bounce replaced the namespace's policy-cache generation while the read"
                        + " was hopping threads, and the read served the wiped cache of the new, still-loading"
                        + " generation instead of retrying")
                .isPresent();
        Assertions.assertThat(policies.get().getMaxConsumersPerSubscription())
                .describedAs("the policy returned by the read is not the one that was set on the topic")
                .isEqualTo(1);
        Assertions.assertThat(injectingService.readsServedInsideStaleWindow())
                .describedAs("a read was answered from the cache of a generation that was still loading, which is the"
                        + " defect itself: the wiped cache of a replacement generation nobody awaited")
                .isZero();
        Assertions.assertThat(injectingService.retriesInsideStaleWindow())
                .describedAs("no read inside a stale-read window took the retry branch, so the correct policy above"
                        + " came from somewhere other than the behaviour under test")
                .isPositive();
    }
}
