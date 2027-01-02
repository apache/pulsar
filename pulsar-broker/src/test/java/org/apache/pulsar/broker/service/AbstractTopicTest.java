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
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import java.util.LinkedHashMap;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.qos.AsyncTokenBucket;
import org.apache.pulsar.broker.resources.ClusterResources;
import org.apache.pulsar.broker.resources.LocalPoliciesResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.service.BrokerServiceException.ProducerBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.ProducerFencedException;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicFencedException;
import org.apache.pulsar.common.api.proto.ProducerAccessMode;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.ClusterPoliciesImpl;
import org.apache.pulsar.common.util.FutureUtil;
import org.mockito.verification.VerificationMode;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class AbstractTopicTest {
    private AbstractSubscription subscription;
    private AbstractTopic topic;

    @BeforeMethod
    public void beforeMethod() {
        topic = createMockTopic(new ServiceConfiguration());
        subscription = mock(AbstractSubscription.class);
        final var subscriptions = new ConcurrentHashMap<String, Subscription>();
        subscriptions.put("subscription", subscription);
        when(topic.getSubscriptions()).thenAnswer(invocation -> subscriptions);
    }

    @Test
    public void testReplicatorPreventsExclusiveAccessByDefault() throws Exception {
        Producer replicationProducer = mockReplicationProducer();
        Producer exclusiveProducer = mockExclusiveProducer("local-exclusive");
        Producer waitingExclusiveProducer = mockWaitingExclusiveProducer("waiting-exclusive");

        addProducer(replicationProducer).get(5, TimeUnit.SECONDS);
        assertAddProducerFails(addProducer(exclusiveProducer), ProducerFencedException.class,
                "exclusive producer joining a replicator with the default configuration");

        var addWaitingProducerFuture = addProducer(waitingExclusiveProducer);
        assertThat(addWaitingProducerFuture).as("exclusive access while the replicator is connected").isNotDone();
        topic.removeProducer(replicationProducer);
        assertThat(addWaitingProducerFuture).as("promotion after the replicator disconnects")
                .succeedsWithin(5, TimeUnit.SECONDS);
        assertAddProducerFails(addProducer(replicationProducer), ProducerBusyException.class,
                "replicator reconnecting after the waiting producer gains exclusive access");
    }

    @Test
    public void testLocalSharedProducerPreventsExclusiveAccessWithReplicator() throws Exception {
        topic = createTopicAllowingReplicatorsWithExclusiveProducers();
        Producer replicationProducer = mockReplicationProducer();
        Producer localSharedProducer = mockSharedProducer("local-shared");
        Producer exclusiveProducer = mockExclusiveProducer("local-exclusive");

        addProducer(replicationProducer).get(5, TimeUnit.SECONDS);
        addProducer(localSharedProducer).get(5, TimeUnit.SECONDS);
        assertAddProducerFails(addProducer(exclusiveProducer), ProducerFencedException.class,
                "exclusive access while a local shared producer is connected");

        topic.removeProducer(localSharedProducer);
        assertThat(addProducer(exclusiveProducer)).as("exclusive access when only the replicator remains")
                .succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(topic.getProducers().values()).as("producers after granting exclusive access")
                .containsExactlyInAnyOrder(replicationProducer, exclusiveProducer);
    }

    @Test
    public void testWaitForExclusiveDoesNotQueueBehindReplicator() {
        topic = createTopicAllowingReplicatorsWithExclusiveProducers();
        Producer replicationProducer = mockReplicationProducer();
        Producer waitingExclusiveProducer = mockWaitingExclusiveProducer("waiting-exclusive");
        var producerQueuedFuture = new CompletableFuture<Void>();

        assertThat(addProducer(replicationProducer)).isCompleted();
        var registrationFuture = topic.addProducer(waitingExclusiveProducer, producerQueuedFuture);

        assertThat(registrationFuture).as("exclusive registration").succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(producerQueuedFuture).as("queue notification when only the replicator is connected").isNotDone();
        assertThat(topic.getProducers().values())
                .containsExactlyInAnyOrder(replicationProducer, waitingExclusiveProducer);
    }

    @Test
    public void testWaitingProducerIsPromotedWhenOnlyReplicatorRemains() throws Exception {
        topic = createTopicAllowingReplicatorsWithExclusiveProducers();
        Producer sharedProducer = mockSharedProducer("local-shared");
        Producer anotherSharedProducer = mockSharedProducer("another-local-shared");
        Producer waitingExclusiveProducer = mockWaitingExclusiveProducer("waiting-exclusive");
        Producer replicationProducer = mockReplicationProducer();

        addProducer(sharedProducer).get(5, TimeUnit.SECONDS);
        var addWaitingProducerFuture = addProducer(waitingExclusiveProducer);
        addProducer(replicationProducer).get(5, TimeUnit.SECONDS);
        assertThat(addWaitingProducerFuture).as("exclusive access while the local shared producer is connected")
                .isNotDone();
        assertAddProducerFails(addProducer(anotherSharedProducer), ProducerBusyException.class,
                "another local shared producer joining while an exclusive producer is waiting");

        topic.removeProducer(sharedProducer);
        assertThat(addWaitingProducerFuture).as("promotion while the replicator remains connected")
                .succeedsWithin(5, TimeUnit.SECONDS);
        assertAddProducerFails(addProducer(sharedProducer), ProducerBusyException.class,
                "local shared producer reconnecting after promotion");
        assertThat(topic.getProducers().values()).as("producers after the local shared producer disconnects")
                .containsExactlyInAnyOrder(replicationProducer, waitingExclusiveProducer);
    }

    @Test
    public void testFailedAddWithReplicatorPromotesWaitingProducer() throws Exception {
        topic = createTopicAllowingReplicatorsWithExclusiveProducers();
        Producer replicationProducer = mockReplicationProducer();
        Producer firstExclusiveProducer = mockExclusiveProducer("first-exclusive");
        Producer waitingExclusiveProducer = mockWaitingExclusiveProducer("waiting-exclusive");
        CompletableFuture<Void> pendingExclusiveRegistration = new CompletableFuture<>();
        doReturn(pendingExclusiveRegistration).when(topic).internalAddProducer(firstExclusiveProducer);

        addProducer(replicationProducer).get(5, TimeUnit.SECONDS);
        var addFirstProducerFuture = addProducer(firstExclusiveProducer);
        var addWaitingProducerFuture = addProducer(waitingExclusiveProducer);
        assertThat(addWaitingProducerFuture).as("waiting producer while the first registration is pending")
                .isNotDone();

        pendingExclusiveRegistration.completeExceptionally(new ProducerBusyException("injected registration failure"));
        assertAddProducerFails(addFirstProducerFuture, ProducerBusyException.class,
                "registration of the first exclusive producer");
        assertThat(addWaitingProducerFuture)
                .as("promotion after the first exclusive producer fails to register")
                .succeedsWithin(5, TimeUnit.SECONDS);
        assertThat(topic.getProducers().values()).as("producers after the first registration fails")
                .containsExactlyInAnyOrder(replicationProducer, waitingExclusiveProducer);
    }

    @DataProvider
    public Object[][] replicatorFencingCases() {
        return new Object[][] {
                {false, times(1)},
                {true, never()}
        };
    }

    @Test(dataProvider = "replicatorFencingCases")
    public void testReplicatorIsFencedUnlessCoexistenceIsEnabled(
            boolean allowReplicatorsWithExclusiveProducers,
            VerificationMode expectedReplicatorFencing) throws Exception {
        ServiceConfiguration brokerConfig = new ServiceConfiguration();
        brokerConfig.setAllowReplicatorsWithExclusiveProducers(allowReplicatorsWithExclusiveProducers);
        topic = createMockTopic(brokerConfig);

        Producer sharedProducer = mockSharedProducer("local-shared");
        Producer replicationProducer = mockReplicationProducer();
        Producer fencingProducer = mockProducer(mock(TransportCnx.class), "fencing-exclusive",
                ProducerAccessMode.ExclusiveWithFencing);

        addProducer(sharedProducer).get(5, TimeUnit.SECONDS);
        addProducer(replicationProducer).get(5, TimeUnit.SECONDS);
        addProducer(fencingProducer).get(5, TimeUnit.SECONDS);

        verify(sharedProducer).fence();
        verify(replicationProducer, expectedReplicatorFencing).fence();
    }

    @Test
    public void testRefreshSubscriptionEntryFiltersContinuesAfterFailure() {
        final AbstractSubscription failing = mock(AbstractSubscription.class);
        when(failing.getDispatcher()).thenThrow(new RuntimeException("expected"));
        final AbstractBaseDispatcher dispatcher = mock(AbstractBaseDispatcher.class);
        final AbstractSubscription healthy = mock(AbstractSubscription.class);
        when(healthy.getDispatcher()).thenReturn(dispatcher);

        final var subscriptions = new LinkedHashMap<String, Subscription>();
        subscriptions.put("failing", failing);
        subscriptions.put("healthy", healthy);
        when(topic.getSubscriptions()).thenAnswer(invocation -> subscriptions);

        topic.refreshSubscriptionEntryFilters();

        verify(dispatcher, times(1)).refreshEntryFilters();
    }

    @Test
    public void testGetMsgOutCounter() {
        topic.msgOutFromRemovedSubscriptions.add(1L);
        when(subscription.getMsgOutCounter()).thenReturn(2L);
        assertEquals(topic.getMsgOutCounter(), 3L);
    }

    @Test
    public void testGetBytesOutCounter() {
        topic.bytesOutFromRemovedSubscriptions.add(1L);
        when(subscription.getBytesOutCounter()).thenReturn(2L);
        assertEquals(topic.getBytesOutCounter(), 3L);
    }

    @Test
    public void testOverwriteOldProducerAfterTopicFenced() {
        TransportCnx oldCnx = mock(TransportCnx.class);
        Producer oldProducer = mockProducer(oldCnx);
        topic.addProducer(oldProducer, new CompletableFuture<>()).join();

        // The old producer's connection is gone, but the liveness check completes only after the topic is fenced
        CompletableFuture<Optional<Boolean>> liveness = new CompletableFuture<>();
        when(oldCnx.checkConnectionLiveness()).thenReturn(liveness);

        Producer newProducer = mockProducer(mock(TransportCnx.class));
        CompletableFuture<Optional<Long>> addFuture = topic.addProducer(newProducer, new CompletableFuture<>());
        assertFalse(addFuture.isDone());

        // Topic close fences the topic and disconnects the producers it knows about
        topic.isFenced = true;
        topic.getProducers().remove(oldProducer.getProducerName(), oldProducer);
        liveness.complete(Optional.of(false));

        CompletionException e = expectThrows(CompletionException.class, addFuture::join);
        assertTrue(e.getCause() instanceof TopicFencedException, e.getCause().toString());
        assertTrue(topic.getProducers().isEmpty());
    }

    @Test
    public void testOverwriteOldProducerWithDeadConnection() {
        TransportCnx oldCnx = mock(TransportCnx.class);
        Producer oldProducer = mockProducer(oldCnx);
        topic.addProducer(oldProducer, new CompletableFuture<>()).join();

        CompletableFuture<Optional<Boolean>> liveness = new CompletableFuture<>();
        when(oldCnx.checkConnectionLiveness()).thenReturn(liveness);

        Producer newProducer = mockProducer(mock(TransportCnx.class));
        CompletableFuture<Optional<Long>> addFuture = topic.addProducer(newProducer, new CompletableFuture<>());
        topic.getProducers().remove(oldProducer.getProducerName(), oldProducer);
        liveness.complete(Optional.of(false));

        addFuture.join();
        assertSame(topic.getProducers().get(newProducer.getProducerName()), newProducer);
    }

    @Test
    public void testLastSharedProducerLeavesWhileExclusiveProducerIsBeingQueued() {
        Producer shared = mockSharedProducer("shared");
        assertThat(addProducer(shared)).isCompleted();
        Producer waiting = mockWaitingExclusiveProducer("waiting");
        var queued = new CompletableFuture<Void>();

        // Remove the last producer after the non-empty check but before the queue entry is added.
        try (var pair = mockStatic(Pair.class, CALLS_REAL_METHODS)) {
            pair.when(() -> Pair.of(same(waiting), any())).thenAnswer(invocation -> {
                CompletableFuture.runAsync(() -> topic.removeProducer(shared)).get(5, TimeUnit.SECONDS);
                return invocation.callRealMethod();
            });
            var registration = topic.addProducer(waiting, queued);
            assertThat(queued).isCompleted();
            assertThat(registration).isCompletedWithValue(Optional.of(0L));
            assertThat(topic.getProducers().values()).containsExactly(waiting);
        }
    }

    @DataProvider
    public Object[][] booleans() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "booleans")
    public void testSharedProducerRetryWhileExclusiveProducerIsBeingPromoted(boolean isReplicator) {
        // 1. A replacement Shared producer waits for the old connection's liveness check.
        // 2. The old producer disconnects, and a waiting exclusive producer starts promotion.
        // 3. The Shared producer retries while the epoch write is still pending.
        // The retry must fail because exclusive access is already reserved, even though the producer map is empty.

        Producer oldSharedProducer = isReplicator ? mockReplicationProducer() : mockSharedProducer("producer");
        var oldRegistrationFuture = addProducer(oldSharedProducer);
        assertThat(oldRegistrationFuture).isCompleted();

        var connectionLivenessFuture = pauseConnectionLivenessCheck(oldSharedProducer);
        Producer replacementSharedProducer = isReplicator ? mockReplicationProducer() : mockSharedProducer("producer");
        var replacementRegistrationFuture = addProducer(replacementSharedProducer);
        assertThat(replacementRegistrationFuture).as("waiting for the old connection's liveness check").isNotDone();

        var topicEpochIncrementFuture = pauseTopicEpochIncrement();
        Producer waitingExclusiveProducer = mockWaitingExclusiveProducer("waiting");
        var producerQueuedFuture = new CompletableFuture<Void>();
        var promotionFuture = topic.addProducer(waitingExclusiveProducer, producerQueuedFuture);
        assertThat(producerQueuedFuture).as("exclusive producer queued").isCompleted();
        assertThat(promotionFuture).as("waiting for the last shared producer to leave").isNotDone();

        // Disconnect removes the old producer before it completes the liveness check.
        topic.removeProducer(oldSharedProducer);
        assertThat(promotionFuture).as("promotion waiting for the epoch write").isNotDone();
        assertThat(topic.getProducers()).isEmpty();

        connectionLivenessFuture.complete(Optional.of(false));
        assertSharedProducerRejectedAsBusy(replacementRegistrationFuture,
                "Topic has an existing exclusive producer: waiting");
        assertThat(topic.currentUsageCount()).as("usage after the shared retry is rejected during promotion").isZero();

        topicEpochIncrementFuture.complete(0L);
        assertThat(promotionFuture).isCompletedWithValue(Optional.of(0L));
        assertThat(topic.getProducers().values()).containsExactly(waitingExclusiveProducer);
        assertThat(topic.currentUsageCount()).as("usage after the exclusive producer is promoted").isOne();

        topic.removeProducer(waitingExclusiveProducer);
        var retryAfterCloseFuture = addProducer(replacementSharedProducer);
        assertThat(retryAfterCloseFuture).isCompleted();
        topic.removeProducer(replacementSharedProducer);
        assertThat(topic.currentUsageCount()).as("usage after the replacement shared producer leaves").isZero();
    }

    @Test
    public void testReplicatorCanReconnectDuringExclusiveProducerRegistration() {
        topic = createTopicAllowingReplicatorsWithExclusiveProducers();

        Producer oldReplicationProducer = mockReplicationProducer();
        assertThat(addProducer(oldReplicationProducer)).isCompleted();

        // Pause the reconnect until the old connection's liveness check completes.
        var connectionLivenessFuture = pauseConnectionLivenessCheck(oldReplicationProducer);
        Producer newReplicationProducer = mockReplicationProducer();
        var reconnectFuture = addProducer(newReplicationProducer);
        assertThat(reconnectFuture).as("waiting for the old connection's liveness check").isNotDone();

        // Reserve exclusive access while the epoch write is pending.
        var topicEpochIncrementFuture = pauseTopicEpochIncrement();
        Producer exclusiveProducer = mockExclusiveProducer("exclusive");
        var exclusiveRegistrationFuture = addProducer(exclusiveProducer);
        assertThat(exclusiveRegistrationFuture).as("waiting for the epoch write").isNotDone();

        topic.removeProducer(oldReplicationProducer);
        connectionLivenessFuture.complete(Optional.of(false));
        assertThat(reconnectFuture).as("replicator reconnect before the epoch write completes").isCompleted();
        assertSharedProducerRejectedAsBusy(addProducer(mockSharedProducer("local-shared")),
                "Topic has an existing exclusive producer: exclusive");

        topicEpochIncrementFuture.complete(0L);
        assertThat(exclusiveRegistrationFuture).isCompletedWithValue(Optional.of(0L));
        assertThat(topic.getProducers().values())
                .containsExactlyInAnyOrder(newReplicationProducer, exclusiveProducer);
    }

    @Test(dataProvider = "booleans")
    public void testSharedProducerRejectedWhenExclusiveProducerRegistersFirst(
            boolean allowReplicatorsWithExclusiveProducers) {
        if (allowReplicatorsWithExclusiveProducers) {
            topic = createTopicAllowingReplicatorsWithExclusiveProducers();
        }

        // 1. A Shared producer passes the initial check but pauses before registration.
        // 2. An Exclusive producer registers first.
        // 3. The Shared producer resumes and must be rejected.

        Producer sharedProducer = mockSharedProducer("producer");
        var resumeRegistration = pauseSharedProducerAfterInitialCheck(sharedProducer);
        var sharedRegistrationFuture = addProducer(sharedProducer);
        assertThat(sharedRegistrationFuture).as("shared producer between the initial check and registration")
                .isNotDone();

        Producer exclusiveProducer = mockExclusiveProducer("exclusive");
        var exclusiveRegistrationFuture = addProducer(exclusiveProducer);
        assertThat(exclusiveRegistrationFuture).isCompletedWithValue(Optional.of(0L));

        String expectedMessage = "Topic has an existing exclusive producer: exclusive";
        resumeRegistration.complete(null);
        assertSharedProducerRejectedAsBusy(sharedRegistrationFuture, expectedMessage);
        assertThat(topic.getProducers().values()).containsExactly(exclusiveProducer);
        assertThat(topic.currentUsageCount()).as("usage while only the exclusive producer is registered").isOne();

        Producer nextSharedProducer = mockSharedProducer("producer");
        var nextRegistrationFuture = addProducer(nextSharedProducer);
        assertSharedProducerRejectedAsBusy(nextRegistrationFuture, expectedMessage);

        topic.removeProducer(exclusiveProducer);
        var retryAfterCloseFuture = addProducer(nextSharedProducer);
        assertThat(retryAfterCloseFuture).isCompleted();
        topic.removeProducer(nextSharedProducer);
        assertThat(topic.currentUsageCount()).as("usage after the next shared producer leaves").isZero();
    }

    @Test
    public void testSharedProducerCannotBypassWaitingExclusiveProducer() {
        // 1. One Shared producer is active, and a second pauses after passing the initial check.
        // 2. A WaitForExclusive producer joins the waiting queue.
        // 3. The second Shared producer resumes and must not bypass the waiting producer.

        Producer activeSharedProducer = mockSharedProducer("producer");
        var activeRegistrationFuture = addProducer(activeSharedProducer);
        assertThat(activeRegistrationFuture).isCompleted();

        Producer sharedProducer = mockSharedProducer("shared");
        var resumeRegistration = pauseSharedProducerAfterInitialCheck(sharedProducer);
        var sharedRegistrationFuture = addProducer(sharedProducer);
        assertThat(sharedRegistrationFuture).as("shared producer between the initial check and registration")
                .isNotDone();

        Producer waitingExclusiveProducer = mockWaitingExclusiveProducer("waiting");
        var producerQueuedFuture = new CompletableFuture<Void>();
        var promotionFuture = topic.addProducer(waitingExclusiveProducer, producerQueuedFuture);
        assertThat(producerQueuedFuture).as("exclusive producer queued").isCompleted();
        assertThat(promotionFuture).as("waiting for the last shared producer to leave").isNotDone();

        String expectedMessage = "Topic has a producer waiting for exclusive access";
        resumeRegistration.complete(null);
        assertSharedProducerRejectedAsBusy(sharedRegistrationFuture, expectedMessage);

        Producer nextSharedProducer = mockSharedProducer("next");
        var nextRegistrationFuture = addProducer(nextSharedProducer);
        assertSharedProducerRejectedAsBusy(nextRegistrationFuture, expectedMessage);
        assertThat(topic.getProducers().values()).containsExactly(activeSharedProducer);
        assertThat(topic.currentUsageCount()).as("usage while the exclusive producer is still queued").isOne();

        topic.removeProducer(activeSharedProducer);
        assertThat(promotionFuture).isCompletedWithValue(Optional.of(0L));
        assertThat(topic.getProducers().values()).containsExactly(waitingExclusiveProducer);
        topic.removeProducer(waitingExclusiveProducer);
        assertThat(topic.currentUsageCount()).as("usage after the promoted exclusive producer leaves").isZero();
    }

    @Test
    public void testGetMigratedClusterUrlAsyncCompletesWhenExecutorIsShutDown() throws Exception {
        CompletableFuture<Optional<ClusterPoliciesImpl>> clusterFuture = new CompletableFuture<>();
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        try {
            CompletableFuture<Optional<ClusterUrl>> result = getMigratedClusterUrlAsync(clusterFuture, executor);
            // The metadata store answers only after the executor was shut down, e.g. while the broker is closing.
            executor.shutdownNow();
            clusterFuture.complete(Optional.empty());
            assertEquals(result.get(5, TimeUnit.SECONDS), Optional.empty());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testGetMigratedClusterUrlAsyncFailsWhenExecutorIsShutDown() throws Exception {
        CompletableFuture<Optional<ClusterPoliciesImpl>> clusterFuture = new CompletableFuture<>();
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        try {
            CompletableFuture<Optional<ClusterUrl>> result = getMigratedClusterUrlAsync(clusterFuture, executor);
            executor.shutdownNow();
            clusterFuture.completeExceptionally(new IllegalStateException("metadata store failure"));
            ExecutionException e = expectThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
            assertTrue(e.getCause() instanceof IllegalStateException);
        } finally {
            executor.shutdownNow();
        }
    }

    private static CompletableFuture<Optional<ClusterUrl>> getMigratedClusterUrlAsync(
            CompletableFuture<Optional<ClusterPoliciesImpl>> clusterPoliciesFuture, ScheduledExecutorService executor) {
        PulsarService pulsar = mock(PulsarService.class);
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setClusterName("test-cluster");
        PulsarResources resources = mock(PulsarResources.class);
        ClusterResources clusterResources = mock(ClusterResources.class);
        ClusterResources.ClusterPoliciesResources clusterPoliciesResources =
                mock(ClusterResources.ClusterPoliciesResources.class);
        LocalPoliciesResources localPoliciesResources = mock(LocalPoliciesResources.class);
        doReturn(conf).when(pulsar).getConfig();
        doReturn(resources).when(pulsar).getPulsarResources();
        doReturn(executor).when(pulsar).getExecutor();
        doReturn(clusterResources).when(resources).getClusterResources();
        doReturn(clusterPoliciesResources).when(clusterResources).getClusterPoliciesResources();
        doReturn(clusterPoliciesFuture).when(clusterPoliciesResources).getClusterPoliciesAsync(anyString());
        doReturn(localPoliciesResources).when(resources).getLocalPolicies();
        doReturn(CompletableFuture.completedFuture(Optional.empty())).when(localPoliciesResources)
                .getLocalPoliciesAsync(any());
        return AbstractTopic.getMigratedClusterUrlAsync(pulsar, "persistent://public/default/t");
    }

    private CompletableFuture<Optional<Long>> addProducer(Producer producer) {
        return topic.addProducer(producer, new CompletableFuture<>());
    }

    private CompletableFuture<Optional<Boolean>> pauseConnectionLivenessCheck(Producer producer) {
        var connectionLivenessFuture = new CompletableFuture<Optional<Boolean>>();
        when(producer.getCnx().checkConnectionLiveness()).thenReturn(connectionLivenessFuture);
        return connectionLivenessFuture;
    }

    private CompletableFuture<Long> pauseTopicEpochIncrement() {
        var topicEpochIncrementFuture = new CompletableFuture<Long>();
        doReturn(topicEpochIncrementFuture).when(topic).incrementTopicEpoch(any());
        return topicEpochIncrementFuture;
    }

    private CompletableFuture<Void> pauseSharedProducerAfterInitialCheck(Producer sharedProducer) {
        var resumeRegistration = new CompletableFuture<Void>();
        // Let the real check finish and release the write lock before delaying registration.
        doAnswer(invocation -> {
            var initialCheckFuture = (CompletableFuture<?>) invocation.callRealMethod();
            return initialCheckFuture.thenCompose(topicEpoch -> resumeRegistration.thenApply(__ -> topicEpoch));
        }).when(topic).incrementTopicEpochIfNeeded(same(sharedProducer), any());
        return resumeRegistration;
    }

    private static void assertSharedProducerRejectedAsBusy(
            CompletableFuture<?> registrationFuture, String expectedMessage) {
        assertThat(registrationFuture).as("shared producer registration").failsWithin(5, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class).withCauseInstanceOf(ProducerBusyException.class)
                .havingCause().withMessage(expectedMessage);
    }

    private Producer mockSharedProducer(String producerName) {
        return mockProducer(mock(TransportCnx.class), producerName, ProducerAccessMode.Shared);
    }

    private Producer mockExclusiveProducer(String producerName) {
        return mockProducer(mock(TransportCnx.class), producerName, ProducerAccessMode.Exclusive);
    }

    private Producer mockWaitingExclusiveProducer(String producerName) {
        return mockProducer(mock(TransportCnx.class), producerName, ProducerAccessMode.WaitForExclusive);
    }

    private Producer mockProducer(TransportCnx producerConnection) {
        return mockProducer(producerConnection, "producer", ProducerAccessMode.Shared);
    }

    private Producer mockProducer(TransportCnx producerConnection, String producerName, ProducerAccessMode accessMode) {
        Producer producer = mock(Producer.class);
        when(producer.getTopic()).thenReturn(topic);
        when(producer.getProducerName()).thenReturn(producerName);
        when(producer.getAccessMode()).thenReturn(accessMode);
        when(producer.getCnx()).thenReturn(producerConnection);
        when(producer.getTopicEpoch()).thenReturn(Optional.empty());
        return producer;
    }

    private AbstractTopic createMockTopic(ServiceConfiguration serviceConfiguration) {
        BrokerService brokerService = mock(BrokerService.class);
        PulsarService pulsarService = mock(PulsarService.class);
        BacklogQuotaManager backlogQuotaManager = mock(BacklogQuotaManager.class);

        when(brokerService.pulsar()).thenReturn(pulsarService);
        doReturn(pulsarService).when(brokerService).getPulsar();
        when(pulsarService.getConfiguration()).thenReturn(serviceConfiguration);
        when(brokerService.getBacklogQuotaManager()).thenReturn(backlogQuotaManager);
        doReturn(AsyncTokenBucket.DEFAULT_SNAPSHOT_CLOCK).when(pulsarService).getMonotonicClock();
        when(brokerService.checkTopicNsOwnership(anyString())).thenReturn(CompletableFuture.completedFuture(null));

        AbstractTopic mockTopic = mock(AbstractTopic.class, withSettings()
                .useConstructor("topic", brokerService)
                .defaultAnswer(CALLS_REAL_METHODS));
        doReturn(CompletableFuture.completedFuture(0L)).when(mockTopic).incrementTopicEpoch(any());
        return mockTopic;
    }

    private AbstractTopic createTopicAllowingReplicatorsWithExclusiveProducers() {
        ServiceConfiguration brokerConfig = new ServiceConfiguration();
        brokerConfig.setAllowReplicatorsWithExclusiveProducers(true);
        return createMockTopic(brokerConfig);
    }

    private Producer mockReplicationProducer() {
        Producer replicationProducer = mockSharedProducer("incoming-replicator");
        when(replicationProducer.isRemote()).thenReturn(true);
        return replicationProducer;
    }

    private static void assertAddProducerFails(CompletableFuture<?> addProducerFuture,
                                               Class<? extends BrokerServiceException> expectedExceptionType,
                                               String description) {
        Throwable addProducerError = catchThrowable(() -> addProducerFuture.get(5, TimeUnit.SECONDS));
        assertThat(FutureUtil.unwrapCompletionException(addProducerError))
                .as(description).isInstanceOf(expectedExceptionType);
    }
}
