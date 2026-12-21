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
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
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
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.qos.AsyncTokenBucket;
import org.apache.pulsar.broker.resources.ClusterResources;
import org.apache.pulsar.broker.resources.LocalPoliciesResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.service.BrokerServiceException.TopicFencedException;
import org.apache.pulsar.common.api.proto.ProducerAccessMode;
import org.apache.pulsar.common.policies.data.ClusterPolicies.ClusterUrl;
import org.apache.pulsar.common.policies.data.ClusterPoliciesImpl;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class AbstractTopicTest {
    private AbstractSubscription subscription;
    private AbstractTopic topic;

    @BeforeMethod
    public void beforeMethod() {
        BrokerService brokerService = mock(BrokerService.class);
        PulsarService pulsarService = mock(PulsarService.class);
        ServiceConfiguration serviceConfiguration = mock(ServiceConfiguration.class);
        BacklogQuotaManager backlogQuotaManager = mock(BacklogQuotaManager.class);
        subscription = mock(AbstractSubscription.class);

        when(brokerService.pulsar()).thenReturn(pulsarService);
        doReturn(pulsarService).when(brokerService).getPulsar();
        when(pulsarService.getConfiguration()).thenReturn(serviceConfiguration);
        when(brokerService.getBacklogQuotaManager()).thenReturn(backlogQuotaManager);
        doReturn(AsyncTokenBucket.DEFAULT_SNAPSHOT_CLOCK).when(pulsarService).getMonotonicClock();
        when(brokerService.checkTopicNsOwnership(anyString())).thenReturn(CompletableFuture.completedFuture(null));

        topic = mock(AbstractTopic.class, withSettings()
                .useConstructor("topic", brokerService)
                .defaultAnswer(CALLS_REAL_METHODS));

        final var subscriptions = new ConcurrentHashMap<String, Subscription>();
        subscriptions.put("subscription", subscription);
        when(topic.getSubscriptions()).thenAnswer(invocation -> subscriptions);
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

    private Producer mockProducer(TransportCnx cnx) {
        Producer producer = mock(Producer.class);
        when(producer.getTopic()).thenReturn(topic);
        when(producer.getProducerName()).thenReturn("producer");
        when(producer.getAccessMode()).thenReturn(ProducerAccessMode.Shared);
        when(producer.getCnx()).thenReturn(cnx);
        return producer;
    }
}
