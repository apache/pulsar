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

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.function.Consumer;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.TopicPoliciesService.GetType;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.MetadataCache;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.api.extended.SessionEvent;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.apache.pulsar.metadata.impl.MetadataStoreSessionEventsForTest;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class MetadataStoreTopicPoliciesServiceTest {

    private static final TopicName TOPIC = TopicName.get("persistent://tenant/ns/topic");

    private static PulsarService pulsar(MetadataStoreExtended localStore, MetadataStoreExtended configurationStore) {
        PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getLocalMetadataStore()).thenReturn(localStore);
        when(pulsar.getConfigurationMetadataStore()).thenReturn(configurationStore);
        return pulsar;
    }

    @Test
    public void testDeleteSupersedesPendingReconnectRead() throws Exception {
        MetadataStoreExtended store = mock(MetadataStoreExtended.class);
        @SuppressWarnings("unchecked")
        MetadataCache<TopicPolicies> cache = mock(MetadataCache.class);
        when(store.getMetadataCache(TopicPolicies.class)).thenReturn(cache);
        ArgumentCaptor<Consumer<Notification>> changes = ArgumentCaptor.captor();
        ArgumentCaptor<Consumer<SessionEvent>> sessions = ArgumentCaptor.captor();
        Runnable cancelSessionListener = mock(Runnable.class);
        when(store.registerCancellableListener(changes.capture())).thenReturn(() -> { });
        when(store.registerCancellableSessionListener(sessions.capture())).thenReturn(cancelSessionListener);
        String path = MetadataStoreTopicPoliciesService.pathFor(TOPIC, false);
        var read = new CompletableFuture<Optional<TopicPolicies>>();
        when(cache.get(path)).thenReturn(read);
        try (var configurationStore = new DisconnectableStore();
             var service = new MetadataStoreTopicPoliciesService()) {
            service.start(pulsar(store, configurationStore));
            List<TopicPolicies> updates = new ArrayList<>();
            service.registerListenerAsync(TOPIC, updates::add).get(5, SECONDS);
            sessions.getValue().accept(SessionEvent.Reconnected);
            verify(cache).get(path);
            changes.getValue().accept(new Notification(NotificationType.Deleted, path));
            read.complete(Optional.of(new TopicPolicies()));
            assertThat(updates).containsExactly((TopicPolicies) null);
        }
        verify(cancelSessionListener).run();
    }

    @DataProvider
    public Object[][] reconnectEvents() {
        return new Object[][] {
                {false, SessionEvent.ConnectionLost, SessionEvent.Reconnected},
                {true, SessionEvent.SessionLost, SessionEvent.SessionReestablished}
        };
    }

    @Test(dataProvider = "reconnectEvents")
    public void testRefreshListenersAfterReconnect(boolean global, SessionEvent lost, SessionEvent restored)
            throws Exception {
        try (var localStore = new DisconnectableStore();
             var configurationStore = new DisconnectableStore();
             var service = new MetadataStoreTopicPoliciesService()) {
            service.start(pulsar(localStore, configurationStore));
            BlockingQueue<Optional<TopicPolicies>> updates = new LinkedBlockingQueue<>();
            service.registerListenerAsync(TOPIC.getPartition(0), policies -> updates.add(Optional.ofNullable(policies)))
                    .get(5, SECONDS);
            var store = global ? configurationStore : localStore;
            String path = MetadataStoreTopicPoliciesService.pathFor(TOPIC, global);
            var initial = TopicPolicies.builder().isGlobal(global).maxConsumerPerTopic(1).build();
            store.put(path, ObjectMapperFactory.getMapper().writer().writeValueAsBytes(initial), Optional.empty())
                    .get(5, SECONDS);
            assertThat(updates.poll(5, SECONDS)).contains(initial);

            MetadataStoreSessionEventsForTest.send(store, lost);
            var changed = TopicPolicies.builder().isGlobal(global).maxConsumerPerTopic(2).build();
            store.put(path, ObjectMapperFactory.getMapper().writer().writeValueAsBytes(changed), Optional.empty())
                    .get(5, SECONDS);
            assertThat(updates).isEmpty();
            MetadataStoreSessionEventsForTest.send(store, restored);

            GetType type = global ? GetType.GLOBAL_ONLY : GetType.LOCAL_ONLY;
            assertThat(service.getTopicPoliciesAsync(TOPIC, type).get(5, SECONDS)).contains(changed);
            assertThat(updates.poll(5, SECONDS)).as("listener update after %s", restored).contains(changed);

            MetadataStoreSessionEventsForTest.send(store, lost);
            store.delete(path, Optional.empty()).get(5, SECONDS);
            MetadataStoreSessionEventsForTest.send(store, restored);
            assertThat(updates.poll(5, SECONDS)).as("missed deletion").isEmpty();
        }
    }

    @Test
    public void testMissingGlobalPolicyDuringInitializationPreservesLocalPolicy() throws Exception {
        try (var localStore = new DisconnectableStore();
             var configurationStore = new DisconnectableStore();
             var service = new MetadataStoreTopicPoliciesService()) {
            service.start(pulsar(localStore, configurationStore));
            List<TopicPolicies> applied = new ArrayList<>();
            var wrapper = new TopicPolicyListenerWrapper(applied::add, TOPIC.toString());
            service.registerListenerAsync(TOPIC, wrapper).get(5, SECONDS);
            var refreshed = new CompletableFuture<Void>();
            service.registerListenerAsync(TOPIC, ignored -> refreshed.complete(null)).get(5, SECONDS);

            // Only the configuration store reconnects, before the topic applies its initial reads.
            MetadataStoreSessionEventsForTest.send(configurationStore, SessionEvent.Reconnected);
            refreshed.get(5, SECONDS);
            var local = TopicPolicies.builder().maxConsumerPerTopic(2).build();
            var staleGlobal = TopicPolicies.builder().isGlobal(true).maxConsumerPerTopic(1).build();
            wrapper.completeInitialization(staleGlobal, local);
            assertThat(applied).containsExactly(local, TopicPolicies.builder().isGlobal(true).build());
        }
    }

    private static final class DisconnectableStore extends LocalMemoryMetadataStore {
        private DisconnectableStore() throws MetadataStoreException {
            super("memory:local", MetadataStoreConfig.builder().build());
        }

        @Override
        protected CompletableFuture<Void> receivedNotification(Notification notification) {
            // Writes from another broker are visible in the store, but the disconnected broker misses the watch.
            return isConnected() ? super.receivedNotification(notification) : CompletableFuture.completedFuture(null);
        }
    }
}
