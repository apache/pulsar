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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import lombok.CustomLog;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.systopic.NamespaceEventsSystemTopicFactory;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.common.classification.InterfaceAudience;
import org.apache.pulsar.common.classification.InterfaceStability;
import org.apache.pulsar.common.events.ActionType;
import org.apache.pulsar.common.events.PulsarEvent;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * Topic policies service.
 */
@InterfaceStability.Stable
@InterfaceAudience.LimitedPrivate
public interface TopicPoliciesService extends AutoCloseable {

    String GLOBAL_POLICIES_MSG_KEY_PREFIX = "__G__";

    TopicPoliciesService DISABLED = new TopicPoliciesServiceDisabled();

    /**
     * Delete policies for a topic asynchronously.
     *
     * @param topicName topic name
     */
    CompletableFuture<Void> deleteTopicPoliciesAsync(TopicName topicName);

    default CompletableFuture<Void> deleteTopicPoliciesAsync(TopicName topicName,
                                                             boolean keepGlobalPoliciesAfterDeleting) {
        return deleteTopicPoliciesAsync(topicName);
    }

    /**
     * Update policies for a topic asynchronously.
     * The policyUpdater will be called with a TopicPolicies object (either newly created or cloned from existing)
     * which can be safely mutated. The service will handle writing this updated object.
     *
     * @param topicName       topic name
     * @param isGlobalPolicy  true if the global policy is to be updated, false for local
     * @param skipUpdateWhenTopicPolicyDoesntExist when true, skips the update if the topic policy does not already
     *                                             exist. This is useful for cases when the policyUpdater is removing
     *                                             a setting in the policy.
     * @param policyUpdater   a function that modifies the TopicPolicies
     * @return a CompletableFuture that completes when the update has been completed with read-your-writes consistency.
     */
    CompletableFuture<Void> updateTopicPoliciesAsync(TopicName topicName,
                                                     boolean isGlobalPolicy,
                                                     boolean skipUpdateWhenTopicPolicyDoesntExist,
                                                     Consumer<TopicPolicies> policyUpdater);

    /**
     * It controls the behavior of {@link TopicPoliciesService#getTopicPoliciesAsync}.
     */
    enum GetType {
        GLOBAL_ONLY, // only get the global policies
        LOCAL_ONLY,  // only get the local policies
    }

    /**
     * Retrieve the topic policies.
     */
    CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsync(TopicName topicName, GetType type);

    /**
     * Start the topic policy service.
     */
    default void start(PulsarService pulsar) {
    }

    /**
     * Close the resources if necessary.
     */
    default void close() throws Exception {
    }


    /**
     * @implNote This method is never called unless by the default implementation of
     * {@link TopicPoliciesService#registerListenerAsync(TopicName, TopicPolicyListener)}, which is actually called
     * internally. This method is only retained for backward compatibility on custom implementations.
     */
    @Deprecated
    boolean registerListener(TopicName topicName, TopicPolicyListener listener);

    /**
     * Registers a listener for topic policies updates.
     *
     * <p>
     * The listener will receive the latest topic policies when they are updated. If the policies are removed, the
     * listener will receive a null value. Note that not every update is guaranteed to trigger the listener. For
     * instance, if the policies change from A -> B -> null -> C in quick succession, only the final state (C) is
     * guaranteed to be received by the listener.
     * In summary, the listener is guaranteed to receive only the latest value.
     * </p>
     */
    default CompletableFuture<Boolean> registerListenerAsync(TopicName topicName, TopicPolicyListener listener) {
        return CompletableFuture.completedFuture(registerListener(topicName, listener));
    }

    /**
     * Unregister the topic policies listener.
     */
    void unregisterListener(TopicName topicName, TopicPolicyListener listener);

    @CustomLog
    class TopicPoliciesServiceDisabled implements TopicPoliciesService {

        private final PulsarService pulsarService;

        public TopicPoliciesServiceDisabled() {
            this(null);
        }

        public TopicPoliciesServiceDisabled(PulsarService pulsarService) {
            this.pulsarService = pulsarService;
        }

        @Override
        public CompletableFuture<Void> deleteTopicPoliciesAsync(TopicName topicName) {
            return deleteTopicPoliciesInternal(topicName, false);
        }

        @Override
        public CompletableFuture<Void> deleteTopicPoliciesAsync(TopicName topicName,
                                                                 boolean keepGlobalPoliciesAfterDeleting) {
            return keepGlobalPoliciesAfterDeleting
                    ? deleteTopicPoliciesInternal(topicName, true)
                    : deleteTopicPoliciesAsync(topicName);
        }

        private CompletableFuture<Void> deleteTopicPoliciesInternal(TopicName topicName,
                                                                    boolean keepGlobalPoliciesAfterDeleting) {
            if (pulsarService == null
                    || NamespaceService.isHeartbeatNamespace(topicName.getNamespaceObject())
                    || SystemTopicBasedTopicPoliciesService.isSelf(topicName)) {
                return CompletableFuture.completedFuture(null);
            }
            var namespace = topicName.getNamespaceObject();
            return pulsarService.getPulsarResources().getNamespaceResources().getPoliciesAsync(namespace)
                    .thenCompose(policies -> {
                        boolean removed = policies.isPresent() && !pulsarService.getBrokerService()
                                .isCurrentClusterAllowed(namespace, policies.get());
                        CompletableFuture<Void> cleanup = CompletableFuture.completedFuture(null);
                        if (MetadataStoreTopicPoliciesService.class.getName()
                                .equals(pulsarService.getConfiguration().getTopicPoliciesServiceClassName())) {
                            cleanup = MetadataStoreTopicPoliciesService.deleteWhileDisabled(
                                    pulsarService, topicName, keepGlobalPoliciesAfterDeleting || removed);
                        }
                        // A removed cluster can no longer open a producer on the namespace's system topic.
                        if (removed || policies.isEmpty() || policies.get().deleted) {
                            return cleanup;
                        }
                        return cleanup.thenCompose(__ -> SystemTopicBasedTopicPoliciesService
                                .changeEventsTopicExists(pulsarService, namespace))
                                .thenCompose(exists -> exists
                                        ? writeTombstones(topicName, keepGlobalPoliciesAfterDeleting)
                                        : CompletableFuture.completedFuture(null));
                    });
        }

        private CompletableFuture<Void> writeTombstones(TopicName topicName, boolean keepGlobalPolicies) {
            final SystemTopicClient<PulsarEvent> systemTopicClient;
            try {
                systemTopicClient = new NamespaceEventsSystemTopicFactory(pulsarService.getClient())
                        .createTopicPoliciesSystemTopicClient(topicName.getNamespaceObject());
            } catch (Exception e) {
                return CompletableFuture.failedFuture(e);
            }
            return systemTopicClient.newWriterAsync().thenCompose(writer -> {
                final HashSet<String> localCluster =
                        new HashSet<>(Set.of(pulsarService.getConfiguration().getClusterName()));
                List<CompletableFuture<Void>> deletes = new ArrayList<>();
                deletes.add(writeTombstone(writer, topicName, false, localCluster));
                if (!keepGlobalPolicies) {
                    deletes.add(writeTombstone(writer, topicName, true, localCluster));
                }
                return closeWriterAfter(writer, FutureUtil.waitForAll(deletes));
            });
        }

        private static CompletableFuture<Void> writeTombstone(SystemTopicClient.Writer<PulsarEvent> writer,
                                                              TopicName topicName, boolean isGlobalPolicy,
                                                              HashSet<String> localCluster) {
            PulsarEvent event = SystemTopicBasedTopicPoliciesService.getPulsarEvent(
                    topicName, ActionType.DELETE, null, isGlobalPolicy, localCluster);
            String eventKey = TopicPoliciesService.getEventKey(event, isGlobalPolicy);
            return writer.deleteAsync(eventKey, event).thenApply(__ -> null);
        }

        private static CompletableFuture<Void> closeWriterAfter(SystemTopicClient.Writer<PulsarEvent> writer,
                                                                CompletableFuture<Void> deletes) {
            CompletableFuture<Void> result = new CompletableFuture<>();
            deletes.whenComplete((ignored, ex) -> writer.closeAsync().whenComplete((__, closeEx) -> {
                if (closeEx != null) {
                    log.warn()
                            .attr("systemTopic", writer.getSystemTopicClient().getTopicName())
                            .exception(closeEx)
                            .log("Failed to close the __change_events writer after deleting topic policies");
                }
                if (ex != null) {
                    result.completeExceptionally(ex);
                } else {
                    result.complete(null);
                }
            }));
            return result;
        }

        @Override
        public CompletableFuture<Void> updateTopicPoliciesAsync(TopicName topicName, boolean isGlobalPolicy,
                                                                boolean skipUpdateWhenTopicPolicyDoesntExist,
                                                                Consumer<TopicPolicies> policyUpdater) {
            return FutureUtil.failedFuture(new UnsupportedOperationException("Topic policies service is disabled."));
        }

        @Override
        public CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsync(TopicName topicName, GetType type) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public boolean registerListener(TopicName topicName, TopicPolicyListener listener) {
            return false;
        }

        @Override
        public void unregisterListener(TopicName topicName, TopicPolicyListener listener) {
            //No-op
        }
    }

    static String getEventKey(PulsarEvent event, boolean isGlobal) {
        return wrapEventKey(TopicName.get(event.getTopicPoliciesEvent().getDomain(),
            event.getTopicPoliciesEvent().getTenant(),
            event.getTopicPoliciesEvent().getNamespace(),
            event.getTopicPoliciesEvent().getTopic()).toString(), isGlobal);
    }

    static String wrapEventKey(String originalKey, boolean isGlobalPolicies) {
        if (!isGlobalPolicies) {
            return originalKey;
        }
        return GLOBAL_POLICIES_MSG_KEY_PREFIX + originalKey;
    }

    static boolean isGlobalPolicy(Message<PulsarEvent> msg) {
        return msg.getKey().startsWith(GLOBAL_POLICIES_MSG_KEY_PREFIX);
    }

    static TopicName unwrapEventKey(String originalKey) {
        String tpName = originalKey;
        if (originalKey.startsWith(GLOBAL_POLICIES_MSG_KEY_PREFIX)) {
            tpName = originalKey.substring(GLOBAL_POLICIES_MSG_KEY_PREFIX.length());
        }
        return TopicName.get(tpName);
    }
}
