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
package org.apache.pulsar.broker.admin.impl;

import static org.apache.pulsar.common.policies.data.PoliciesUtil.getBundles;
import com.google.common.collect.Sets;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;
import jakarta.ws.rs.core.UriBuilder;
import java.lang.reflect.Field;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.bookkeeper.mledger.LedgerOffloader;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.mutable.MutableObject;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.admin.AdminResource;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.AbstractReplicator;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionBusyException;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.scalable.AutoScaleConfig;
import org.apache.pulsar.broker.topiclistlimit.TopicListing;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.GetStatsOptions;
import org.apache.pulsar.client.admin.GrantTopicPermissionOptions;
import org.apache.pulsar.client.admin.Namespaces;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.RevokeTopicPermissionOptions;
import org.apache.pulsar.client.admin.internal.NamespacesImpl;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.naming.NamedEntity;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundleSplitAlgorithm;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.AutoSubscriptionCreationOverride;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import org.apache.pulsar.common.policies.data.BookieAffinityGroupData;
import org.apache.pulsar.common.policies.data.BundlesData;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.apache.pulsar.common.policies.data.DispatchRate;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.apache.pulsar.common.policies.data.LocalPolicies;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.policies.data.PersistencePolicies;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.Policies.BundleType;
import org.apache.pulsar.common.policies.data.PolicyName;
import org.apache.pulsar.common.policies.data.PolicyOperation;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SchemaAutoUpdateCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.SubscriptionAuthMode;
import org.apache.pulsar.common.policies.data.TenantOperation;
import org.apache.pulsar.common.policies.data.TopicHashPositions;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.policies.data.ValidateResult;
import org.apache.pulsar.common.policies.data.impl.AutoTopicCreationOverrideImpl;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreException.BadVersionException;
import org.apache.pulsar.metadata.api.MetadataStoreException.NotFoundException;
import org.apache.zookeeper.KeeperException;
import org.jspecify.annotations.NonNull;

public abstract class NamespacesBase extends AdminResource {

    protected CompletableFuture<List<String>> internalGetTenantNamespaces(String tenant) {
        if (tenant == null) {
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, "Tenant should not be null"));
        }
        try {
            NamedEntity.checkName(tenant);
        } catch (IllegalArgumentException e) {
            log.warn()
                    .attr("tenant", tenant)
                    .exception(e)
                    .log("Tenant name is invalid");
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED, "Tenant name is not valid"));
        }
        return validateTenantOperationAsync(tenant, TenantOperation.LIST_NAMESPACES)
                .thenCompose(__ -> tenantResources().tenantExistsAsync(tenant))
                .thenCompose(existed -> {
                    if (!existed) {
                        throw new RestException(Status.NOT_FOUND, "Tenant not found");
                    }
                    return tenantResources().getListOfNamespacesAsync(tenant);
                });
    }

    protected CompletableFuture<Void> internalCreateNamespace(Policies policies) {
        return validateTenantOperationAsync(namespaceName.getTenant(), TenantOperation.CREATE_NAMESPACE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> validatePoliciesAsync(namespaceName, policies))
                .thenCompose(__ -> {
                    int maxNamespacesPerTenant = pulsar().getConfiguration().getMaxNamespacesPerTenant();
                    // no distributed locks are added here.In a concurrent scenario, the threshold will be exceeded.
                    if (maxNamespacesPerTenant > 0) {
                        return tenantResources().getListOfNamespacesAsync(namespaceName.getTenant())
                                .thenAccept(namespaces -> {
                                    if (namespaces != null && namespaces.size() > maxNamespacesPerTenant) {
                                        throw new RestException(Status.PRECONDITION_FAILED,
                                                "Exceed the maximum number of namespace in tenant :"
                                                        + namespaceName.getTenant());
                                    }
                                });
                    }
                    return CompletableFuture.completedFuture(null);
                })
                .thenCompose(__ -> namespaceResources().createPoliciesAsync(namespaceName, policies))
                .thenAccept(__ -> log.info()
                        .attr("namespace", namespaceName)
                        .log("Created namespace"));
    }

    /**
     * Maximum number of in-flight per-topic stats requests when serving a namespace-scoped stats request.
     * A namespace can contain thousands of topics, so issuing all requests at once would put an
     * unbounded load on the brokers and on the internal admin client.
     */
    private static final int MAX_CONCURRENT_TOPIC_STATS_REQUESTS = 32;

    /**
     * Collect the stats of every topic in the namespace.
     *
     * <p>Stats are only available for topics that are loaded on their owning broker. The per-topic
     * requests are issued through the internal admin client so that each request is redirected to
     * the broker that owns the topic. A sliding window limits the number of in-flight requests.
     * Failures of individual topics (for example a topic that is not loaded) are logged at DEBUG
     * and the topic is omitted from the result, so that a single unavailable topic does not fail
     * the whole namespace request.
     */
    protected CompletableFuture<Map<String, TopicStats>> internalGetTopicsStatsAsync(
            List<String> topics, GetStatsOptions statsOptions) {
        Map<String, TopicStats> result = new ConcurrentHashMap<>();
        List<CompletableFuture<Void>> tasks = new ArrayList<>(topics.size());
        List<CompletableFuture<Void>> window = new ArrayList<>(MAX_CONCURRENT_TOPIC_STATS_REQUESTS);
        for (int i = 0; i < MAX_CONCURRENT_TOPIC_STATS_REQUESTS; i++) {
            window.add(CompletableFuture.completedFuture(null));
        }
        for (int i = 0; i < topics.size(); i++) {
            final String topic = topics.get(i);
            final int slot = i % MAX_CONCURRENT_TOPIC_STATS_REQUESTS;
            CompletableFuture<Void> task = window.get(slot)
                    .thenCompose(__ -> fetchTopicStatsAsync(topic, statsOptions))
                    .thenAccept(stats -> {
                        if (stats != null) {
                            result.put(topic, stats);
                        }
                    });
            window.set(slot, task);
            tasks.add(task);
        }
        return FutureUtil.waitForAll(tasks).thenApply(__ -> new TreeMap<>(result));
    }

    private CompletableFuture<TopicStats> fetchTopicStatsAsync(String topic, GetStatsOptions statsOptions) {
        return validateTopicOperationAsync(TopicName.get(topic), TopicOperation.GET_STATS)
                .thenCompose(__ -> {
                    try {
                        return pulsar().getAdminClient().topics().getStatsAsync(topic, statsOptions);
                    } catch (PulsarServerException e) {
                        return FutureUtil.<TopicStats>failedFuture(e);
                    }
                })
                .exceptionally(ex -> {
                    log.debug()
                            .attr("topic", topic)
                            .exception(ex)
                            .log("Failed to get stats for topic; omitting it from namespace stats");
                    return null;
                });
    }

    protected CompletableFuture<List<String>> internalGetListOfTopics(AsyncResponse response, Policies policies,
                                                                      CommandGetTopicsOfNamespace.Mode mode) {
        // Use maxTopicListInFlightLimiter to limit inflight get topic listing responses
        // to avoid OOME caused by a lot of clients using HTTP service lookups to list topics
        switch (mode) {
            case ALL:
                // The non-persistent topics are collected first from the bundle listings, which acquire permits
                // from the same limiter, possibly on this broker, so no permits are held while waiting for them.
                // The listing then acquires permits once, for the whole topic list, with the estimate of the ALL
                // listing, so that it doesn't hold permits for one part while waiting for permits for the other.
                return TopicListResponseMemoryLimiter.listTopicsAfterCollecting(pulsar().getBrokerService(),
                        response, TopicListing.namespaceTopics(namespaceName.toString(), mode), null,
                        () -> internalGetNonPersistentTopics(policies),
                        nonPersistentTopics -> pulsar().getNamespaceService().getListOfPersistentTopics(namespaceName)
                                .thenApply(persistentTopics ->
                                        ListUtils.union(persistentTopics, nonPersistentTopics)));
            case NON_PERSISTENT:
                return listNonPersistentTopicsWithMemoryLimit(response, policies);
            case PERSISTENT:
            default:
                return listPersistentTopicsWithMemoryLimit(response);
        }
    }

    private CompletableFuture<List<String>> listPersistentTopicsWithMemoryLimit(AsyncResponse response) {
        return TopicListResponseMemoryLimiter.listTopics(pulsar().getBrokerService(), response,
                TopicListing.namespaceTopics(namespaceName.toString(), CommandGetTopicsOfNamespace.Mode.PERSISTENT),
                null, () -> pulsar().getNamespaceService().getListOfPersistentTopics(namespaceName));
    }

    private CompletableFuture<List<String>> listNonPersistentTopicsWithMemoryLimit(AsyncResponse response,
                                                                                   Policies policies) {
        // the non-persistent topics are collected from the bundle topic listings of the bundle owners
        return TopicListResponseMemoryLimiter.listTopicsFromOtherListings(pulsar().getBrokerService(), response,
                () -> internalGetNonPersistentTopics(policies));
    }

    protected CompletableFuture<List<String>> internalGetNonPersistentTopics(Policies policies) {
        final List<CompletableFuture<List<String>>> futures = new ArrayList<>();
        final List<String> boundaries = policies.bundles.getBoundaries();
        for (int i = 0; i < boundaries.size() - 1; i++) {
            final String bundle = String.format("%s_%s", boundaries.get(i), boundaries.get(i + 1));
            try {
                futures.add(pulsar().getAdminClient().topics()
                        .getListInBundleAsync(namespaceName.toString(), bundle));
            } catch (PulsarServerException e) {
                throw new RestException(e);
            }
        }
        return FutureUtil.waitForAll(futures)
                .thenApply(__ -> {
                    final List<String> topics = new ArrayList<>();
                    for (int i = 0; i < futures.size(); i++) {
                        List<String> topicList = futures.get(i).join();
                        if (topicList != null) {
                            topics.addAll(topicList);
                        }
                    }
                    return topics.stream().filter(name -> !TopicName.get(name).isPersistent())
                            .collect(Collectors.toList());
                });
    }

    /**
     * Delete the namespace and retry to resolve some topics that were not created successfully(in metadata)
     * during the deletion.
     */
    protected @NonNull CompletableFuture<Void> internalDeleteNamespaceAsync(boolean force) {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        internalRetryableDeleteNamespaceAsync0(force, 5, future);
        return future;
    }
    private void internalRetryableDeleteNamespaceAsync0(boolean force, int retryTimes,
                                                        @NonNull CompletableFuture<Void> callback) {
        precheckWhenDeleteNamespace(namespaceName, force)
                .thenCompose(policies -> {
                    final CompletableFuture<List<String>> topicsFuture;
                    if (policies == null || !pulsar().getBrokerService()
                            .isCurrentClusterAllowed(namespaceName, policies)) {
                        topicsFuture = pulsar().getNamespaceService().getListOfPersistentTopics(namespaceName);
                    } else {
                        topicsFuture = pulsar().getNamespaceService().getFullListOfTopics(namespaceName);
                    }
                    return topicsFuture.thenCompose(allTopics ->
                            pulsar().getNamespaceService().getFullListOfPartitionedTopic(namespaceName)
                                    .thenCombine(listScalableTopicsAsync(), (allPartitionedTopics, allScalable) -> {
                                        List<List<String>> topicsSum = new ArrayList<>(3);
                                        topicsSum.add(allTopics);
                                        topicsSum.add(allPartitionedTopics);
                                        topicsSum.add(allScalable);
                                        return topicsSum;
                                    }))
                            .thenCompose(topics -> {
                                List<String> allTopics = topics.get(0);
                                Set<String> allUserCreatedTopics = new HashSet<>();
                                List<String> allPartitionedTopics = topics.get(1);
                                Set<String> allUserCreatedPartitionTopics = new HashSet<>();
                                List<String> allScalableTopics = topics.get(2);
                                boolean hasNonSystemTopic = false;
                                Set<String> allSystemTopics = new HashSet<>();
                                Set<String> allPartitionedSystemTopics = new HashSet<>();
                                Set<String> topicPolicy = new HashSet<>();
                                Set<String> partitionedTopicPolicy = new HashSet<>();
                                for (String topic : allTopics) {
                                    if (!pulsar().getBrokerService().isSystemTopic(TopicName.get(topic))) {
                                        hasNonSystemTopic = true;
                                        allUserCreatedTopics.add(topic);
                                    } else {
                                        if (SystemTopicNames.isTopicPoliciesSystemTopic(topic)) {
                                            topicPolicy.add(topic);
                                        } else if (!isDeletedAlongWithUserCreatedTopic(topic)) {
                                            allSystemTopics.add(topic);
                                        }
                                    }
                                }
                                for (String topic : allPartitionedTopics) {
                                    if (!pulsar().getBrokerService().isSystemTopic(TopicName.get(topic))) {
                                        hasNonSystemTopic = true;
                                        allUserCreatedPartitionTopics.add(topic);
                                    } else {
                                        if (SystemTopicNames.isTopicPoliciesSystemTopic(topic)) {
                                            partitionedTopicPolicy.add(topic);
                                        } else {
                                            allPartitionedSystemTopics.add(topic);
                                        }
                                    }
                                }
                                if (!force) {
                                    if (hasNonSystemTopic || !allScalableTopics.isEmpty()) {
                                        throw new RestException(Status.CONFLICT, "Cannot delete non empty namespace");
                                    }
                                }
                                final CompletableFuture<Void> markDeleteFuture;
                                if (policies != null && policies.deleted) {
                                    markDeleteFuture = CompletableFuture.completedFuture(null);
                                } else {
                                    markDeleteFuture = namespaceResources().setPoliciesAsync(namespaceName, old -> {
                                        old.deleted = true;
                                        return old;
                                    });
                                }
                                return markDeleteFuture.thenCompose(__ ->
                                                internalDeleteTopicsAsync(allUserCreatedTopics))
                                        .thenCompose(ignore ->
                                                internalDeletePartitionedTopicsAsync(allUserCreatedPartitionTopics))
                                        // Like the regular topics, before the system topics: deleting a segment
                                        // topic deletes its topic policies
                                        .thenCompose(ignore ->
                                                internalDeleteScalableTopicsAsync(allScalableTopics))
                                        .thenCompose(ignore ->
                                                internalDeleteTopicsAsync(allSystemTopics))
                                        .thenCompose(ignore ->
                                                internalDeletePartitionedTopicsAsync(allPartitionedSystemTopics))
                                        .thenCompose(ignore ->
                                                internalDeleteTopicsAsync(topicPolicy))
                                        .thenCompose(ignore ->
                                                internalDeletePartitionedTopicsAsync(partitionedTopicPolicy));
                            });
                })
                .thenCompose(ignore -> pulsar().getNamespaceService()
                        .getNamespaceBundleFactory().getBundlesAsync(namespaceName))
                .thenCompose(bundles -> FutureUtil.waitForAll(bundles.getBundles().stream()
                        .map(bundle -> pulsar().getNamespaceService().checkOwnershipPresentAsync(bundle)
                                .thenCompose(present -> {
                                    // check if the bundle is owned by any broker,
                                    // if not then we do not need to delete the bundle
                                    if (present) {
                                        PulsarAdmin admin;
                                        try {
                                            admin = pulsar().getAdminClient();
                                        } catch (PulsarServerException ex) {
                                            log.error()
                                                    .exception(ex)
                                                    .log("Get admin client error when preparing to delete topics.");
                                            return FutureUtil.failedFuture(ex);
                                        }
                                        log.info()
                                                .attr("namespace", namespaceName)
                                                .attr("bundleRange", bundle.getBundleRange())
                                                .log("Deleting namespace bundle");
                                        return admin.namespaces().deleteNamespaceBundleAsync(namespaceName.toString(),
                                                bundle.getBundleRange(), force);
                                    } else {
                                        log.warn()
                                                .attr("namespace", namespaceName)
                                                .attr("bundleRange", bundle.getBundleRange())
                                                .log("Skipping deleting namespace bundle as it's not owned by any"
                                                        + " broker");
                                    }
                                    return CompletableFuture.completedFuture(null);
                                })
                        ).collect(Collectors.toList())))
                .thenCompose(ignore -> internalClearZkSources())
                .whenComplete((result, error) -> {
                    if (error != null) {
                        final Throwable rc = FutureUtil.unwrapCompletionException(error);
                        final String notEmptyPath = getNotEmptyPath(rc);
                        if (notEmptyPath != null) {
                            log.info()
                                    .attr("namespace", namespaceName)
                                    .attr("path", notEmptyPath)
                                    .log("In-flight topics during namespace deletion, retrying");
                            final int next = retryTimes - 1;
                            if (next > 0) {
                                // async recursive
                                internalRetryableDeleteNamespaceAsync0(force, next, callback);
                            } else {
                                callback.completeExceptionally(
                                        new RestException(Status.CONFLICT, "The broker still have in-flight topics"
                                                + " created during namespace deletion (path " + notEmptyPath + ") "
                                                + "is not empty on metadata store, please try again."));
                                // drop out recursive
                            }
                            return;
                        }
                        callback.completeExceptionally(error);
                        return;
                    }
                    callback.complete(result);
                });
    }

    /**
     * The path of the node that a metadata store refused to delete because it has children, or null for any other
     * error. ZooKeeper reports it as the cause of a {@link MetadataStoreException}, Oxia as a
     * {@link MetadataStoreException.NotEmptyException}.
     */
    private static String getNotEmptyPath(Throwable ex) {
        if (ex instanceof MetadataStoreException.NotEmptyException notEmpty) {
            return notEmpty.getPath();
        }
        if (ex instanceof MetadataStoreException && ex.getCause() instanceof KeeperException.NotEmptyException ne) {
            return ne.getPath();
        }
        return null;
    }

    // Cluster service URLs are not validated as strict URIs, so keep URL(String)'s lenient parsing.
    @SuppressWarnings("deprecation")
    private static URL parseUrl(String serviceUrl) throws MalformedURLException {
        return new URL(serviceUrl);
    }

    private boolean isDeletedAlongWithUserCreatedTopic(String topic) {
        // The transaction pending ack topic will be deleted while topic unsubscribe corresponding subscription.
        return topic.endsWith(SystemTopicNames.PENDING_ACK_STORE_SUFFIX);
    }

    private CompletableFuture<Void> internalDeletePartitionedTopicsAsync(Set<String> topicNames) {
        if (CollectionUtils.isEmpty(topicNames)) {
            return CompletableFuture.completedFuture(null);
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (String topicName : topicNames) {
            TopicName tn = TopicName.get(topicName);
            futures.add(pulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                    .runWithMarkDeleteAsync(tn,
                            () -> namespaceResources().getPartitionedTopicResources().deletePartitionedTopicAsync(tn)));
        }
        return FutureUtil.waitForAll(futures);
    }

    private CompletableFuture<Void> internalDeleteTopicsAsync(Set<String> topicNames) {
        if (CollectionUtils.isEmpty(topicNames)) {
            return CompletableFuture.completedFuture(null);
        }
        PulsarAdmin admin;
        try {
            admin = pulsar().getAdminClient();
        } catch (Exception ex) {
            log.error()
                    .exception(ex)
                    .log("Get admin client error when preparing to delete topics.");
            return FutureUtil.failedFuture(ex);
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (String topicName : topicNames) {
            futures.add(admin.topics().deleteAsync(topicName, true));
        }
        return FutureUtil.waitForAll(futures);
    }

    private CompletableFuture<List<String>> listScalableTopicsAsync() {
        ScalableTopicResources resources = pulsar().getPulsarResources().getScalableTopicResources();
        return resources != null
                ? resources.listScalableTopicsWithRecordAsync(namespaceName)
                : CompletableFuture.completedFuture(List.of());
    }

    /**
     * Delete the scalable topics through the scalable-topic delete, which also deletes their segment topics and
     * their schema. Then delete the segment topics still in the namespace: the scalable-topic delete makes a single
     * attempt at each of its segment topics, and one left behind keeps the namespace from being deleted.
     */
    private CompletableFuture<Void> internalDeleteScalableTopicsAsync(List<String> scalableTopics) {
        return deleteWithAdminAsync(scalableTopics,
                        (admin, topic) -> admin.scalableTopics().deleteScalableTopicAsync(topic, true))
                .thenCompose(__ -> pulsar().getPulsarResources().getTopicResources()
                        .listSegmentTopicsAsync(namespaceName))
                .thenCompose(segmentTopics -> deleteWithAdminAsync(segmentTopics,
                        (admin, segmentTopic) -> admin.scalableTopics().deleteSegmentAsync(segmentTopic, true)));
    }

    private CompletableFuture<Void> deleteWithAdminAsync(
            List<String> names, BiFunction<PulsarAdmin, String, CompletableFuture<Void>> delete) {
        if (names.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        PulsarAdmin admin;
        try {
            admin = pulsar().getAdminClient();
        } catch (Exception ex) {
            log.error()
                    .exception(ex)
                    .log("Get admin client error when preparing to delete topics.");
            return FutureUtil.failedFuture(ex);
        }
        return FutureUtil.waitForAll(names.stream().map(name -> delete.apply(admin, name)).toList());
    }

    private CompletableFuture<Policies> precheckWhenDeleteNamespace(NamespaceName nsName, boolean force) {
        CompletableFuture<Policies> preconditionCheck =
                validateTenantOperationAsync(nsName.getTenant(), TenantOperation.DELETE_NAMESPACE)
                        .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                        .thenCompose(__ -> {
                            if (force && !pulsar().getConfiguration().isForceDeleteNamespaceAllowed()) {
                                throw new RestException(Status.METHOD_NOT_ALLOWED,
                                        "Broker doesn't allow forced deletion of namespaces");
                            }
                            return CompletableFuture.completedFuture(null);
                        })
                        .thenCompose(__ -> namespaceResources().getPoliciesAsync(nsName))
                        .thenCompose(policiesOpt -> {
                            if (policiesOpt.isEmpty()) {
                                throw new RestException(Status.NOT_FOUND, "Namespace " + nsName + " does not exist.");
                            }
                            Policies policies = policiesOpt.get();
                            String cluster = policies.getClusterThatCanDeleteNamespace();
                            if (cluster == null) {
                                // There are still more than one clusters configured for the global namespace
                                throw new RestException(Status.PRECONDITION_FAILED,
                                    "Cannot delete the global namespace " + nsName + ". There are still more than "
                                    + "one replication clusters configured or replication clusters is empty.");
                            }
                            if (!cluster.equals(config().getClusterName())) {
                                // the only replication cluster is other cluster, redirect
                                return clusterResources().getClusterAsync(cluster)
                                        .thenCompose(replClusterDataOpt -> {
                                            ClusterData replClusterData = replClusterDataOpt
                                                    .orElseThrow(() -> new RestException(Status.NOT_FOUND,
                                                            "Cluster " + cluster + " does not exist"));
                                            URL replClusterUrl;
                                            try {
                                                if (!replClusterData.isBrokerClientTlsEnabled()) {
                                                    replClusterUrl = parseUrl(replClusterData.getServiceUrl());
                                                } else if (StringUtils.isNotBlank(replClusterData.getServiceUrlTls())) {
                                                    replClusterUrl = parseUrl(replClusterData.getServiceUrlTls());
                                                } else {
                                                    throw new RestException(Status.PRECONDITION_FAILED,
                                                    "The replication cluster does not provide TLS encrypted service");
                                                }
                                            } catch (MalformedURLException checkedEx) {
                                                throw new RestException(checkedEx);
                                            }
                                            URI redirect = UriBuilder.fromUri(uri.getRequestUri())
                                                    .host(replClusterUrl.getHost())
                                                    .port(replClusterUrl.getPort())
                                                    .replaceQueryParam("authoritative", false).build();
                                                log.debug()
                                                        .attr("redirect", redirect)
                                                        .attr("cluster", cluster)
                                                        .log("Redirecting the rest call");
                                                        throw new WebApplicationException(
                                                                Response.temporaryRedirect(redirect)
                                                                        .build());
                                        });
                            }
                            return CompletableFuture.completedFuture(policies);
                        });
        return preconditionCheck;
    }

    // clear zk-node resources for deleting namespace
    protected CompletableFuture<Void> internalClearZkSources() {
        // clear resource of `/namespace/{namespaceName}` for zk-node
        return namespaceResources().deleteNamespaceAsync(namespaceName)
                .thenCompose(ignore -> namespaceResources().getPartitionedTopicResources()
                        .clearPartitionedTopicMetadataAsync(namespaceName))
                // clear the node of the scalable topic records
                .thenCompose(ignore -> {
                    ScalableTopicResources scalableTopicResources =
                            pulsar().getPulsarResources().getScalableTopicResources();
                    return scalableTopicResources != null
                            ? scalableTopicResources.clearNamespaceAsync(namespaceName)
                            : CompletableFuture.completedFuture(null);
                })
                // clear resource for manager-ledger z-node
                .thenCompose(ignore -> pulsar().getPulsarResources().getTopicResources()
                        .clearDomainPersistence(namespaceName))
                .thenCompose(ignore -> pulsar().getPulsarResources().getTopicResources()
                        .clearSegmentDomainPersistence(namespaceName))
                .thenCompose(ignore -> pulsar().getPulsarResources().getTopicResources()
                        .clearNamespacePersistence(namespaceName))
                // we have successfully removed all the ownership for the namespace, the policies
                // z-node can be deleted now
                .thenCompose(ignore -> namespaceResources().deletePoliciesAsync(namespaceName))
                // clear z-node of local policies
                .thenCompose(ignore -> getLocalPolicies().deleteLocalPoliciesAsync(namespaceName))
                // clear /loadbalance/bundle-data
                .thenCompose(ignore ->
                        loadBalanceResources().getBundleDataResources().deleteBundleDataAsync(namespaceName));

    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalDeleteNamespaceBundleAsync(String bundleRange, boolean authoritative,
                                                                         boolean force) {
        log.info()
                .attr("namespace", namespaceName)
                .attr("bundleRange", bundleRange)
                .attr("authoritative", authoritative)
                .attr("force", force)
                .log("Deleting namespace bundle");
        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.DELETE_BUNDLE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenCompose(policies -> {
                    CompletableFuture<Void> future = CompletableFuture.completedFuture(null);
                    String cluster = policies.getClusterThatCanDeleteNamespace();
                    if (cluster == null) {
                        // There are still more than one clusters configured for the global namespace
                        throw new RestException(Status.PRECONDITION_FAILED, "Cannot delete the global namespace "
                                + namespaceName
                                + ". There are still more than one replication clusters configured.");
                    }
                    if (!cluster.equals(config().getClusterName())) {
                        // the only replication cluster is other cluster, redirect
                        future = clusterResources().getClusterAsync(cluster)
                                .thenCompose(clusterData -> {
                                    if (clusterData.isEmpty()) {
                                        throw new RestException(Status.NOT_FOUND,
                                                "Cluster " + cluster + " does not exist");
                                    }
                                    ClusterData replClusterData = clusterData.get();
                                    URL replClusterUrl;
                                    try {
                                        if (!config().isTlsEnabled() || !isRequestHttps()) {
                                            replClusterUrl = new URL(replClusterData.getServiceUrl());
                                        } else if (StringUtils.isNotBlank(replClusterData.getServiceUrlTls())) {
                                            replClusterUrl = new URL(replClusterData.getServiceUrlTls());
                                        } else {
                                            throw new RestException(Status.PRECONDITION_FAILED,
                                                    "The replication cluster does not provide TLS encrypted "
                                                            + "service");
                                        }
                                    } catch (MalformedURLException malformedURLException) {
                                        throw new RestException(malformedURLException);
                                    }

                                    URI redirect =
                                            UriBuilder.fromUri(uri.getRequestUri()).host(replClusterUrl.getHost())
                                                    .port(replClusterUrl.getPort())
                                                    .replaceQueryParam("authoritative", false).build();
                                        log.debug()
                                                .attr("redirect", redirect)
                                                .attr("cluster", cluster)
                                                .log("Redirecting the rest call");
                                                                        throw new WebApplicationException(
                                            Response.temporaryRedirect(redirect).build());
                                });
                    }
                    return future
                            .thenCompose(__ ->
                                    validateNamespaceBundleOwnershipAsync(namespaceName, bundleRange,
                                            authoritative, true))
                            .thenCompose(bundle -> {
                                CompletableFuture<Void> validateEmptyBundleFuture =
                                        CompletableFuture.completedFuture(null);
                                if (!force) {
                                    validateEmptyBundleFuture = pulsar().getNamespaceService()
                                            .getListOfPersistentTopics(namespaceName)
                                            .thenCompose(topics -> {
                                                List<CompletableFuture<NamespaceBundle>> futures = new ArrayList<>();
                                                for (String topic : topics) {
                                                    futures.add(pulsar().getNamespaceService()
                                                            .getBundleAsync(TopicName.get(topic))
                                                            .thenCompose(topicBundle -> {
                                                                if (bundle.equals(topicBundle)) {
                                                                    throw new RestException(Status.CONFLICT,
                                                                            "Cannot delete non empty bundle");
                                                                }
                                                                return CompletableFuture.completedFuture(null);
                                                            }));
                                                }
                                                return FutureUtil.waitForAll(futures);
                                            });
                                }
                                return validateEmptyBundleFuture
                                        .thenCompose(___ -> pulsar().getNamespaceService()
                                                .removeOwnedServiceUnitAsync(bundle))
                                        .thenRun(() -> pulsar().getBrokerService().getBundleStats()
                                                .remove(bundle.toString()));
                            });
                });
    }

    protected CompletableFuture<Void> internalGrantPermissionOnNamespaceAsync(String role, Set<AuthAction> actions) {
        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.GRANT_PERMISSION)
                .thenAccept(__ -> {
                    checkNotNull(role, "Role should not be null");
                    checkNotNull(actions, "Actions should not be null");
                }).thenCompose(__ ->
                        getAuthorizationService().grantPermissionAsync(namespaceName, actions, role, null))
                .thenAccept(unused ->
                        log.info()
                                .attr("role", role)
                                .attr("actions", actions)
                                .attr("namespace", namespaceName)
                                .log("Successfully granted access for role : - namespaceName"))
                .exceptionally(ex -> {
                    Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                    //The IllegalArgumentException and the IllegalStateException were historically thrown by the
                    // grantPermissionAsync method, so we catch them here to ensure backwards compatibility.
                    if (realCause instanceof MetadataStoreException.NotFoundException
                            || realCause instanceof IllegalArgumentException) {
                        log.warn()
                                .attr("namespace", namespaceName)
                                .exception(ex)
                                .log("Failed to set permissions for namespace : does not exist");
                        throw new RestException(Status.NOT_FOUND, "Topic's namespace does not exist");
                    } else if (realCause instanceof MetadataStoreException.BadVersionException
                            || realCause instanceof IllegalStateException) {
                        log.warn()
                                .attr("namespace", namespaceName)
                                .exceptionMessage(ex.getCause())
                                .exception(ex)
                                .log("Failed to set permissions for namespace");
                        throw new RestException(Status.CONFLICT, "Concurrent modification");
                    } else {
                        if (isNot307And4xxException(ex)) {
                            log.error()
                                    .attr("namespace", namespaceName)
                                    .exception(ex)
                                    .log("Failed to get permissions for namespace");
                        }
                        throw new RestException(realCause);
                    }
                });
    }

    protected CompletableFuture<Void> internalGrantPermissionOnTopicsAsync(List<GrantTopicPermissionOptions> options) {
        return checkNamespace(options.stream().map(o -> TopicName.get(o.getTopic()).getNamespace()))
                .thenCompose(__ -> validateAdminAccessForTenantAsync(
                        TopicName.get(options.get(0).getTopic()).getTenant())
                ).thenCompose(__ -> internalCheckTopicExists(options.stream().map(o -> TopicName.get(o.getTopic()))))
                .thenCompose(__ -> getAuthorizationService().grantPermissionAsync(options))
                .thenAccept(unused -> log.info()
                        .attr("options", options)
                        .log("Successfully granted access"))
                .exceptionally(ex -> {
                    Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                    //The IllegalArgumentException and the IllegalStateException were historically thrown by the
                    // grantPermissionAsync method, so we catch them here to ensure backwards compatibility.
                    if (realCause instanceof MetadataStoreException.NotFoundException
                            || realCause instanceof IllegalArgumentException) {
                        log.warn()
                                .attr("namespace", namespaceName)
                                .exception(ex)
                                .log("Failed to grant permissions for namespace : does not exist");
                        throw new RestException(Status.NOT_FOUND, "Topic's namespace does not exist");
                    } else if (realCause instanceof MetadataStoreException.BadVersionException
                            || realCause instanceof IllegalStateException) {
                        log.warn()
                                .attr("namespace", namespaceName)
                                .exceptionMessage(ex.getCause())
                                .exception(ex)
                                .log("Failed to grant permissions for namespace");
                        throw new RestException(Status.CONFLICT, "Concurrent modification");
                    } else {
                        if (isNot307And4xxException(ex)) {
                            log.error()
                                    .attr("namespace", namespaceName)
                                    .exception(ex)
                                    .log("Failed to grant permissions for namespace");
                        }
                        throw new RestException(realCause);
                    }
                });
    }

    protected CompletableFuture<Void> internalRevokePermissionOnTopicsAsync(
            List<RevokeTopicPermissionOptions> options) {
        return checkNamespace(options.stream().map(o -> TopicName.get(o.getTopic()).getNamespace()))
                .thenCompose(__ -> validateAdminAccessForTenantAsync(
                        TopicName.get(options.get(0).getTopic()).getTenant()))
                .thenCompose(__ -> internalCheckTopicExists(options.stream().map(o -> TopicName.get(o.getTopic()))))
                .thenCompose(__ -> getAuthorizationService().revokePermissionAsync(options))
                .thenAccept(unused -> log.info()
                        .attr("options", options)
                        .log("Successfully revoked access"))
                .exceptionally(ex -> {
                    Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                    //The IllegalArgumentException and the IllegalStateException were historically thrown by the
                    // grantPermissionAsync method, so we catch them here to ensure backwards compatibility.
                    if (realCause instanceof MetadataStoreException.NotFoundException
                            || realCause instanceof IllegalArgumentException) {
                        log.warn()
                                .attr("namespace", namespaceName)
                                .exception(ex)
                                .log("Failed to revoke permissions for namespace : does not exist");
                        throw new RestException(Status.NOT_FOUND, "Topic's namespace does not exist");
                    } else if (realCause instanceof MetadataStoreException.BadVersionException
                            || realCause instanceof IllegalStateException) {
                        log.warn()
                                .attr("namespace", namespaceName)
                                .exceptionMessage(ex.getCause())
                                .exception(ex)
                                .log("Failed to revoke permissions for namespace");
                        throw new RestException(Status.CONFLICT, "Concurrent modification");
                    } else {
                        if (isNot307And4xxException(ex)) {
                            log.error()
                                    .attr("namespace", namespaceName)
                                    .exception(ex)
                                    .log("Failed to revoke permissions for namespace");
                        }
                        throw new RestException(realCause);
                    }
                });
    }

    private CompletableFuture<Void> checkNamespace(Stream<String> namespaces) {
        boolean sameNamespace = namespaces.distinct().count() == 1;
        if (!sameNamespace) {
            return FutureUtil.failedFuture(
                    new RestException(Status.BAD_REQUEST, "The namespace should be the same"));
        }
        return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> internalCheckTopicExists(Stream<TopicName> topicNameStream) {
        List<TopicName> topicNames = topicNameStream.collect(Collectors.toList());
        return CompletableFuture.allOf(topicNames.stream().map(topic -> internalCheckTopicExists(topic))
                .toArray(CompletableFuture[]::new));
    }

    protected CompletableFuture<Void> internalGrantPermissionOnSubscriptionAsync(String subscription,
                                                                                Set<String> roles) {
        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.GRANT_PERMISSION)
                .thenAccept(__ -> {
                    checkNotNull(subscription, "Subscription should not be null");
                    checkNotNull(roles, "Roles should not be null");
                })
                .thenCompose(__ -> getAuthorizationService()
                        .grantSubscriptionPermissionAsync(namespaceName, subscription, roles, null))
                .thenAccept(unused -> {
                    log.info()
                            .attr("role", roles)
                            .attr("subscription", subscription)
                            .attr("namespace", namespaceName)
                            .log("Successfully granted permission on subscription for role: - namespaceName");
                })
                .exceptionally(ex -> {
                    Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                    //The IllegalArgumentException and the IllegalStateException were historically thrown by the
                    // grantPermissionAsync method, so we catch them here to ensure backwards compatibility.
                    if (realCause instanceof MetadataStoreException.NotFoundException
                            || realCause instanceof IllegalArgumentException) {
                        log.warn()
                                .attr("namespace", namespaceName)
                                .exceptionMessage(realCause)
                                .log("Failed to set permissions for namespace : does not exist");
                        throw new RestException(Status.NOT_FOUND, "Namespace does not exist");
                    } else if (realCause instanceof MetadataStoreException.BadVersionException
                            || realCause instanceof IllegalStateException) {
                        log.warn()
                                .attr("namespace", namespaceName)
                                .exceptionMessage(realCause)
                                .log("Failed to set permissions for namespace : concurrent modification");
                        throw new RestException(Status.CONFLICT, "Concurrent modification");
                    } else {
                        if (isNot307And4xxException(realCause)) {
                            log.error()
                                    .attr("namespace", namespaceName)
                                    .exceptionMessage(realCause)
                                    .log("Failed to get permissions for namespace");
                        }
                        throw new RestException(realCause);
                    }
                });
    }

    protected CompletableFuture<Void> internalRevokePermissionsOnNamespaceAsync(String role) {
        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.REVOKE_PERMISSION)
                .thenAccept(__ -> checkNotNull(role, "Role should not be null"))
                .thenCompose(__ -> getAuthorizationService().revokePermissionAsync(namespaceName, role));
    }

    protected CompletableFuture<Void> internalRevokePermissionsOnSubscriptionAsync(String subscriptionName,
                                                                                  String role) {
        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.REVOKE_PERMISSION)
                .thenAccept(__ -> {
                    checkNotNull(subscriptionName, "SubscriptionName should not be null");
                    checkNotNull(role, "Role should not be null");
                })
                .thenCompose(__ -> getAuthorizationService().revokeSubscriptionPermissionAsync(namespaceName,
                        subscriptionName, role, null/* additional auth-data json */));
    }

    /**
     * Directly get the replication clusters for a namespace, without checking allowed clusters.
     */
    protected CompletableFuture<Set<String>> internalGetNamespaceReplicationClustersAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.REPLICATION, PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies -> policies.replication_clusters);
    }

    @SuppressWarnings("checkstyle:WhitespaceAfter")
    protected CompletableFuture<Void> internalSetNamespaceReplicationClusters(List<String> clusterIds,
                                                                              boolean compareTopicPartitions) {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.REPLICATION, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenApply(__ -> {
                    if (CollectionUtils.isEmpty(clusterIds)) {
                        throw new RestException(Status.PRECONDITION_FAILED, "ClusterIds should not be null or empty");
                    }
                    return Sets.newHashSet(clusterIds);
                }).thenCompose(replicationClusterSet -> clustersAsync()
                        .thenCompose(clusters -> {
                            List<CompletableFuture<Void>> futures =
                                    replicationClusterSet.stream().map(clusterId -> {
                                        if (!clusters.contains(clusterId)) {
                                            throw new RestException(Status.FORBIDDEN,
                                                    "Invalid cluster id: " + clusterId);
                                        }
                                        return validatePeerClusterConflictAsync(clusterId, replicationClusterSet)
                                            .thenCompose(__ -> getNamespacePoliciesAsync(this.namespaceName)
                                                .thenCompose(nsPolicies -> {
                                                    if (!Policies.checkNewReplicationClusters(nsPolicies,
                                                            replicationClusterSet)) {
                                                        String msg = String.format("Cluster [%s] is not in the "
                                                                + "list of allowed clusters list for namespace "
                                                                + "[%s]", clusterId, namespaceName.toString());
                                                        log.info(msg);
                                                        throw new RestException(Status.BAD_REQUEST, msg);
                                                    }
                                                    return validateClusterForTenantAsync(
                                                            namespaceName.getTenant(), clusterId);
                                                }));
                                    }).collect(Collectors.toList());
                            return FutureUtil.waitForAll(futures).thenApply(__ -> replicationClusterSet);
                        }))
                .thenCompose(replicationClusterSet -> {
                    if (!compareTopicPartitions) {
                        return CompletableFuture.completedFuture(replicationClusterSet);
                    }
                    return getNamespacePoliciesAsync(namespaceName)
                        .thenCompose(policies ->
                            validateReplicationClusterCompatibility(replicationClusterSet,
                            policies.replication_clusters))
                        .thenApply(__ -> replicationClusterSet);
                }).thenCompose(replicationClusterSet -> updatePoliciesAsync(namespaceName, policies -> {
                    policies.replication_clusters = replicationClusterSet;
                    return policies;
                }));
    }

    /**
     * Validates compatibility between clusters when enabling namespace-level replication.
     * This validation is only performed for newly added clusters.
     * This includes:
     * <ul>
     *   <li>All topics' partitions that have been created should be the same across clusters,
     *       including the __change_events system topic</li>
     *   <li>Auto-creation policies between clusters should be the same, including broker-level
     *       and namespace-level settings</li>
     * </ul>
     *
     * @param replicationClusterSet the new set of clusters to be configured
     * @param existingClusters the existing set of replication clusters
     * @return a CompletableFuture that completes when validation passes, or fails with RestException
     */
    private CompletableFuture<Void> validateReplicationClusterCompatibility(Set<String> replicationClusterSet,
                                                                             Set<String> existingClusters) {
        String localCluster = pulsar().getConfiguration().getClusterName();

        // Skip validation if local cluster is not in the replication set
        if (!replicationClusterSet.contains(localCluster)) {
            return CompletableFuture.completedFuture(null);
        }

        // Find newly added clusters
        Set<String> newlyAddedClusters = new HashSet<>(replicationClusterSet);
        if (existingClusters != null) {
            newlyAddedClusters.removeAll(existingClusters);
        }

        if (newlyAddedClusters.isEmpty()) {
            // No new clusters added, skip validation
            return CompletableFuture.completedFuture(null);
        }

        List<String> newRemoteClusters = newlyAddedClusters.stream()
                .filter(cluster -> !cluster.equals(localCluster))
                .collect(Collectors.toList());

        if (newRemoteClusters.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }

        // Validate compatibility with each newly added remote cluster
        List<CompletableFuture<Void>> validationFutures = newRemoteClusters.stream()
                .map(remoteCluster -> validateClusterPairCompatibility(localCluster, remoteCluster))
                .collect(Collectors.toList());

        return FutureUtil.waitForAll(validationFutures);
    }

    /**
     * Validates compatibility between the local cluster and a remote cluster.
     */
    private CompletableFuture<Void> validateClusterPairCompatibility(String localCluster, String remoteCluster) {
        return clusterResources().getClusterAsync(remoteCluster)
                .thenCompose(clusterDataOpt -> {
                    if (clusterDataOpt.isEmpty()) {
                        throw new RestException(Status.NOT_FOUND, "Cluster " + remoteCluster + " does not exist");
                    }
                    ClusterData clusterData = clusterDataOpt.get();
                    PulsarAdmin remoteAdmin;
                    try {
                        remoteAdmin = pulsar().getBrokerService()
                                .getClusterPulsarAdmin(remoteCluster, Optional.of(clusterData));
                    } catch (Exception e) {
                        throw new RestException(Status.INTERNAL_SERVER_ERROR,
                            "Failed to update clusters because failed to create admin client for cluster "
                            + remoteCluster + ": " + e.getMessage());
                    }

                    // If the local cluster and the target cluster are sharing ZK, the target cluster cannot create any
                    // topic before enabling replication, so verification can be skipped.
                    CompletableFuture<Policies> remoteNsPoliciesFuture = new CompletableFuture<>();
                    remoteAdmin.namespaces().getPoliciesAsync(namespaceName.toString())
                        .handle((v, ex) -> {
                            if (ex == null) {
                                remoteNsPoliciesFuture.complete(v);
                                return null;
                            }
                            // If namespace doesn't have override, return null.
                            Throwable actEx = FutureUtil.unwrapCompletionException(ex);
                            if (actEx instanceof PulsarAdminException.NotFoundException) {
                                remoteNsPoliciesFuture.completeExceptionally(new RestException(Status.CONFLICT,
                                    String.format("Failed to check auto-topic creation policy for"
                                    + " namespace '%s' between local cluster and remote cluster"
                                    + " '%s' -> '%s'. Please ensure the namespace exists on the remote"
                                    + " side.",
                                    namespaceName.toString(), pulsar().getConfig().getClusterName(),
                                    remoteCluster)));
                            }
                            remoteNsPoliciesFuture.completeExceptionally(actEx);
                            return null;
                        });
                    return remoteNsPoliciesFuture
                        .thenCompose(remoteNsPolicies -> {
                            if (!remoteNsPolicies.replication_clusters.contains(remoteCluster)
                                    && !remoteNsPolicies.allowed_clusters.contains(remoteCluster)) {
                                return CompletableFuture.completedFuture(null);
                            }
                            // Validate both partition compatibility and auto-creation policy compatibility
                            return validatePartitionCompatibility(remoteAdmin, remoteCluster)
                                    .thenCompose(__ -> validateAutoTopicCreationCompatibility(remoteAdmin,
                                        remoteCluster, remoteNsPolicies));
                    });
                });
    }

    /**
     * Validates partition compatibility between local and remote clusters.
     * <ul>
     *   <li>All partitioned topics (including __change_events) that exist in the local cluster
     *       must have the same partition count in the remote cluster (if they exist there).</li>
     *   <li>Non-partitioned topics in the local cluster must not exist as partitioned topics
     *       in the remote cluster.</li>
     * </ul>
     */
    private CompletableFuture<Void> validatePartitionCompatibility(PulsarAdmin remoteAdmin, String remoteCluster) {
        // Get local partitioned topics
        CompletableFuture<List<String>> localPartitionedTopicsFuture =
                pulsar().getNamespaceService().getFullListOfPartitionedTopic(namespaceName);

        // Get persistent topics only (non-persistent topics don't have persistent state
        // and getListOfNonPersistentTopics triggers global namespace ownership validation
        // which fails when namespace has no clusters configured yet)
        CompletableFuture<List<String>> localAllTopicsFuture =
                pulsar().getNamespaceService().getListOfPersistentTopics(namespaceName);

        return localPartitionedTopicsFuture.thenCombine(localAllTopicsFuture,
                (localPartitionedTopics, localAllTopics) -> {
                    // Find non-partitioned topics (topics that are not in the partitioned list
                    // and are not partition suffixes of partitioned topics)
                    Set<String> partitionedTopicSet = new HashSet<>(localPartitionedTopics);
                    List<String> localNonPartitionedTopics = localAllTopics.stream()
                            .map(TopicName::get)
                            .filter(topicName -> !partitionedTopicSet.contains(
                                    topicName.getPartitionedTopicName()))
                            .map(TopicName::toString)
                            .distinct()
                            .collect(Collectors.toList());

                    return new TopicLists(localPartitionedTopics, localNonPartitionedTopics);
                })
                .thenCompose(topicLists -> {
                    List<CompletableFuture<Void>> validations = new ArrayList<>();

                    // Validate partitioned topics have same partition count
                    for (String topic : topicLists.partitionedTopics) {
                        validations.add(compareTopicPartitions(topic, remoteAdmin, remoteCluster));
                    }

                    // Validate non-partitioned topics don't exist as partitioned on remote
                    for (String topic : topicLists.nonPartitionedTopics) {
                        validations.add(validateNonPartitionedTopicCompatibility(topic, remoteAdmin, remoteCluster));
                    }

                    return FutureUtil.waitForAll(validations);
                });
    }

    /**
     * Helper class to hold partitioned and non-partitioned topic lists.
     */
    private static class TopicLists {
        final List<String> partitionedTopics;
        final List<String> nonPartitionedTopics;

        TopicLists(List<String> partitionedTopics, List<String> nonPartitionedTopics) {
            this.partitionedTopics = partitionedTopics;
            this.nonPartitionedTopics = nonPartitionedTopics;
        }
    }

    /**
     * Validates that a non-partitioned topic on local does not exist as a partitioned topic on remote.
     */
    private CompletableFuture<Void> validateNonPartitionedTopicCompatibility(String topic, PulsarAdmin remoteAdmin,
                                                                              String remoteCluster) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        remoteAdmin.topics().getPartitionedTopicMetadataAsync(topic)
            .thenAccept(remoteMetadata -> {
                // If remote has partitions > 0, it's a partitioned topic, which is incompatible
                if (remoteMetadata.partitions > 0) {
                    future.completeExceptionally(new RestException(Status.CONFLICT,
                            String.format("Topic type mismatch for topic '%s': local cluster has a "
                                            + "non-partitioned topic, but remote cluster '%s' has a partitioned "
                                            + "topic with %d partitions. "
                                            + "Please ensure topic types are the same before enabling replication.",
                                    topic, remoteCluster, remoteMetadata.partitions)));
                }
                future.complete(null);
            })
            .exceptionally(ex -> {
                // If topic doesn't exist on remote, that's fine
                if (ex.getCause() instanceof PulsarAdminException.NotFoundException
                        || ex instanceof PulsarAdminException.NotFoundException) {
                    future.complete(null);
                    return null;
                }
                log.error()
                        .attr("topic", topic)
                        .exception(ex)
                        .log("Failed to validate remote-side non-partitioned topic metadata for topic ''");
                future.completeExceptionally(new RestException(Status.CONFLICT,
                    "Failed to validate remote-side non-partitioned topic metadata for topic  " + topic));
                return null;
            });
        return future;
    }

    /**
     * Compares the partition count of a topic between local and remote clusters.
     * If the topic exists on local but not on remote, validation passes.
     * If the topic exists on both clusters, partition counts must match.
     */
    private CompletableFuture<Void> compareTopicPartitions(String topic, PulsarAdmin remoteAdmin,
                                                           String remoteCluster) {
        TopicName topicName = TopicName.get(topic);

        // Get local partition metadata
        CompletableFuture<Optional<PartitionedTopicMetadata>> localMetadataFuture =
                pulsar().getPulsarResources().getNamespaceResources()
                        .getPartitionedTopicResources().getPartitionedTopicMetadataAsync(topicName);

        // Get remote partition metadata, return Optional.empty() if topic doesn't exist
        CompletableFuture<Optional<PartitionedTopicMetadata>> remoteMetadataFuture =
                remoteAdmin.topics().getPartitionedTopicMetadataAsync(topic)
                        .thenApply(Optional::of)
                        .exceptionally(ex -> {
                            // If topic doesn't exist on remote, return empty
                            if (ex.getCause() instanceof PulsarAdminException.NotFoundException
                                    || ex instanceof PulsarAdminException.NotFoundException) {
                                return Optional.empty();
                            }
                            throw new CompletionException(ex);
                        });

        return localMetadataFuture.thenCombine(remoteMetadataFuture, (localMetadataOpt, remoteMetadataOpt) -> {
            // If topic doesn't exist on remote, validation passes
            if (remoteMetadataOpt.isEmpty()) {
                return null;
            }

            int localPartitions = localMetadataOpt.map(m -> m.partitions).orElse(0);
            int remotePartitions = remoteMetadataOpt.get().partitions;

            if (localPartitions != remotePartitions) {
                String topicType = SystemTopicNames.isTopicPoliciesSystemTopic(topic)
                        ? "__change_events system topic" : "topic";
                throw new RestException(Status.CONFLICT,
                        String.format("Partition count mismatch for %s '%s': local cluster has %d partitions, "
                                        + "remote cluster '%s' has %d partitions. "
                                        + "Please ensure partition counts are the same before enabling replication.",
                                topicType, topic, localPartitions, remoteCluster, remotePartitions));
            }
            return null;
        });
    }

    /**
     * Validates that the effective auto-topic creation policies are the same between local and remote clusters.
     * The effective policy is computed by: namespace-level policy overrides broker-level if it exists.
     */
    private CompletableFuture<Void> validateAutoTopicCreationCompatibility(PulsarAdmin remoteAdmin,
                                                                    String remoteCluster, Policies remoteNsPolicies) {
        String namespaceStr = namespaceName.toString();

        // Get local broker config
        ServiceConfiguration localConfig = pulsar().getConfiguration();
        TopicType localBrokerAutoCreationType = localConfig.getAllowAutoTopicCreationType();
        int localBrokerDefaultPartitions = localConfig.getDefaultNumPartitions();

        // Get local namespace policy
        CompletableFuture<AutoTopicCreationOverride> localNsPolicyFuture =
                getNamespacePoliciesAsync(namespaceName)
                        .thenApply(policies -> policies.autoTopicCreationOverride);

        // Get remote broker config
        CompletableFuture<Map<String, String>> remoteBrokerConfigFuture =
                remoteAdmin.brokers().getRuntimeConfigurationsAsync();

        return CompletableFuture.allOf(localNsPolicyFuture, remoteBrokerConfigFuture)
                .thenAccept(__ -> {
                    AutoTopicCreationOverride localNsPolicy = localNsPolicyFuture.join();
                    Map<String, String> remoteBrokerConfig = remoteBrokerConfigFuture.join();
                    AutoTopicCreationOverride remoteNsPolicy = remoteNsPolicies.autoTopicCreationOverride;

                    // Parse remote broker config
                    String remoteAutoCreationTypeStr = remoteBrokerConfig.getOrDefault(
                            "allowAutoTopicCreationType", "non-partitioned");
                    // Convert to uppercase and replace hyphen with underscore for enum parsing
                    TopicType remoteBrokerAutoCreationType = TopicType.valueOf(
                            remoteAutoCreationTypeStr.toUpperCase().replace("-", "_"));
                    int remoteBrokerDefaultPartitions = Integer.parseInt(
                            remoteBrokerConfig.getOrDefault("defaultNumPartitions", "1"));

                    // Compute effective local policy (namespace-level overrides broker-level if exists)
                    String localEffectiveTopicType;
                    int localEffectiveDefaultPartitions;
                    if (localNsPolicy != null) {
                        localEffectiveTopicType = localNsPolicy.getTopicType();
                        localEffectiveDefaultPartitions = localNsPolicy.getDefaultNumPartitions() != null
                                ? localNsPolicy.getDefaultNumPartitions() : localBrokerDefaultPartitions;
                    } else {
                        localEffectiveTopicType = localBrokerAutoCreationType.toString();
                        localEffectiveDefaultPartitions = localBrokerDefaultPartitions;
                    }

                    // Compute effective remote policy (namespace-level overrides broker-level if exists)
                    String remoteEffectiveTopicType;
                    int remoteEffectiveDefaultPartitions;
                    if (remoteNsPolicy != null) {
                        remoteEffectiveTopicType = remoteNsPolicy.getTopicType();
                        remoteEffectiveDefaultPartitions = remoteNsPolicy.getDefaultNumPartitions() != null
                                ? remoteNsPolicy.getDefaultNumPartitions() : remoteBrokerDefaultPartitions;
                    } else {
                        remoteEffectiveTopicType = remoteBrokerAutoCreationType.toString();
                        remoteEffectiveDefaultPartitions = remoteBrokerDefaultPartitions;
                    }

                    // Compare effective policies (only topicType and defaultNumPartitions)
                    List<String> mismatches = new ArrayList<>();
                    if (!Objects.equals(localEffectiveTopicType, remoteEffectiveTopicType)) {
                        mismatches.add(String.format("topicType: local=%s, remote=%s",
                                localEffectiveTopicType, remoteEffectiveTopicType));
                    }
                    // Pulsar does not allow to set a special partition count with non-partitioned topic type, comparing
                    // default topic count either default topic type is partitioned or non-partitioned.
                    if (localEffectiveDefaultPartitions != remoteEffectiveDefaultPartitions) {
                        mismatches.add(String.format("defaultNumPartitions: local=%d, remote=%d",
                                localEffectiveDefaultPartitions, remoteEffectiveDefaultPartitions));
                    }

                    if (!mismatches.isEmpty()) {
                        throw new RestException(Status.CONFLICT,
                                String.format("Effective auto-topic creation policy mismatch for namespace '%s' "
                                                + "between local cluster and remote cluster '%s': %s. "
                                                + "Please ensure auto-topic creation policies are the same "
                                                + "before enabling replication.",
                                        namespaceStr, remoteCluster, String.join("; ", mismatches)));
                    }
                });
    }

    protected CompletableFuture<Void> internalSetNamespaceMessageTTLAsync(Integer messageTTL) {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.TTL, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenAccept(__ -> {
                    if (messageTTL != null && messageTTL < 0) {
                        throw new RestException(Status.PRECONDITION_FAILED,
                                "Invalid value for message TTL, message TTL must >= 0");
                    }
                }).thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                    policies.message_ttl_in_seconds = messageTTL;
                    return policies;
                }));
    }

    protected CompletableFuture<Void> internalSetSubscriptionExpirationTimeAsync(Integer expirationTime) {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.SUBSCRIPTION_EXPIRATION_TIME,
                PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenAccept(__ -> {
                    if (expirationTime != null && expirationTime < 0) {
                        throw new RestException(Status.PRECONDITION_FAILED,
                                "Invalid value for subscription expiration time");
                    }
                }).thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                    policies.subscription_expiration_time_minutes = expirationTime;
                    return policies;
                }));
    }

    protected CompletableFuture<AutoTopicCreationOverride> internalGetAutoTopicCreationAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.AUTO_TOPIC_CREATION,
                PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies -> policies.autoTopicCreationOverride);
    }

    protected CompletableFuture<Void> internalSetAutoTopicCreationAsync(
            AutoTopicCreationOverride autoTopicCreationOverride) {
        return validateNamespacePolicyOperationAsync(namespaceName,
                PolicyName.AUTO_TOPIC_CREATION, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenAccept(__ -> {
                    int maxPartitions = pulsar().getConfig().getMaxNumPartitionsPerPartitionedTopic();
                    if (autoTopicCreationOverride != null) {
                        ValidateResult validateResult =
                                AutoTopicCreationOverrideImpl.validateOverride(autoTopicCreationOverride);
                        if (!validateResult.isSuccess()) {
                            throw new RestException(Status.PRECONDITION_FAILED,
                                    "Invalid configuration for autoTopicCreationOverride. the detail is "
                                            + validateResult.getErrorInfo());
                        }
                        if (Objects.equals(autoTopicCreationOverride.getTopicType(),
                                                                  TopicType.PARTITIONED.toString())){
                            if (maxPartitions > 0
                                    && autoTopicCreationOverride.getDefaultNumPartitions() > maxPartitions) {
                                throw new RestException(Status.NOT_ACCEPTABLE,
                                        "Number of partitions should be less than or equal to " + maxPartitions);
                            }

                        }
                    }
                })
                .thenCompose(__ -> namespaceResources().setPoliciesAsync(namespaceName, policies -> {
                    policies.autoTopicCreationOverride = autoTopicCreationOverride;
                    return policies;
                }));
    }

    protected CompletableFuture<AutoScalePolicyOverride> internalGetScalableTopicAutoScalePolicyAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.SCALABLE_TOPIC_AUTO_SCALE,
                PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies -> policies.scalableTopicAutoScalePolicy);
    }

    protected CompletableFuture<Void> internalSetScalableTopicAutoScalePolicyAsync(
            AutoScalePolicyOverride override) {
        return validateNamespacePolicyOperationAsync(namespaceName,
                PolicyName.SCALABLE_TOPIC_AUTO_SCALE, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenAccept(__ -> {
                    if (override != null) {
                        // The override only has to be valid in combination with the broker
                        // defaults — resolve and let the invariant checks reject bad values
                        // (e.g. zero split thresholds, split <= merge hysteresis inversion).
                        try {
                            AutoScaleConfig.resolve(pulsar().getConfig(), override, null);
                        } catch (IllegalArgumentException e) {
                            throw new RestException(Status.PRECONDITION_FAILED, e.getMessage());
                        }
                    }
                })
                .thenCompose(__ -> namespaceResources().setPoliciesAsync(namespaceName, policies -> {
                    policies.scalableTopicAutoScalePolicy = override;
                    return policies;
                }));
    }

    protected CompletableFuture<Void> internalSetAutoSubscriptionCreationAsync(AutoSubscriptionCreationOverride
                                                               autoSubscriptionCreationOverride) {
        // Force to read the data s.t. the watch to the cache content is setup.
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.AUTO_SUBSCRIPTION_CREATION,
                PolicyOperation.WRITE)
                .thenCompose(__ ->  validatePoliciesReadOnlyAccessAsync())
                        .thenCompose(unused -> namespaceResources().setPoliciesAsync(namespaceName, policies -> {
                            policies.autoSubscriptionCreationOverride = autoSubscriptionCreationOverride;
                            return policies;
                        }))
                .thenAccept(r -> {
                    if (autoSubscriptionCreationOverride != null) {
                        String autoOverride = autoSubscriptionCreationOverride.isAllowAutoSubscriptionCreation()
                                ? "enabled" : "disabled";
                        log.info()
                                .attr("autoSubscriptionCreation", autoOverride)
                                .attr("namespace", namespaceName)
                                .log("Successfully set autoSubscriptionCreation on namespace");
                    } else {
                        log.info()
                                .attr("namespace", namespaceName)
                                .log("Successfully remove autoSubscriptionCreation on namespace");
                    }
                });
    }

    protected CompletableFuture<AutoSubscriptionCreationOverride> internalGetAutoSubscriptionCreationAsync() {

        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.AUTO_SUBSCRIPTION_CREATION,
                PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies -> policies.autoSubscriptionCreationOverride);
    }

    protected CompletableFuture<Void> internalModifyDeduplicationAsync(Boolean enableDeduplication) {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.DEDUPLICATION, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                    policies.deduplicationEnabled = enableDeduplication;
                    return policies;
                }));
    }

    protected CompletableFuture<Void> internalUnloadNamespaceAsync() {
        return validateSuperUserAccessAsync()
                .thenCompose(__ -> {
                    log.info()
                            .attr("namespace", namespaceName)
                            .log("Unloading namespace");
                    // check cluster ownership for a given global namespace: redirect if peer-cluster owns it
                    return validateGlobalNamespaceOwnershipAsync(namespaceName);
                })
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenCompose(policies -> {
                    final List<CompletableFuture<Void>> futures = new ArrayList<>();
                    List<String> boundaries = policies.bundles.getBoundaries();
                    for (int i = 0; i < boundaries.size() - 1; i++) {
                        String bundle = String.format("%s_%s", boundaries.get(i), boundaries.get(i + 1));
                        try {
                            futures.add(pulsar().getAdminClient().namespaces().unloadNamespaceBundleAsync(
                                    namespaceName.toString(), bundle));
                        } catch (PulsarServerException e) {
                            log.error()
                                    .attr("namespace", namespaceName)
                                    .exception(e)
                                    .log("Failed to unload namespace");
                            throw new RestException(e);
                        }
                    }
                    return FutureUtil.waitForAll(futures);
                });
    }

    protected CompletableFuture<Void> internalSetBookieAffinityGroupAsync(BookieAffinityGroupData bookieAffinityGroup) {
        return validateSuperUserAccessAsync().thenCompose(__ -> {
            log.info()
                    .attr("bookieAffinityGroup", bookieAffinityGroup)
                    .attr("namespace", this.namespaceName)
                    .log("Setting bookie affinity group for namespace");
            // check cluster ownership for a given global namespace: redirect if peer-cluster owns it
            return validateGlobalNamespaceOwnershipAsync(namespaceName);
        }).thenCompose(__ -> getDefaultBundleDataAsync().thenCompose(
                defaultBundleData -> getLocalPolicies().setLocalPoliciesWithCreateAsync(namespaceName, oldPolicies ->
                        oldPolicies.map(policies -> new LocalPolicies(policies.bundles, bookieAffinityGroup,
                                        policies.namespaceAntiAffinityGroup, policies.migrated))
                                .orElseGet(() -> new LocalPolicies(defaultBundleData, bookieAffinityGroup, null)))))
        .thenAccept(__ -> log.info()
                .attr("namespace", namespaceName)
                .attr("bookieAffinityGroup", bookieAffinityGroup)
                .log("Successfully updated bookie affinity group"));
    }

    protected CompletableFuture<Void> internalDeleteBookieAffinityGroupAsync() {
        return internalSetBookieAffinityGroupAsync(null);
    }

    protected CompletableFuture<BookieAffinityGroupData> internalGetBookieAffinityGroupAsync() {
        return validateSuperUserAccessAsync().thenCompose(__ -> {
            // check cluster ownership for a given global namespace: redirect if peer-cluster owns it
            return validateGlobalNamespaceOwnershipAsync(namespaceName);
        }).thenCompose(__ -> getLocalPolicies().getLocalPoliciesAsync(namespaceName))
                .thenApply(policies -> policies.orElseThrow(() -> new RestException(Status.NOT_FOUND,
                        "Namespace local-policies does not exist")).bookieAffinityGroup);
    }

    private CompletableFuture<Void> validateLeaderBrokerAsync() {
        if (this.isLeaderBroker()) {
            return CompletableFuture.completedFuture(null);
        }
        // The authoritative read: waits for an in-progress leader election to settle instead of
        // failing the request while a re-election is still in flight.
        return pulsar().getLeaderElectionService().readCurrentLeader().thenCompose(currentLeaderOpt -> {
            if (currentLeaderOpt.isEmpty()) {
                String errorStr = "The current leader is empty.";
                log.error(errorStr);
                return FutureUtil.failedFuture(new RestException(Response.Status.PRECONDITION_FAILED, errorStr));
            }
            String leaderBrokerId = currentLeaderOpt.get().getBrokerId();
            LookupOptions lookupOptions = LookupOptions.builder()
                    .webServiceAdvertisedListenerName(getWebServiceListenerName()).build();
            return pulsar().getNamespaceService()
                    .createLookupResult(leaderBrokerId, false, lookupOptions)
                    .thenCompose(lookupResult -> {
                        URI redirectUri = lookupResult.toRedirectUri(uri.getRequestUri());
                        log.debug()
                                .attr("leaderBrokerId", leaderBrokerId)
                                .attr("redirectUri", redirectUri).log("Redirecting the request call to leader broker");
                        return FutureUtil.failedFuture(
                                new WebApplicationException(Response.temporaryRedirect(redirectUri).build()));
                    });
        });
    }

    public CompletableFuture<Void> setNamespaceBundleAffinityAsync(String bundleRange, String destinationBroker) {
        if (StringUtils.isBlank(destinationBroker)) {
            return CompletableFuture.completedFuture(null);
        }

        return pulsar().getLoadManager().get().getAvailableBrokersAsync()
                .thenCompose(brokers -> {
                    if (!brokers.contains(destinationBroker)) {
                        log.warn()
                                .attr("bundle", namespaceName)
                                .attr("bundleRange", bundleRange)
                                .attr("broker", destinationBroker)
                                .log("Failed to unload namespace bundle to inactive broker");
                        return FutureUtil.failedFuture(new BrokerServiceException.NotAllowedException(
                                "Not allowed unload namespace bundle to inactive destination broker"));
                    }
                    return CompletableFuture.completedFuture(null);
                })
                .thenCompose(__ -> {
                    if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar())) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return validateLeaderBrokerAsync();
                })
                .thenAccept(__ -> {
                    if (ExtensibleLoadManagerImpl.isLoadManagerExtensionEnabled(pulsar())) {
                        return;
                    }
                    final String bundleName = pulsar().getNamespaceService().getNamespaceBundleFactory()
                            .getBundle(namespaceName.toString(), bundleRange)
                            .toString();
                    // For ExtensibleLoadManager, this operation will be ignored.
                    pulsar().getLoadManager().get().setNamespaceBundleAffinity(bundleName, destinationBroker);
                });
    }

    public CompletableFuture<Void> internalUnloadNamespaceBundleAsync(String bundleRange,
                                                                      String destinationBrokerParam,
                                                                      boolean authoritative) {
        String destinationBroker = StringUtils.isBlank(destinationBrokerParam) ? null :
                // ensure backward compatibility: strip the possible http:// or https:// prefix
                destinationBrokerParam.replaceFirst("http[s]?://", "");
        return validateSuperUserAccessAsync()
                // the range is parsed by getBundle below, which does not map a malformed range to 412
                .thenAccept(__ -> validateBundleRangeFormat(bundleRange))
                .thenCompose(__ -> setNamespaceBundleAffinityAsync(bundleRange, destinationBroker))
                .thenAccept(__ -> {
                    checkNotNull(bundleRange, "BundleRange should not be null");
                    log.info()
                            .attr("namespace", namespaceName)
                            .attr("bundleRange", bundleRange)
                            .log("Unloading namespace bundle");
                })
                .thenApply(__ ->
                    pulsar().getNamespaceService().getNamespaceBundleFactory()
                                    .getBundle(namespaceName.toString(), bundleRange)
                )
                .thenCompose(bundle ->
                    pulsar().getNamespaceService().isNamespaceBundleOwned(bundle)
                          .exceptionally(ex -> {
                                log.debug()
                                        .attr("namespace", namespaceName.toString())
                                        .attr("bundleRange", bundleRange)
                                        .exception(ex)
                                        .log("Failed to validate cluster ownership");
                                                        return false;
                          })
                )
                .thenCompose(isOwnedByLocalCluster -> {
                    if (!isOwnedByLocalCluster) {
                        // check cluster ownership for a given global namespace: redirect if peer-cluster owns it
                        return validateGlobalNamespaceOwnershipAsync(namespaceName);
                    } else {
                        return CompletableFuture.completedFuture(null);
                    }
                })
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ ->
                     isBundleOwnedByAnyBroker(namespaceName, bundleRange)
                        .thenCompose(flag -> {
                            if (!flag) {
                                log.info()
                                        .attr("namespace", namespaceName)
                                        .attr("bundleRange", bundleRange)
                                        .log("Namespace bundle is not owned by any broker");
                                return CompletableFuture.completedFuture(null);
                            }
                            Optional<String> destinationBrokerOpt = Optional.ofNullable(destinationBroker);
                            return validateNamespaceBundleOwnershipAsync(namespaceName, bundleRange,
                                    authoritative, true)
                                    .thenCompose(nsBundle -> pulsar().getNamespaceService()
                                            .unloadNamespaceBundle(nsBundle, destinationBrokerOpt));
                        }));
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalSplitNamespaceBundleAsync(String bundleName,
                                                                        boolean authoritative, boolean unload,
                                                                        String splitAlgorithmName,
                                                                        List<Long> splitBoundaries) {
        return validateSuperUserAccessAsync()
                .thenAccept(__ -> {
                    checkNotNull(bundleName, "BundleRange should not be null");
                    log.info()
                            .attr("namespace", namespaceName)
                            .attr("bundleName", bundleName)
                            .log("Split namespace bundle");
                    List<String> supportedNamespaceBundleSplitAlgorithms =
                            pulsar().getConfig().getSupportedNamespaceBundleSplitAlgorithms();
                    if (StringUtils.isNotBlank(splitAlgorithmName)) {
                        if (!supportedNamespaceBundleSplitAlgorithms.contains(splitAlgorithmName)) {
                            throw new RestException(Status.PRECONDITION_FAILED,
                                    "Unsupported namespace bundle split algorithm, supported algorithms are "
                                            + supportedNamespaceBundleSplitAlgorithms);
                        }
                        if (splitAlgorithmName
                                .equalsIgnoreCase(NamespaceBundleSplitAlgorithm.SPECIFIED_POSITIONS_DIVIDE)
                                && (splitBoundaries == null || splitBoundaries.size() == 0)) {
                            throw new RestException(Status.PRECONDITION_FAILED,
                                    "With specified_positions_divide split algorithm, splitBoundaries must not be "
                                            + "empty");
                        }
                    }
                })
                .thenCompose(__ -> {
                    // check cluster ownership for a given global namespace: redirect if peer-cluster owns it
                    return validateGlobalNamespaceOwnershipAsync(namespaceName);
                })
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> getBundleRangeAsync(bundleName))
                .thenCompose(bundleRange -> {
                    return validateNamespaceBundleOwnershipAsync(namespaceName, bundleRange,
                                        authoritative, false)
                            .thenCompose(nsBundle -> pulsar().getNamespaceService().splitAndOwnBundle(nsBundle, unload,
                                    pulsar().getNamespaceService()
                                            .getNamespaceBundleSplitAlgorithmByName(splitAlgorithmName),
                                    splitBoundaries));
                });
    }

    protected CompletableFuture<TopicHashPositions> internalGetTopicHashPositionsAsync(String bundleRange,
                                                                                       List<String> topics) {
            log.debug()
                    .attr("list", topics)
                    .attr("bundle", bundleRange)
                    .log("Getting hash position for topic list , bundle");
                return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.PERSISTENCE,
                        PolicyOperation.READ)
                .thenCompose(__ -> {
                    return validateNamespaceBundleOwnershipAsync(namespaceName, bundleRange,
                            false, true)
                            .thenCompose(nsBundle ->
                                    pulsar().getNamespaceService().getOwnedTopicListForNamespaceBundle(nsBundle))
                            .thenApply(allTopicsInThisBundle -> {
                                Map<String, Long> topicHashPositions = new HashMap<>();
                                if (topics == null || topics.size() == 0) {
                                    allTopicsInThisBundle.forEach(t -> {
                                        topicHashPositions.put(t,
                                                pulsar().getNamespaceService().getNamespaceBundleFactory()
                                                        .getLongHashCode(t));
                                    });
                                } else {
                                    for (String topic : topics.stream().map(Codec::decode).toList()) {
                                        TopicName topicName = TopicName.get(topic);
                                        // partitioned topic
                                        if (topicName.getPartitionIndex() == -1) {
                                            allTopicsInThisBundle.stream()
                                                    .filter(t -> TopicName.get(t).getPartitionedTopicName()
                                                            .equals(TopicName.get(topic).getPartitionedTopicName()))
                                                    .forEach(partition -> {
                                                        topicHashPositions.put(partition,
                                                                pulsar().getNamespaceService()
                                                                        .getNamespaceBundleFactory()
                                                                        .getLongHashCode(partition));
                                                    });
                                        } else { // topic partition
                                            if (allTopicsInThisBundle.contains(topicName.toString())) {
                                                topicHashPositions.put(topic,
                                                        pulsar().getNamespaceService().getNamespaceBundleFactory()
                                                                .getLongHashCode(topic));
                                            }
                                        }
                                    }
                                }
                                return new TopicHashPositions(namespaceName.toString(), bundleRange,
                                        topicHashPositions);
                            });
                });
    }

    private CompletableFuture<String> getBundleRangeAsync(String bundleName) {
        CompletableFuture<NamespaceBundle> future;
        if (BundleType.LARGEST.toString().equals(bundleName)) {
            future = findLargestBundleWithTopicsAsync(namespaceName);
        } else if (BundleType.HOT.toString().equals(bundleName)) {
            future = findHotBundleAsync(namespaceName);
        } else {
            return CompletableFuture.completedFuture(bundleName);
        }
        return future.thenApply(nsBundle -> {
            if (nsBundle == null) {
                throw new RestException(Status.NOT_FOUND,
                        String.format("Bundle range %s not found", bundleName));
            }
            return nsBundle.getBundleRange();
        });
    }

    private CompletableFuture<NamespaceBundle> findLargestBundleWithTopicsAsync(NamespaceName namespaceName) {
        return pulsar().getNamespaceService().getNamespaceBundleFactory()
                .getBundleWithHighestTopicsAsync(namespaceName);
    }

    private CompletableFuture<NamespaceBundle> findHotBundleAsync(NamespaceName namespaceName) {
        return pulsar().getNamespaceService().getNamespaceBundleFactory()
                .getBundleWithHighestThroughputAsync(namespaceName);
    }

    protected void internalSetPublishRate(PublishRate maxPublishMessageRate) {
        validateSuperUserAccess();
        log.info()
                .attr("namespace", namespaceName)
                .attr("maxPublishMessageRate", maxPublishMessageRate)
                .log("Set namespace publish-rate");
        updatePolicies(namespaceName, policies -> {
            policies.publishMaxMessageRate.put(pulsar().getConfiguration().getClusterName(), maxPublishMessageRate);
            return policies;
        });
        log.info()
                .attr("namespace", namespaceName)
                .log("Successfully updated the publish_max_message_rate for cluster on namespace");
    }

    protected CompletableFuture<Void> internalSetPublishRateAsync(PublishRate maxPublishMessageRate) {
        log.info()
                .attr("namespace", namespaceName)
                .attr("maxPublishMessageRate", maxPublishMessageRate)
                .log("Set namespace publish-rate");
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.WRITE)
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
            policies.publishMaxMessageRate.put(pulsar().getConfiguration().getClusterName(), maxPublishMessageRate);
            log.info()
                    .attr("namespace", namespaceName)
                    .log("Successfully updated the publish_max_message_rate for cluster on namespace");
            return policies;
        }));
    }

    protected void internalRemovePublishRate() {
        validateSuperUserAccess();
        log.info()
                .attr("namespace", namespaceName)
                .attr("topic", topicName)
                .log("Remove namespace publish-rate");
        try {
            updatePolicies(namespaceName, policies -> {
                if (policies.publishMaxMessageRate != null) {
                    policies.publishMaxMessageRate.remove(pulsar().getConfiguration().getClusterName());
                }
                return policies;
            });
            log.info()
                    .attr("namespace", namespaceName)
                    .log("Successfully remove the publish_max_message_rate for cluster on namespace");
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to remove the publish_max_message_rate for cluster on namespace");
            throw new RestException(e);
        }
    }

    protected CompletableFuture<Void> internalRemovePublishRateAsync() {
        log.info()
                .attr("namespace", namespaceName)
                .attr("topic", topicName)
                .log("Remove namespace publish-rate");
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.WRITE)
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
            if (policies.publishMaxMessageRate != null) {
                policies.publishMaxMessageRate.remove(pulsar().getConfiguration().getClusterName());
            }
            log.info()
                    .attr("namespace", namespaceName)
                    .log("Successfully remove the publish_max_message_rate for cluster on namespace");
            return policies;
        }));
    }

    protected CompletableFuture<PublishRate> internalGetPublishRateAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies ->
                        policies.publishMaxMessageRate.get(pulsar().getConfiguration().getClusterName()));
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalSetTopicDispatchRateAsync(DispatchRateImpl dispatchRate) {
        log.info()
                .attr("namespace", namespaceName)
                .attr("dispatchRate", dispatchRate)
                .log("Set namespace dispatch-rate");
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.WRITE)
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
            policies.topicDispatchRate.put(pulsar().getConfiguration().getClusterName(), dispatchRate);
            policies.clusterDispatchRate.put(pulsar().getConfiguration().getClusterName(), dispatchRate);
            log.info()
                    .attr("namespace", namespaceName)
                    .log("Successfully updated the dispatchRate for cluster on namespace");
            return policies;
        }));
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalDeleteTopicDispatchRateAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.WRITE)
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
            policies.topicDispatchRate.remove(pulsar().getConfiguration().getClusterName());
            policies.clusterDispatchRate.remove(pulsar().getConfiguration().getClusterName());
            log.info()
                    .attr("namespace", namespaceName)
                    .log("Successfully delete the dispatchRate for cluster on namespace");
            return policies;
        }));
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<DispatchRate> internalGetTopicDispatchRateAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies -> policies.topicDispatchRate.get(pulsar().getConfiguration().getClusterName()));
    }

    protected CompletableFuture<Void> internalSetSubscriptionDispatchRateAsync(DispatchRateImpl dispatchRate) {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.WRITE)
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                    policies.subscriptionDispatchRate.put(pulsar().getConfiguration().getClusterName(), dispatchRate);
                    log.info()
                            .attr("namespace", namespaceName)
                            .log("Successfully updated the subscriptionDispatchRate for cluster on namespace");
                    return policies;
                }));
    }

    protected CompletableFuture<Void> internalDeleteSubscriptionDispatchRateAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.WRITE)
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                    policies.subscriptionDispatchRate.remove(pulsar().getConfiguration().getClusterName());
                    log.info()
                            .attr("namespace", namespaceName)
                            .log("Successfully delete the subscriptionDispatchRate for cluster on namespace");
                    return policies;
                }));
    }

    protected CompletableFuture<DispatchRate> internalGetSubscriptionDispatchRateAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies ->
                        policies.subscriptionDispatchRate.get(pulsar().getConfiguration().getClusterName()));
    }

    protected CompletableFuture<Void> internalSetSubscribeRateAsync(SubscribeRate subscribeRate) {
        log.info()
                .attr("namespace", namespaceName)
                .attr("subscribeRate", subscribeRate)
                .log("Set namespace subscribe-rate");
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.WRITE)
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
            policies.clusterSubscribeRate.put(pulsar().getConfiguration().getClusterName(), subscribeRate);
            log.info()
                    .attr("namespace", namespaceName)
                    .log("Successfully updated the subscribeRate for cluster on namespace");
            return policies;
        }));
    }

    protected CompletableFuture<Void> internalDeleteSubscribeRateAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.WRITE)
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
            policies.clusterSubscribeRate.remove(pulsar().getConfiguration().getClusterName());
            log.info()
                    .attr("namespace", namespaceName)
                    .log("Successfully delete the subscribeRate for cluster on namespace");
            return policies;
        }));
    }

    protected CompletableFuture<SubscribeRate> internalGetSubscribeRateAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.RATE, PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies -> policies.clusterSubscribeRate.get(pulsar().getConfiguration().getClusterName()));
    }
    protected CompletableFuture<Void> setBacklogQuotaAsync(BacklogQuotaType backlogQuotaType,
                                                           BacklogQuota quota) {
        try {
            quota.validate();
        } catch (IllegalArgumentException e) {
            RestException restException = new RestException(Status.BAD_REQUEST, String.format("Set namespace[%s]"
                + " backlog quota failed because the data validation failed. %s", namespaceName, e.getMessage()));
            return CompletableFuture.failedFuture(restException);
        }
        return namespaceResources().setPoliciesAsync(namespaceName, policies -> {
            RetentionPolicies retentionPolicies = policies.retention_policies;
            final BacklogQuotaType quotaType = backlogQuotaType != null ? backlogQuotaType
                    : BacklogQuotaType.destination_storage;
            if (retentionPolicies == null) {
                policies.backlog_quota_map.put(quotaType, quota);
                return policies;
            }
            // If we have retention policies, we have to check the conflict.
            BacklogQuota needCheckQuota = null;
            if (quotaType == BacklogQuotaType.destination_storage) {
                needCheckQuota = quota;
            }
            boolean passCheck = checkBacklogQuota(needCheckQuota, retentionPolicies);
            if (!passCheck) {
                throw new RestException(Response.Status.PRECONDITION_FAILED,
                        "Backlog Quota exceeds configured retention quota for namespace."
                                + " Please increase retention quota and retry");
            }
            policies.backlog_quota_map.put(quotaType, quota);
            return policies;
        });
    }

    protected void internalSetRetention(RetentionPolicies retention) {
        validateRetentionPolicies(retention);
        validateNamespacePolicyOperation(namespaceName, PolicyName.RETENTION, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        try {
            updatePolicies(namespaceName, policies -> {
                if (!checkQuotas(policies, retention)) {
                    log.warn()
                            .attr("namespace", namespaceName)
                            .log("Failed to update retention configuration for namespace: "
                                    + "conflicts with backlog quota");
                    throw new RestException(Status.PRECONDITION_FAILED,
                            "Retention Quota must exceed configured backlog quota for namespace.");
                }
                policies.retention_policies = retention;
                return policies;
            });
            log.info()
                    .attr("namespace", namespaceName)
                    .attr("retention", objectWriter().writeValueAsString(retention))
                    .log("Successfully updated retention configuration");
        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update retention configuration for namespace");
            throw new RestException(e);
        }
    }

    protected CompletableFuture<Void> internalDeletePersistenceAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.PERSISTENCE, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> doUpdatePersistenceAsync(null));
    }

    protected CompletableFuture<Void> internalSetPersistenceAsync(PersistencePolicies persistence) {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.PERSISTENCE, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenAccept(__ -> validatePersistencePolicies(persistence))
                .thenCompose(__ -> doUpdatePersistenceAsync(persistence));
    }

    private CompletableFuture<Void> doUpdatePersistenceAsync(PersistencePolicies persistence) {
        return updatePoliciesAsync(namespaceName, policies -> {
            policies.persistence = persistence;
            return policies;
        }).thenAccept(__ -> log.info()
                .attr("namespace", namespaceName)
                .attr("persistence", persistence)
                .log("Successfully updated persistence configuration")
        );
    }

    protected CompletableFuture<Void> internalClearNamespaceBacklogAsync(boolean authoritative) {
        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.CLEAR_BACKLOG)
                .thenCompose(__ -> isSuperUserOrTenantAdminAsync())
                .thenCompose(isAdmin -> {
                    if (!isAdmin) {
                        // the topics are listed from local metadata: redirect if a peer cluster owns the namespace
                        return validateGlobalNamespaceOwnershipAsync(namespaceName)
                                .thenCompose(__ -> clearAuthorizedSubscriptionsBacklogAsync());
                    }
                    return pulsar().getNamespaceService().getNamespaceBundleFactory()
                            .getBundlesAsync(namespaceName)
                            .thenCompose(bundles -> {
                                final List<CompletableFuture<Void>> futures = new ArrayList<>();
                                for (NamespaceBundle nsBundle : bundles.getBundles()) {
                                    try {
                                        futures.add(pulsar().getAdminClient().namespaces()
                                                .clearNamespaceBundleBacklogAsync(namespaceName.toString(),
                                                        nsBundle.getBundleRange()));
                                    } catch (PulsarServerException e) {
                                        return CompletableFuture.failedFuture(e);
                                    }
                                }
                                return FutureUtil.waitForAll(futures);
                            });
                }).thenRun(() -> log.info()
                        .attr("namespace", namespaceName)
                        .log("Successfully cleared backlog on all the bundles for namespace"));
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalClearNamespaceBundleBacklogAsync(String bundleRange,
                                                                               boolean authoritative) {
        if (bundleRange == null) {
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, "BundleRange should not be null"));
        }

        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.CLEAR_BACKLOG)
                .thenCompose(__ -> {
                    // check cluster ownership for a given global namespace: redirect if peer-cluster owns it
                    return validateGlobalNamespaceOwnershipAsync(namespaceName);
                })
                .thenCompose(__ ->
                        // Allow acquiring ownership for an unassigned bundle so backlog can be cleared
                        // even if not loaded.
                        validateNamespaceBundleOwnershipAsync(namespaceName, bundleRange,
                                authoritative, false))
                .thenCompose(bundle -> isSuperUserOrTenantAdminAsync()
                        .thenCompose(isAdmin -> clearBacklogAsync(bundle, null, isAdmin)))
                .thenRun(() -> log.info()
                        .attr("namespace", namespaceName)
                        .attr("bundleRange", bundleRange)
                        .log("Successfully cleared backlog on namespace bundle"));
    }

    protected CompletableFuture<Void> internalClearNamespaceBacklogForSubscriptionAsync(String subscription,
                                                                                        boolean authoritative) {
        if (subscription == null) {
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, "Subscription should not be null"));
        }

        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.CLEAR_BACKLOG, subscription)
                .thenCompose(__ -> isSuperUserOrTenantAdminAsync())
                .thenCompose(canClearReplicatorBacklog -> {
                    if (!canClearReplicatorBacklog && isReplicatorCursorName(subscription)) {
                        return CompletableFuture.failedFuture(replicatorCursorForbidden());
                    }
                    return pulsar().getNamespaceService().getNamespaceBundleFactory()
                            .getBundlesAsync(namespaceName)
                            .thenCompose(bundles -> {
                                final List<CompletableFuture<Void>> futures = new ArrayList<>();
                                for (NamespaceBundle nsBundle : bundles.getBundles()) {
                                    try {
                                        futures.add(clearNamespaceBundleBacklogForSubscriptionAsync(
                                                nsBundle.getBundleRange(), subscription,
                                                !canClearReplicatorBacklog));
                                    } catch (PulsarServerException e) {
                                        return CompletableFuture.failedFuture(e);
                                    }
                                }
                                return FutureUtil.waitForAll(futures);
                            });
                }).thenRun(() -> log.info()
                        .attr("subscription", subscription)
                        .attr("namespace", namespaceName)
                        .log("Successfully cleared backlog for subscription on all the bundles for namespace"));
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalClearNamespaceBundleBacklogForSubscriptionAsync(
            String subscription, String bundleRange, boolean authoritative, boolean subscriptionOnly) {
        if (subscription == null) {
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, "Subscription should not be null"));
        }
        if (bundleRange == null) {
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, "BundleRange should not be null"));
        }

        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.CLEAR_BACKLOG, subscription)
                .thenCompose(__ -> {
                    // check cluster ownership for a given global namespace: redirect if peer-cluster owns it
                    return validateGlobalNamespaceOwnershipAsync(namespaceName);
                })
                .thenCompose(__ ->
                        // Allow acquiring ownership for an unassigned bundle so backlog can be cleared
                        // even if not loaded.
                        validateNamespaceBundleOwnershipAsync(namespaceName, bundleRange,
                                authoritative, false))
                .thenCompose(bundle -> (subscriptionOnly
                        ? CompletableFuture.completedFuture(false)
                        : isSuperUserOrTenantAdminAsync())
                        .thenCompose(canClearReplicatorBacklog ->
                                clearBacklogAsync(bundle, subscription, canClearReplicatorBacklog)))
                .thenRun(() -> log.info()
                        .attr("subscription", subscription)
                        .attr("namespace", namespaceName)
                        .attr("bundleRange", bundleRange)
                        .log("Successfully cleared backlog for subscription on namespace bundle"));
    }

    protected CompletableFuture<Void> internalUnsubscribeNamespaceAsync(String subscription,
                                                                        boolean authoritative) {
        if (subscription == null) {
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, "Subscription should not be null"));
        }

        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.UNSUBSCRIBE, subscription)
                .thenCompose(__ -> pulsar().getNamespaceService().getNamespaceBundleFactory()
                        .getBundlesAsync(namespaceName))
                .thenCompose(bundles -> {
                    final List<CompletableFuture<Void>> futures = new ArrayList<>();
                    for (NamespaceBundle nsBundle : bundles.getBundles()) {
                        try {
                            futures.add(pulsar().getAdminClient().namespaces().unsubscribeNamespaceBundleAsync(
                                    namespaceName.toString(), nsBundle.getBundleRange(), subscription));
                        } catch (PulsarServerException e) {
                            return CompletableFuture.failedFuture(e);
                        }
                    }
                    return FutureUtil.waitForAll(futures);
                }).thenRun(() -> log.info()
                        .attr("subscription", subscription)
                        .attr("namespace", namespaceName)
                        .log("Successfully unsubscribed on all the bundles for namespace"));
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalUnsubscribeNamespaceBundleAsync(String subscription, String bundleRange,
                                                                              boolean authoritative) {
        if (subscription == null) {
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, "Subscription should not be null"));
        }
        if (bundleRange == null) {
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, "BundleRange should not be null"));
        }

        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.UNSUBSCRIBE, subscription)
                .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
                .thenCompose(__ -> validateNamespaceBundleOwnershipAsync(namespaceName, bundleRange,
                        authoritative, false))
                .thenCompose(bundle -> unsubscribeAsync(bundle, subscription))
                .thenRun(() -> log.info()
                        .attr("subscription", subscription)
                        .attr("namespace", namespaceName)
                        .attr("bundleRange", bundleRange)
                        .log("Successfully unsubscribed on namespace bundle"));
    }

    protected void internalSetSubscriptionAuthMode(SubscriptionAuthMode subscriptionAuthMode) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.SUBSCRIPTION_AUTH_MODE, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();
        SubscriptionAuthMode authMode = subscriptionAuthMode == null ? subscriptionAuthMode = SubscriptionAuthMode.None
                : subscriptionAuthMode;
        try {
            updatePolicies(namespaceName, policies -> {
                policies.subscription_auth_mode = authMode;
                return policies;
            });
            log.info()
                    .attr("namespace", namespaceName)
                    .attr("authMode", objectWriter().writeValueAsString(authMode))
                    .log("Successfully updated subscription auth mode");

        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update subscription auth mode for namespace");
            throw new RestException(e);
        }
    }

    protected void internalModifyEncryptionRequired(boolean encryptionRequired) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.ENCRYPTION, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        try {
            updatePolicies(namespaceName, policies -> {
                policies.encryption_required = encryptionRequired;
                return policies;
            });
            log.info()
                    .attr("encryptionRequired", encryptionRequired)
                    .attr("namespace", namespaceName)
                    .log("Successfully set encryption required on namespace");
        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to modify encryption required status on namespace");
            throw new RestException(e);
        }
    }

    @SuppressWarnings("deprecation")
    protected Boolean internalGetEncryptionRequired() {
        validateNamespacePolicyOperation(namespaceName, PolicyName.ENCRYPTION, PolicyOperation.READ);
        Policies policies = getNamespacePolicies(namespaceName);
        return policies.encryption_required;
    }

    protected void internalSetInactiveTopic(InactiveTopicPolicies inactiveTopicPolicies) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.INACTIVE_TOPIC, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();
        internalSetPolicies("inactive_topic_policies", inactiveTopicPolicies);
    }

    protected void internalSetPolicies(String fieldName, Object value) {
        try {
            Field field = Policies.class.getDeclaredField(fieldName);
            field.setAccessible(true);
            updatePolicies(namespaceName, policies -> {
                try {
                    field.set(policies, value);
                } catch (IllegalAccessException e) {
                    throw new RestException(e);
                }
                return policies;
            });
            log.info()
                    .attr("field", fieldName)
                    .attr("namespace", namespaceName)
                    .attr("value", objectWriter().writeValueAsString(value))
                    .log("Successfully updated configuration");

        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("field", fieldName)
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update configuration for namespace");
            throw new RestException(e);
        }
    }

    protected void internalSetDelayedDelivery(DelayedDeliveryPolicies delayedDeliveryPolicies) {
        validateSuperUserAccess();
        validatePoliciesReadOnlyAccess();
        internalSetPolicies("delayed_delivery_policies", delayedDeliveryPolicies);
    }

    protected CompletableFuture<Void> internalSetNamespaceAntiAffinityGroupAsync(String antiAffinityGroup) {
        if (antiAffinityGroup == null) {
            return FutureUtil.failedFuture(
                    new RestException(Status.BAD_REQUEST, "Anti-affinity group should not be null"));
        }
        if (StringUtils.isBlank(antiAffinityGroup)) {
            return FutureUtil.failedFuture(
                    new RestException(Status.PRECONDITION_FAILED, "Anti-affinity group can't be empty"));
        }
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.ANTI_AFFINITY, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync()).thenCompose(
                        __ -> getDefaultBundleDataAsync().thenCompose(
                                defaultBundleData -> getLocalPolicies().setLocalPoliciesWithCreateAsync(namespaceName,
                                        oldPolicies -> oldPolicies.map(policies -> new LocalPolicies(policies.bundles,
                                                        policies.bookieAffinityGroup, antiAffinityGroup,
                                                        policies.migrated))
                                                .orElseGet(() -> new LocalPolicies(defaultBundleData, null,
                                                        antiAffinityGroup)))))
                .thenAccept(__ -> log.info()
                        .attr("namespace", namespaceName)
                        .attr("antiAffinityGroup", antiAffinityGroup)
                        .log("Successfully updated namespace anti-affinity group"));
    }

    protected CompletableFuture<String> internalGetNamespaceAntiAffinityGroupAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.ANTI_AFFINITY, PolicyOperation.READ)
                .thenCompose(__ -> getLocalPolicies().getLocalPoliciesAsync(namespaceName)
                .thenApply(policiesOpt -> policiesOpt.map(localPolicies -> localPolicies.namespaceAntiAffinityGroup)
                        .orElse(null)));
    }

    protected CompletableFuture<Void> internalRemoveNamespaceAntiAffinityGroupAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.ANTI_AFFINITY, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> {
                    log.info()
                            .attr("namespace", namespaceName)
                            .log("Removing anti-affinity group for namespace");
                    return getLocalPolicies().setLocalPoliciesAsync(namespaceName,
                            (policies) -> new LocalPolicies(policies.bundles, policies.bookieAffinityGroup, null,
                                    policies.migrated));
                })
                .thenAccept(__ -> log.info()
                        .attr("namespace", namespaceName)
                        .log("Successfully removed anti-affinity group for namespace"));
    }

    protected CompletableFuture<List<String>> internalGetAntiAffinityNamespacesAsync(String cluster,
                                                                                     String antiAffinityGroup,
                                                                                     String tenant) {
        if (cluster == null) {
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, "Cluster should not be null"));
        }
        if (antiAffinityGroup == null) {
            return FutureUtil.failedFuture(
                    new RestException(Status.BAD_REQUEST, "Anti-affinity group should not be null"));
        }
        if (tenant == null) {
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, "Tenant should not be null"));
        }
        if (StringUtils.isBlank(antiAffinityGroup)) {
            return FutureUtil.failedFuture(
                    new RestException(Status.PRECONDITION_FAILED, "Anti-affinity group can't be empty"));
        }

        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.ANTI_AFFINITY, PolicyOperation.READ)
                .thenCompose(__ -> validateClusterExistsAsync(cluster))
                .thenCompose(__ -> {
                    log.info()
                            .attr("tenant", tenant)
                            .attr("antiAffinityGroup", antiAffinityGroup)
                            .attr("cluster", cluster)
                            .log("Finding namespaces");
                    return tenantResources().getListOfNamespacesAsync(tenant).thenCompose(namespaces -> {
                        List<CompletableFuture<String>> nsFutures = namespaces.stream()
                                .map(ns -> getLocalPolicies().getLocalPoliciesAsync(NamespaceName.get(ns))
                                        .thenApply(policiesOpt -> policiesOpt.map(
                                                localPolicies -> localPolicies.namespaceAntiAffinityGroup).orElse(null))
                                        .thenApply(antiAffinityGroup::equalsIgnoreCase)
                                        .thenApply(equals -> equals ? ns : null)).toList();
                        CompletableFuture<Void> allFuture = FutureUtil.waitForAll(nsFutures);
                        return allFuture.thenApply(
                                unused -> nsFutures.stream().map(CompletableFuture::join).filter(Objects::nonNull)
                                        .toList());
                    });
                });
    }

    private boolean checkQuotas(Policies policies, RetentionPolicies retention) {
        Map<BacklogQuota.BacklogQuotaType, BacklogQuota> backlogQuotaMap = policies.backlog_quota_map;
        if (backlogQuotaMap.isEmpty()) {
            return true;
        }
        BacklogQuota quota = backlogQuotaMap.get(BacklogQuotaType.destination_storage);
        return checkBacklogQuota(quota, retention);
    }

    /**
     * Whether the caller may clear the backlog of the subscription, checked as for a single subscription.
     */
    private CompletableFuture<Boolean> canClearSubscriptionBacklogAsync(String subscription) {
        if (isReplicatorCursorName(subscription)) {
            return CompletableFuture.completedFuture(false);
        }
        return isAuthorizedAsync(validateNamespaceOperationAsync(namespaceName, NamespaceOperation.CLEAR_BACKLOG,
                subscription));
    }

    /**
     * Clears the backlog of the namespace subscriptions that the caller may clear, without replicators. Dispatched
     * per topic, because bundle requests are made with the broker's identity.
     */
    private CompletableFuture<Void> clearAuthorizedSubscriptionsBacklogAsync() {
        final PulsarAdmin admin;
        try {
            admin = pulsar().getAdminClient();
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
        final Map<String, CompletableFuture<Boolean>> allowed = new ConcurrentHashMap<>();
        return pulsar().getNamespaceService().getListOfPersistentTopics(namespaceName)
                .thenCompose(topics -> FutureUtil.waitForAll(topics.stream()
                        .filter(topic -> !pulsar().getBrokerService().isSystemTopic(TopicName.get(topic)))
                        .map(topic -> ignoreNotFound(admin.topics().getSubscriptionsAsync(topic), List.<String>of())
                                .thenCompose(subscriptions -> FutureUtil.waitForAll(subscriptions.stream()
                                        .filter(sub -> !Compactor.COMPACTION_SUBSCRIPTION.equals(sub))
                                        .map(sub -> allowed.computeIfAbsent(sub,
                                                        this::canClearSubscriptionBacklogAsync)
                                                .thenCompose(canClear -> canClear
                                                        ? ignoreNotFound(
                                                                admin.topics().skipAllMessagesAsync(topic, sub), null)
                                                        : CompletableFuture.<Void>completedFuture(null)))
                                        .toList())))
                        .toList()));
    }

    private boolean isReplicatorCursorName(String subscription) {
        return subscription.startsWith(pulsar().getConfiguration().getReplicatorPrefix() + ".");
    }

    private static RestException replicatorCursorForbidden() {
        return new RestException(Status.FORBIDDEN,
                "Clearing the backlog of a replicator cursor is not allowed for this request");
    }

    private CompletableFuture<Void> clearNamespaceBundleBacklogForSubscriptionAsync(String bundleRange,
                                                                                    String subscription,
                                                                                    boolean subscriptionOnly)
            throws PulsarServerException {
        Namespaces namespaces = pulsar().getAdminClient().namespaces();
        if (!subscriptionOnly) {
            return namespaces.clearNamespaceBundleBacklogForSubscriptionAsync(namespaceName.toString(),
                    bundleRange, subscription);
        }
        if (namespaces instanceof NamespacesImpl namespacesImpl) {
            return namespacesImpl.clearNamespaceBundleBacklogForSubscriptionAsync(namespaceName.toString(),
                    bundleRange, subscription, true);
        }
        return CompletableFuture.failedFuture(new RestException(Status.INTERNAL_SERVER_ERROR,
                "Unsupported admin client implementation " + namespaces.getClass().getName()));
    }

    /**
     * When {@code canClearReplicatorBacklog} is false, only subscriptions can be cleared, and without a
     * subscription name only those that the caller may clear.
     */
    private CompletableFuture<Void> clearBacklogAsync(NamespaceBundle bundle, String subscription,
                                                      boolean canClearReplicatorBacklog) {
        final String replicatorPrefix = pulsar().getConfiguration().getReplicatorPrefix();
        if (subscription != null && !canClearReplicatorBacklog && isReplicatorCursorName(subscription)) {
            return CompletableFuture.failedFuture(replicatorCursorForbidden());
        }
        return pulsar().getNamespaceService().getOwnedPersistentTopicListForNamespaceBundle(bundle)
                .thenCompose(topicsInBundle -> {
                    List<CompletableFuture<Optional<Topic>>> topicFutures = new ArrayList<>();
                    for (String topic : topicsInBundle) {
                        TopicName topicName = TopicName.get(topic);
                        if (pulsar().getBrokerService().isSystemTopic(topicName)) {
                            continue;
                        }
                        topicFutures.add(pulsar().getBrokerService().getTopic(topicName.toString(), false));
                    }
                    return FutureUtil.waitForAll(topicFutures).thenApply(__ -> topicFutures.stream()
                            .map(CompletableFuture::join)
                            .flatMap(Optional::stream)
                            .filter(PersistentTopic.class::isInstance)
                            .map(PersistentTopic.class::cast)
                            .toList());
                })
                .thenCompose(persistentTopics -> {
                    if (subscription == null) {
                        if (canClearReplicatorBacklog) {
                            return FutureUtil.waitForAll(persistentTopics.stream()
                                    .map(PersistentTopic::clearBacklog)
                                    .toList());
                        }
                        // only the subscriptions that the caller may clear
                        Map<String, CompletableFuture<Boolean>> allowed = new HashMap<>();
                        List<CompletableFuture<Void>> futures = new ArrayList<>();
                        for (PersistentTopic topic : persistentTopics) {
                            topic.getSubscriptions().forEach((name, sub) -> {
                                if (Compactor.COMPACTION_SUBSCRIPTION.equals(name)) {
                                    return;
                                }
                                futures.add(allowed.computeIfAbsent(name, this::canClearSubscriptionBacklogAsync)
                                        .thenCompose(canClear -> canClear ? sub.clearBacklog()
                                                : CompletableFuture.completedFuture(null)));
                            });
                        }
                        return FutureUtil.waitForAll(futures);
                    }
                    if (canClearReplicatorBacklog) {
                        final String cursorName = PersistentReplicator.getRemoteCluster(replicatorPrefix,
                                subscription).orElse(subscription);
                        return FutureUtil.waitForAll(persistentTopics.stream()
                                .map(topic -> topic.clearBacklog(cursorName))
                                .toList());
                    }
                    for (PersistentTopic topic : persistentTopics) {
                        if (topic.getSubscription(subscription) == null
                                && (topic.getPersistentReplicator(subscription) != null
                                || topic.getShadowReplicators().containsKey(subscription))) {
                            return CompletableFuture.failedFuture(replicatorCursorForbidden());
                        }
                    }
                    List<CompletableFuture<Void>> futures = new ArrayList<>();
                    for (PersistentTopic topic : persistentTopics) {
                        PersistentSubscription sub = topic.getSubscription(subscription);
                        futures.add(sub != null ? sub.clearBacklog()
                                : FutureUtil.failedFuture(new BrokerServiceException("Cursor not found")));
                    }
                    return FutureUtil.waitForAll(futures);
                }).exceptionally(ex -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (cause instanceof RestException) {
                        throw (RestException) cause;
                    }
                    throw new RestException(cause);
                });
    }

    private CompletableFuture<Void> unsubscribeAsync(NamespaceBundle bundle, String subscription) {
        if (AbstractReplicator.isReplicatorCursor(pulsar().getConfiguration().getReplicatorPrefix(), subscription)) {
            return CompletableFuture.failedFuture(
                    new RestException(Status.PRECONDITION_FAILED, "Cannot unsubscribe a replication cursor"));
        }

        return pulsar().getNamespaceService().getOwnedTopicListForNamespaceBundle(bundle)
                .thenCompose(topicsInBundle -> {
                    List<CompletableFuture<Void>> futures = new ArrayList<>();
                    for (String topic : topicsInBundle) {
                        TopicName topicName = TopicName.get(topic);
                        if (pulsar().getBrokerService().isSystemTopic(topicName)) {
                            continue;
                        }
                        futures.add(pulsar().getBrokerService().getTopic(topicName.toString(), false)
                                .thenCompose(optTopic -> {
                                    if (optTopic.isEmpty()) {
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    Topic loaded = optTopic.get();
                                    Subscription sub = loaded.getSubscription(subscription);
                                    if (sub == null) {
                                        return CompletableFuture.completedFuture(null);
                                    }
                                    return sub.delete();
                                }));
                    }
                    return FutureUtil.waitForAll(futures);
                }).exceptionally(ex -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (cause instanceof RestException) {
                        throw (RestException) cause;
                    }
                    if (cause instanceof SubscriptionBusyException) {
                        throw new RestException(Status.PRECONDITION_FAILED,
                                "Subscription has active connected consumers");
                    }
                    throw new RestException(cause);
                });
    }

    protected BundlesData validateBundlesData(BundlesData initialBundles) {
        SortedSet<String> partitions = new TreeSet<String>();
        for (String partition : initialBundles.getBoundaries()) {
            Long partBoundary = Long.decode(partition);
            partitions.add(String.format("0x%08x", partBoundary));
        }
        if (partitions.size() != initialBundles.getBoundaries().size()) {
                log.debug("Input bundles included repeated partition points. Ignored.");
                    }
        try {
            NamespaceBundleFactory.validateFullRange(partitions);
        } catch (IllegalArgumentException iae) {
            throw new RestException(Status.BAD_REQUEST, "Input bundles do not cover the whole hash range. first:"
                    + partitions.first() + ", last:" + partitions.last());
        }
        List<String> bundles = new ArrayList<>();
        bundles.addAll(partitions);
        return BundlesData.builder()
                .boundaries(bundles)
                .numBundles(bundles.size() - 1)
                .build();
    }

    private CompletableFuture<Void> validatePoliciesAsync(NamespaceName ns, Policies policies) {
        if (!policies.checkAllowedAndReplicationClusters()) {
            String msg = String.format("[%s] All replication clusters should be included in allowed clusters."
                    + " Repl clusters: %s, allowed clusters: %s",
                    ns.toString(), policies.replication_clusters, policies.allowed_clusters);
            log.info(msg);
            return FutureUtil.failedFuture(new RestException(Status.BAD_REQUEST, msg));
        }
        pulsar().getBrokerService().setCurrentClusterAllowedWhenCreating(ns, policies);

        // Validate cluster names and permissions
        CompletableFuture<Void> superUserCheck =
                (policies.enableBrokerSideSubscriptionPatternEvaluation != null
                        || policies.subscriptionPatternMaxLength != null)
                        ? validateSuperUserAccessAsync()
                        : CompletableFuture.completedFuture(null);
        return superUserCheck
                .thenCompose(__ -> Stream.concat(policies.replication_clusters.stream(),
                                policies.allowed_clusters.stream())
                        .map(cluster -> validateClusterForTenantAsync(ns.getTenant(), cluster))
                        .reduce(CompletableFuture.completedFuture(null), (a, b) -> a.thenCompose(ignore -> b)))
                .thenAccept(__ -> {
                    if (policies.message_ttl_in_seconds != null && policies.message_ttl_in_seconds < 0) {
                        throw new RestException(Status.PRECONDITION_FAILED, "Invalid value for message TTL");
                    }

                    if (policies.subscriptionPatternMaxLength != null && policies.subscriptionPatternMaxLength < 0) {
                        throw new RestException(Status.PRECONDITION_FAILED,
                                "subscriptionPatternMaxLength must be 0 or more");
                    }

                    if (policies.bundles != null && policies.bundles.getNumBundles() > 0) {
                        if (policies.bundles.getBoundaries() == null || policies.bundles.getBoundaries().size() == 0) {
                            policies.bundles = getBundles(policies.bundles.getNumBundles());
                        } else {
                            policies.bundles = validateBundlesData(policies.bundles);
                        }
                    } else {
                        int defaultNumberOfBundles = config().getDefaultNumberOfNamespaceBundles();
                        policies.bundles = getBundles(defaultNumberOfBundles);
                    }

                    if (policies.persistence != null) {
                        validatePersistencePolicies(policies.persistence);
                    }

                    if (policies.retention_policies != null) {
                        validateRetentionPolicies(policies.retention_policies);
                    }
                });
    }

    protected void internalSetDeduplicationSnapshotInterval(Integer interval) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.DEDUPLICATION_SNAPSHOT, PolicyOperation.WRITE);
        if (interval != null && interval < 0) {
            throw new RestException(Status.PRECONDITION_FAILED, "interval must be greater than or equal to 0");
        }
        internalSetPolicies("deduplicationSnapshotIntervalSeconds", interval);
    }

    protected void internalSetMaxProducersPerTopic(Integer maxProducersPerTopic) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.MAX_PRODUCERS, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        try {
            if (maxProducersPerTopic != null && maxProducersPerTopic < 0) {
                throw new RestException(Status.PRECONDITION_FAILED,
                        "maxProducersPerTopic must be 0 or more");
            }
            updatePolicies(namespaceName, policies -> {
                policies.max_producers_per_topic = maxProducersPerTopic;
                return policies;
            });
            log.info()
                    .attr("namespace", namespaceName)
                    .attr("maxProducersPerTopic", maxProducersPerTopic)
                    .log("Successfully updated maxProducersPerTopic configuration");
        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update maxProducersPerTopic configuration for namespace");
            throw new RestException(e);
        }
    }

    protected CompletableFuture<Boolean> internalGetDeduplicationAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.DEDUPLICATION, PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies -> policies.deduplicationEnabled);
    }

    protected void internalSetMaxConsumersPerTopic(Integer maxConsumersPerTopic) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.MAX_CONSUMERS, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        try {
            if (maxConsumersPerTopic != null && maxConsumersPerTopic < 0) {
                throw new RestException(Status.PRECONDITION_FAILED, "maxConsumersPerTopic must be 0 or more");
            }
            updatePolicies(namespaceName, policies -> {
                policies.max_consumers_per_topic = maxConsumersPerTopic;
                return policies;
            });
            log.info()
                    .attr("namespace", namespaceName)
                    .attr("maxConsumersPerTopic", maxConsumersPerTopic)
                    .log("Successfully updated maxConsumersPerTopic configuration");

        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update maxConsumersPerTopic configuration for namespace");
            throw new RestException(e);
        }
    }

    protected void internalSetMaxConsumersPerSubscription(Integer maxConsumersPerSubscription) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.MAX_CONSUMERS, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        try {
            if (maxConsumersPerSubscription != null && maxConsumersPerSubscription < 0) {
                throw new RestException(Status.PRECONDITION_FAILED,
                        "maxConsumersPerSubscription must be 0 or more");
            }
            updatePolicies(namespaceName, policies -> {
                policies.max_consumers_per_subscription = maxConsumersPerSubscription;
                return policies;
            });
            log.info()
                    .attr("namespace", namespaceName)
                    .attr("maxConsumersPerSubscription", maxConsumersPerSubscription)
                    .log("Successfully updated maxConsumersPerSubscription configuration");
        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update maxConsumersPerSubscription configuration");
            throw new RestException(e);
        }
    }

    protected void internalSetMaxUnackedMessagesPerConsumer(Integer maxUnackedMessagesPerConsumer) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.MAX_UNACKED, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();
        if (maxUnackedMessagesPerConsumer != null && maxUnackedMessagesPerConsumer < 0) {
            throw new RestException(Status.PRECONDITION_FAILED,
                    "maxUnackedMessagesPerConsumer must be 0 or more");
        }
        try {
            updatePolicies(namespaceName, policies -> {
                policies.max_unacked_messages_per_consumer = maxUnackedMessagesPerConsumer;
                return policies;
            });
            log.info()
                    .attr("namespace", namespaceName)
                    .attr("maxUnackedMessagesPerConsumer", maxUnackedMessagesPerConsumer)
                    .log("Successfully updated maxUnackedMessagesPerConsumer configuration");

        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update maxUnackedMessagesPerConsumer configuration");
            throw new RestException(e);
        }
    }

    protected void internalSetMaxSubscriptionsPerTopic(Integer maxSubscriptionsPerTopic){
        validateNamespacePolicyOperation(namespaceName, PolicyName.MAX_SUBSCRIPTIONS, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();
        if (maxSubscriptionsPerTopic != null && maxSubscriptionsPerTopic < 0) {
            throw new RestException(Status.PRECONDITION_FAILED,
                    "maxSubscriptionsPerTopic must be 0 or more");
        }
        internalSetPolicies("max_subscriptions_per_topic", maxSubscriptionsPerTopic);
    }

    protected void internalSetMaxUnackedMessagesPerSubscription(Integer maxUnackedMessagesPerSubscription) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.MAX_UNACKED, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();
        if (maxUnackedMessagesPerSubscription != null && maxUnackedMessagesPerSubscription < 0) {
            throw new RestException(Status.PRECONDITION_FAILED,
                    "maxUnackedMessagesPerSubscription must be 0 or more");
        }
        try {
            updatePolicies(namespaceName, policies -> {
                policies.max_unacked_messages_per_subscription = maxUnackedMessagesPerSubscription;
                return policies;
            });
            log.info()
                    .attr("namespace", namespaceName)
                    .attr("maxUnackedMessagesPerSubscription", maxUnackedMessagesPerSubscription)
                    .log("Successfully updated maxUnackedMessagesPerSubscription configuration");

        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update maxUnackedMessagesPerSubscription configuration");
            throw new RestException(e);
        }
    }

    protected void internalSetCompactionThreshold(Long newThreshold) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.COMPACTION, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        try {
            if (newThreshold != null && newThreshold < 0) {
                throw new RestException(Status.PRECONDITION_FAILED,
                        "compactionThreshold must be 0 or more");
            }
            updatePolicies(namespaceName, policies -> {
                policies.compaction_threshold = newThreshold;
                return policies;
            });
            log.info()
                    .attr("namespace", namespaceName)
                    .attr("compactionThreshold", newThreshold)
                    .log("Successfully updated compactionThreshold configuration");

        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update compactionThreshold configuration");
            throw new RestException(e);
        }
    }

    protected void internalSetOffloadThreshold(long newThreshold) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.OFFLOAD, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        try {
            updatePolicies(namespaceName, policies -> {
                if (policies.offload_policies == null) {
                    policies.offload_policies = new OffloadPoliciesImpl();
                }
                ((OffloadPoliciesImpl) policies.offload_policies).setManagedLedgerOffloadThresholdInBytes(newThreshold);
                mergeOffloadThresholdsForCompatibility(policies);
                return policies;
            });
            log.info()
                    .attr("namespace", namespaceName)
                    .attr("offloadThreshold", newThreshold)
                    .log("Successfully updated offloadThreshold configuration");

        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update offloadThreshold configuration for namespace");
            throw new RestException(e);
        }
    }

    protected CompletableFuture<Void> internalSetOffloadThresholdInSecondsAsync(long newThreshold) {
        CompletableFuture<Void> f = new CompletableFuture<>();

        validateNamespacePolicyOperationAsync(namespaceName, PolicyName.OFFLOAD, PolicyOperation.WRITE)
                .thenCompose(v -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(v -> updatePoliciesAsync(namespaceName,
                        policies -> {
                            if (policies.offload_policies == null) {
                                policies.offload_policies = new OffloadPoliciesImpl();
                            }
                            ((OffloadPoliciesImpl) policies.offload_policies)
                                    .setManagedLedgerOffloadThresholdInSeconds(newThreshold);
                            mergeOffloadThresholdsForCompatibility(policies);
                            return policies;
                        })
                )
                .thenAccept(v -> {
                    log.info()
                            .attr("namespace", namespaceName)
                            .attr("offloadThresholdInSeconds", newThreshold)
                            .log("Successfully updated offloadThresholdInSeconds configuration");
                    f.complete(null);
                })
                .exceptionally(t -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(t);
                    if (isNot307And4xxException(t)) {
                        log.error()
                                .attr("namespace", namespaceName)
                                .exception(t)
                                .log("Failed to update offloadThresholdInSeconds configuration for namespace");
                    }
                    f.completeExceptionally(new RestException(cause));
                    return null;
                });

        return f;
    }

    protected void internalSetOffloadDeletionLag(Long newDeletionLagMs) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.OFFLOAD, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();
        try {
            updatePolicies(namespaceName, policies -> {
                if (policies.offload_policies == null) {
                    policies.offload_policies = new OffloadPoliciesImpl();
                }
                ((OffloadPoliciesImpl) policies.offload_policies)
                        .setManagedLedgerOffloadDeletionLagInMillis(newDeletionLagMs);
                mergeOffloadThresholdsForCompatibility(policies);
                return policies;
            });
            log.info()
                    .attr("namespace", namespaceName)
                    .attr("offloadDeletionLagMs", newDeletionLagMs)
                    .log("Successfully updated offloadDeletionLagMs configuration");
        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update offloadDeletionLag configuration for namespace");
            throw new RestException(e);
        }
    }

    @Deprecated
    protected SchemaAutoUpdateCompatibilityStrategy internalGetSchemaAutoUpdateCompatibilityStrategy() {
        validateNamespacePolicyOperation(namespaceName, PolicyName.SCHEMA_COMPATIBILITY_STRATEGY,
                PolicyOperation.READ);
        return getNamespacePolicies(namespaceName).schema_auto_update_compatibility_strategy;
    }

    @Deprecated
    protected void internalSetSchemaAutoUpdateCompatibilityStrategy(SchemaAutoUpdateCompatibilityStrategy strategy) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.SCHEMA_COMPATIBILITY_STRATEGY,
                PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        mutatePolicy((policies) -> {
                    policies.schema_auto_update_compatibility_strategy = strategy;
                    return policies;
                }, (policies) -> policies.schema_auto_update_compatibility_strategy,
                "schemaAutoUpdateCompatibilityStrategy");
    }

    protected void internalSetSchemaCompatibilityStrategy(SchemaCompatibilityStrategy strategy) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.SCHEMA_COMPATIBILITY_STRATEGY,
                PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        mutatePolicy((policies) -> {
                    policies.schema_compatibility_strategy = strategy;
                    return policies;
                }, (policies) -> policies.schema_compatibility_strategy,
                "schemaCompatibilityStrategy");
    }

    protected void internalSetSchemaValidationEnforced(boolean schemaValidationEnforced) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.SCHEMA_COMPATIBILITY_STRATEGY,
                PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        mutatePolicy((policies) -> {
                    policies.schema_validation_enforced = schemaValidationEnforced;
                    return policies;
                }, (policies) -> policies.schema_validation_enforced,
                "schemaValidationEnforced");
    }

    protected void internalSetIsAllowAutoUpdateSchema(boolean isAllowAutoUpdateSchema,
                                                      Boolean isAllowAutoUpdateSchemaWithReplicator) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.SCHEMA_COMPATIBILITY_STRATEGY,
                PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        mutatePolicy((policies) -> {
                    policies.is_allow_auto_update_schema = isAllowAutoUpdateSchema;
                    if (isAllowAutoUpdateSchemaWithReplicator != null) {
                        policies.is_allow_auto_update_schema_with_replicator =
                                isAllowAutoUpdateSchemaWithReplicator;
                    }
                    return policies;
                }, (policies) -> policies.is_allow_auto_update_schema,
                "isAllowAutoUpdateSchema");
    }

    protected void internalSetSubscriptionTypesEnabled(Set<SubscriptionType> subscriptionTypesEnabled) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.SUBSCRIPTION_AUTH_MODE,
                PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();
        Set<String> subTypes = new HashSet<>();
        subscriptionTypesEnabled.forEach(subscriptionType -> subTypes.add(subscriptionType.name()));
        mutatePolicy((policies) -> {
                    policies.subscription_types_enabled = subTypes;
                    return policies;
                }, (policies) -> policies.subscription_types_enabled,
                "subscriptionTypesEnabled");
    }

    protected CompletableFuture<Void> internalSetAllowedTopicPropertyKeysForMetricsAsync(Set<String> allowedKeys) {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.ALLOW_CUSTOM_METRIC_LABELS,
            PolicyOperation.WRITE)
            .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
            .thenAccept(__ -> pulsar().validateCustomMetricLabelKeys(allowedKeys))
            .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                policies.allowed_topic_property_keys_for_metrics = allowedKeys != null
                    ? new HashSet<>(allowedKeys) : null;
                return policies;
            }));
    }

    @SuppressWarnings({"deprecation", "unchecked"})
    private <T> void mutatePolicy(Function<Policies, Policies> policyTransformation,
                                  Function<Policies, T> getter,
                                  String policyName) {
        try {
            MutableObject exception = new MutableObject(null);
            MutableObject policiesObj = new MutableObject(null);
            updatePolicies(namespaceName, policies -> {
                try {
                    policies = policyTransformation.apply(policies);
                } catch (Exception e) {
                    exception.setValue(e);
                }
                policiesObj.setValue(policies);
                return policies;
            });
            if (exception.getValue() != null) {
                throw (Exception) exception.getValue();
            }
            log.info()
                    .attr("policy", policyName)
                    .attr("namespace", namespaceName)
                    .attr("value", getter.apply((Policies) policiesObj.getValue()))
                    .log("Successfully updated configuration");
        } catch (RestException pfe) {
            throw pfe;
        } catch (Exception e) {
            log.error()
                    .attr("policy", policyName)
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update configuration for namespace");
            throw new RestException(e);
        }
    }

    /**
     * Before https://github.com/apache/pulsar/pull/6183, users can set broker level offload policies, and handle
     * namespace-level thresholds by the following fields:
     *   - {@link Policies#offload_deletion_lag_ms}
     *   - {@link Policies#offload_threshold}
     *   - {@link Policies#offload_threshold_in_seconds}
     *
     * After https://github.com/apache/pulsar/pull/6183, Pulsar supports namespace-level policies, which was
     * supported by {@link Policies#offload_policies}. And the thresholds were moved to the following fields:
     * - {@link Policies#offload_policies} -> {@link OffloadPoliciesImpl#getManagedLedgerOffloadDeletionLagInMillis}
     * - {@link Policies#offload_policies} -> {@link OffloadPoliciesImpl#getManagedLedgerOffloadThresholdInBytes}
     * - {@link Policies#offload_policies} -> {@link OffloadPoliciesImpl#getManagedLedgerOffloadThresholdInSeconds}
     *
     * To make the offload policies compatible with the old policies, uses the old policies if the new policies
     * are not set. Once the new fields are set, the old fields will be ignored.
     */
    private void mergeOffloadThresholdsForCompatibility(Policies nsPolicies) {
        Long oldOffloadDeletionLagMs = nsPolicies.offload_deletion_lag_ms;
        Long oldOffloadThresholdInBytes = nsPolicies.offload_threshold;
        Long odlOffloadThresholdInSeconds = nsPolicies.offload_threshold_in_seconds;
        // If the old values are empty, skip.
        if (oldOffloadDeletionLagMs == null && oldOffloadThresholdInBytes == -1 && odlOffloadThresholdInSeconds == -1) {
            return;
        }
        // If the new values are empty, use the old values.
        OffloadPoliciesImpl nsOffloadPolicies = (OffloadPoliciesImpl) nsPolicies.offload_policies;
        if (Objects.equals(nsOffloadPolicies.getManagedLedgerOffloadDeletionLagInMillis(),
                OffloadPoliciesImpl.DEFAULT_OFFLOAD_DELETION_LAG_IN_MILLIS) && oldOffloadDeletionLagMs != null) {
            nsOffloadPolicies.setManagedLedgerOffloadDeletionLagInMillis(oldOffloadDeletionLagMs);
        }
        if (Objects.equals(nsOffloadPolicies.getManagedLedgerOffloadThresholdInBytes(),
                OffloadPoliciesImpl.DEFAULT_OFFLOAD_THRESHOLD_IN_BYTES) && oldOffloadThresholdInBytes != -1) {
            nsOffloadPolicies.setManagedLedgerOffloadThresholdInBytes(oldOffloadThresholdInBytes);
        }
        if (Objects.equals(nsOffloadPolicies.getManagedLedgerOffloadThresholdInSeconds(),
                OffloadPoliciesImpl.DEFAULT_OFFLOAD_THRESHOLD_IN_SECONDS) && odlOffloadThresholdInSeconds != -1) {
            nsOffloadPolicies.setManagedLedgerOffloadThresholdInSeconds(odlOffloadThresholdInSeconds);
        }
        // Since the thresholds are moved into "nsPolicies.offload_policies", remove the old fields.
        nsPolicies.offload_deletion_lag_ms = null;
        nsPolicies.offload_threshold = -1;
        nsPolicies.offload_threshold_in_seconds = -1;
    }

    protected void internalSetOffloadPolicies(AsyncResponse asyncResponse, OffloadPoliciesImpl offloadPolicies) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.OFFLOAD, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();
        validateOffloadPolicies(offloadPolicies);

        try {
            updatePoliciesAsync(namespaceName, policies -> {
                policies.offload_policies = offloadPolicies;
                mergeOffloadThresholdsForCompatibility(policies);
                return policies;
            }).thenApply(r -> {
                log.info()
                        .attr("namespace", namespaceName)
                        .attr("offloadPolicies", offloadPolicies)
                        .log("Successfully updated offload configuration");
                asyncResponse.resume(Response.noContent().build());
                return null;
            }).exceptionally(e -> {
                if (isNot307And4xxException(e)) {
                    log.error()
                            .attr("namespace", namespaceName)
                            .exception(e)
                            .log("Failed to update offload configuration for namespace");
                }
                resumeAsyncResponseExceptionally(asyncResponse, e);
                return null;
            });
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to update offload configuration for namespace");
            resumeAsyncResponseExceptionally(asyncResponse, e);
        }
    }

    protected void internalRemoveOffloadPolicies(AsyncResponse asyncResponse) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.OFFLOAD, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();
        try {
            updatePoliciesAsync(namespaceName, (policies) -> {
                // Remove new offload policies.
                policies.offload_policies = null;
                // Remove the old offload policies thresholds.
                policies.offload_deletion_lag_ms = null;
                policies.offload_threshold = -1;
                policies.offload_threshold_in_seconds = -1;
                return policies;
            }).thenApply(r -> {
                log.info()
                        .attr("namespace", namespaceName)
                        .log("Successfully remove offload configuration: namespace");
                asyncResponse.resume(Response.noContent().build());
                return null;
            }).exceptionally(e -> {
                if (isNot307And4xxException(e)) {
                    log.error()
                            .attr("namespace", namespaceName)
                            .exception(e)
                            .log("Failed to remove offload configuration for namespace");
                }
                resumeAsyncResponseExceptionally(asyncResponse, e);
                return null;
            });
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName)
                    .exception(e)
                    .log("Failed to remove offload configuration for namespace");
            asyncResponse.resume(new RestException(e));
        }
    }

   protected void internalRemoveMaxTopicsPerNamespace() {
        validateNamespacePolicyOperation(namespaceName, PolicyName.MAX_TOPICS, PolicyOperation.WRITE);
        internalSetMaxTopicsPerNamespace(null);
   }

   protected void internalSetMaxTopicsPerNamespace(Integer maxTopicsPerNamespace) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.MAX_TOPICS, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        if (maxTopicsPerNamespace != null && maxTopicsPerNamespace < 0) {
            throw new RestException(Status.PRECONDITION_FAILED,
                    "maxTopicsPerNamespace must be 0 or more");
        }
        internalSetPolicies("max_topics_per_namespace", maxTopicsPerNamespace);
   }

   protected void internalSetProperty(String key, String value, AsyncResponse asyncResponse) {
       validateAdminAccessForTenantAsync(namespaceName.getTenant())
               .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
               .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                   policies.properties.put(key, value);
                   return policies;
               }))
               .thenAccept(v -> {
                   log.info()
                           .attr("key", key)
                           .attr("namespace", namespaceName)
                           .log("Successfully set property for key on namespace");
                   asyncResponse.resume(Response.noContent().build());
               }).exceptionally(ex -> {
                   Throwable cause = ex.getCause();
                   if (isNot307And4xxException(cause)) {
                       log.error()
                               .attr("key", key)
                               .attr("namespace", namespaceName)
                               .exception(cause)
                               .log("Failed to set property for key on namespace");
                   }
                   asyncResponse.resume(cause);
                   return null;
               });
   }

   protected void internalSetProperties(Map<String, String> properties, AsyncResponse asyncResponse) {
       validateAdminAccessForTenantAsync(namespaceName.getTenant())
               .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
               .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                   policies.properties.putAll(properties);
                   return policies;
               }))
               .thenAccept(v -> {
                   log.info()
                           .attr("set", properties.size())
                           .attr("namespace", namespaceName)
                           .log("Successfully set properties on namespace");
                   asyncResponse.resume(Response.noContent().build());
               }).exceptionally(ex -> {
                   Throwable cause = ex.getCause();
                   if (isNot307And4xxException(cause)) {
                       log.error()
                               .attr("set", properties.size())
                               .attr("namespace", namespaceName)
                               .exception(cause)
                               .log("Failed to set properties on namespace");
                   }
                   asyncResponse.resume(cause);
                   return null;
               });
   }

   protected void internalGetProperty(String key, AsyncResponse asyncResponse) {
       validateAdminAccessForTenantAsync(namespaceName.getTenant())
               .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
               .thenAccept(policies -> asyncResponse.resume(policies.properties.get(key)))
               .exceptionally(ex -> {
                   Throwable cause = ex.getCause();
                   if (isNot307And4xxException(cause)) {
                       log.error()
                               .attr("key", key)
                               .attr("namespace", namespaceName)
                               .exception(cause)
                               .log("Failed to get property for key of namespace");
                   }
                   asyncResponse.resume(cause);
                   return null;
               });
   }

   protected void internalGetProperties(AsyncResponse asyncResponse) {
       validateAdminAccessForTenantAsync(namespaceName.getTenant())
               .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
               .thenAccept(policies -> asyncResponse.resume(policies.properties))
               .exceptionally(ex -> {
                   Throwable cause = ex.getCause();
                   if (isNot307And4xxException(cause)) {
                       log.error()
                               .attr("namespace", namespaceName)
                               .exception(cause)
                               .log("Failed to get properties of namespace");
                   }
                   asyncResponse.resume(cause);
                   return null;
               });
   }

   protected void internalRemoveProperty(String key, AsyncResponse asyncResponse) {
       AtomicReference<String> oldVal = new AtomicReference<>(null);
       validateAdminAccessForTenantAsync(namespaceName.getTenant())
               .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
               .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                   oldVal.set(policies.properties.remove(key));
                   return policies;
               })).thenAccept(v -> {
                   asyncResponse.resume(oldVal.get());
                   log.info()
                           .attr("key", key)
                           .attr("namespace", namespaceName)
                           .log("Successfully remove property for key on namespace");
               }).exceptionally(ex -> {
                   Throwable cause = ex.getCause();
                   if (isNot307And4xxException(cause)) {
                       log.error()
                               .attr("key", key)
                               .attr("namespace", namespaceName)
                               .exception(cause)
                               .log("Failed to remove property for key on namespace");
                   }
                   asyncResponse.resume(cause);
                   return null;
               });
   }

   protected void internalClearProperties(AsyncResponse asyncResponse) {
       AtomicReference<Integer> clearedCount = new AtomicReference<>(0);
       validateAdminAccessForTenantAsync(namespaceName.getTenant())
               .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
               .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                   clearedCount.set(policies.properties.size());
                   policies.properties.clear();
                   return policies;
               }))
               .thenAccept(v -> {
                   asyncResponse.resume(Response.noContent().build());
                   log.info()
                           .attr("clear", clearedCount.get())
                           .attr("namespace", namespaceName)
                           .log("Successfully clear properties on namespace");
               }).exceptionally(ex -> {
                   Throwable cause = ex.getCause();
                   if (isNot307And4xxException(cause)) {
                       log.error()
                               .attr("clear", clearedCount.get())
                               .attr("namespace", namespaceName)
                               .exception(cause)
                               .log("Failed to clear properties on namespace");
                   }
                   asyncResponse.resume(cause);
                   return null;
               });
   }

   private CompletableFuture<Void> updatePoliciesAsync(NamespaceName ns, Function<Policies, Policies> updateFunction) {
       CompletableFuture<Void> result = new CompletableFuture<>();
       namespaceResources().setPoliciesAsync(ns, updateFunction)
           .thenAccept(v -> {
               log.info()
                       .attr("namespace", namespaceName)
                       .log("Successfully updated the policies on namespace");
               result.complete(null);
           })
           .exceptionally(ex -> {
               Throwable cause = ex.getCause();
               if (cause instanceof NotFoundException) {
                   result.completeExceptionally(new RestException(Status.NOT_FOUND, "Namespace does not exist"));
               } else if (cause instanceof BadVersionException) {
                   log.warn()
                           .attr("namespace", namespaceName)
                           .log("Failed to update the replication clusters on namespace: concurrent modification");
                   result.completeExceptionally(new RestException(Status.CONFLICT, "Concurrent modification"));
               } else {
                   if (isNot307And4xxException(cause)) {
                       log.error()
                               .attr("namespace", namespaceName)
                               .exception(cause)
                               .log("Failed to update namespace policies");
                   }
                   result.completeExceptionally(new RestException(cause));
               }
               return null;
           });
       return result;
   }

   private void updatePolicies(NamespaceName ns, Function<Policies, Policies> updateFunction) {
       // Force to read the data s.t. the watch to the cache content is setup.
       try {
           updatePoliciesAsync(ns, updateFunction).get(namespaceResources().getOperationTimeoutSec(),
                   TimeUnit.SECONDS);
       } catch (Exception e) {
           Throwable cause = e.getCause();
           if (!(cause instanceof RestException)) {
               throw new RestException(cause);
           } else {
               throw (RestException) cause;
           }
       }
   }

    protected void internalSetNamespaceResourceGroup(String rgName) {
        validateNamespacePolicyOperation(namespaceName, PolicyName.RESOURCEGROUP, PolicyOperation.WRITE);
        validatePoliciesReadOnlyAccess();

        if (rgName != null) {
            // check resourcegroup exists.
            try {
                if (!resourceGroupResources().resourceGroupExists(rgName)) {
                    throw new RestException(Status.PRECONDITION_FAILED, "ResourceGroup does not exist");
                }
            } catch (Exception e) {
                if (isNot307And4xxException(e)) {
                    log.error()
                            .attr("resourceGroup", rgName)
                            .exceptionMessage(e)
                            .log("Invalid ResourceGroup");
                }
                throw new RestException(e);
            }
        }

        internalSetPolicies("resource_group_name", rgName);
    }

    protected void internalScanOffloadedLedgers(Policies policies, OffloaderObjectsScannerUtils.ScannerResultSink sink)
            throws Exception {
        log.info().attr("namespace", namespaceName).log("internalScanOffloadedLedgers");
        OffloadPoliciesImpl nsLevelOffloadPolicies = (OffloadPoliciesImpl) policies.offload_policies;
        OffloadPoliciesImpl offloadPolicies = OffloadPoliciesImpl.mergeConfiguration(null,
                OffloadPoliciesImpl.oldPoliciesCompatible(nsLevelOffloadPolicies, policies),
                pulsar().getConfig().getProperties());
        LedgerOffloader managedLedgerOffloader = pulsar()
                .getManagedLedgerOffloader(namespaceName, offloadPolicies);

        String localClusterName = pulsar().getConfiguration().getClusterName();

        OffloaderObjectsScannerUtils.scanOffloadedLedgers(managedLedgerOffloader,
                localClusterName, pulsar().getDefaultManagedLedgerFactory(), sink);

    }

    protected CompletableFuture<Void> internalSetEntryFiltersPerTopicAsync(EntryFilters entryFilters) {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.ENTRY_FILTERS, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenAccept(__ -> validateEntryFilters(entryFilters))
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                    policies.entryFilters = entryFilters;
                    return policies;
                }));
    }

    /**
     * Base method for setReplicatorDispatchRate v1 and v2.
     * Notion: don't re-use this logic.
     */
    protected void internalSetReplicatorDispatchRate(AsyncResponse asyncResponse, DispatchRateImpl dispatchRate) {
        validateNamespacePolicyOperationAsync(namespaceName, PolicyName.REPLICATION_RATE, PolicyOperation.WRITE)
                .thenAccept(__ -> {
                    log.info()
                            .attr("namespace", namespaceName)
                            .attr("dispatchRate", dispatchRate)
                            .log("Set namespace replicator dispatch-rate");
                }).thenCompose(__ -> namespaceResources().setPoliciesAsync(namespaceName, policies -> {
                    String clusterName = pulsar().getConfiguration().getClusterName();
                    policies.replicatorDispatchRate.put(clusterName, dispatchRate);
                    return policies;
                })).thenAccept(__ -> {
                    asyncResponse.resume(Response.noContent().build());
                    log.info()
                            .attr("namespace", namespaceName)
                            .log("Successfully updated the replicatorDispatchRate for cluster on namespace");
                }).exceptionally(ex -> {
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("namespace", namespaceName)
                                .exception(ex)
                                .log("Failed to update the replicatorDispatchRate for cluster on namespace");
                    }
                    return null;
                });
    }
    /**
     * Base method for getReplicatorDispatchRate v1 and v2.
     * Notion: don't re-use this logic.
     */
    protected void internalGetReplicatorDispatchRate(AsyncResponse asyncResponse) {
        validateNamespacePolicyOperationAsync(namespaceName, PolicyName.REPLICATION_RATE, PolicyOperation.READ)
                .thenCompose(__ -> namespaceResources().getPoliciesAsync(namespaceName))
                .thenApply(policiesOpt -> {
                    if (!policiesOpt.isPresent()) {
                        throw new RestException(Response.Status.NOT_FOUND, "Namespace policies does not exist");
                    }
                    String clusterName = pulsar().getConfiguration().getClusterName();
                    return policiesOpt.get().replicatorDispatchRate.get(clusterName);
                }).thenAccept(asyncResponse::resume)
                .exceptionally(ex -> {
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("namespace", namespaceName)
                                .exception(ex)
                                .log("Failed to get replicator dispatch-rate configured for the namespace");
                    }
                    return null;
                });
    }
    /**
     * Base method for removeReplicatorDispatchRate v1 and v2.
     * Notion: don't re-use this logic.
     */
    protected void internalRemoveReplicatorDispatchRate(AsyncResponse asyncResponse) {
        validateNamespacePolicyOperationAsync(namespaceName, PolicyName.REPLICATION_RATE, PolicyOperation.WRITE)
                .thenCompose(__ -> namespaceResources().setPoliciesAsync(namespaceName, policies -> {
                    String clusterName = pulsar().getConfiguration().getClusterName();
                    policies.replicatorDispatchRate.remove(clusterName);
                    return policies;
                })).thenAccept(__ -> {
                    asyncResponse.resume(Response.noContent().build());
                    log.info()
                            .attr("namespace", namespaceName)
                            .log("Successfully delete the replicatorDispatchRate for cluster on namespace");
                }).exceptionally(ex -> {
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("namespace", namespaceName)
                                .exception(ex)
                                .log("Failed to delete the replicatorDispatchRate for cluster on namespace");
                    }
                    return null;
                });
    }

    /**
     * Base method for getBackLogQuotaMap v1 and v2.
     * Notion: don't re-use this logic.
     */
    protected void internalGetBacklogQuotaMap(AsyncResponse asyncResponse) {
        validateNamespacePolicyOperationAsync(namespaceName, PolicyName.BACKLOG, PolicyOperation.READ)
                .thenCompose(__ -> namespaceResources().getPoliciesAsync(namespaceName))
                .thenAccept(policiesOpt -> {
                    Map<BacklogQuotaType, BacklogQuota> backlogQuotaMap = policiesOpt.orElseThrow(() ->
                            new RestException(Response.Status.NOT_FOUND, "Namespace does not exist"))
                            .backlog_quota_map;
                    asyncResponse.resume(backlogQuotaMap);
                })
                .exceptionally(ex -> {
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("namespace", namespaceName)
                                .exception(ex)
                                .log("Failed to get backlog quota map on namespace");
                    }
                    return null;
                });
    }

    /**
     * Base method for setBacklogQuota v1 and v2.
     * Notion: don't re-use this logic.
     */
    protected void internalSetBacklogQuota(AsyncResponse asyncResponse,
                                           BacklogQuotaType backlogQuotaType, BacklogQuota backlogQuota) {
        validateNamespacePolicyOperationAsync(namespaceName, PolicyName.BACKLOG, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> setBacklogQuotaAsync(backlogQuotaType, backlogQuota))
                .thenAccept(__ -> {
                    asyncResponse.resume(Response.noContent().build());
                    log.info()
                            .attr("namespace", namespaceName)
                            .attr("backlogQuota", backlogQuota)
                            .log("Successfully updated backlog quota map");
                }).exceptionally(ex -> {
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("namespace", namespaceName)
                                .exception(ex)
                                .log("Failed to update backlog quota map for namespace");
                    }
                    return null;
                });
    }

    /**
     * Base method for removeBacklogQuota v1 and v2.
     * Notion: don't re-use this logic.
     */
    protected void internalRemoveBacklogQuota(AsyncResponse asyncResponse, BacklogQuotaType backlogQuotaType) {
        validateNamespacePolicyOperationAsync(namespaceName, PolicyName.BACKLOG, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> namespaceResources().setPoliciesAsync(namespaceName, policies -> {
                    final BacklogQuotaType quotaType = backlogQuotaType != null ? backlogQuotaType
                            : BacklogQuotaType.destination_storage;
                    policies.backlog_quota_map.remove(quotaType);
                    return policies;
                })).thenAccept(__ -> {
                    asyncResponse.resume(Response.noContent().build());
                    log.info()
                            .attr("namespace", namespaceName)
                            .attr("quotaType", backlogQuotaType)
                            .log("Successfully removed backlog quota");
                }).exceptionally(ex -> {
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("namespace", namespaceName)
                                .exception(ex)
                                .log("Failed to update backlog quota map for namespace");
                    }
                    return null;
                });
    }

    protected CompletableFuture<Void> internalEnableMigrationAsync(boolean migrated) {
        return validateSuperUserAccessAsync().thenCompose(__ -> getDefaultBundleDataAsync().thenCompose(
                        defaultBundleData -> getLocalPolicies().setLocalPoliciesWithCreateAsync(namespaceName,
                                oldPolicies -> oldPolicies.map(
                                                policies -> new LocalPolicies(policies.bundles,
                                                        policies.bookieAffinityGroup,
                                                        policies.namespaceAntiAffinityGroup, migrated))
                                        .orElseGet(() -> new LocalPolicies(defaultBundleData, null, null, migrated)))))
                .thenAccept(__ -> log.info()
                        .attr("namespace", namespaceName)
                        .log("Successfully updated migration on namespace"));
    }

    protected Policies getDefaultPolicesIfNull(Policies policies) {
        if (policies == null) {
            policies = new Policies();
        }
        int defaultNumberOfBundles = config().getDefaultNumberOfNamespaceBundles();
        if (policies.bundles == null) {
            policies.bundles = getBundles(defaultNumberOfBundles);
        }
        return policies;
    }

    protected CompletableFuture<Void> internalSetDispatcherPauseOnAckStatePersistentAsync(
            boolean dispatcherPauseOnAckStatePersistentEnabled) {
        return validateNamespacePolicyOperationAsync(namespaceName,
                    PolicyName.DISPATCHER_PAUSE_ON_ACK_STATE_PERSISTENT, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                    policies.dispatcherPauseOnAckStatePersistentEnabled = dispatcherPauseOnAckStatePersistentEnabled;
                    return policies;
                }));
    }

    protected CompletableFuture<Boolean> internalGetDispatcherPauseOnAckStatePersistentAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName,
                    PolicyName.DISPATCHER_PAUSE_ON_ACK_STATE_PERSISTENT, PolicyOperation.READ)
                .thenCompose(__ -> namespaceResources().getPoliciesAsync(namespaceName))
                .thenApply(policiesOpt -> {
                    if (!policiesOpt.isPresent()) {
                        throw new RestException(Response.Status.NOT_FOUND, "Namespace policies does not exist");
                    }
                    return policiesOpt.map(p -> p.dispatcherPauseOnAckStatePersistentEnabled).orElse(false);
                });
    }

    protected CompletableFuture<Void> internalSetNamespaceAllowedClusters(List<String> clusterIds) {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.ALLOW_CLUSTERS, PolicyOperation.WRITE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                // Allowed clusters in the namespace policy should be included in the allowed clusters in the tenant
                // policy.
                .thenCompose(__ -> FutureUtil.waitForAll(clusterIds.stream().map(clusterId ->
                        validateClusterForTenantAsync(namespaceName.getTenant(), clusterId))
                        .collect(Collectors.toList())))
                .thenCompose(__ -> {
                    checkNotNull(clusterIds, "ClusterIds should not be null");
                    return getNamespacePoliciesAsync(this.namespaceName).thenApply(nsPolicies -> {
                        Set<String> clusterSet = Sets.newHashSet(clusterIds);
                        if (!Policies.checkNewAllowedClusters(nsPolicies, clusterSet)){
                            throw new RestException(Status.BAD_REQUEST,
                                    String.format("Allowed clusters do not contain the replication cluster %s. "
                                        + "Please remove the replication cluster if the cluster is not allowed "
                                        + "for this namespace", nsPolicies.replication_clusters));
                        }
                        return clusterSet;
                    });
                })
                // Verify the allowed clusters are valid and they do not contain the peer clusters.
                .thenCompose(allowedClusters -> clustersAsync()
                        .thenCompose(clusters -> {
                            List<CompletableFuture<Void>> futures =
                                    allowedClusters.stream().map(clusterId -> {
                                        if (!clusters.contains(clusterId)) {
                                            throw new RestException(Status.FORBIDDEN,
                                                    "Invalid cluster id: " + clusterId);
                                        }
                                        return validatePeerClusterConflictAsync(clusterId, allowedClusters);
                                    }).collect(Collectors.toList());
                            return FutureUtil.waitForAll(futures).thenApply(__ -> allowedClusters);
                        }))
                // Update allowed clusters into policies.
                .thenCompose(allowedClusterSet -> updatePoliciesAsync(namespaceName, policies -> {
                    policies.allowed_clusters = allowedClusterSet;
                    return policies;
                }));
    }

    /**
     * Directly get the allowed clusters for a namespace, without checking replication clusters.
     */
    protected CompletableFuture<Set<String>> internalGetNamespaceAllowedClustersAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.ALLOW_CLUSTERS, PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies -> policies.allowed_clusters);
    }

    protected CompletableFuture<Boolean> internalGetBrokerSideSubscriptionPatternEvaluationAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.SUBSCRIPTION_PATTERN_EVALUATION,
                PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies -> policies.enableBrokerSideSubscriptionPatternEvaluation);
    }

    protected CompletableFuture<Void> internalSetBrokerSideSubscriptionPatternEvaluationAsync(Boolean enabled) {
        return validateSuperUserAccessAsync()
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> {
                    if (enabled == null) {
                        return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                                "enableBrokerSideSubscriptionPatternEvaluation must not be null"));
                    }
                    return updatePoliciesAsync(namespaceName, policies -> {
                        policies.enableBrokerSideSubscriptionPatternEvaluation = enabled;
                        return policies;
                    });
                });
    }

    protected CompletableFuture<Void> internalRemoveBrokerSideSubscriptionPatternEvaluationAsync() {
        return validateSuperUserAccessAsync()
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                    policies.enableBrokerSideSubscriptionPatternEvaluation = null;
                    return policies;
                }));
    }

    protected CompletableFuture<Integer> internalGetSubscriptionPatternMaxLengthAsync() {
        return validateNamespacePolicyOperationAsync(namespaceName, PolicyName.SUBSCRIPTION_PATTERN_EVALUATION,
                PolicyOperation.READ)
                .thenCompose(__ -> getNamespacePoliciesAsync(namespaceName))
                .thenApply(policies -> policies.subscriptionPatternMaxLength);
    }

    protected CompletableFuture<Void> internalSetSubscriptionPatternMaxLengthAsync(Integer maxLength) {
        return validateSuperUserAccessAsync()
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> {
                    if (maxLength == null || maxLength < 0) {
                        return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                                "subscriptionPatternMaxLength must be 0 or more"));
                    }
                    return updatePoliciesAsync(namespaceName, policies -> {
                        policies.subscriptionPatternMaxLength = maxLength;
                        return policies;
                    });
                });
    }

    protected CompletableFuture<Void> internalRemoveSubscriptionPatternMaxLengthAsync() {
        return validateSuperUserAccessAsync()
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> updatePoliciesAsync(namespaceName, policies -> {
                    policies.subscriptionPatternMaxLength = null;
                    return policies;
                }));
    }

    private CompletableFuture<BundlesData> getDefaultBundleDataAsync() {
        return namespaceResources().getPoliciesAsync(namespaceName).thenApply(
                policies -> policies.orElseThrow(() ->
                        new RestException(Status.NOT_FOUND, "Namespace does not exist")).bundles);
    }

}
