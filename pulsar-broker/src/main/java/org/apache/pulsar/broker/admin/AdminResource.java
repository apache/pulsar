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
package org.apache.pulsar.broker.admin;

import static org.apache.bookkeeper.mledger.ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import jakarta.servlet.ServletContext;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.admin.impl.TopicListResponseMemoryLimiter;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.namespace.TopicExistsInfo;
import org.apache.pulsar.broker.resources.ClusterResources;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionBusyException;
import org.apache.pulsar.broker.service.TopicEventsListener.EventStage;
import org.apache.pulsar.broker.service.TopicEventsListener.TopicEvent;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.broker.service.plugin.InvalidEntryFilterException;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.TopicsImpl;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.policies.data.PersistencePolicies;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.policies.data.impl.AutoSubscriptionCreationOverrideImpl;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.functions.worker.WorkerService;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreException.AlreadyExistsException;
import org.apache.pulsar.metadata.api.MetadataStoreException.BadVersionException;

public abstract class AdminResource extends PulsarWebResource {

    protected NamespaceName namespaceName;
    protected TopicName topicName;

    protected BookKeeper bookKeeper() {
        return pulsar().getBookKeeperClient();
    }

    /**
     * Get the domain of the topic (whether it's persistent or non-persistent).
     */
    protected String domain() {
        if (uri.getPath().startsWith("persistent/")) {
            return "persistent";
        } else if (uri.getPath().startsWith("non-persistent/")) {
            return "non-persistent";
        } else {
            throw new RestException(Status.INTERNAL_SERVER_ERROR, "domain() invoked from wrong resource");
        }
    }

    // This is a stub method for Mockito
    @Override
    public void validateSuperUserAccess() {
        super.validateSuperUserAccess();
    }

    // This is a stub method for Mockito
    @Override
    protected void validateAdminAccessForTenant(String tenant) {
        super.validateAdminAccessForTenant(tenant);
    }

    // This is a stub method for Mockito
    @Override
    protected boolean isLeaderBroker() {
        return super.isLeaderBroker();
    }

    /**
     * Checks whether the broker is allowed to do read-write operations based on the existence of a node in
     * configuration metadata-store.
     *
     * @throws WebApplicationException
     *             if broker has a read only access if broker is not connected to the configuration metadata-store
     */

    public void validatePoliciesReadOnlyAccess() {
        try {
            validatePoliciesReadOnlyAccessAsync().join();
        } catch (CompletionException ce) {
            throw new RestException(ce.getCause());
        }
    }

    public CompletableFuture<Void> validatePoliciesReadOnlyAccessAsync() {

        return pulsar().getPulsarResources().getNamespaceResources().getPoliciesReadOnlyAsync()
                .thenAccept(arePoliciesReadOnly -> {
                    if (arePoliciesReadOnly) {
                            log.debug("Policies are read-only. Broker cannot do read-write operations");
                                                throw new RestException(Status.FORBIDDEN,
                                                        "Broker is forbidden to do read-write operations");
                    } else {
                        // Do nothing, just log the message.
                            log.debug("Broker is allowed to make read-write operations");
                                            }
                });
    }

    /**
     * Runs {@code action} while holding the creation lock of the scalable topic that shadows the persistent topic
     * {@code topicName}, rejecting the request with a conflict if that scalable topic already exists.
     *
     * <p>Explicit creation of a persistent topic or partition must not reopen a legacy topic that was migrated to a
     * scalable topic, which sealed its legacy segments.
     */
    protected <T> CompletableFuture<T> runWithScalableTopicCreationLock(TopicName topicName,
                                                                        Supplier<CompletableFuture<T>> action) {
        if (!topicName.isPersistent()) {
            return action.get();
        }
        ScalableTopicResources resources = pulsar().getPulsarResources().getScalableTopicResources();
        if (resources == null) {
            return action.get();
        }
        TopicName scalableName = topicName.toScalableTopic();
        return resources.runWithCreationLock(scalableName, lock ->
                resources.getScalableTopicMetadataAsync(scalableName, true).thenCompose(existing -> {
                    if (existing.isPresent()) {
                        throw new RestException(Status.CONFLICT, "Topic is already scalable: " + scalableName);
                    }
                    return lock.checkHeld().thenCompose(__ -> action.get());
                })).exceptionallyCompose(ex -> {
                    if (FutureUtil.unwrapCompletionException(ex)
                            instanceof MetadataStoreException.LockBusyException) {
                        return CompletableFuture.failedFuture(new RestException(Status.CONFLICT,
                                "A creation or migration of the scalable topic is in progress: " + scalableName));
                    }
                    return CompletableFuture.failedFuture(ex);
                });
    }

    protected CompletableFuture<Void> tryCreatePartitionsAsync(int numPartitions) {
        if (!topicName.isPersistent()) {
            for (int i = 0; i < numPartitions; i++) {
                pulsar().getBrokerService().getTopicEventsDispatcher()
                        .notify(topicName.getPartition(i).toString(), TopicEvent.CREATE, EventStage.SUCCESS);
            }
            return CompletableFuture.completedFuture(null);
        }
        List<CompletableFuture<Void>> futures = new ArrayList<>(numPartitions);
        for (int i = 0; i < numPartitions; i++) {
            futures.add(tryCreatePartitionAsync(i));
        }
        return FutureUtil.waitForAll(futures);
    }

    private CompletableFuture<Void> tryCreatePartitionAsync(final int partition) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        getPulsarResources().getTopicResources().createPersistentTopicAsync(topicName.getPartition(partition))
                .thenAccept(r -> {
                        log.debug()
                                .attr("partition", topicName.getPartition(partition))
                                .log("Topic partition created.");
                                        result.complete(null);
                }).exceptionally(ex -> {
                    if (ex.getCause() instanceof AlreadyExistsException) {
                        log.info()
                                .attr("partition", topicName.getPartition(partition))
                                .log("Topic partition is exists, doing nothing.");
                        result.complete(null);
                    } else if (ex.getCause() instanceof BadVersionException) {
                        log.warn()
                                .attr("topic", topicName.getPartition(partition))
                                .log("Partitioned topic is already created.");
                        // metadata-store api returns BadVersionException if node already exists while creating the
                        // resource
                        result.complete(null);
                    } else {
                        log.error()
                                .attr("partition", topicName.getPartition(partition))
                                .exception(ex.getCause())
                                .log("Fail to create topic partition");
                        result.completeExceptionally(ex.getCause());
                    }
                    return null;
                });
        pulsar().getBrokerService().getTopicEventsDispatcher()
                .notifyOnCompletion(result, topicName.getPartition(partition).toString(), TopicEvent.CREATE);
        return result;
    }

    protected void validateNamespaceName(String tenant, String namespace) {
        try {
            this.namespaceName = NamespaceName.get(tenant, namespace);
        } catch (IllegalArgumentException e) {
            log.warn()
                    .attr("tenant", tenant)
                    .attr("namespace", namespace)
                    .log("Invalid namespace name");
            throw new RestException(Status.PRECONDITION_FAILED, "Namespace name is not valid");
        }
    }

    protected void validateGlobalNamespaceOwnership() {
        try {
            validateGlobalNamespaceOwnership(this.namespaceName);
        } catch (IllegalArgumentException e) {
            throw new RestException(Status.PRECONDITION_FAILED, "Tenant name or namespace is not valid");
        } catch (RestException re) {
            throw re;
        } catch (Exception e) {
            log.warn()
                    .attr("namespace", namespaceName)
                    .exceptionMessage(e)
                    .log("Failed to validate global cluster configuration");
            throw new RestException(Status.SERVICE_UNAVAILABLE, "Failed to validate global cluster configuration");
        }
    }
    protected void validateTopicName(String tenant, String namespace, String encodedTopic) {
        String topic = Codec.decode(encodedTopic);
        try {
            this.namespaceName = NamespaceName.get(tenant, namespace);
            this.topicName = TopicName.get(domain(), namespaceName, topic);
        } catch (IllegalArgumentException e) {
            log.warn()
                    .attr("domain", domain())
                    .attr("tenant", tenant)
                    .attr("namespace", namespace)
                    .attr("topic", topic)
                    .log("Invalid topic name");
            throw new RestException(Status.PRECONDITION_FAILED, "Topic name is not valid");
        }
    }

    /**
     * Parses a topic name from request parameters, answering {@code 412 Precondition Failed} when the name is not
     * valid.
     */
    protected static TopicName parseTopicName(String domain, NamespaceName namespaceName, String localName) {
        try {
            return TopicName.get(domain, namespaceName, localName);
        } catch (IllegalArgumentException e) {
            throw new RestException(Status.PRECONDITION_FAILED, e.getMessage());
        }
    }

    /**
     * Parses a complete topic name built from request parameters, answering {@code 412 Precondition Failed} when the
     * name is not valid.
     */
    protected static TopicName parseTopicName(String completeTopicName) {
        try {
            return TopicName.get(completeTopicName);
        } catch (IllegalArgumentException e) {
            throw new RestException(Status.PRECONDITION_FAILED, e.getMessage());
        }
    }

    /**
     * Validates that a topic can be created.
     *
     * <p>This is the single source of truth for topic-creation name validation shared by every admin create
     * endpoint (persistent, non-persistent and scalable topics). Rejecting here keeps topics which could never be
     * reached (e.g. because clients trim topic names) from being created. The transaction-internal-name rule is
     * gated on {@link TopicDomain#persistent} so it stays specific to persistent topics, while the whitespace
     * validation applies uniformly to all topic types.
     */
    protected void validateCreateTopic(TopicName topicName) {
        if (topicName.getDomain() == TopicDomain.persistent
                && SystemTopicNames.isTransactionInternalName(topicName)) {
            log.warn().attr("topic", topicName).log("Forbidden to create transaction internal topic");
            throw new RestException(Status.BAD_REQUEST, "Cannot create topic in system topic format!");
        }
        try {
            TopicName.validateTopicNameForCreation(topicName);
        } catch (IllegalArgumentException e) {
            log.warn().attr("topic", topicName).log("Forbidden to create topic with an invalid name");
            throw new RestException(Status.PRECONDITION_FAILED, e.getMessage());
        }
    }

    protected void validatePersistentTopicName(String tenant, String namespace, String encodedTopic) {
        validateTopicName(tenant, namespace, encodedTopic);
        if (topicName.getDomain() != TopicDomain.persistent) {
            throw new RestException(Status.NOT_ACCEPTABLE, "Need to provide a persistent topic name");
        }
    }

    protected void validatePartitionedTopicName(String tenant, String namespace, String encodedTopic) {
        // first, it has to be a validate topic name
        validateTopicName(tenant, namespace, encodedTopic);
        // second, "-partition-" is not allowed
        if (encodedTopic.contains(TopicName.PARTITIONED_TOPIC_SUFFIX)) {
            throw new RestException(Status.PRECONDITION_FAILED,
                    "Partitioned Topic Name should not contain '-partition-'");
        }
    }

    protected CompletableFuture<Void> validatePartitionedTopicMetadataAsync() {
        return pulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName)
                .thenAccept(metadata -> {
                    if (metadata.partitions < 1) {
                        throw new RestException(Status.CONFLICT, "Topic is not partitioned topic");
                    }
                });
    }

    protected WorkerService validateAndGetWorkerService() {
        try {
            return pulsar().getWorkerService();
        } catch (UnsupportedOperationException e) {
            throw new RestException(Status.CONFLICT, e.getMessage());
        }
    }

    /**
     * @deprecated Use {@link #getNamespacePoliciesAsync(NamespaceName)} instead.
     */
    @Deprecated
    protected Policies getNamespacePolicies(NamespaceName namespaceName) {
        return sync(() -> getNamespacePoliciesAsync(namespaceName));
    }

    protected CompletableFuture<Policies> getNamespacePoliciesAsync(NamespaceName namespaceName) {
        CompletableFuture<Policies> result = new CompletableFuture<>();
        namespaceResources().getPoliciesAsync(namespaceName)
                .thenCombine(getLocalPolicies().getLocalPoliciesAsync(namespaceName), (pl, localPolicies) -> {
                    if (pl.isPresent()) {
                        Policies policies = pl.get();
                        if (localPolicies.isPresent()) {
                            policies.bundles = localPolicies.get().bundles;
                            policies.migrated = localPolicies.get().migrated;
                        }
                        if (policies.is_allow_auto_update_schema == null) {
                            // the type changed from boolean to Boolean. return
                            // broker value here for keeping compatibility.
                            policies.is_allow_auto_update_schema = pulsar().getConfig()
                                    .isAllowAutoUpdateSchemaEnabled();
                        }
                        result.complete(policies);
                    } else {
                        result.completeExceptionally(new RestException(Status.NOT_FOUND, "Namespace does not exist"));
                    }
                    return null;
                }).exceptionally(ex -> {
                    result.completeExceptionally(ex.getCause());
                    return null;
                });
        return result;
    }

    protected BacklogQuota namespaceBacklogQuota(NamespaceName namespace,
                                                 BacklogQuota.BacklogQuotaType backlogQuotaType) {
        return pulsar().getBrokerService().getBacklogQuotaManager()
                .getBacklogQuota(namespace, backlogQuotaType);
    }

    protected CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsyncWithRetry(TopicName topicName) {
        return getTopicPoliciesAsyncWithRetry(topicName, false);
    }

    protected CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsyncWithRetry(TopicName topicName,
                                                                                        boolean isGlobal) {
        final var type = isGlobal ? TopicPoliciesService.GetType.GLOBAL_ONLY : TopicPoliciesService.GetType.LOCAL_ONLY;
        return pulsar().getTopicPoliciesService().getTopicPoliciesAsync(topicName, type);
    }

    /**
     * Get the topic policy layers that decide the value of a topic policy, in the order of precedence.
     * For an applied read these are the local and then the global topic policies, whatever {@code isGlobal} says,
     * the same order the broker resolves a policy with ({@code PolicyHierarchyValue}). Otherwise it is the single
     * layer selected by {@code isGlobal}.
     */
    protected CompletableFuture<List<TopicPolicies>> getTopicPolicyLayersAsyncWithRetry(TopicName topicName,
                                                                                         boolean applied,
                                                                                         boolean isGlobal) {
        if (!applied) {
            return getTopicPoliciesAsyncWithRetry(topicName, isGlobal)
                    .thenApply(op -> op.map(List::of).orElseGet(List::of));
        }
        return getTopicPoliciesAsyncWithRetry(topicName, false)
                .thenCombine(getTopicPoliciesAsyncWithRetry(topicName, true), (local, global) -> {
                    List<TopicPolicies> layers = new ArrayList<>(2);
                    local.ifPresent(layers::add);
                    global.ifPresent(layers::add);
                    return layers;
                });
    }

    /**
     * Get the first value of a topic policy that is set in the layers of
     * {@link #getTopicPolicyLayersAsyncWithRetry}.
     */
    protected <T> CompletableFuture<Optional<T>> getTopicPolicyValueAsyncWithRetry(TopicName topicName,
                                                                                    boolean applied, boolean isGlobal,
                                                                                    Function<TopicPolicies, T> getter) {
        return getTopicPolicyLayersAsyncWithRetry(topicName, applied, isGlobal)
                .thenApply(layers -> layers.stream().map(getter).filter(Objects::nonNull).findFirst());
    }

    protected boolean checkBacklogQuota(BacklogQuota quota, RetentionPolicies retention) {
        if (retention == null
                || (retention.getRetentionSizeInMB() <= 0 && retention.getRetentionTimeInMinutes() <= 0)) {
            return true;
        }
        if (quota == null) {
            quota = pulsar().getBrokerService().getBacklogQuotaManager().getDefaultQuota();
        }

        if (retention.getRetentionSizeInMB() > 0
                && quota.getLimitSize() >= (retention.getRetentionSizeInMB() * 1024 * 1024)) {
            return false;
        }
        // time based quota is in second
        if (retention.getRetentionTimeInMinutes() > 0
                && quota.getLimitTime() >= retention.getRetentionTimeInMinutes() * 60) {
            return false;
        }
        return true;
    }

    protected DispatchRateImpl dispatchRate() {
        return DispatchRateImpl.builder()
                .dispatchThrottlingRateInMsg(config().getDispatchThrottlingRatePerTopicInMsg())
                .dispatchThrottlingRateInByte(config().getDispatchThrottlingRatePerTopicInByte())
                .ratePeriodInSecond(1)
                .relativeToPublishRate(config().isDispatchThrottlingRateRelativeToPublishRate())
                .build();
    }

    protected DispatchRateImpl subscriptionDispatchRate() {
        return DispatchRateImpl.builder()
                .dispatchThrottlingRateInMsg(config().getDispatchThrottlingRatePerSubscriptionInMsg())
                .dispatchThrottlingRateInByte(config().getDispatchThrottlingRatePerSubscriptionInByte())
                .ratePeriodInSecond(1)
                .relativeToPublishRate(config().isDispatchThrottlingRateRelativeToPublishRate())
                .build();
    }

    protected DispatchRateImpl replicatorDispatchRate() {
        return DispatchRateImpl.builder()
                .dispatchThrottlingRateInMsg(config().getDispatchThrottlingRatePerReplicatorInMsg())
                .dispatchThrottlingRateInByte(config().getDispatchThrottlingRatePerReplicatorInByte())
                .ratePeriodInSecond(1)
                .relativeToPublishRate(config().isDispatchThrottlingRateRelativeToPublishRate())
                .build();
    }

    protected SubscribeRate subscribeRate() {
        return new SubscribeRate(
                pulsar().getConfiguration().getSubscribeThrottlingRatePerConsumer(),
                pulsar().getConfiguration().getSubscribeRatePeriodPerConsumerInSecond()
        );
    }

    protected AutoSubscriptionCreationOverrideImpl autoSubscriptionCreationOverride() {
        boolean allowAutoSubscriptionCreation = pulsar().getConfiguration().isAllowAutoSubscriptionCreation();
        return AutoSubscriptionCreationOverrideImpl.builder()
                .allowAutoSubscriptionCreation(allowAutoSubscriptionCreation)
                .build();
    }

    protected ObjectWriter objectWriter() {
        return ObjectMapperFactory.getMapper().writer();
    }

    protected ObjectReader objectReader() {
        return ObjectMapperFactory.getMapper().reader();
    }

    protected Set<String> clusters() {
        try {
            return new HashSet<>(clusterResources().list());
        } catch (Exception e) {
            throw new RestException(e);
        }
    }

    protected CompletableFuture<Set<String>> clustersAsync() {
        return clusterResources().listAsync()
                .thenApply(HashSet::new);
    }

    protected void setServletContext(ServletContext servletContext) {
        this.servletContext = servletContext;
    }

    protected PartitionedTopicMetadata getPartitionedTopicMetadata(TopicName topicName,
                                                                   boolean authoritative,
                                                                   boolean checkAllowAutoCreation) {
        return sync(() -> getPartitionedTopicMetadataAsync(topicName, authoritative, checkAllowAutoCreation));
    }

    protected CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadataAsync(
            TopicName topicName, boolean authoritative, boolean checkAllowAutoCreation) {
        // validates global-namespace contains local/peer cluster: if peer/local cluster present then lookup can
        // serve/redirect request else fail partitioned-metadata-request so, client fails while creating
        // producer/consumer
        return validateTopicOperationAsync(topicName, TopicOperation.LOOKUP)
                .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(topicName.getNamespaceObject()))
                .thenCompose(__ -> {
                    if (checkAllowAutoCreation) {
                        return pulsar().getBrokerService()
                                .fetchPartitionedTopicMetadataCheckAllowAutoCreationAsync(topicName,
                                        newTopicCheck(topicName));
                    } else {
                        return pulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName);
                    }
                });
    }

    protected CompletableFuture<Void> validateClusterExistsAsync(String cluster) {
        return clusterResources().clusterExistsAsync(cluster).thenAccept(clusterExist -> {
            if (!clusterExist) {
                throw new RestException(Status.PRECONDITION_FAILED, "Cluster " + cluster + " does not exist.");
            }
        });
    }

    /**
     * Directly get the replication clusters for a namespace, without checking allowed clusters.
     */
    protected CompletableFuture<Set<String>> getNamespaceReplicatedClustersAsync(NamespaceName namespaceName) {
        return namespaceResources().getPoliciesAsync(namespaceName)
                .thenApply(policies -> {
                    if (policies.isPresent()) {
                        return policies.get().replication_clusters;
                    } else {
                        throw new RestException(Status.NOT_FOUND, "Namespace does not exist");
                    }
                });
    }

    protected List<String> getPartitionedTopicList(TopicDomain topicDomain) {
        try {
            return namespaceResources().getPartitionedTopicResources()
                    .listPartitionedTopicsAsync(namespaceName, topicDomain)
                    .join();
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName.toString())
                    .exception(e)
                    .log("Failed to get partitioned topic list for namespace");
            throw new RestException(e);
        }
    }

    protected CompletableFuture<List<String>> getPartitionedTopicListAsync(TopicDomain topicDomain) {
        return namespaceResources().getPartitionedTopicResources()
                .listPartitionedTopicsAsync(namespaceName, topicDomain);
    }

    /**
     * @deprecated Use {@link #getTopicPartitionListAsync()} instead.
     */
    @Deprecated
    protected List<String> getTopicPartitionList(TopicDomain topicDomain) {
        try {
            return getPulsarResources().getTopicResources().getExistingPartitions(topicName)
                    .get(config().getMetadataStoreOperationTimeoutSeconds(), TimeUnit.SECONDS);
        } catch (Exception e) {
            log.error()
                    .attr("namespace", namespaceName.toString())
                    .exception(e)
                    .log("Failed to get topic partition list for namespace");
            throw new RestException(e);
        }
    }

    protected CompletableFuture<List<String>> getTopicPartitionListAsync() {
        return getPulsarResources().getTopicResources().getExistingPartitions(topicName);
    }

    protected void internalCreatePartitionedTopic(AsyncResponse asyncResponse, int numPartitions,
                                                  boolean createLocalTopicOnly) {
        internalCreatePartitionedTopic(asyncResponse, numPartitions, createLocalTopicOnly, null);
    }

    protected void internalCreatePartitionedTopic(AsyncResponse asyncResponse, int numPartitions,
                                                  boolean createLocalTopicOnly, Map<String, String> properties) {
        if (numPartitions <= 0) {
            asyncResponse.resume(new RestException(Status.NOT_ACCEPTABLE,
                    "Number of partitions should be more than 0"));
            return;
        }
        int maxPartitions = pulsar().getConfig().getMaxNumPartitionsPerPartitionedTopic();
        if (maxPartitions > 0 && numPartitions > maxPartitions) {
            asyncResponse.resume(new RestException(Status.NOT_ACCEPTABLE,
                    "Number of partitions should be less than or equal to " + maxPartitions));
            return;
        }
        validateNamespaceOperationAsync(topicName.getNamespaceObject(), NamespaceOperation.CREATE_TOPIC)
                .thenCompose(__ -> validateShadowTopicPropertiesAsync(properties))
                .thenCompose((__) -> getNamespacePoliciesAsync(namespaceName).exceptionally(ex -> {
                    Throwable unwrapped = FutureUtil.unwrapCompletionException(ex);
                    if (unwrapped instanceof RestException re) {
                        if (re.getResponse().getStatus() == Status.NOT_FOUND.getStatusCode()) {
                            return null;
                        }
                    }
                    throw FutureUtil.wrapToCompletionException(ex);
                }))
                .thenCompose(policies -> {
                    int maxTopicsPerNamespace = policies != null && policies.max_topics_per_namespace != null
                            ? policies.max_topics_per_namespace : pulsar().getConfig().getMaxTopicsPerNamespace();

                    // new create check
                    if (maxTopicsPerNamespace > 0 && !pulsar().getBrokerService().isSystemTopic(topicName)) {
                        return getTopicPartitionListAsync().thenAccept(partitionedTopics -> {
                            // exclude created system topic
                            long topicsCount = partitionedTopics.stream()
                                    .filter(t -> !pulsar().getBrokerService().isSystemTopic(TopicName.get(t)))
                                    .count();
                            if (topicsCount + numPartitions > maxTopicsPerNamespace) {
                                log.error()
                                        .attr("topic", topicName)
                                        .log("Failed to create partitioned topic , exceed maximum number of topics"
                                                + " in namespace");
                                throw new RestException(Status.PRECONDITION_FAILED,
                                        "Exceed maximum number of topics in namespace.");
                            }
                        });
                    }
                    return CompletableFuture.completedFuture(null);
                })
                .thenCompose(__ -> checkTopicExistsAsync(topicName))
                .thenAccept(topicExistsInfo -> {
                    try {
                        if (topicExistsInfo.isExists()) {
                            if (topicExistsInfo.getTopicType().equals(TopicType.NON_PARTITIONED)
                                    || (topicExistsInfo.getTopicType().equals(TopicType.PARTITIONED)
                                    && !createLocalTopicOnly)) {
                                log.warn()
                                        .attr("topic", topicName)
                                        .log("Failed to create already existing topic");
                                throw new RestException(Status.CONFLICT, "This topic already exists");
                            }
                        }
                    } finally {
                        topicExistsInfo.recycle();
                    }
                })
                .thenCompose(__ -> getMaxPartitionIndex(topicName)
                        .thenAccept(existingMaxPartitionIndex -> {
                            // Case 1: Metadata loss — user tries to recreate the partitioned topic.
                            // Case 2: Non-partitioned topic — user attempts to convert it to a partitioned topic.
                            if (existingMaxPartitionIndex >= numPartitions) {
                                int requiredMinPartitions = existingMaxPartitionIndex + 1;
                                throw new RestException(Status.CONFLICT, String.format(
                                        "The topic has a max partition index of %d, the number of partitions must be "
                                                + "at least %d",
                                        existingMaxPartitionIndex, requiredMinPartitions));
                            }
                        }))
                .thenRun(() -> {
                    for (int i = 0; i < numPartitions; i++) {
                        pulsar().getBrokerService().getTopicEventsDispatcher()
                                .notify(topicName.getPartition(i).toString(), TopicEvent.CREATE,
                                        EventStage.BEFORE);
                    }
                })
                .thenCompose(__ -> runWithScalableTopicCreationLock(topicName, () ->
                        provisionPartitionedTopicPath(numPartitions, createLocalTopicOnly, properties)
                                .thenCompose(___ -> tryCreatePartitionsAsync(numPartitions))))
                .thenCompose(__ -> {
                    if (!createLocalTopicOnly
                            && pulsar().getConfig().isCreateTopicToRemoteClusterForReplication()) {
                        return internalCreatePartitionedTopicToReplicatedClusters(numPartitions);
                    }
                    log.info()
                            .attr("topic", topicName)
                            .log("Skip creating partitioned for topic for the remote clusters");
                    return CompletableFuture.completedFuture(null);
                })
                .thenRun(() -> asyncResponse.resume(Response.noContent().build()))
                .exceptionally(ex -> {
                    if (AdminResource.isConflictException(ex)) {
                        log.info()
                                .attr("topic", topicName)
                                .exceptionMessage(ex)
                                .log("Failed to create partitioned topic");
                    } else if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to create partitioned topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    private CompletableFuture<Integer> getMaxPartitionIndex(TopicName topicName) {
        if (topicName.getDomain() == TopicDomain.persistent) {
            return getPulsarResources().getTopicResources().listPersistentTopicsAsync(topicName.getNamespaceObject())
                    .thenApply(list -> {
                        int maxIndex = -1;
                        for (String s : list) {
                            TopicName item = TopicName.get(s);
                            if (item.isPartitioned() && item.getPartitionedTopicName()
                                    .equals(topicName.getPartitionedTopicName())) {
                                if (item.getPartitionIndex() > maxIndex) {
                                    maxIndex = item.getPartitionIndex();
                                }
                            }
                        }
                        return maxIndex;
                    });
        }
        return CompletableFuture.completedFuture(-1);
    }

    /**
     * Creates the partitioned topic on the other replication clusters of the namespace. Only an existing remote topic
     * with a different number of partitions fails the returned future; other errors are logged and ignored, because
     * the replicator creates the remote topic when it starts. The wait is bounded so that an unreachable remote
     * cluster does not hold the request until the remote admin client times out. When the wait times out, only the
     * clusters that have answered by then are taken into account.
     */
    private CompletableFuture<Void> internalCreatePartitionedTopicToReplicatedClusters(int numPartitions) {
        return getNamespaceReplicatedClustersAsync(namespaceName)
            .thenCompose(clusters -> {
                List<CompletableFuture<Void>> futures = new ArrayList<>();
                internalCreatePartitionedTopicToReplicatedClustersInBackground(clusters, numPartitions)
                        .values().forEach(future -> futures.add(future.exceptionally(ex -> {
                            Throwable cause = FutureUtil.unwrapCompletionException(ex);
                            if (cause instanceof RestException re
                                    && re.getResponse().getStatus() == Status.PRECONDITION_FAILED.getStatusCode()) {
                                throw new RestException(Status.PRECONDITION_FAILED, re.getMessage()
                                        + ". The topic has been created on the local cluster only");
                            }
                            return null;
                        })));
                return FutureUtil.waitForAll(futures)
                        .orTimeout(pulsar().getConfig().getMetadataStoreOperationTimeoutSeconds(), TimeUnit.SECONDS)
                        .exceptionallyCompose(ex -> {
                            if (FutureUtil.unwrapCompletionException(ex) instanceof TimeoutException) {
                                log.warn()
                                        .attr("topic", topicName)
                                        .log("Timed out waiting for the remote clusters to create the partitioned"
                                                + " topic");
                                // Ignore only the clusters that did not answer, not a conflict reported by another one.
                                return FutureUtil.waitForAll(
                                        futures.stream().filter(CompletableFuture::isDone).toList());
                            }
                            return CompletableFuture.failedFuture(ex);
                        });
            });
    }

    protected Map<String, CompletableFuture<Void>> internalCreatePartitionedTopicToReplicatedClustersInBackground (
            Set<String> clusters, int numPartitions) {
        final String shortTopicName = topicName.getPartitionedTopicName();
        Map<String, CompletableFuture<Void>> tasksForAllClusters = new HashMap<>();
        for (String cluster : clusters) {
            if (cluster.equals(pulsar().getConfiguration().getClusterName())) {
                continue;
            }
            ClusterResources clusterResources = pulsar().getPulsarResources().getClusterResources();
            CompletableFuture<Void> createRemoteTopicFuture = new CompletableFuture<>();
            tasksForAllClusters.put(cluster, createRemoteTopicFuture);
            clusterResources.getClusterAsync(cluster).whenComplete((clusterData, ex1) -> {
                if (ex1 != null) {
                    // Unexpected error, such as NPE. Catch all error to avoid the "createRemoteTopicFuture" stuck.
                    log.error()
                            .attr("topic", topicName)
                            .attr("cluster", cluster)
                            .exception(ex1)
                            .log("An un-expected error occurs when trying to create partitioned topic in cluster .");
                    createRemoteTopicFuture.completeExceptionally(new RestException(ex1));
                    return;
                }
                PulsarAdmin remotePulsarAdmin;
                try {
                    remotePulsarAdmin = pulsar().getBrokerService().getClusterPulsarAdmin(cluster, clusterData);
                } catch (Exception ex) {
                    log.error()
                            .attr("topic", topicName)
                            .attr("cluster", cluster)
                            .exception(ex)
                            .log("An un-expected error occurs when trying to create remote pulsar admin for cluster");
                    createRemoteTopicFuture.completeExceptionally(new RestException(ex));
                    return;
                }
                // Get cluster data success.
                TopicsImpl topics = (TopicsImpl) remotePulsarAdmin.topics();
                topics.createPartitionedTopicAsync(shortTopicName, numPartitions, true, null)
                        .whenComplete((ignore, ex2) -> {
                    Throwable unwrapEx2 = FutureUtil.unwrapCompletionException(ex2);
                    // Check the partitions count is expected, also after a successful creation: the remote cluster
                    // accepts a local-only creation of an existing partitioned topic with fewer partitions.
                    if (unwrapEx2 == null || unwrapEx2 instanceof PulsarAdminException.ConflictException) {
                        topics.getPartitionedTopicMetadataAsync(shortTopicName).whenComplete((topicMeta, ex3) -> {
                            if (ex3 != null) {
                                // Unexpected error, such as NPE. Catch all error to avoid the
                                // "createRemoteTopicFuture" stuck.
                                log.error()
                                        .attr("topic", topicName)
                                        .attr("cluster", cluster)
                                        .exception(ex3)
                                        .log("Failed to check remote-cluster's topic metadata when creating"
                                                + " partitioned topic in cluster .");
                                if (unwrapEx2 == null) {
                                    // The creation succeeded, only the extra check failed.
                                    createRemoteTopicFuture.complete(null);
                                } else {
                                    createRemoteTopicFuture.completeExceptionally(new RestException(ex3));
                                }
                                return;
                            }
                            // Call get partitioned metadata of remote cluster success. After a successful creation,
                            // 0 partitions is a stale read of a missing topic, not a non-partitioned topic.
                            if (unwrapEx2 == null
                                    && (topicMeta.partitions == numPartitions || topicMeta.partitions == 0)) {
                                log.info()
                                        .attr("topic", topicName)
                                        .attr("cluster", cluster)
                                        .log("Successfully created partitioned topic in cluster");
                                createRemoteTopicFuture.complete(null);
                            } else if (topicMeta.partitions == numPartitions) {
                                log.info()
                                        .attr("topic", topicName)
                                        .attr("cluster", cluster)
                                        .exceptionMessage(unwrapEx2)
                                        .log("Skip created partitioned topic in cluster , because that");
                                createRemoteTopicFuture.complete(null);
                            } else {
                                String errorMsg = String.format("[%s] There is an exists topic %s with different"
                                                + " partitions %s on the remote cluster %s, you want to create it"
                                                + " with partitions %s",
                                        clientAppId(), shortTopicName, topicMeta.partitions, cluster,
                                        numPartitions);
                                log.error(errorMsg);
                                createRemoteTopicFuture.completeExceptionally(
                                        new RestException(Status.PRECONDITION_FAILED, errorMsg));
                            }
                        });
                    } else {
                        // An HTTP error was responded from the remote cluster.
                        log.error()
                                .attr("topic", topicName)
                                .attr("cluster", cluster)
                                .exception(ex2)
                                .log("Failed to create partitioned topic in cluster .");
                        createRemoteTopicFuture.completeExceptionally(new RestException(unwrapEx2));
                    }
                });
            });
        }
        return tasksForAllClusters;
    }

    /**
     * Check the exists topics contains the given topic.
     * Since there are topic partitions and non-partitioned topics in Pulsar. This check ensures that
     * there is no duplication between them. Partition *instances* (e.g., topic-partition-0)
     * are not considered individually — only the base partitioned topic name is checked.
     *
     * <p>Note: Be sure to recycle the {@link TopicExistsInfo} after it is no longer needed.</p>
     *
     * @param topicName given topic name
     */
    protected CompletableFuture<TopicExistsInfo> checkTopicExistsAsync(TopicName topicName) {
        return pulsar().getNamespaceService().checkTopicExistsAsync(topicName);
    }

    protected CompletableFuture<Void> validateShadowTopicPropertiesAsync(Map<String, String> properties) {
        if (properties == null || !properties.containsKey(PROPERTY_SOURCE_TOPIC_KEY)) {
            return CompletableFuture.completedFuture(null);
        }
        if (!pulsar().getConfiguration().isEnableShadowTopics()) {
            return FutureUtil.failedFuture(new RestException(Status.METHOD_NOT_ALLOWED, "Shadow topics are disabled"));
        }
        String shadowSource = properties.get(PROPERTY_SOURCE_TOPIC_KEY);
        if (shadowSource == null) {
            // A null value would drop the shadow source of an existing shadow topic.
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "Shadow source topic must not be null"));
        }
        final TopicName sourceTopic;
        try {
            sourceTopic = TopicName.get(shadowSource);
        } catch (IllegalArgumentException e) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "Invalid shadow source topic name"));
        }
        return validateShadowTopicTenantAsync(sourceTopic);
    }

    protected CompletableFuture<Void> validateShadowTopicTenantAsync(TopicName relatedTopic) {
        return topicName.getTenant().equals(relatedTopic.getTenant())
                ? CompletableFuture.completedFuture(null) : validateSuperUserAccessAsync();
    }

    private CompletableFuture<Void> provisionPartitionedTopicPath(int numPartitions,
                                                                  boolean createLocalTopicOnly,
                                                                  Map<String, String> properties) {
        return namespaceResources().getPartitionedTopicResources()
                .createPartitionedTopicAsync(topicName, new PartitionedTopicMetadata(numPartitions, properties))
                .handle((ignored, ex) -> {
                    if (ex == null) {
                        log.info()
                                .attr("topic", topicName)
                                .log("Successfully created partitioned topic");
                        return null;
                    }

                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (cause instanceof AlreadyExistsException) {
                        if (createLocalTopicOnly) {
                            return null;
                        }
                        log.warn()
                                .attr("topic", topicName)
                                .log("Failed to create already existing partitioned topic");
                        throw new RestException(Status.CONFLICT, "Partitioned topic already exists");
                    }
                    if (cause instanceof BadVersionException) {
                        log.warn()
                                .attr("topic", topicName)
                                .log("Failed to create partitioned topic : concurrent modification");
                        throw new RestException(Status.CONFLICT, "Concurrent modification");
                    }
                    log.error()
                            .attr("topic", topicName)
                            .exception(ex)
                            .log("Failed to create partitioned topic");
                    throw new RestException(cause != null ? cause : ex);
                });
    }

    protected CompletableFuture<SchemaCompatibilityStrategy> getSchemaCompatibilityStrategyAsync() {
        return getSchemaCompatibilityStrategyAsyncWithoutAuth().whenComplete((__, ex) -> {
                    if (ex != null) {
                        log.error()
                                .attr("topic", topicName)
                                .exceptionMessage(ex)
                                .log("Failed to get schema compatibility strategy of topic");
                    }
                });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<SchemaCompatibilityStrategy> getSchemaCompatibilityStrategyAsyncWithoutAuth() {
        CompletableFuture<SchemaCompatibilityStrategy> future = getTopicPoliciesAsyncWithRetry(topicName)
                .thenApply(op -> op.map(TopicPolicies::getSchemaCompatibilityStrategy).orElse(null));

        return future.thenCompose((topicSchemaCompatibilityStrategy) -> {
            if (!SchemaCompatibilityStrategy.isUndefined(topicSchemaCompatibilityStrategy)) {
                return CompletableFuture.completedFuture(topicSchemaCompatibilityStrategy);
            }
            return getNamespacePoliciesAsync(namespaceName).thenApply(policies -> {
                SchemaCompatibilityStrategy schemaCompatibilityStrategy =
                        policies.schema_compatibility_strategy;
                if (SchemaCompatibilityStrategy.isUndefined(schemaCompatibilityStrategy)) {
                    schemaCompatibilityStrategy = SchemaCompatibilityStrategy.fromAutoUpdatePolicy(
                            policies.schema_auto_update_compatibility_strategy);
                    if (SchemaCompatibilityStrategy.isUndefined(schemaCompatibilityStrategy)) {
                        schemaCompatibilityStrategy = pulsar().getConfig().getSchemaCompatibilityStrategy();
                    }
                }
                return schemaCompatibilityStrategy;
            });
        });
    }

    @CanIgnoreReturnValue
    public static <T> T checkNotNull(T reference) {
        return Objects.requireNonNull(reference);
    }

    protected void checkNotNull(Object o, String errorMessage) {
        if (o == null) {
            throw new RestException(Status.BAD_REQUEST, errorMessage);
        }
    }

    protected boolean isManagedLedgerNotFoundException(Throwable cause) {
        return cause instanceof ManagedLedgerException.MetadataNotFoundException
                || cause instanceof MetadataStoreException.NotFoundException;
    }

    protected void checkArgument(boolean b, String errorMessage) {
        if (!b) {
            throw new RestException(Status.BAD_REQUEST, errorMessage);
        }
    }

    protected void validatePersistencePolicies(PersistencePolicies persistence) {
        checkNotNull(persistence, "persistence policies should not be null");
        final ServiceConfiguration config = pulsar().getConfiguration();
        checkArgument(persistence.getBookkeeperEnsemble() <= config.getManagedLedgerMaxEnsembleSize()
                        && persistence.getBookkeeperEnsemble() > 0,
                "Bookkeeper-Ensemble must be <= " + config.getManagedLedgerMaxEnsembleSize() + " and > 0.");
        checkArgument(persistence.getBookkeeperWriteQuorum() <= config.getManagedLedgerMaxWriteQuorum()
                        && persistence.getBookkeeperWriteQuorum() > 0,
                "Bookkeeper-WriteQuorum must be <= " + config.getManagedLedgerMaxWriteQuorum() + " and > 0.");
        checkArgument(persistence.getBookkeeperAckQuorum() <= config.getManagedLedgerMaxAckQuorum()
                        && persistence.getBookkeeperAckQuorum() > 0,
                "Bookkeeper-AckQuorum must be <= " + config.getManagedLedgerMaxAckQuorum() + " and > 0.");
        checkArgument(
                (persistence.getBookkeeperEnsemble() >= persistence.getBookkeeperWriteQuorum())
                        && (persistence.getBookkeeperWriteQuorum() >= persistence.getBookkeeperAckQuorum()),
                String.format("Bookkeeper Ensemble (%s) >= WriteQuorum (%s) >= AckQuorum (%s)",
                        persistence.getBookkeeperEnsemble(), persistence.getBookkeeperWriteQuorum(),
                        persistence.getBookkeeperAckQuorum()));

    }

    protected void validateRetentionPolicies(RetentionPolicies retention) {
        if (retention == null) {
            return;
        }
        checkArgument(retention.getRetentionSizeInMB() >= -1,
                "Invalid retention policy: size limit must be >= -1");
        checkArgument(retention.getRetentionTimeInMinutes() >= -1,
                "Invalid retention policy: time limit must be >= -1");
        checkArgument((retention.getRetentionTimeInMinutes() != 0 && retention.getRetentionSizeInMB() != 0)
                        || (retention.getRetentionTimeInMinutes() == 0 && retention.getRetentionSizeInMB() == 0),
                "Invalid retention policy: Setting a single time or size limit to 0 is invalid when "
                        + "one of the limits has a non-zero value. Use the value of -1 instead of 0 to ignore a "
                        + "specific limit. To disable retention both limits must be set to 0.");
    }

    protected void validateEntryFilters(EntryFilters entryFilters) {
        if (entryFilters == null) {
            // remove entry filters
            return;
        }
        if (StringUtils.isBlank(entryFilters.getEntryFilterNames())
                || Arrays.stream(entryFilters.getEntryFilterNames().split(","))
                        .filter(n -> StringUtils.isNotBlank(n))
                        .findAny().isEmpty()) {
            throw new RestException(new RestException(Status.BAD_REQUEST,
                    "entryFilterNames can't be empty. To remove entry filters use the remove method."));
        }
        try {
            pulsar().getBrokerService().getEntryFilterProvider()
                    .validateEntryFilters(entryFilters.getEntryFilterNames());
        } catch (InvalidEntryFilterException ex) {
            throw new RestException(new RestException(Status.BAD_REQUEST, ex));
        }
    }

    /**
     * Check current exception whether is redirect exception.
     *
     * @param ex The throwable.
     * @return Whether is redirect exception
     */
    protected static boolean isRedirectException(Throwable ex) {
        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
        return realCause instanceof WebApplicationException
                && ((WebApplicationException) realCause).getResponse().getStatus()
                == Status.TEMPORARY_REDIRECT.getStatusCode();
    }

    /**
     * Check whether the exception is the rejection of a subscription delete because consumers are still connected to
     * the subscription.
     *
     * <p>The rejection is raised as a {@link SubscriptionBusyException} by the subscription itself. A partitioned topic
     * fans the delete out per partition and rebuilds the child's answer as a {@link RestException} of the same status
     * and reason as before, carrying the recognized busy reason as its cause so that the logging can tell it apart
     * without changing what the caller receives. Neither the response reason nor the type the admin client reports can
     * serve as the marker: every 412 of the delete endpoint is answered with the same reason, and the type is lost on
     * the way back.
     *
     * @param ex The throwable.
     * @return Whether the subscription is busy.
     */
    protected static boolean isSubscriptionBusyException(Throwable ex) {
        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
        return realCause instanceof SubscriptionBusyException
                || realCause.getCause() instanceof SubscriptionBusyException;
    }

    protected static boolean isNotFoundOrConflictException(Throwable ex) {
        return isNotFoundException(ex) || isConflictException(ex);
    }

    protected static boolean isNotFoundException(Throwable ex) {
        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
        return realCause instanceof WebApplicationException
                && ((WebApplicationException) realCause).getResponse().getStatus()
                == Status.NOT_FOUND.getStatusCode();
    }

    /**
     * Checks whether a topic listing failed because the topic list memory limit rejected it (429) or because the
     * request was cancelled (503). These are expected responses that don't need to be logged as errors.
     */
    protected static boolean isTopicListLimitRejection(Throwable ex) {
        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
        if (!(realCause instanceof WebApplicationException webApplicationException)) {
            return false;
        }
        // other 503 responses, such as a bundle owner that isn't ready, are logged as errors
        return webApplicationException.getResponse().getStatus() == Status.TOO_MANY_REQUESTS.getStatusCode()
                || TopicListResponseMemoryLimiter.isRequestCancelled(realCause);
    }

    protected static boolean is4xxRestException(Throwable ex) {
        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
        return realCause instanceof WebApplicationException
                && Status.Family.familyOf(((WebApplicationException) realCause).getResponse().getStatus())
                == Status.Family.CLIENT_ERROR;
    }

    protected static boolean isConflictException(Throwable ex) {
        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
        return realCause instanceof WebApplicationException
                && ((WebApplicationException) realCause).getResponse().getStatus()
                == Status.CONFLICT.getStatusCode();
    }

    protected static boolean isBadRequest(Throwable ex) {
        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
        return realCause instanceof WebApplicationException
                && ((WebApplicationException) realCause).getResponse().getStatus()
                == Status.BAD_REQUEST.getStatusCode();
    }

    protected static boolean isNot307And404Exception(Throwable ex) {
        return !isRedirectException(ex) && !isNotFoundException(ex);
    }

    protected static boolean isNot307And404And400Exception(Throwable ex) {
        return !isRedirectException(ex) && !isNotFoundException(ex) && !isBadRequest(ex);
    }

    public static boolean isNot307And4xxException(Throwable ex) {
        return !isRedirectException(ex) && !is4xxRestException(ex);
    }

    /**
     * Whether the caller is a super user or an admin of the tenant; true when authorization is disabled.
     */
    protected CompletableFuture<Boolean> isSuperUserOrTenantAdminAsync() {
        if (!pulsar().getConfiguration().isAuthenticationEnabled()
                || !pulsar().getBrokerService().isAuthorizationEnabled()) {
            return CompletableFuture.completedFuture(true);
        }
        AuthorizationService authorizationService = pulsar().getBrokerService().getAuthorizationService();
        String role = clientAppId();
        String originalRole = originalPrincipal();
        if (!authorizationService.isValidOriginalPrincipal(role, originalRole, clientAuthData())) {
            return CompletableFuture.completedFuture(false);
        }
        CompletableFuture<Boolean> isAdmin = isSuperUserOrTenantAdminAsync(role, clientAuthData());
        if (authorizationService.isProxyRole(role) && !authorizationService.isWebsocketPrinciple(originalRole)) {
            // the original principal is checked with its own auth data, not with the proxy's
            isAdmin = isAdmin.thenCombine(isSuperUserOrTenantAdminAsync(originalRole, originalPrincipalAuthData()),
                    (isRoleAdmin, isOriginalAdmin) -> isRoleAdmin && isOriginalAdmin);
        }
        return isAdmin;
    }

    private CompletableFuture<Boolean> isSuperUserOrTenantAdminAsync(String role, AuthenticationDataSource authData) {
        return pulsar().getBrokerService().getAuthorizationService()
                .isSuperUserOrTenantAdmin(namespaceName.getTenant(), role, authData)
                .exceptionally(ex -> {
                    log.debug()
                            .attr("namespace", namespaceName)
                            .attr("role", role)
                            .exception(ex)
                            .log("Tenant admin check failed");
                    return false;
                });
    }

    /**
     * Maps an authorization check to false when it is rejected.
     */
    protected static CompletableFuture<Boolean> isAuthorizedAsync(CompletableFuture<Void> authorizationCheck) {
        return authorizationCheck.handle((__, ex) -> {
            if (ex == null) {
                return true;
            }
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            if (cause instanceof WebApplicationException wae
                    && (wae.getResponse().getStatus() == Status.FORBIDDEN.getStatusCode()
                    || wae.getResponse().getStatus() == Status.UNAUTHORIZED.getStatusCode())) {
                return false;
            }
            // PulsarAuthorizationProvider rejects a subscription outside the role prefix with this exception
            if (cause instanceof PulsarServerException) {
                return false;
            }
            throw FutureUtil.wrapToCompletionException(cause);
        });
    }

    /**
     * Completes with {@code defaultValue} when an admin client call fails with "not found".
     */
    protected static <T> CompletableFuture<T> ignoreNotFound(CompletableFuture<T> future, T defaultValue) {
        return future.exceptionally(ex -> {
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            if (cause instanceof PulsarAdminException.NotFoundException) {
                return defaultValue;
            }
            throw FutureUtil.wrapToCompletionException(cause);
        });
    }

    public static String getTopicNotFoundErrorMessage(String topic) {
        return String.format("Topic %s not found", topic);
    }

    protected static String getPartitionedTopicNotFoundErrorMessage(String topic) {
        return String.format("Partitioned Topic %s not found", topic);
    }

    protected static String getSubNotFoundErrorMessage(String topic, String subscription) {
        return String.format("Subscription %s not found for topic %s", subscription, topic);
    }

    protected List<String> filterSystemTopic(List<String> topics, boolean includeSystemTopic) {
        return topics.stream()
                .filter(topic -> includeSystemTopic ? true : !pulsar().getBrokerService().isSystemTopic(topic))
                .collect(Collectors.toList());
    }

    protected AuthorizationService getAuthorizationService() {
        return pulsar().getBrokerService().getAuthorizationService();
    }

    protected void validateOffloadPolicies(OffloadPoliciesImpl offloadPolicies) {
        if (offloadPolicies == null) {
            log.warn()
                    .attr("namespace", namespaceName)
                    .log("Failed to update offload configuration for namespace : offloadPolicies is null");
            throw new RestException(Status.PRECONDITION_FAILED,
                    "The offloadPolicies must be specified for namespace offload.");
        }
        if (!offloadPolicies.driverSupported()) {
            log.warn()
                    .attr("namespace", namespaceName)
                    .attr("value", OffloadPoliciesImpl.getSupportedDriverNames())
                    .log("Failed to update offload configuration for namespace: driver is not supported, support"
                            + " value");
            throw new RestException(Status.PRECONDITION_FAILED,
                    "The driver is not supported, support value: " + OffloadPoliciesImpl.getSupportedDriverNames());
        }
        if (!offloadPolicies.bucketValid()) {
            log.warn()
                    .attr("namespace", namespaceName)
                    .log("Failed to update offload configuration for namespace : bucket must be specified");
            throw new RestException(Status.PRECONDITION_FAILED,
                    "The bucket must be specified for namespace offload.");
        }
    }

    protected CompletableFuture<Void> internalCheckTopicExists(TopicName topicName) {
        return pulsar().getNamespaceService().checkTopicExistsAsync(topicName)
                .thenAccept(info -> {
                    boolean exists = info.isExists();
                    info.recycle();
                    if (!exists) {
                        throw new RestException(Status.NOT_FOUND, getTopicNotFoundErrorMessage(topicName.toString()));
                    }
                });
    }
}
