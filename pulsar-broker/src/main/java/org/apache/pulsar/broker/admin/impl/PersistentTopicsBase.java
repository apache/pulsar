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

import static org.apache.bookkeeper.mledger.ManagedCursor.CURSOR_INTERNAL_PROPERTY_PREFIX;
import static org.apache.bookkeeper.mledger.ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY;
import static org.apache.pulsar.common.api.proto.CompressionType.NONE;
import static org.apache.pulsar.common.naming.SystemTopicNames.isSystemTopic;
import static org.apache.pulsar.common.naming.SystemTopicNames.isTransactionCoordinatorAssign;
import static org.apache.pulsar.common.naming.SystemTopicNames.isTransactionInternalName;
import static org.apache.pulsar.common.naming.TopicName.PARTITIONED_TOPIC_SUFFIX;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectReader;
import com.github.zafarkhaja.semver.Version;
import com.google.common.base.Throwables;
import com.google.common.collect.Sets;
import com.google.gson.Gson;
import io.netty.buffer.ByteBuf;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.ResponseBuilder;
import jakarta.ws.rs.core.Response.Status;
import jakarta.ws.rs.core.StreamingOutput;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ManagedLedgerInfoCallback;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor.CursorStatsSummaryUnsupportedException;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerException.MetadataNotFoundException;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.ScanOutcome;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerOfflineBacklog;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.admin.AdminResource;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.service.AbstractReplicator;
import org.apache.pulsar.broker.service.AnalyzeBacklogResult;
import org.apache.pulsar.broker.service.BrokerServiceException.AlreadyRunningException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionAlreadyExistsException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionBusyException;
import org.apache.pulsar.broker.service.BrokerServiceException.SubscriptionInvalidCursorPosition;
import org.apache.pulsar.broker.service.GetStatsOptions;
import org.apache.pulsar.broker.service.MessageExpirer;
import org.apache.pulsar.broker.service.Subscription;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.TopicPoliciesService;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.schema.BookkeeperSchemaStorage;
import org.apache.pulsar.broker.stats.TopicInternalInfo;
import org.apache.pulsar.broker.topiclistlimit.TopicListing;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.LongRunningProcessStatus;
import org.apache.pulsar.client.admin.OffloadProcessStatus;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.PulsarAdminException.NotAllowedException;
import org.apache.pulsar.client.admin.PulsarAdminException.NotFoundException;
import org.apache.pulsar.client.admin.PulsarAdminException.PreconditionFailedException;
import org.apache.pulsar.client.admin.internal.TopicsImpl;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.BrokerEntryMetadata;
import org.apache.pulsar.common.api.proto.CommandGetTopicsOfNamespace;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.api.proto.EncryptionKeys;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.compression.CompressionCodec;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.PartitionedManagedLedgerInfo;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AutoSubscriptionCreationOverride;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.apache.pulsar.common.policies.data.DispatchRate;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats.CursorStats;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.OffloadPoliciesImpl;
import org.apache.pulsar.common.policies.data.PartitionedSubscriptionCursorInternalStats;
import org.apache.pulsar.common.policies.data.PartitionedTopicInternalStats;
import org.apache.pulsar.common.policies.data.PersistencePolicies;
import org.apache.pulsar.common.policies.data.PersistentOfflineTopicStats;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SchemaCompatibilityStrategy;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.SubscriptionPolicies;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.impl.AutoSubscriptionCreationOverrideImpl;
import org.apache.pulsar.common.policies.data.impl.BacklogQuotaImpl;
import org.apache.pulsar.common.policies.data.impl.DispatchRateImpl;
import org.apache.pulsar.common.policies.data.stats.PartitionedTopicStatsImpl;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.stats.AnalyzeSubscriptionBacklogResult;
import org.apache.pulsar.common.util.DateFormatter;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.collections.BitSetRecyclable;
import org.apache.pulsar.compaction.Compactor;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 */
public class PersistentTopicsBase extends AdminResource {
    private static final io.github.merlimat.slog.Logger LOG =
            io.github.merlimat.slog.Logger.get(PersistentTopicsBase.class);

    private static final int OFFLINE_TOPIC_STAT_TTL_MINS = 10;
    static final String INCLUDE_RANGES_OPTION =
            "includeIndividualDeletedMessages=true (--include-individual-deleted-messages in the CLI).";
    private static final String DEPRECATED_CLIENT_VERSION_PREFIX = "Pulsar-CPP-v";
    private static final Version LEAST_SUPPORTED_CLIENT_VERSION_PREFIX = Version.of(1, 21);

    /**
     * The reason a delete of a subscription is answered with when it is rejected because consumers are still
     * connected to the subscription, together with {@code 412 Precondition Failed}.
     *
     * <p>The rejection is expected and retryable: the caller closes the consumers first, or repeats the delete with
     * {@code force=true}. It says nothing about the health of the broker, so it is not reported at ERROR level.
     *
     * <p>The partitioned delete answers every one of the 412s it forwards with this reason, whether the partition
     * rejected it because it is busy or for a reason of its own. The reason therefore identifies the response but not
     * the cause behind it: the busy one is recognized from the reason the partition answered with before it is
     * rewritten, and carried as the cause of the rebuilt exception for the logging only. The single topic delete
     * answers the reason of the failure it hit instead, which is this one when it is busy.
     */
    public static final String SUBSCRIPTION_BUSY_MESSAGE = "Subscription has active connected consumers";

    protected CompletableFuture<List<String>> internalGetListAsync(Optional<String> bundle,
                                                                   @Nullable Map<String, String> properties) {
        return internalGetListAsync(null, bundle, properties);
    }

    /**
     * Get the list of persistent topics in the namespace.
     *
     * @param asyncResponse the async response of the REST request. When provided, the topic list heap memory limit
     *                      is applied and the permits are held until the response completes.
     * @param bundle the optional bundle to filter the topics
     * @param properties the topic listing properties (PIP-452)
     * @return the list of topics
     */
    protected CompletableFuture<List<String>> internalGetListAsync(@Nullable AsyncResponse asyncResponse,
                                                                   Optional<String> bundle,
                                                                   @Nullable Map<String, String> properties) {
        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.GET_TOPICS)
            .thenCompose(__ -> namespaceResources().namespaceExistsAsync(namespaceName))
            .thenAccept(exists -> {
                if (!exists) {
                    throw new RestException(Status.NOT_FOUND, "Namespace does not exist");
                }
            })
            .thenCompose(__ -> {
                Supplier<CompletableFuture<List<String>>> topicsSupplier = () -> pulsar().getNamespaceService()
                        .getListOfTopicsByProperties(namespaceName, CommandGetTopicsOfNamespace.Mode.PERSISTENT,
                                properties);
                if (asyncResponse == null) {
                    return topicsSupplier.get();
                }
                return TopicListResponseMemoryLimiter.listTopics(pulsar().getBrokerService(), asyncResponse,
                        TopicListing.namespaceTopics(namespaceName.toString(),
                                CommandGetTopicsOfNamespace.Mode.PERSISTENT),
                        properties, topicsSupplier);
            })
            .thenApply(topics ->
                topics.stream()
                    .filter(topic -> {
                        if (isTransactionInternalName(TopicName.get(topic))) {
                            return false;
                        }
                        if (bundle.isPresent()) {
                            NamespaceBundle b = pulsar().getNamespaceService().getNamespaceBundleFactory()
                                .getBundle(TopicName.get(topic));
                            return b != null && bundle.get().equals(b.getBundleRange());
                        }
                        return true;
                    })
                    .collect(Collectors.toList())
            );
    }

    protected CompletableFuture<List<String>> internalGetPartitionedTopicListAsync() {
        return internalGetPartitionedTopicListAsync(null);
    }

    /**
     * Get the list of partitioned topics in the namespace.
     *
     * @param asyncResponse the async response of the REST request. When provided, the topic list heap memory limit
     *                      is applied and the permits are held until the response completes.
     * @return the list of partitioned topics
     */
    protected CompletableFuture<List<String>> internalGetPartitionedTopicListAsync(
            @Nullable AsyncResponse asyncResponse) {
        return validateNamespaceOperationAsync(namespaceName, NamespaceOperation.GET_TOPICS)
                .thenCompose(__ -> namespaceResources().namespaceExistsAsync(namespaceName))
                .thenCompose(namespaceExists -> {
                    // Validate that namespace exists, throws 404 if it doesn't exist
                    if (!namespaceExists) {
                        log.warn()
                                .attr("namespace", namespaceName)
                                .log("Failed to get partitioned topic list : Namespace does not exist");
                        throw new RestException(Status.NOT_FOUND, "Namespace does not exist");
                    }
                    TopicDomain topicDomain = TopicDomain.getEnum(domain());
                    if (asyncResponse == null) {
                        return getPartitionedTopicListAsync(topicDomain);
                    }
                    CommandGetTopicsOfNamespace.Mode mode = topicDomain == TopicDomain.persistent
                            ? CommandGetTopicsOfNamespace.Mode.PERSISTENT
                            : CommandGetTopicsOfNamespace.Mode.NON_PERSISTENT;
                    return TopicListResponseMemoryLimiter.listTopics(pulsar().getBrokerService(), asyncResponse,
                            TopicListing.partitionedTopics(namespaceName.toString(), mode), null,
                            () -> getPartitionedTopicListAsync(topicDomain));
                });
    }

    protected CompletableFuture<Map<String, Set<AuthAction>>> internalGetPermissionsOnTopic() {
        // This operation should be reading from zookeeper and it should be allowed without having admin privileges
        CompletableFuture<Void> validateAccessForTenantCf =
                validateAdminAccessForTenantAsync(namespaceName.getTenant());

        var checkIfTopicExists = !pulsar().getConfiguration().isAllowAclChangesOnNonExistentTopics();
        if (checkIfTopicExists) {
            validateAccessForTenantCf = validateAccessForTenantCf
                    .thenCompose(__ -> internalCheckTopicExists(topicName));
        }

        return validateAccessForTenantCf
                .thenCompose(__ -> getAuthorizationService().getPermissionsAsync(topicName));
    }

    public void validateAdminOperationOnTopic(boolean authoritative) {
        validateAdminAccessForTenant(topicName.getTenant());
        validateTopicOwnership(topicName, authoritative);
    }

    private CompletableFuture<Void> grantPermissionsAsync(TopicName topicUri, String role, Set<AuthAction> actions) {
        AuthorizationService authService = pulsar().getBrokerService().getAuthorizationService();
        if (null != authService) {
            return authService.grantPermissionAsync(topicUri, actions, role, null/*additional auth-data json*/)
                    .thenAccept(__ -> log.info()
                            .attr("role", role)
                            .attr("actions", actions)
                            .attr("topic", topicUri)
                            .log("Successfully granted access for role on topic"))
                    .exceptionally(ex -> {
                        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                        //The IllegalArgumentException and the IllegalStateException were historically thrown by the
                        // grantPermissionAsync method, so we catch them here to ensure backwards compatibility.
                        if (realCause instanceof MetadataStoreException.NotFoundException
                                || realCause instanceof IllegalArgumentException) {
                            log.warn()
                                    .attr("topic", topicUri)
                                    .exception(realCause)
                                    .log("Failed to set permissions for topic: Namespace does not exist");
                            throw new RestException(Status.NOT_FOUND, "Topic's namespace does not exist");
                        } else if (realCause instanceof MetadataStoreException.BadVersionException
                                || realCause instanceof IllegalStateException) {
                            log.warn()
                                    .attr("topic", topicUri)
                                    .exceptionMessage(realCause)
                                    .log("Failed to set permissions for topic");
                            throw new RestException(Status.CONFLICT, "Concurrent modification");
                        } else {
                            log.error()
                                    .attr("topic", topicUri)
                                    .exceptionMessage(realCause)
                                    .log("Failed to get permissions for topic");
                            throw new RestException(realCause);
                        }
                    });
        } else {
            String msg = "Authorization is not enabled";
            return FutureUtil.failedFuture(new RestException(Status.NOT_IMPLEMENTED, msg));
        }
    }

    protected void internalGrantPermissionsOnTopic(final AsyncResponse asyncResponse, String role,
                                                   Set<AuthAction> actions) {
        // This operation should be reading from zookeeper and it should be allowed without having admin privileges
        CompletableFuture<Void> validateAccessForTenantCf = validateAdminAccessForTenantAsync(namespaceName.getTenant())
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync());

        var checkIfTopicExists = !pulsar().getConfiguration().isAllowAclChangesOnNonExistentTopics();
        if (checkIfTopicExists) {
            validateAccessForTenantCf = validateAccessForTenantCf
                    .thenCompose(__ -> internalCheckTopicExists(topicName));
        }

        validateAccessForTenantCf
                .thenCompose(unused1 -> grantPermissionsAsync(topicName, role, actions))
                .thenAccept(unused -> asyncResponse.resume(Response.noContent().build()))
                .exceptionally(ex -> {
                    Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                    if (isNot307And4xxException(realCause)) {
                        log.error()
                                .attr("topic", topicName)
                                .exceptionMessage(realCause)
                                .log("Failed to get permissions for topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, realCause);
                    return null;
                });
    }

    protected void internalRevokePermissionsOnTopic(AsyncResponse asyncResponse, String role) {
        // This operation should be reading from zookeeper and it should be allowed without having admin privileges
        CompletableFuture<Void> validateAccessForTenantCf =
                validateAdminAccessForTenantAsync(namespaceName.getTenant())
                        .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync());

        var checkIfTopicExists = !pulsar().getConfiguration().isAllowAclChangesOnNonExistentTopics();
        if (checkIfTopicExists) {
            validateAccessForTenantCf = validateAccessForTenantCf
                    .thenCompose(__ -> internalCheckTopicExists(topicName));
        }

        validateAccessForTenantCf
                .thenCompose(__ -> getPartitionedTopicMetadataAsync(topicName, true, false)
                .thenCompose(metadata -> {
                    int numPartitions = metadata.partitions;
                    CompletableFuture<Void> future = CompletableFuture.completedFuture(null);
                    if (numPartitions > 0) {
                        for (int i = 0; i < numPartitions; i++) {
                            TopicName topicNamePartition = topicName.getPartition(i);
                            future = future.thenCompose(unused ->
                                    getAuthorizationService().revokePermissionAsync(topicNamePartition, role));
                        }
                    }
                    return future.thenCompose(unused ->
                                    getAuthorizationService().revokePermissionAsync(topicName, role))
                                 .thenAccept(unused -> asyncResponse.resume(Response.noContent().build()));
                })
                ).exceptionally(ex -> {
                    Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                    if (isNot307And4xxException(realCause)) {
                        log.error()
                                .attr("topic", topicName)
                                .exceptionMessage(realCause)
                                .log("Failed to revoke permissions for topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, realCause);
                    return null;
                });
    }

    protected CompletableFuture<Void> internalCreateNonPartitionedTopicAsync(boolean authoritative,
                                                     Map<String, String> properties) {
        return validateNonPartitionTopicNameAsync(topicName.getLocalName())
                .thenCompose(__ -> validateShadowTopicPropertiesAsync(properties))
                .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
                .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
           .thenCompose(__ -> validateNamespaceOperationAsync(topicName.getNamespaceObject(),
                   NamespaceOperation.CREATE_TOPIC))
           .thenCompose(__ -> getPartitionedTopicMetadataAsync(topicName, false, false))
           .thenAccept(partitionMetadata -> {
               if (partitionMetadata.partitions > 0) {
                   log.warn()
                           .attr("exists", topicName)
                           .log("Partitioned topic with the same name already exists");
                   throw new RestException(Status.CONFLICT, "This topic already exists");
               }
           })
           .thenCompose(__ -> pulsar().getBrokerService().getTopicIfExists(topicName.toString()))
           .thenCompose(existedTopic -> {
               if (existedTopic.isPresent()) {
                   log.warn().attr("topic", topicName).log("Topic already exists");
                   throw new RestException(Status.CONFLICT, "This topic already exists");
               }
               return pulsar().getBrokerService().getTopic(topicName.toString(), true, properties);
           })
           .thenAccept(__ -> log.info()
                   .attr("topic", topicName)
                   .log("Successfully created non-partitioned topic"));
    }

    /**
     * Updates the partition count of an existing partitioned topic. The requested count must be at least the current
     * count. Repeating the current count creates missing partitions and copies missing durable subscriptions from
     * partition 0.
     *
     * @throws RestException HTTP 409 for an unpartitioned topic, a deletion marker, unexpected existing partitions
     *                       with force disabled, a lower partition count during repair, or a conflicting count
     *                       change while rechecking a deletion marker
     * @throws RestException HTTP 422 if the requested count is below the current count, exceeds the configured
     *                       maximum when enabled, or the local cluster is outside the replication cluster list
     * @throws RestException HTTP 500 if an unexpected error occurs
     */
    protected @NonNull CompletableFuture<Void> internalUpdatePartitionedTopicAsync(int expectPartitions,
                                                                                   boolean updateLocal,
                                                                                   boolean force) {
        PulsarService pulsarService = pulsar();
        var brokerService = pulsarService.getBrokerService();
        return brokerService.fetchPartitionedTopicMetadataAsync(topicName)
            .thenCompose(metadata -> {
                if (!metadata.deleted) {
                    return CompletableFuture.completedFuture(metadata);
                }
                // A failed delete may have cleared the marker since the cached read.
                return brokerService.fetchPartitionedTopicMetadataAsync(topicName, true).thenApply(currentMetadata -> {
                    if (currentMetadata.partitions != metadata.partitions) {
                        validatePartitionedTopicUpdate(currentMetadata, expectPartitions);
                        throw new RestException(Status.CONFLICT, String.format(
                                "Topic %s changed from %s to %s partitions while rechecking its deletion marker.",
                                topicName, metadata.partitions, currentMetadata.partitions));
                    }
                    return currentMetadata;
                });
            })
            .thenCompose(partitionedTopicMetadata -> {
                int currentMetadataPartitions = partitionedTopicMetadata.partitions;
                validatePartitionedTopicUpdate(partitionedTopicMetadata, expectPartitions);
                int brokerMaximumPartitionsPerTopic = pulsarService.getConfiguration()
                        .getMaxNumPartitionsPerPartitionedTopic();
                if (brokerMaximumPartitionsPerTopic > 0 && expectPartitions > brokerMaximumPartitionsPerTopic) {
                    throw new RestException(422 /* Unprocessable entity*/,
                            String.format("Desired partitions %s can't be greater than the maximum partitions per"
                                            + " topic %s.",
                                    expectPartitions, brokerMaximumPartitionsPerTopic));
                }
                final PulsarAdmin admin;
                try {
                    admin = pulsarService.getAdminClient();
                } catch (PulsarServerException ex) {
                    throw new RestException(Status.INTERNAL_SERVER_ERROR, Throwables.getRootCause(ex));
                }
                final CompletableFuture<Void> checkFuture;
                if (!force) {
                    checkFuture = admin.topics().getListAsync(topicName.getNamespace(), topicName.getDomain())
                            .thenCompose(topics -> {
                                List<TopicName> existingPartitions = topics.stream()
                                        .map(TopicName::get)
                                        .filter(partition -> partition.getPartitionedTopicName()
                                                .equals(topicName.getPartitionedTopicName()))
                                        .toList();
                                if (existingPartitions.stream().noneMatch(
                                        partition -> partition.getPartitionIndex() >= currentMetadataPartitions)) {
                                    return CompletableFuture.completedFuture(null);
                                }
                                // A concurrent expansion may have provisioned partitions since the initial read.
                                return brokerService.fetchPartitionedTopicMetadataAsync(topicName, true)
                                        .thenAccept(metadata -> {
                                            validatePartitionedTopicUpdate(metadata, expectPartitions);
                                            List<TopicName> unexpectedPartitions = existingPartitions.stream()
                                                    .filter(partition -> partition.getPartitionIndex()
                                                            >= metadata.partitions)
                                                    .toList();
                                            if (!unexpectedPartitions.isEmpty()) {
                                                throw new RestException(Status.CONFLICT, String.format(
                                                        "Unexpected partitions %s for topic %s with %s partitions.",
                                                        unexpectedPartitions, topicName, metadata.partitions));
                                            }
                                        });
                            });
                } else {
                    checkFuture = CompletableFuture.completedFuture(null);
                }
                return checkFuture.thenCompose(ignored -> {
                    CompletableFuture<Void> metadataFuture;
                    if (expectPartitions == currentMetadataPartitions) {
                        // Repair uses a fresh read and leaves the parent metadata untouched.
                        metadataFuture = brokerService.fetchPartitionedTopicMetadataAsync(topicName, true)
                                .thenAccept(metadata -> {
                                    validatePartitionedTopicUpdate(metadata, expectPartitions);
                                    if (metadata.partitions != expectPartitions) {
                                        throw new RestException(Status.CONFLICT, String.format(
                                                "Topic %s changed from %s to %s partitions while preparing to repair.",
                                                topicName, expectPartitions, metadata.partitions));
                                    }
                                });
                    } else {
                        metadataFuture = namespaceResources().getPartitionedTopicResources()
                                .updatePartitionedTopicAsync(topicName, metadata -> {
                                    validatePartitionedTopicUpdate(metadata, expectPartitions);
                                    metadata.partitions = expectPartitions;
                                    return metadata;
                                });
                    }
                    return metadataFuture
                            .thenCompose(__ -> tryCreatePartitionsAsync(expectPartitions))
                            .thenCompose(__ -> copySubscriptionsAsync(admin, topicName.getPartition(0),
                                    IntStream.range(0, expectPartitions).mapToObj(topicName::getPartition).toList()));
                }).thenCompose(__ -> {
                    if (updateLocal) {
                        return CompletableFuture.completedFuture(null);
                    }
                    // update remote cluster
                    return getReplicationClusters()
                            .thenCompose(replicationClusters -> {
                                if (replicationClusters == null || replicationClusters.isEmpty()) {
                                    return CompletableFuture.completedFuture(null);
                                }
                                boolean containsCurrentCluster =
                                        replicationClusters.contains(pulsar().getConfig().getClusterName());
                                if (!containsCurrentCluster) {
                                    log.error()
                                            .attr("namespace", topicName)
                                            .log("local cluster is not part of replicated cluster for namespace");
                                    throw new RestException(422,
                                            "Local cluster is not part of replicate cluster list");
                                }
                                if (replicationClusters.size() == 1) {
                                    // The replication clusters just has the current cluster itself.
                                    return CompletableFuture.completedFuture(null);
                                }
                                // Do sync operation to other clusters.
                                List<CompletableFuture<Void>> futures = replicationClusters.stream()
                                        .map(replicationCluster -> admin.clusters().getClusterAsync(replicationCluster)
                                                .thenCompose(clusterData -> pulsarService.getBrokerService()
                                                    .getClusterPulsarAdmin(replicationCluster, Optional.of(clusterData))
                                                        .topics().updatePartitionedTopicAsync(topicName.toString(),
                                                            expectPartitions, true, force)
                                                        .exceptionally(ex -> {
                                                            log.warn()
                                                                    .attr("topic", topicName)
                                                                    .attr("replicationCluster", replicationCluster)
                                                                    .exception(ex)
                                                                    .log("Update remote cluster partition fail.");
                                                            throw FutureUtil.wrapToCompletionException(ex);
                                                        })
                                                )
                                        ).collect(Collectors.toList());
                                return FutureUtil.waitForAll(futures);
                            });
                });
            });
    }

    private void validatePartitionedTopicUpdate(PartitionedTopicMetadata metadata, int expectPartitions) {
        if (metadata.partitions <= 0) {
            throw new RestException(Status.CONFLICT,
                    String.format("Topic %s is not the partitioned topic.", topicName));
        }
        if (metadata.deleted) {
            throw new RestException(Status.CONFLICT, String.format("Topic %s is being deleted.", topicName));
        }
        if (expectPartitions < metadata.partitions) {
            throw new RestException(422 /* Unprocessable entity*/,
                    String.format("Desired partitions %s can't be less than the current partitions %s.",
                            expectPartitions, metadata.partitions));
        }
    }

    /**
     * Copies the durable subscriptions of {@code sourcePartition} to {@code targetPartitions}, starting at the
     * earliest position so that messages published before a consumer attaches are not skipped. A subscription
     * that already exists on a target partition is left as is. Fails if a target partition refuses a subscription.
     */
    private CompletableFuture<Void> copySubscriptionsAsync(PulsarAdmin admin, TopicName sourcePartition,
                                                           List<TopicName> targetPartitions) {
        return admin.topics().getStatsAsync(sourcePartition.toString())
                .thenCompose(stats -> {
                    Map<TopicName, Map<String, Throwable>> conflicts = new ConcurrentHashMap<>();
                    List<CompletableFuture<Void>> futures = stats.getSubscriptions().entrySet()
                            // We must not re-create non-durable subscriptions on the new partitions
                            .stream().filter(entry -> entry.getValue().isDurable())
                            .map(entry -> {
                                Map<String, String> subscriptionProperties =
                                        filterSubscriptionPropertiesForPartitionExpansion(
                                                entry.getValue().getSubscriptionProperties());
                                final List<CompletableFuture<Void>> innerFutures =
                                        new ArrayList<>(targetPartitions.size());
                                for (TopicName targetPartition : targetPartitions) {
                                    innerFutures.add(admin.topics().createSubscriptionAsync(
                                                    targetPartition.toString(),
                                                    entry.getKey(), MessageId.earliest,
                                                    entry.getValue().isReplicated(),
                                                    subscriptionProperties)
                                            .exceptionally(ex -> {
                                                Throwable rc = FutureUtil.unwrapCompletionException(ex);
                                                if (!(rc instanceof PulsarAdminException.ConflictException)) {
                                                    log.warn()
                                                            .attr("topic", topicName)
                                                            .exception(Throwables.getRootCause(rc))
                                                            .log("Error copying subscription");
                                                    throw FutureUtil.wrapToCompletionException(rc);
                                                }
                                                conflicts.computeIfAbsent(targetPartition,
                                                        __ -> new ConcurrentHashMap<>()).put(entry.getKey(), rc);
                                                return null;
                                            }));
                                }
                                return FutureUtil.waitForAll(innerFutures);
                            }).collect(Collectors.toList());
                    // Ignore the conflicts of the subscriptions that already exist
                    return FutureUtil.waitForAll(futures).thenCompose(__ -> waitForPartitionOperations(
                            conflicts.entrySet().stream().map(entry -> checkSubscriptionsExistAfterConflictAsync(
                                    admin, entry.getKey(), entry.getValue())).toList()));
                });
    }

    /**
     * Checks that the partition has the subscriptions whose creation failed with a conflict. The conflict alone
     * doesn't say that the subscription already exists: a partition also answers it when it refuses a new
     * subscription, for example because of maxSubscriptionsPerTopic, or when it can't be created because of
     * maxTopicsPerNamespace. Fails with the conflict of a missing one.
     *
     * @param conflicts the conflict of each subscription, by subscription name
     */
    private static CompletableFuture<Void> checkSubscriptionsExistAfterConflictAsync(
            PulsarAdmin admin, TopicName partition, Map<String, Throwable> conflicts) {
        return admin.topics().getSubscriptionsAsync(partition.toString()).exceptionally(ex -> {
            if (FutureUtil.unwrapCompletionException(ex) instanceof NotFoundException) {
                // A partition that doesn't exist has no subscriptions
                return List.of();
            }
            throw FutureUtil.wrapToCompletionException(ex);
        }).thenAccept(subscriptions -> {
            Set<String> existingSubscriptions = Set.copyOf(subscriptions);
            conflicts.forEach((subscription, conflict) -> {
                if (!existingSubscriptions.contains(subscription)) {
                    throw FutureUtil.wrapToCompletionException(conflict);
                }
            });
        });
    }

    /**
     * Returns the properties that can be applied to a subscription on a newly created partition.
     *
     * <p>Cursor internal properties belong to the source partition and must not be copied. Keep all filtering
     * rules here so partition expansion has a single property-copy boundary.</p>
     */
    private static Map<String, String> filterSubscriptionPropertiesForPartitionExpansion(
            Map<String, String> subscriptionProperties) {
        if (subscriptionProperties == null) {
            return null;
        }

        Map<String, String> filteredProperties = new HashMap<>(subscriptionProperties);
        filteredProperties.keySet().removeIf(key -> key.startsWith(CURSOR_INTERNAL_PROPERTY_PREFIX));
        return filteredProperties;
    }

    private CompletableFuture<Set<String>> getReplicationClusters() {
        return namespaceResources().getPoliciesAsync(namespaceName).thenCompose(optionalPolicies -> {
            if (optionalPolicies.isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            // Query the topic-level policies only if the namespace-level policies exist.
            // Global policies does not affect Replication.
            final var namespacePolicies = optionalPolicies.get();
            return pulsar().getTopicPoliciesService().getTopicPoliciesAsync(topicName,
                    TopicPoliciesService.GetType.LOCAL_ONLY
            ).thenApply(optionalTopicPolicies -> optionalTopicPolicies.map(TopicPolicies::getReplicationClustersSet)
                    .orElse(namespacePolicies.replication_clusters));
        });
    }

    protected void internalCreateMissedPartitions(AsyncResponse asyncResponse) {
        Consumer<Throwable> errorHandler = ex -> {
            // Redirects and client errors (e.g. 401, 403) are answers to the caller, not broker failures.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("topic", topicName)
                        .log("Failed to create partitions for topic");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
        };
        pulsar().getBrokerService().isCurrentClusterAllowed(topicName).thenAccept(allowed -> {
            if (!allowed) {
                resumeAsyncResponseExceptionally(asyncResponse,
                    new RestException(Status.BAD_REQUEST, String.format("Topic [%s] is not allowed to be loaded"
                        + " up on the current cluster, please recheck replication polices.", topicName)));
                return;
            }
            validateTopicOperationAsync(topicName, TopicOperation.LOOKUP)
                .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(topicName.getNamespaceObject()))
                .thenCompose(__ -> pulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName, true))
                .thenAccept(metadata -> {
                    if (metadata != null && metadata.partitions > 0) {
                        validateNamespaceOperationAsync(topicName.getNamespaceObject(),
                            NamespaceOperation.CREATE_TOPIC)
                            .thenCompose(__ -> {
                                validatePartitionedTopicNotBeingDeleted(metadata);
                                return getMissedPartitionsAsync(metadata.partitions);
                            })
                            .thenCompose(missedPartitions -> tryCreatePartitionsAsync(metadata.partitions)
                                    .thenCompose(__ -> copySubscriptionsToMissedPartitionsAsync(metadata.partitions,
                                            missedPartitions)))
                            .thenAccept(v -> {
                                asyncResponse.resume(Response.noContent().build());
                            }).exceptionally(e -> {
                                if (isNot307And4xxException(e)) {
                                    log.error()
                                            .attr("topic", topicName)
                                            .log("Failed to create partitions for topic");
                                }
                                resumeAsyncResponseExceptionally(asyncResponse, e);
                                return null;
                            });
                    } else {
                        resumeAsyncResponseExceptionally(asyncResponse,
                                new RestException(Status.NOT_FOUND,
                                        String.format("Topic %s does not exist", topicName)));
                    }
                }).exceptionally(ex -> {
                    errorHandler.accept(ex);
                    return null;
                });
        }).exceptionally(ex -> {
            errorHandler.accept(ex);
            return null;
        });
    }

    /**
     * Returns the partitions of this persistent partitioned topic that don't exist yet. A non-persistent topic has
     * no durable subscriptions to copy, so none are returned for it.
     */
    private CompletableFuture<List<TopicName>> getMissedPartitionsAsync(int numPartitions) {
        if (!topicName.isPersistent()) {
            return CompletableFuture.completedFuture(List.of());
        }
        List<TopicName> partitions = IntStream.range(0, numPartitions).mapToObj(topicName::getPartition).toList();
        List<CompletableFuture<Boolean>> existsFutures = partitions.stream()
                .map(partition -> topicResources().persistentTopicExists(partition))
                .toList();
        return FutureUtil.waitForAll(existsFutures)
                .thenApply(__ -> IntStream.range(0, numPartitions)
                        .filter(i -> !existsFutures.get(i).join())
                        .mapToObj(partitions::get)
                        .toList());
    }

    /**
     * Copies the subscriptions of the first partition that already existed to the partitions created by
     * createMissedPartitions, as updatePartitionedTopic does for the partitions it adds.
     */
    private CompletableFuture<Void> copySubscriptionsToMissedPartitionsAsync(int numPartitions,
                                                                             List<TopicName> missedPartitions) {
        Optional<TopicName> sourcePartition = IntStream.range(0, numPartitions)
                .mapToObj(topicName::getPartition)
                .filter(partition -> !missedPartitions.contains(partition))
                .findFirst();
        if (missedPartitions.isEmpty() || sourcePartition.isEmpty()) {
            // Nothing was created, or there is no existing partition to copy the subscriptions from
            return CompletableFuture.completedFuture(null);
        }
        try {
            return copySubscriptionsAsync(pulsar().getAdminClient(), sourcePartition.get(), missedPartitions);
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(
                    new RestException(Status.INTERNAL_SERVER_ERROR, Throwables.getRootCause(e)));
        }
    }

    protected CompletableFuture<Void> internalSetDelayedDeliveryPolicies(DelayedDeliveryPolicies deliveryPolicies,
                                                                         boolean isGlobal) {
        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, deliveryPolicies == null, policies -> {
                    policies.setDelayedDeliveryEnabled(deliveryPolicies == null ? null : deliveryPolicies.isActive());
                    policies.setDelayedDeliveryTickTimeMillis(
                            deliveryPolicies == null ? null : deliveryPolicies.getTickTime());
                    policies.setDelayedDeliveryMaxDelayInMillis(
                            deliveryPolicies == null ? null : deliveryPolicies.getMaxDeliveryDelayInMillis());
                });
    }

    protected PartitionedTopicMetadata internalGetPartitionedMetadata(boolean authoritative,
                                                                      boolean checkAllowAutoCreation) {
        return sync(() -> internalGetPartitionedMetadataAsync(authoritative, checkAllowAutoCreation));
    }

    protected CompletableFuture<PartitionedTopicMetadata> internalGetPartitionedMetadataAsync(
                                                                          boolean authoritative,
                                                                          boolean checkAllowAutoCreation) {
        return getPartitionedTopicMetadataAsync(topicName, authoritative, checkAllowAutoCreation)
                .thenCompose(metadata -> {
                    if (metadata.partitions > 1) {
                        // Some clients does not support partitioned topic.
                        return internalValidateClientVersionAsync().thenApply(__ -> metadata);
                    } else if (metadata.partitions == 1) {
                        return CompletableFuture.completedFuture(metadata);
                    } else {
                        // metadata.partitions == 0
                        // The topic may be a non-partitioned topic, so check if it exists here.
                        // However, when checkAllowAutoCreation is true, the client will create the topic if
                        // it doesn't exist. In this case, `partitions == 0` means the automatically created topic
                        // is a non-partitioned topic so we shouldn't check if the topic exists.
                        if (!checkAllowAutoCreation) {
                            return internalCheckNonPartitionedTopicExists(topicName).thenApply(__ -> metadata);
                        }
                        // Only ask whether this client may create the topic when it does not exist. The existence of
                        // a non-persistent topic is not checked, as that may need a request to its owner broker.
                        return (topicName.isPersistent()
                                ? pulsar().getNamespaceService().checkNonPartitionedTopicExists(topicName)
                                : CompletableFuture.completedFuture(false))
                                .thenCompose(exists -> exists ? CompletableFuture.completedFuture(true)
                                        : isAllowAutoTopicCreationAsync(topicName))
                                .thenCompose(allowAutoTopicCreation -> {
                            if (allowAutoTopicCreation) {
                                // Whether it exists or not, auto create a non-partitioned topic by client.
                                return CompletableFuture.completedFuture(metadata);
                            } else {
                                // If it does not exist, response a Not Found error.
                                // Otherwise, response a non-partitioned metadata.
                                return internalCheckNonPartitionedTopicExists(topicName).thenApply(__ -> metadata);
                            }
                        });
                    }
                });
    }

    protected CompletableFuture<Map<String, String>> internalGetPropertiesAsync(boolean authoritative) {
        return validateTopicOperationAsync(topicName, TopicOperation.GET_METADATA)
                .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> {
                    if (topicName.isPartitioned()) {
                        return getPropertiesAsync();
                    }
                    return pulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName)
                            .thenCompose(metadata -> {
                                if (metadata.partitions == 0) {
                                    return getPropertiesAsync();
                                }
                                return CompletableFuture.completedFuture(metadata.properties);
                            });
                });
    }

    private CompletableFuture<Map<String, String>> getPropertiesAsync() {
        return pulsar().getBrokerService().getTopicIfExists(topicName.toString())
                .thenApply(opt -> {
                    if (!opt.isPresent()) {
                        throw new RestException(Status.NOT_FOUND,
                                getTopicNotFoundErrorMessage(topicName.toString()));
                    }
                    return ((PersistentTopic) opt.get()).getManagedLedger().getProperties();
        });
    }

    protected CompletableFuture<Void> internalUpdatePropertiesAsync(boolean authoritative,
                                                                    Map<String, String> properties) {
        if (properties == null || properties.isEmpty()) {
            log.warn()
                    .attr("topic", topicName)
                    .log("properties is empty, ignore update");
            return CompletableFuture.completedFuture(null);
        }
        return validateTopicOperationAsync(topicName, TopicOperation.UPDATE_METADATA)
                .thenCompose(__ -> validateShadowTopicPropertiesAsync(properties))
                .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> {
                    if (topicName.isPartitioned()) {
                        return internalUpdateNonPartitionedTopicProperties(properties);
                    } else {
                        return pulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName, true)
                            .thenCompose(metadata -> {
                                if (metadata.partitions == 0) {
                                    return internalUpdateNonPartitionedTopicProperties(properties);
                                }
                                validatePartitionedTopicNotBeingDeleted(metadata);
                                return namespaceResources()
                                    .getPartitionedTopicResources().updatePartitionedTopicAsync(topicName,
                                        p -> {
                                            validatePartitionedTopicNotBeingDeleted(p);
                                            validateShadowSourcePropertyUpdate(p.properties, properties);
                                            if (p.properties == null) {
                                                p.properties = new HashMap<>(properties);
                                            } else {
                                                p.properties.putAll(properties);
                                            }
                                            return p;
                                        });
                            });
                    }
                }).thenAccept(__ ->
                    log.info()
                            .attr("topic", topicName)
                            .attr("properties", properties)
                            .log("update properties success with properties"));
    }

    private void validatePartitionedTopicNotBeingDeleted(PartitionedTopicMetadata metadata) {
        if (metadata.deleted) {
            throw new RestException(Status.CONFLICT,
                    String.format("Partitioned topic %s is being deleted", topicName));
        }
    }

    private static void validateShadowSourcePropertyUpdate(Map<String, String> currentProperties,
                                                          Map<String, String> properties) {
        // Changing a source (or adding one to a regular topic) cannot migrate its existing ledgers and cursors.
        if (properties.containsKey(PROPERTY_SOURCE_TOPIC_KEY)
                && !Objects.equals(MapUtils.getString(currentProperties, PROPERTY_SOURCE_TOPIC_KEY),
                        properties.get(PROPERTY_SOURCE_TOPIC_KEY))) {
            throw new RestException(Status.PRECONDITION_FAILED,
                    "Property " + PROPERTY_SOURCE_TOPIC_KEY + " cannot be changed after topic creation");
        }
    }

    private CompletableFuture<Void> internalUpdateNonPartitionedTopicProperties(Map<String, String> properties) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        pulsar().getBrokerService().getTopicIfExists(topicName.toString())
            .thenAccept(opt -> {
                if (!opt.isPresent()) {
                    future.completeExceptionally(
                            new WebApplicationException(getTopicNotFoundErrorMessage(topicName.toString()),
                                    Status.NOT_FOUND));
                    return;
                }
                ManagedLedger managedLedger = ((PersistentTopic) opt.get()).getManagedLedger();
                validateShadowSourcePropertyUpdate(managedLedger.getProperties(), properties);
                managedLedger.asyncSetProperties(properties, new AsyncCallbacks.UpdatePropertiesCallback() {

                    @Override
                    public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                        if (managedLedger.getConfig().getProperties() == null) {
                            managedLedger.getConfig().setProperties(new HashMap<>());
                        }
                        managedLedger.getConfig().getProperties().putAll(properties);

                        future.complete(null);
                    }

                    @Override
                    public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                        future.completeExceptionally(exception);
                    }
                }, null);
            }).exceptionally(ex -> {
                future.completeExceptionally(ex);
                return null;
            });
        return future;
    }

    protected CompletableFuture<Void> internalRemovePropertiesAsync(boolean authoritative, String key) {
        return validateTopicOperationAsync(topicName, TopicOperation.DELETE_METADATA)
                .thenRun(() -> {
                    if (PROPERTY_SOURCE_TOPIC_KEY.equals(key)) {
                        throw new RestException(Status.PRECONDITION_FAILED,
                                "Property " + key + " cannot be removed");
                    }
                })
                .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> {
                    if (topicName.isPartitioned()) {
                        return internalRemoveNonPartitionedTopicProperties(key);
                    } else {
                        return pulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName, true)
                                .thenCompose(metadata -> {
                                    if (metadata.partitions == 0) {
                                        return internalRemoveNonPartitionedTopicProperties(key);
                                    }
                                    validatePartitionedTopicNotBeingDeleted(metadata);
                                    return namespaceResources()
                                            .getPartitionedTopicResources().updatePartitionedTopicAsync(topicName,
                                                    p -> {
                                                        validatePartitionedTopicNotBeingDeleted(p);
                                                        if (p.properties != null) {
                                                            p.properties.remove(key);
                                                        }
                                                        return p;
                                                    });
                                });
                    }
                }).thenAccept(__ ->
                        log.info()
                                .attr("topic", topicName)
                                .attr("key", key)
                                .log("remove properties success with key"));
    }

    private CompletableFuture<Void> internalRemoveNonPartitionedTopicProperties(String key) {
        CompletableFuture<Void> future = new CompletableFuture<>();
        pulsar().getBrokerService().getTopicIfExists(topicName.toString())
                .thenAccept(opt -> {
                    if (!opt.isPresent()) {
                        future.completeExceptionally(
                                new WebApplicationException(getTopicNotFoundErrorMessage(topicName.toString()),
                                        Status.NOT_FOUND));
                        return;
                    }
                    ManagedLedger managedLedger = ((PersistentTopic) opt.get()).getManagedLedger();
                    managedLedger.asyncDeleteProperty(key, new AsyncCallbacks.UpdatePropertiesCallback() {

                        @Override
                        public void updatePropertiesComplete(Map<String, String> properties, Object ctx) {
                            future.complete(null);
                        }

                        @Override
                        public void updatePropertiesFailed(ManagedLedgerException exception, Object ctx) {
                            future.completeExceptionally(exception);
                        }
                    }, null);
                }).exceptionally(ex -> {
                    future.completeExceptionally(ex);
                    return null;
                });
        return future;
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

    protected CompletableFuture<Void> internalCheckNonPartitionedTopicExists(TopicName topicName) {
        return pulsar().getNamespaceService().checkNonPartitionedTopicExists(topicName)
                .thenAccept(exist -> {
                    if (!exist) {
                        throw new RestException(Status.NOT_FOUND, getTopicNotFoundErrorMessage(topicName.toString()));
                    }
                });
    }

    protected void internalDeletePartitionedTopic(AsyncResponse asyncResponse,
                                                  boolean authoritative,
                                                  boolean force) {
        validateNamespaceOperationAsync(topicName.getNamespaceObject(), NamespaceOperation.DELETE_TOPIC)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> pulsar().getBrokerService()
                        .fetchPartitionedTopicMetadataAsync(topicName)
                        .thenCompose(partitionedMeta -> {
                            final int numPartitions = partitionedMeta.partitions;
                            if (numPartitions < 1) {
                                return pulsar().getNamespaceService().checkNonPartitionedTopicExists(topicName)
                                        .thenApply(exists -> {
                                    if (exists) {
                                        throw new RestException(Response.Status.CONFLICT,
                                                String.format("%s is a non-partitioned topic. Instead of calling"
                                                        + " delete-partitioned-topic please call delete.", topicName));
                                    } else {
                                        throw new RestException(Status.NOT_FOUND,
                                                String.format("Topic %s not found.", topicName));
                                    }
                                });
                            }
                            return internalRemovePartitionsAuthenticationPoliciesAsync()
                                    .thenCompose(unused -> internalRemovePartitionsTopicAsync(numPartitions, force));
                        })
                // Only tries to delete the znode for partitioned topic when all its partitions are successfully deleted
                ).thenCompose(ignore ->
                        pulsar().getBrokerService().deleteSchema(topicName).exceptionally(ex -> null)
                ).thenCompose(ignore ->
                        pulsar().getTopicPoliciesService().deleteTopicPoliciesAsync(topicName).exceptionally(ex -> null)
                ).thenCompose(__ -> getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                        .runWithMarkDeleteAsync(topicName, () -> namespaceResources()
                                .getPartitionedTopicResources().deletePartitionedTopicAsync(topicName)))
                .thenAccept(__ -> {
                    log.info()
                            .attr("topic", topicName)
                            .log("Deleted partitioned topic");
                    asyncResponse.resume(Response.noContent().build());
                }).exceptionally(ex -> {
                    Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                    if (realCause instanceof PreconditionFailedException) {
                        asyncResponse.resume(
                                new RestException(Status.PRECONDITION_FAILED, realCause.getMessage()));
                    } else if (realCause instanceof WebApplicationException){
                        asyncResponse.resume(realCause);
                    } else if (realCause instanceof MetadataStoreException.NotFoundException) {
                        log.warn().attr("namespace", topicName.getNamespaceObject())
                                .log("Namespace policies not found");
                        asyncResponse.resume(new RestException(
                                new RestException(Status.NOT_FOUND,
                                        getPartitionedTopicNotFoundErrorMessage(topicName.toString()))));
                    } else if (realCause instanceof PulsarAdminException) {
                        asyncResponse.resume(new RestException((PulsarAdminException) realCause));
                    } else if (realCause instanceof MetadataStoreException.BadVersionException) {
                        asyncResponse.resume(new RestException(
                                new RestException(Status.CONFLICT, "Concurrent modification")));
                    } else {
                        // If the exception is not redirect exception we need to log it.
                        if (!isRedirectException(ex)) {
                            log.error()
                                    .attr("topic", topicName)
                                    .exceptionMessage(realCause)
                                    .log("Fail to Delete partitioned topic");
                        }
                        asyncResponse.resume(new RestException(realCause));
                    }
                    return null;
                });
    }

    private CompletableFuture<Void> internalRemovePartitionsTopicAsync(int numPartitions, boolean force) {
        return pulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .runWithMarkDeleteAsync(topicName,
                    () -> internalRemovePartitionsTopicNoAutoCreationDisableAsync(numPartitions, force));
    }

    private CompletableFuture<Void> internalRemovePartitionsTopicNoAutoCreationDisableAsync(int numPartitions,
                                                                                            boolean force) {
        return FutureUtil.waitForAll(IntStream.range(0, numPartitions).mapToObj(i -> {
            TopicName topicNamePartition = topicName.getPartition(i);
            CompletableFuture<Void> future = new CompletableFuture<>();
            // Skip the admin call for persistent partitions that don't exist. Inactive-topic deletion deletes all
            // the partitions first and then calls this endpoint through the broker's own admin client, so each
            // per-partition admin call would queue behind the outer requests in the per-broker admin client
            // pool. With enough concurrent deletions, that pool is exhausted and every request times out.
            // See https://github.com/apache/pulsar/issues/24879
            // Non-persistent topics have no managed ledger to check, and their inactive-topic deletion doesn't
            // call this endpoint, so they always go through the admin client.
            CompletableFuture<Boolean> needAdminClientCall = topicName.isPersistent()
                    ? pulsar().getPulsarResources().getTopicResources().persistentTopicExists(topicNamePartition)
                    : CompletableFuture.completedFuture(true);
            needAdminClientCall.thenCompose(deleteThroughAdminClient -> {
                if (!deleteThroughAdminClient) {
                    log.debug()
                            .attr("partition", topicNamePartition)
                            .log("Partition not found, skipping its deletion");
                    return CompletableFuture.<Void>completedFuture(null);
                }
                try {
                    return pulsar().getAdminClient().topics().deleteAsync(topicNamePartition.toString(), force);
                } catch (PulsarServerException ex) {
                    return FutureUtil.<Void>failedFuture(ex);
                }
            }).whenComplete((r, ex) -> {
                if (ex != null) {
                    Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                    if (realCause instanceof NotFoundException) {
                        // The partition was deleted after the existence check, or the client never created it:
                        // ignore the 404. Any other failure fails the whole partitioned topic deletion.
                        log.debug()
                                .attr("partition", topicNamePartition)
                                .log("Partition not found");
                        future.complete(null);
                    } else {
                        log.error()
                                .attr("partition", topicNamePartition)
                                .exceptionMessage(realCause)
                                .log("Failed to delete partition");
                        future.completeExceptionally(realCause);
                    }
                } else {
                    future.complete(null);
                }
            });
            return future;
        }).collect(Collectors.toList()));
    }

    private CompletableFuture<Void> internalRemovePartitionsAuthenticationPoliciesAsync() {
        CompletableFuture<Void> future = new CompletableFuture<>();
        getAuthorizationService().removePermissionsAsync(topicName)
                .whenComplete((r, ex) -> {
                    if (ex != null){
                        Throwable realCause = FutureUtil.unwrapCompletionException(ex);
                        if (realCause instanceof MetadataStoreException.NotFoundException) {
                            log.warn()
                                    .attr("namespace", topicName.getNamespaceObject())
                                    .log("Namespace policies not found");
                            future.complete(null);
                        } else {
                            log.error()
                                    .attr("topic", topicName)
                                    .exception(ex)
                                    .log("Failed to delete authentication policies for partitioned topic");
                            future.completeExceptionally(realCause);
                        }
                    } else {
                        log.info()
                                .attr("topic", topicName)
                                .log("Successfully delete authentication policies for partitioned topic");
                        future.complete(null);
                    }
                });
        return future;
    }

    protected void internalUnloadTopic(AsyncResponse asyncResponse, boolean authoritative) {
        log.info().attr("topic", topicName).log("Unloading topic");
        validateTopicOperationAsync(topicName, TopicOperation.UNLOAD)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenAccept(__ -> {
           // If the topic name is a partition name, no need to get partition topic metadata again
           if (topicName.isPartitioned()) {
               if (isTransactionCoordinatorAssign(topicName)) {
                   internalUnloadTransactionCoordinatorAsync(asyncResponse, authoritative);
               } else {
                   internalUnloadNonPartitionedTopicAsync(asyncResponse, authoritative);
               }
           } else {
               getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                       .thenAccept(meta -> {
                           if (meta.partitions > 0) {
                               final List<CompletableFuture<Void>> futures = new ArrayList<>(meta.partitions);
                               for (int i = 0; i < meta.partitions; i++) {
                                   TopicName topicNamePartition = topicName.getPartition(i);
                                   try {
                                       futures.add(pulsar().getAdminClient().topics().unloadAsync(
                                               topicNamePartition.toString()));
                                   } catch (Exception e) {
                                       log.error()
                                               .attr("topic", topicNamePartition)
                                               .exception(e)
                                               .log("Failed to unload topic");
                                       asyncResponse.resume(new RestException(e));
                                       return;
                                   }
                               }

                               FutureUtil.waitForAll(futures).handle((result, exception) -> {
                                   if (exception != null) {
                                       Throwable th = exception.getCause();
                                       if (th instanceof NotFoundException) {
                                           asyncResponse.resume(new RestException(Status.NOT_FOUND, th.getMessage()));
                                       } else if (th instanceof WebApplicationException) {
                                           asyncResponse.resume(th);
                                       } else {
                                           log.error()
                                                   .attr("topic", topicName)
                                                   .exception(exception)
                                                   .log("Failed to unload topic");
                                           asyncResponse.resume(new RestException(exception));
                                       }
                                   } else {
                                       asyncResponse.resume(Response.noContent().build());
                                   }
                                   return null;
                               });
                           } else {
                               internalUnloadNonPartitionedTopicAsync(asyncResponse, authoritative);
                           }
                       }).exceptionally(ex -> {
                           // If the exception is not redirect exception we need to log it.
                           if (isNot307And4xxException(ex)) {
                               log.error()
                                       .attr("topic", topicName)
                                       .exception(ex)
                                       .log("Failed to get partitioned metadata while unloading topic");
                           }
                           resumeAsyncResponseExceptionally(asyncResponse, ex);
                           return null;
                       });
           }
       }).exceptionally(ex -> {
           // If the exception is not redirect exception we need to log it.
           if (isNot307And4xxException(ex)) {
               log.error()
                       .attr("topic", topicName)
                       .exception(ex)
                       .log("Failed to validate the global namespace ownership while unloading topic");
           }
           resumeAsyncResponseExceptionally(asyncResponse, ex);
           return null;
       });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<DelayedDeliveryPolicies> internalGetDelayedDeliveryPolicies(boolean applied,
                                                                                            boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, policies -> {
                if (policies.isDelayedDeliveryEnabledSet() && policies.isDelayedDeliveryTickTimeMillisSet()) {
                    DelayedDeliveryPolicies.Builder builder = DelayedDeliveryPolicies.builder()
                            .tickTime(policies.getDelayedDeliveryTickTimeMillis())
                            .active(policies.getDelayedDeliveryEnabled());
                    if (policies.isDelayedDeliveryMaxDelayInMillisSet()) {
                        builder.maxDeliveryDelayInMillis(policies.getDelayedDeliveryMaxDelayInMillis());
                    }
                    return builder.build();
                }
                return null;
            })
            .thenApply(op -> {
                DelayedDeliveryPolicies delayedDeliveryPolicies = op.orElse(null);
                if (delayedDeliveryPolicies == null && applied) {
                    delayedDeliveryPolicies = getNamespacePolicies(namespaceName).delayed_delivery_policies;
                    if (delayedDeliveryPolicies == null) {
                        delayedDeliveryPolicies = DelayedDeliveryPolicies.builder()
                                .tickTime(pulsar().getConfiguration().getDelayedDeliveryTickTimeMillis())
                                .active(pulsar().getConfiguration().isDelayedDeliveryEnabled())
                                .maxDeliveryDelayInMillis(
                                        pulsar().getConfiguration().getDelayedDeliveryMaxDelayInMillis())
                                .build();
                    }
                }
                return delayedDeliveryPolicies;
            });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<OffloadPoliciesImpl> internalGetOffloadPolicies(boolean applied, boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, TopicPolicies::getOffloadPolicies)
            .thenApply(op -> {
                OffloadPoliciesImpl offloadPolicies = op.orElse(null);
                if (applied) {
                    Policies policies = getNamespacePolicies(namespaceName);
                    OffloadPoliciesImpl namespacePolicy = (OffloadPoliciesImpl) policies.offload_policies;
                    namespacePolicy = OffloadPoliciesImpl.oldPoliciesCompatible(namespacePolicy, policies);
                    offloadPolicies = OffloadPoliciesImpl.mergeConfiguration(offloadPolicies
                            , namespacePolicy, pulsar().getConfiguration().getProperties());
                }
                return offloadPolicies;
            });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Void> internalSetOffloadPolicies(OffloadPoliciesImpl offloadPoliciesToSet,
                                                                 boolean isGlobal) {
        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, offloadPoliciesToSet == null, policies -> {
                    policies.setOffloadPolicies(offloadPoliciesToSet);
                });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<InactiveTopicPolicies> internalGetInactiveTopicPolicies
            (boolean applied, boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, TopicPolicies::getInactiveTopicPolicies)
            .thenApply(op -> op
                .orElseGet(() -> {
                    if (applied) {
                        InactiveTopicPolicies policies = getNamespacePolicies(namespaceName).inactive_topic_policies;
                        return policies == null ? new InactiveTopicPolicies(
                                config().getBrokerDeleteInactiveTopicsMode(),
                                config().getBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(),
                                config().isBrokerDeleteInactiveTopicsEnabled()) : policies;
                    }
                    return null;
                }));
    }

    protected CompletableFuture<Void> internalSetInactiveTopicPolicies
            (InactiveTopicPolicies inactiveTopicPoliciesToSet, boolean isGlobal) {
        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, inactiveTopicPoliciesToSet == null, policies -> {
                    policies.setInactiveTopicPolicies(inactiveTopicPoliciesToSet);
                });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Integer> internalGetMaxUnackedMessagesOnSubscription(boolean applied,
                                                                                     boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal,
                TopicPolicies::getMaxUnackedMessagesOnSubscription)
            .thenApply(op -> op
                .orElseGet(() -> {
                    if (applied) {
                        Integer maxUnackedNum = getNamespacePolicies(namespaceName)
                                .max_unacked_messages_per_subscription;
                        return maxUnackedNum == null ? config().getMaxUnackedMessagesPerSubscription() : maxUnackedNum;
                    }
                    return null;
                }));
    }

    protected CompletableFuture<Void> internalSetMaxUnackedMessagesOnSubscription(Integer maxUnackedNumToSet,
                                                                                  boolean isGlobal) {
        if (maxUnackedNumToSet != null && maxUnackedNumToSet < 0) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "maxUnackedNum must be 0 or more"));
        }

        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, maxUnackedNumToSet == null, policies -> {
                    policies.setMaxUnackedMessagesOnSubscription(maxUnackedNumToSet);
                });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Integer> internalGetMaxUnackedMessagesOnConsumer(boolean applied, boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal,
                TopicPolicies::getMaxUnackedMessagesOnConsumer)
            .thenApply(op -> op
                .orElseGet(() -> {
                    if (applied) {
                        Integer maxUnacked = getNamespacePolicies(namespaceName).max_unacked_messages_per_consumer;
                        return maxUnacked == null ? config().getMaxUnackedMessagesPerConsumer() : maxUnacked;
                    }
                    return null;
                }));
    }

    protected CompletableFuture<Void> internalSetMaxUnackedMessagesOnConsumer(Integer maxUnackedNumToSet,
                                                                              boolean isGlobal) {
        if (maxUnackedNumToSet != null && maxUnackedNumToSet < 0) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "maxUnackedNum must be 0 or more"));
        }

        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, maxUnackedNumToSet == null, policies -> {
                    policies.setMaxUnackedMessagesOnConsumer(maxUnackedNumToSet);
                });
    }

    protected CompletableFuture<Void> internalSetDeduplicationSnapshotInterval(Integer intervalToSet,
                                                                               boolean isGlobal) {
        if (intervalToSet != null && intervalToSet < 0) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "interval must be 0 or more"));
        }
        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, intervalToSet == null, policies -> {
                    policies.setDeduplicationSnapshotIntervalSeconds(intervalToSet);
                });
    }

    private void internalUnloadNonPartitionedTopicAsync(AsyncResponse asyncResponse, boolean authoritative) {
        validateTopicOwnershipAsync(topicName, authoritative)
                        .thenCompose(__ -> getTopicReferenceAsync(topicName))
                        .thenCompose(topic -> topic.close(false))
                        .thenRun(() -> {
                            log.info()
                                    .attr("topic", topicName)
                                    .log("Successfully unloaded topic");
                            asyncResponse.resume(Response.noContent().build());
                        })
                .exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .exceptionMessage(ex)
                                .log("Failed to unload topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    private void internalUnloadTransactionCoordinatorAsync(AsyncResponse asyncResponse, boolean authoritative) {
        validateTopicOwnershipAsync(topicName, authoritative)
                .thenCompose(v -> pulsar()
                        .getTransactionMetadataStoreService()
                        .removeTransactionMetadataStore(
                                TransactionCoordinatorID.get(topicName.getPartitionIndex())))
                .thenRun(() -> {
                    log.info()
                            .attr("tc", topicName.getPartitionIndex())
                            .log("Successfully unloaded tc");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("tc", topicName.getPartitionIndex())
                                .exceptionMessage(ex)
                                .log("Failed to unload tc");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    protected CompletableFuture<Void> internalDeleteTopicAsync(boolean authoritative, boolean force) {
        return validateNamespaceOperationAsync(topicName.getNamespaceObject(), NamespaceOperation.DELETE_TOPIC)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> pulsar().getBrokerService().deleteTopic(topicName.toString(), force));
    }

    /**
     * There has a known bug will make Pulsar misidentifies "tp-partition-0-DLQ-partition-0" as "tp-partition-0-DLQ".
     * You can see the details from PR https://github.com/apache/pulsar/pull/19841.
     * This method is a quick fix and will be removed in master branch after #19841 and PIP 263 are done.
     */
    private boolean isUnexpectedTopicName(PartitionedTopicMetadata topicMetadata) {
        if (!topicName.toString().contains(PARTITIONED_TOPIC_SUFFIX)){
            return false;
        }
        if (topicMetadata.partitions <= 0){
            return false;
        }
        return topicName.getPartition(0).toString().equals(topicName.toString());
    }

    protected void internalGetSubscriptions(AsyncResponse asyncResponse, boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.GET_SUBSCRIPTIONS)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenAccept(__ -> {
            // If the topic name is a partition name, no need to get partition topic metadata again
            if (topicName.isPartitioned()) {
                internalGetSubscriptionsForNonPartitionedTopic(asyncResponse);
            } else {
                getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                        .thenAccept(partitionMetadata -> {
                    if (partitionMetadata.partitions > 0 && !isUnexpectedTopicName(partitionMetadata)) {
                        try {
                            final Set<String> subscriptions =
                                    Collections.newSetFromMap(
                                            new ConcurrentHashMap<>(partitionMetadata.partitions));
                            final List<CompletableFuture<Object>> subscriptionFutures = new ArrayList<>();
                            if (topicName.getDomain() == TopicDomain.persistent) {
                                final Map<Integer, CompletableFuture<Boolean>> existsFutures =
                                        new ConcurrentHashMap<>(partitionMetadata.partitions);
                                for (int i = 0; i < partitionMetadata.partitions; i++) {
                                    existsFutures.put(i,
                                            topicResources().persistentTopicExists(topicName.getPartition(i)));
                                }
                                FutureUtil.waitForAll(new ArrayList<>(existsFutures.values()))
                                        .thenApply(unused2 ->
                                        existsFutures.entrySet().stream().filter(e -> e.getValue().join())
                                                .map(item -> topicName.getPartition(item.getKey()).toString())
                                                .collect(Collectors.toList())
                                ).thenAccept(topics -> {
                                        log.debug().attr("activeTopics", topics).log("Active topics");
                                                                        topics.forEach(topic -> {
                                        try {
                                            CompletableFuture<List<String>> subscriptionsAsync = pulsar()
                                                    .getAdminClient()
                                                    .topics().getSubscriptionsAsync(topic);
                                            subscriptionFutures.add(subscriptionsAsync
                                                    .thenApply(subscriptions::addAll));
                                        } catch (PulsarServerException e) {
                                            throw new RestException(e);
                                        }
                                    });
                                }).thenAccept(unused3 -> resumeAsyncResponse(asyncResponse,
                                                subscriptions, subscriptionFutures))
                                .exceptionally(ex -> {
                                    // If the exception is not redirect exception we need to log it.
                                    if (isNot307And4xxException(ex)) {
                                        log.error()
                                                .attr("topic", topicName)
                                                .exception(ex)
                                                .log("Failed to get list of subscriptions");
                                    }
                                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                                    return null;
                                });
                            } else {
                                for (int i = 0; i < partitionMetadata.partitions; i++) {
                                    CompletableFuture<List<String>> subscriptionsAsync = pulsar()
                                            .getAdminClient().topics()
                                            .getSubscriptionsAsync(topicName.getPartition(i).toString());
                                    subscriptionFutures.add(subscriptionsAsync
                                            .thenApply(subscriptions::addAll));
                                }
                                resumeAsyncResponse(asyncResponse, subscriptions, subscriptionFutures);
                            }
                        } catch (Exception e) {
                            log.error()
                                    .attr("topic", topicName)
                                    .exception(e)
                                    .log("Failed to get list of subscriptions");
                            asyncResponse.resume(e);
                        }
                    } else {
                        internalGetSubscriptionsForNonPartitionedTopic(asyncResponse);
                    }
                }).exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to get partitioned topic metadata while get subscriptions for topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
            }
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to validate the global namespace/topic ownership while get subscriptions for"
                                + " topic");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    private void resumeAsyncResponse(AsyncResponse asyncResponse, Set<String> subscriptions,
                                     List<CompletableFuture<Object>> subscriptionFutures) {
        FutureUtil.waitForAll(subscriptionFutures).whenComplete((r, ex) -> {
            if (ex != null) {
                log.warn()
                        .attr("topic", topicName)
                        .exceptionMessage(ex)
                        .log("Failed to get list of subscriptions");
                if (ex instanceof PulsarAdminException) {
                    PulsarAdminException pae = (PulsarAdminException) ex;
                    if (pae.getStatusCode() == Status.NOT_FOUND.getStatusCode()) {
                        asyncResponse.resume(new RestException(Status.NOT_FOUND,
                                "Internal topics have not been generated yet"));
                        return;
                    } else {
                        asyncResponse.resume(new RestException(pae));
                        return;
                    }
                } else {
                    asyncResponse.resume(new RestException(ex));
                    return;
                }
            } else {
                asyncResponse.resume(subscriptions);
            }
        });
    }

    private void internalGetSubscriptionsForNonPartitionedTopic(AsyncResponse asyncResponse) {
        getTopicReferenceAsync(topicName)
                .thenAccept(topic -> asyncResponse.resume(topic.getSubscriptions().keySet()))
                .exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to get list of subscriptions");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    protected CompletableFuture<? extends TopicStats> internalGetStatsAsync(boolean authoritative,
                                                                            GetStatsOptions getStatsOptions) {
        return validateTopicOperationAsync(topicName, TopicOperation.GET_STATS)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(__ -> getTopicReferenceAsync(topicName))
        .thenCompose(topic -> topic.asyncGetStats(getStatsOptions));
    }

    protected CompletableFuture<PersistentTopicInternalStats> internalGetInternalStatsAsync(boolean authoritative,
                                                                                            boolean metadata) {
        return validateTopicOperationAsync(topicName, TopicOperation.GET_STATS)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(__ -> {
            if (metadata) {
                return validateTopicOperationAsync(topicName, TopicOperation.GET_METADATA);
            }
            return CompletableFuture.completedFuture(null);
        })
        .thenCompose(__ -> getTopicReferenceAsync(topicName))
        .thenCompose(topic -> topic.getInternalStats(metadata));
    }

    protected CompletableFuture<CursorStats> internalGetSubscriptionCursorInternalStats(
            boolean authoritative, String subName, boolean includeIndividualDeletedMessages, boolean localOnly) {
        var topicLookup = validateSubscriptionCursorStatsRequest(subName, localOnly)
                .thenCompose(__ -> {
                    if (topicName.isPartitioned()) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return pulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName)
                            .thenAccept(metadata -> {
                                if (metadata.partitions > 0) {
                                    throw new RestException(Status.PRECONDITION_FAILED,
                                            "Specify a physical partition or use partitioned-internalStats");
                                }
                            });
                })
                .thenCompose(__ -> validateSubscriptionCursorTopicExists())
                .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> pulsar().getBrokerService().getTopicIfExists(topicName.toString()));
        return readCursorStatsDependency(topicLookup).thenApply(topic -> {
            if (topic.isEmpty()) {
                throw new RestException(Status.NOT_FOUND, getTopicNotFoundErrorMessage(topicName.toString()));
            }
            CursorStats stats;
            try {
                stats = ((PersistentTopic) topic.get()).getSubscriptionCursorInternalStats(
                        subName, includeIndividualDeletedMessages);
            } catch (CursorStatsSummaryUnsupportedException e) {
                throw new RestException(Status.PRECONDITION_FAILED,
                        "The storage cursor cannot omit individually deleted message ranges. Retry with "
                                + INCLUDE_RANGES_OPTION);
            }
            if (stats == null) {
                throw new RestException(Status.NOT_FOUND, "Subscription not found");
            }
            return stats;
        });
    }

    private CompletableFuture<Void> validateSubscriptionCursorTopicExists() {
        if (pulsar().getBrokerService().getTopicReference(topicName.toString()).isPresent()) {
            return CompletableFuture.completedFuture(null);
        }
        // A normal ownership lookup may acquire an unowned bundle. Do not do that for a missing topic.
        return pulsar().getNamespaceService().checkNonPartitionedTopicExists(topicName)
                .thenAccept(exists -> {
                    if (!exists) {
                        throw new RestException(Status.NOT_FOUND, getTopicNotFoundErrorMessage(topicName.toString()));
                    }
                });
    }

    protected CompletableFuture<PartitionedSubscriptionCursorInternalStats>
            internalGetPartitionedSubscriptionCursorInternalStats(String subName,
                                                                  boolean includeIndividualDeletedMessages) {
        var metadataLookup = validateSubscriptionCursorStatsRequest(subName, false)
                .thenCompose(__ -> {
                    if (topicName.isPartitioned()) {
                        throw new RestException(Status.PRECONDITION_FAILED, "Specify a partitioned base topic");
                    }
                    // The caller was already authorized for GET_STATS. Only read the partition metadata here.
                    return pulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName);
                });
        return readCursorStatsDependency(metadataLookup).thenCompose(metadata -> {
            if (metadata.partitions == 0) {
                return readCursorStatsDependency(
                        pulsar().getNamespaceService().checkNonPartitionedTopicExists(topicName))
                        .thenApply(exists -> {
                            if (exists) {
                                throw new RestException(Status.PRECONDITION_FAILED,
                                        "Specify a partitioned base topic");
                            }
                            throw new RestException(Status.NOT_FOUND, "Partitioned topic metadata not found");
                        });
            }
            if (metadata.deleted) {
                throw new RestException(Status.NOT_FOUND, "Partitioned topic metadata not found");
            }
            var snapshot = new PartitionedTopicMetadata(metadata.partitions);
            // Bound the diagnostic by one metadata operation's timeout. A cold partition can finish loading
            // after the response and be available on the next request.
            Duration timeout = Duration.ofSeconds(
                    Math.max(1, config().getMetadataStoreOperationTimeoutSeconds()));
            return PartitionedSubscriptionCursorStats.collect(topicName, snapshot, includeIndividualDeletedMessages,
                    deadline -> pulsar().getAdminClientAsync(deadline).exceptionally(error -> {
                        throw new RestException(Status.SERVICE_UNAVAILABLE, "Broker admin client unavailable");
                    }).thenApply(admin -> {
                        TopicsImpl topics = (TopicsImpl) admin.topics();
                        return (partition, result) -> topics.getLocalSubscriptionCursorInternalStatsAsync(
                                partition, subName, includeIndividualDeletedMessages, result);
                    }), pulsar().getExecutor(), timeout);
        });
    }

    private CompletableFuture<Void> validateSubscriptionCursorStatsRequest(String subName, boolean localOnly) {
        var authorized = FutureUtil.supplySafely(
                () -> validateTopicOperationAsync(topicName, TopicOperation.GET_STATS, subName));
        return authorized.thenCompose(__ -> {
            if (!localOnly) {
                return validateGlobalNamespaceOwnershipAsync(namespaceName);
            }
            // The coordinator already routed the base request. Only follow partition redirects within this cluster.
            return checkLocalOrGetPeerReplicationCluster(pulsar(), namespaceName).thenAccept(peerCluster -> {
                if (peerCluster != null) {
                    throw new RestException(Status.SERVICE_UNAVAILABLE,
                            "Partition is no longer served by this cluster");
                }
            });
        });
    }

    private <T> CompletableFuture<T> readCursorStatsDependency(CompletableFuture<T> dependency) {
        return dependency.exceptionally(error -> {
            Throwable cause = FutureUtil.unwrapCompletionException(error);
            if (cause instanceof WebApplicationException webException
                    && webException.getResponse().getStatus() < 500) {
                throw webException;
            }
            LOG.warn().attr("topic", topicName).exception(cause).log("Failed to read subscription cursor stats");
            throw new RestException(Status.SERVICE_UNAVAILABLE,
                    "Topic authorization, metadata or ownership is unavailable");
        });
    }

    protected void internalGetManagedLedgerInfo(AsyncResponse asyncResponse, boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.GET_STATS)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenAccept(__ -> {
            // If the topic name is a partition name, no need to get partition topic metadata again
            if (topicName.isPartitioned()) {
                internalGetManagedLedgerInfoForNonPartitionedTopic(asyncResponse);
            } else {
                getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                        .thenAccept(partitionMetadata -> {
                    if (partitionMetadata.partitions > 0) {
                        final List<CompletableFuture<Pair<String, ManagedLedgerInfo>>> futures =
                                new ArrayList<>(partitionMetadata.partitions);
                        for (int i = 0; i < partitionMetadata.partitions; i++) {
                            TopicName topicNamePartition = topicName.getPartition(i);
                            try {
                                final ObjectReader managedLedgerInfoReader = objectReader()
                                        .forType(TopicInternalInfo.class);
                                futures.add(pulsar().getAdminClient().topics()
                                        .getInternalInfoAsync(topicNamePartition.toString())
                                        .thenApply((response) -> {
                                            try {
                                                return Pair.of(topicNamePartition.toString(), managedLedgerInfoReader
                                                        .readValue(response));
                                            } catch (JsonProcessingException e) {
                                                throw new UncheckedIOException(e);
                                            }
                                        }));
                            } catch (PulsarServerException e) {
                                log.error()
                                        .attr("topic", topicNamePartition)
                                        .exception(e)
                                        .log("Failed to get admin client while get managed info");
                                throw new RestException(e);
                            }
                        }
                        FutureUtil.waitForAll(futures).whenComplete((result, exception) -> {
                            if (exception != null) {
                                Throwable t = exception.getCause();
                                if (t instanceof NotFoundException notFound) {
                                    asyncResponse.resume(new RestException(notFound));
                                } else {
                                    log.error()
                                            .attr("topic", topicName)
                                            .exception(t)
                                            .log("Failed to get managed info");
                                    asyncResponse.resume(new RestException(t));
                                }
                            } else {
                                PartitionedManagedLedgerInfo partitionedManagedLedgerInfo =
                                        new PartitionedManagedLedgerInfo();
                                for (CompletableFuture<Pair<String, ManagedLedgerInfo>> infoFuture : futures) {
                                    Pair<String, ManagedLedgerInfo> info = infoFuture.getNow(null);
                                    partitionedManagedLedgerInfo.partitions.put(info.getKey(), info.getValue());
                                }
                                asyncResponse.resume((StreamingOutput) output -> {
                                    objectWriter().writeValue(output, partitionedManagedLedgerInfo);
                                });
                            }
                        });
                    } else {
                        internalGetManagedLedgerInfoForNonPartitionedTopic(asyncResponse);
                    }
                }).exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to get partitioned metadata while getting managed info");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
            }
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to validate the global namespace ownership while getting managed info");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected void internalGetManagedLedgerInfoForNonPartitionedTopic(AsyncResponse asyncResponse) {
        validateTopicOperationAsync(topicName, TopicOperation.GET_STATS)
                .thenAccept(__ -> {
                    String managedLedger = topicName.getPersistenceNamingEncoding();
                    pulsar().getBrokerService().getManagedLedgerFactoryForTopic(topicName)
                            .thenAccept(managedLedgerFactory -> {
                                managedLedgerFactory.asyncGetManagedLedgerInfo(managedLedger,
                                        new ManagedLedgerInfoCallback() {
                                            @Override
                                            public void getInfoComplete(ManagedLedgerInfo info, Object ctx) {
                                                getSchemaLedgerIdsAsync().thenAccept(schemaLedgers -> {
                                                    TopicInternalInfo internalInfo =
                                                            new TopicInternalInfo(info, schemaLedgers);
                                                    asyncResponse.resume((StreamingOutput) output -> {
                                                        objectWriter().writeValue(output, internalInfo);
                                                    });
                                                });
                                            }

                                            @Override
                                            public void getInfoFailed(ManagedLedgerException exception, Object ctx) {
                                                if (!(exception instanceof MetadataNotFoundException)) {
                                                    asyncResponse.resume(exception);
                                                    return;
                                                }
                                                // Metadata-not-found can mean the topic has no managed ledger, or that
                                                // an existing topic's metadata changed while its info was being read
                                                // (for example a cursor was deleted). Check the ledger still exists.
                                                managedLedgerFactory.asyncExists(managedLedger)
                                                        .whenComplete((exists, error) -> {
                                                            if (error == null && !exists) {
                                                                asyncResponse.resume(new RestException(
                                                                        Status.NOT_FOUND, getTopicNotFoundErrorMessage(
                                                                                topicName.toString())));
                                                            } else {
                                                                asyncResponse.resume(exception);
                                                            }
                                                        });
                                            }
                                        }, null);
                            })
                            .exceptionally(ex -> {
                                resumeAsyncResponseExceptionally(asyncResponse, ex);
                                return null;
                            });
                }).exceptionally(ex -> {
                    log.error()
                            .attr("topic", topicName)
                            .exception(ex)
                            .log("Failed to get managed info");
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });

    }

    /**
     * Reads the schema ledger ids from the schema locator, without loading the topic. Completes with null, rather
     * than failing, when the schema storage is not BookKeeper based or the locator can't be read, so the managed
     * ledger info is still returned.
     */
    private CompletableFuture<List<Long>> getSchemaLedgerIdsAsync() {
        if (!(pulsar().getSchemaStorage() instanceof BookkeeperSchemaStorage schemaStorage)) {
            return CompletableFuture.completedFuture(null);
        }
        return schemaStorage.getStoreLedgerIdsBySchemaId(topicName.getSchemaName())
                .exceptionally(ex -> {
                    log.warn()
                            .attr("topic", topicName)
                            .exception(ex)
                            .log("Failed to get the schema ledgers");
                    return null;
                });
    }

    protected void internalGetPartitionedStats(AsyncResponse asyncResponse, boolean authoritative, boolean perPartition,
                                               GetStatsOptions getStatsOptions) {
        validateTopicOperationAsync(topicName, TopicOperation.GET_STATS)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> getPartitionedTopicMetadataAsync(topicName,
                authoritative, false)).thenCompose(partitionMetadata -> {
            if (partitionMetadata.partitions == 0) {
                return FutureUtil.failedFuture(new RestException(Status.NOT_FOUND,
                        getPartitionedTopicNotFoundErrorMessage(topicName.toString())));
            }
            PartitionedTopicStatsImpl stats = new PartitionedTopicStatsImpl(partitionMetadata);
            List<CompletableFuture<TopicStats>> topicStatsFutureList = new ArrayList<>(partitionMetadata.partitions);
            org.apache.pulsar.client.admin.GetStatsOptions statsOptions =
                    new org.apache.pulsar.client.admin.GetStatsOptions(
                            getStatsOptions.isGetPreciseBacklog(),
                            getStatsOptions.isSubscriptionBacklogSize(),
                            getStatsOptions.isGetEarliestTimeInBacklog(),
                            getStatsOptions.isExcludePublishers(),
                            getStatsOptions.isExcludeConsumers()
                    );
            for (int i = 0; i < partitionMetadata.partitions; i++) {
                TopicName partition = topicName.getPartition(i);
                topicStatsFutureList.add(
                    pulsar().getNamespaceService()
                        .isServiceUnitOwnedAsync(partition)
                        .thenCompose(owned -> {
                            if (owned) {
                                // Not getTopicReferenceAsync: to explain why a partition is missing, it lists the
                                // topics of the namespace, which the caller may not be allowed to do.
                                return pulsar().getBrokerService().getTopicIfExists(partition.toString())
                                        .thenCompose(topic -> topic
                                                .map(CompletableFuture::completedFuture)
                                                .orElseGet(() -> FutureUtil.failedFuture(
                                                        new RestException(Status.NOT_FOUND,
                                                                getTopicNotFoundErrorMessage(partition.toString())))))
                                        .thenCompose(ref -> ref.asyncGetStats(getStatsOptions))
                                        .thenApply(s -> (TopicStats) s);
                            } else {
                                try {
                                    return pulsar().getAdminClient().topics().getStatsAsync(
                                        partition.toString(), statsOptions);
                                } catch (PulsarServerException e) {
                                    return FutureUtil.failedFuture(e);
                                }
                            }
                        })
                );
            }

            return FutureUtil.waitForAll(topicStatsFutureList).handle((result, exception) -> {
                Optional<Throwable> failure = getFailureOfAllPartitionStats(topicStatsFutureList);
                if (failure.isPresent()) {
                    throw FutureUtil.wrapToCompletionException(failure.get());
                }
                CompletableFuture<TopicStats> statFuture = null;
                for (int i = 0; i < topicStatsFutureList.size(); i++) {
                    statFuture = topicStatsFutureList.get(i);
                    if (statFuture.isDone() && !statFuture.isCompletedExceptionally()) {
                        try {
                            stats.add(statFuture.get());
                            if (perPartition) {
                                stats.getPartitions().put(topicName.getPartition(i).toString(), statFuture.get());
                            }
                        } catch (Exception e) {
                            throw new RestException(e);
                        }
                    }
                }
                return stats;
            }).thenCompose(aggregatedStats -> {
                if (perPartition && aggregatedStats.partitions.isEmpty()) {
                    return namespaceResources().getPartitionedTopicResources()
                            .partitionedTopicExistsAsync(topicName)
                            .thenApply(exists -> {
                                if (!exists) {
                                    throw new RestException(Status.NOT_FOUND,
                                            "Internal topics have not been generated yet");
                                }
                                aggregatedStats.partitions.put(topicName.toString(), new TopicStatsImpl());
                                return aggregatedStats;
                            });
                }
                return CompletableFuture.completedFuture(aggregatedStats);
            });
        }).thenAccept(asyncResponse::resume).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to get partitioned internal stats for");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    /**
     * Finds the failure to answer with when no partition returned its stats. A 404 only means that the partition has
     * not been created yet, so it is not such a failure.
     *
     * @param partitionStats the completed requests for the stats of every partition
     * @return the first failure other than a 404, or empty if a partition returned its stats or all answered 404
     */
    protected static Optional<Throwable> getFailureOfAllPartitionStats(
            List<CompletableFuture<TopicStats>> partitionStats) {
        if (partitionStats.stream().anyMatch(stats -> !stats.isCompletedExceptionally())) {
            return Optional.empty();
        }
        // A partition owned by this broker fails with a RestException, any other one with a PulsarAdminException.
        return partitionStats.stream()
                .flatMap(stats -> FutureUtil.getException(stats).stream())
                .filter(ex -> !isNotFoundException(ex) && !(ex instanceof NotFoundException))
                .findFirst();
    }

    protected void internalGetPartitionedStatsInternal(AsyncResponse asyncResponse, boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.GET_STATS)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> getPartitionedTopicMetadataAsync(topicName, authoritative, false))
        .thenAccept(partitionMetadata -> {
            if (partitionMetadata.partitions == 0) {
                asyncResponse.resume(new RestException(Status.NOT_FOUND,
                        getPartitionedTopicNotFoundErrorMessage(topicName.toString())));
                return;
            }

            PartitionedTopicInternalStats stats = new PartitionedTopicInternalStats(partitionMetadata);

            List<CompletableFuture<PersistentTopicInternalStats>> topicStatsFutureList = new ArrayList<>();
            for (int i = 0; i < partitionMetadata.partitions; i++) {
                try {
                    topicStatsFutureList.add(pulsar().getAdminClient().topics()
                            .getInternalStatsAsync((topicName.getPartition(i).toString()), false));
                } catch (PulsarServerException e) {
                    asyncResponse.resume(new RestException(e));
                    return;
                }
            }

            FutureUtil.waitForAll(topicStatsFutureList).handle((result, exception) -> {
                CompletableFuture<PersistentTopicInternalStats> statFuture = null;
                Throwable failure = null;
                for (int i = 0; i < topicStatsFutureList.size(); i++) {
                    statFuture = topicStatsFutureList.get(i);
                    if (statFuture.isDone() && !statFuture.isCompletedExceptionally()) {
                        try {
                            stats.partitions.put(topicName.getPartition(i).toString(), statFuture.get());
                        } catch (Exception e) {
                            asyncResponse.resume(new RestException(e));
                            return null;
                        }
                    } else if (failure == null) {
                        // A 404 only means that the partition has not been created yet.
                        failure = FutureUtil.getException(statFuture)
                                .filter(ex -> !(ex instanceof NotFoundException))
                                .orElse(null);
                    }
                }
                if (!stats.partitions.isEmpty()) {
                    asyncResponse.resume(stats);
                } else if (failure == null) {
                    asyncResponse.resume(new RestException(Status.NOT_FOUND,
                            "Internal topics have not been generated yet"));
                } else {
                    log.error()
                            .attr("topic", topicName)
                            .exception(failure)
                            .log("Failed to get partitioned internal stats");
                    resumeAsyncResponseExceptionally(asyncResponse, failure);
                }
                return null;
            });
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to get partitioned internal stats for");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected CompletableFuture<Void> internalDeleteSubscriptionAsync(String subName,
                                                                      boolean authoritative,
                                                                      boolean force) {
        return validateTopicOperationAsync(topicName, TopicOperation.UNSUBSCRIBE, subName)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> {
            if (topicName.isPartitioned()) {
                return internalDeleteSubscriptionForNonPartitionedTopicAsync(subName, authoritative, force);
            } else {
                return getPartitionedTopicMetadataAsync(topicName,
                        authoritative, false).thenCompose(partitionMetadata -> {
                    if (partitionMetadata.partitions > 0) {
                        final List<CompletableFuture<Void>> futures = new ArrayList<>();
                        PulsarAdmin adminClient;
                        try {
                            adminClient = pulsar().getAdminClient();
                        } catch (PulsarServerException e) {
                            return CompletableFuture.failedFuture(e);
                        }
                        for (int i = 0; i < partitionMetadata.partitions; i++) {
                            TopicName topicNamePartition = topicName.getPartition(i);
                            futures.add(adminClient.topics()
                                    .deleteSubscriptionAsync(topicNamePartition.toString(), subName, force));
                        }

                        return FutureUtil.waitForAll(futures).handle((result, exception) -> {
                            if (exception != null) {
                                // A 404 only tells that one partition doesn't have the subscription. It must not hide
                                // the failure of another partition, which can still have it.
                                Throwable t = futures.stream()
                                        .flatMap(future -> FutureUtil.getException(future).stream())
                                        .map(FutureUtil::unwrapCompletionException)
                                        .filter(e -> !(e instanceof NotFoundException))
                                        .findFirst()
                                        .orElseGet(() -> FutureUtil.unwrapCompletionException(exception));
                                if (t instanceof NotFoundException) {
                                    throw new RestException(Status.NOT_FOUND,
                                            "Subscription not found");
                                } else if (t instanceof PreconditionFailedException) {
                                    // The answer always carries the busy reason, whatever the partition rejected the
                                    // delete for, as it did before this logging was introduced. The busy one is
                                    // recognized from the reason the partition answered with, before that reason is
                                    // replaced, and carried as the cause so that the REST layer can report it at
                                    // DEBUG while any other 412 is still reported as an error. No log is produced
                                    // here: the subscription logs the rejection once, where it is raised.
                                    if (SUBSCRIPTION_BUSY_MESSAGE.equals(t.getMessage())) {
                                        throw new RestException(Status.PRECONDITION_FAILED,
                                                new SubscriptionBusyException(t.getMessage()));
                                    }
                                    throw new RestException(Status.PRECONDITION_FAILED,
                                            SUBSCRIPTION_BUSY_MESSAGE);
                                } else {
                                    throw new RestException(t);
                                }
                            }
                            return null;
                        });
                    }
                    return internalDeleteSubscriptionForNonPartitionedTopicAsync(subName, authoritative, force);
                });
            }
        });
    }

    // Note: this method expects the caller to check authorization
    private CompletableFuture<Void> internalDeleteSubscriptionForNonPartitionedTopicAsync(String subName,
                                                                                          boolean authoritative,
                                                                                          boolean force) {
        return validateTopicOwnershipAsync(topicName, authoritative)
                .thenCompose(__ -> getTopicReferenceAsync(topicName))
                .thenCompose((topic) -> {
                    Subscription sub = topic.getSubscription(subName);
                    if (sub == null) {
                        throw new RestException(Status.NOT_FOUND,
                                getSubNotFoundErrorMessage(topicName.toString(), subName));
                    }
                    return force ? sub.deleteForcefully() : sub.delete();
                });
    }

    private void internalAnalyzeSubscriptionBacklogForNonPartitionedTopic(AsyncResponse asyncResponse,
                                                                          String subName,
                                                                          Optional<Position> position,
                                                                          boolean authoritative) {
        validateTopicOwnershipAsync(topicName, authoritative)
                .thenCompose(__ -> validateTopicOperationAsync(topicName, TopicOperation.CONSUME, subName))
                .thenCompose(__ -> getTopicReferenceAsync(topicName))
                .thenCompose(topic -> {
                            Subscription sub = topic.getSubscription(subName);
                            if (sub == null) {
                                throw new RestException(Status.NOT_FOUND,
                                        getSubNotFoundErrorMessage(topicName.toString(), subName));
                            }
                            return sub.analyzeBacklog(position);
                        })
                .thenAccept((AnalyzeBacklogResult rawResult) -> {

                        AnalyzeSubscriptionBacklogResult result = new AnalyzeSubscriptionBacklogResult();

                        if (rawResult.getFirstPosition() != null) {
                            result.setFirstMessageId(
                                    rawResult.getFirstPosition().getLedgerId()
                                    + ":"
                                    + rawResult.getFirstPosition().getEntryId());
                        }

                        if (rawResult.getLastPosition() != null) {
                            result.setLastMessageId(rawResult.getLastPosition().getLedgerId()
                                    + ":"
                                    + rawResult.getLastPosition().getEntryId());
                        }

                        result.setEntries(rawResult.getEntries());
                        result.setMessages(rawResult.getMessages());
                        result.setMarkerMessages(rawResult.getMarkerMessages());

                        result.setFilterAcceptedEntries(rawResult.getFilterAcceptedEntries());
                        result.setFilterRejectedEntries(rawResult.getFilterRejectedEntries());
                        result.setFilterRescheduledEntries(rawResult.getFilterRescheduledEntries());

                        result.setFilterAcceptedMessages(rawResult.getFilterAcceptedMessages());
                        result.setFilterRejectedMessages(rawResult.getFilterRejectedMessages());
                        result.setFilterRescheduledMessages(rawResult.getFilterRescheduledMessages());
                        result.setAborted(rawResult.getScanOutcome() != ScanOutcome.COMPLETED);
                        log.info()
                                .attr("topic", subName)
                                .attr("topic", topicName)
                                .attr("result", result)
                                .log("analyzeBacklog topic subscription result");
                        asyncResponse.resume(result);
                }).exceptionally(ex -> {
                    Throwable cause = ex.getCause();
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("backlog", topicName)
                                .attr("subscription", subName)
                                .exception(cause)
                                .log("Failed to analyze subscription backlog");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, cause);
                    return null;
                });
    }
    private void internalUpdateSubscriptionPropertiesForNonPartitionedTopic(AsyncResponse asyncResponse,
                                      String subName, Map<String, String> subscriptionProperties,
                                      boolean authoritative) {
        validateTopicOwnershipAsync(topicName, authoritative)
                .thenCompose(__ -> validateTopicOperationAsync(topicName, TopicOperation.CONSUME, subName))
                .thenCompose(__ -> getTopicReferenceAsync(topicName))
                .thenCompose(topic -> {
                    Subscription sub = topic.getSubscription(subName);
                    if (sub == null) {
                        throw new RestException(Status.NOT_FOUND,
                                getSubNotFoundErrorMessage(topicName.toString(), subName));
                    }
                    return sub.updateSubscriptionProperties(subscriptionProperties);
                }).thenRun(() -> {
                    log.info()
                            .attr("topic", topicName)
                            .attr("subscription", subName)
                            .log("Updated subscription");
                    asyncResponse.resume(Response.noContent().build());
                }).exceptionally(ex -> {
                    Throwable cause = ex.getCause();
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .attr("subscription", subName)
                                .exception(cause)
                                .log("Failed to update subscription");
                    }
                    asyncResponse.resume(new RestException(cause));
                    return null;
                });
    }

    private void internalGetSubscriptionPropertiesForNonPartitionedTopic(AsyncResponse asyncResponse,
                                                                            String subName,
                                                                            boolean authoritative) {
        validateTopicOwnershipAsync(topicName, authoritative)
                .thenCompose(__ -> getTopicReferenceAsync(topicName))
                .thenApply((Topic topic) -> {
                    Subscription sub = topic.getSubscription(subName);
                    if (sub == null) {
                        throw new RestException(Status.NOT_FOUND,
                                getSubNotFoundErrorMessage(topicName.toString(), subName));
                    }
                    return sub.getSubscriptionProperties();
                }).thenAccept((Map<String, String> properties) -> {
                    if (properties == null) {
                        properties = Collections.emptyMap();
                    }
                    asyncResponse.resume(Response.ok(properties).build());
                }).exceptionally(ex -> {
                    Throwable cause = ex.getCause();
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .attr("subscription", subName)
                                .exception(cause)
                                .log("Failed to update subscription");
                    }
                    asyncResponse.resume(new RestException(cause));
                    return null;
                });
    }

    // A missing subscription or an operation already in progress must not mask another partition's failure.
    private static CompletableFuture<Void> waitForPartitionOperations(List<CompletableFuture<Void>> futures) {
        return FutureUtil.waitForAll(futures).exceptionallyCompose(error -> {
            if (isNotFoundOrConflict(FutureUtil.unwrapCompletionException(error))) {
                for (CompletableFuture<Void> future : futures) {
                    Throwable failure = FutureUtil.getException(future).orElse(null);
                    if (failure != null && !isNotFoundOrConflict(FutureUtil.unwrapCompletionException(failure))) {
                        return CompletableFuture.failedFuture(failure);
                    }
                }
            }
            return CompletableFuture.failedFuture(error);
        });
    }

    private static boolean isNotFoundOrConflict(Throwable cause) {
        if (!(cause instanceof PulsarAdminException e)) {
            return false;
        }
        int status = e.getStatusCode();
        return status == Status.NOT_FOUND.getStatusCode() || status == Status.CONFLICT.getStatusCode();
    }

    protected void internalSkipAllMessages(AsyncResponse asyncResponse, String subName, boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.SKIP, subName)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(__ -> {
            // If the topic name is a partition name, no need to get partition topic metadata again
            if (topicName.isPartitioned()) {
                return internalSkipAllMessagesForNonPartitionedTopicAsync(asyncResponse, subName);
            } else {
                return getPartitionedTopicMetadataAsync(topicName,
                    authoritative, false).thenCompose(partitionMetadata -> {
                    if (partitionMetadata.partitions > 0) {
                        final List<CompletableFuture<Void>> futures = new ArrayList<>();

                        for (int i = 0; i < partitionMetadata.partitions; i++) {
                            TopicName topicNamePartition = topicName.getPartition(i);
                            try {
                                futures.add(pulsar()
                                    .getAdminClient()
                                    .topics()
                                    .skipAllMessagesAsync(topicNamePartition.toString(),
                                        subName));
                            } catch (Exception e) {
                                log.error()
                                        .attr("messages", topicNamePartition)
                                        .attr("subscription", subName)
                                        .exception(e)
                                        .log("Failed to skip all messages");
                                asyncResponse.resume(new RestException(e));
                                return CompletableFuture.completedFuture(null);
                            }
                        }

                        return waitForPartitionOperations(futures).handle((result, exception) -> {
                            if (exception != null) {
                                Throwable t = FutureUtil.unwrapCompletionException(exception);
                                if (t instanceof NotFoundException) {
                                    asyncResponse.resume(
                                        new RestException(Status.NOT_FOUND,
                                                getSubNotFoundErrorMessage(topicName.toString(), subName)));
                                } else {
                                    log.error()
                                            .attr("messages", topicName)
                                            .attr("subscription", subName)
                                            .exception(t)
                                            .log("Failed to skip all messages");
                                    asyncResponse.resume(new RestException(t));
                                }
                                return null;
                            }
                            asyncResponse.resume(Response.noContent().build());
                            return null;
                        });
                    } else {
                        return internalSkipAllMessagesForNonPartitionedTopicAsync(asyncResponse, subName);
                    }
                });
            }
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("subscription", subName)
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to skip all messages for subscription on topic");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    private CompletableFuture<Void> internalSkipAllMessagesForNonPartitionedTopicAsync(AsyncResponse asyncResponse,
                                                                                       String subName) {
        return getTopicReferenceAsync(topicName).thenCompose(t -> {
                    PersistentTopic topic = (PersistentTopic) t;
                    BiConsumer<Void, Throwable> biConsumer = (v, ex) -> {
                        if (ex != null) {
                            asyncResponse.resume(new RestException(ex));
                            log.error()
                                    .attr("messages", topicName)
                                    .attr("subscription", subName)
                                    .exception(ex)
                                    .log("Failed to skip all messages");
                        } else {
                            asyncResponse.resume(Response.noContent().build());
                            log.info()
                                    .attr("topic", topicName)
                                    .attr("subscription", subName)
                                    .log("Cleared backlog");
                        }
                    };
                    Optional<String> remoteCluster =
                            AbstractReplicator.getRemoteCluster(topic.getReplicatorPrefix(), subName);
                    if (remoteCluster.isPresent()) {
                        PersistentReplicator repl =
                            (PersistentReplicator) topic.getPersistentReplicator(remoteCluster.get());
                        if (repl == null) {
                            asyncResponse.resume(new RestException(Status.NOT_FOUND,
                                    getSubNotFoundErrorMessage(topicName.toString(), subName)));
                            return CompletableFuture.completedFuture(null);
                        }
                        return repl.clearBacklog().whenComplete(biConsumer);
                    } else {
                        PersistentSubscription sub = topic.getSubscription(subName);
                        if (sub == null) {
                            asyncResponse.resume(new RestException(Status.NOT_FOUND,
                                    getSubNotFoundErrorMessage(topicName.toString(), subName)));
                            return CompletableFuture.completedFuture(null);
                        }
                        return sub.clearBacklog().whenComplete(biConsumer);
                    }
                }).exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("subscription", subName)
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to skip all messages for subscription on topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    protected void internalSkipMessages(AsyncResponse asyncResponse, String subName, int numMessages,
                                        boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.SKIP, subName)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(__ -> getPartitionedTopicMetadataAsync(topicName, authoritative, false))
        .thenCompose(partitionMetadata -> {
             if (partitionMetadata.partitions > 0) {
                 String msg = "Skip messages on a partitioned topic is not allowed";
                 log.warn()
                         .attr("msg", msg)
                         .attr("topic", topicName)
                         .attr("subscription", subName)
                         .log("");
                 throw new  RestException(Status.METHOD_NOT_ALLOWED, msg);
             }
             return getTopicReferenceAsync(topicName).thenCompose(t -> {
                 PersistentTopic topic = (PersistentTopic) t;
                 if (topic == null) {
                     throw new RestException(new RestException(Status.NOT_FOUND,
                             getTopicNotFoundErrorMessage(topicName.toString())));
                 }
                 Optional<String> remoteCluster =
                         AbstractReplicator.getRemoteCluster(topic.getReplicatorPrefix(), subName);
                 if (remoteCluster.isPresent()) {
                     PersistentReplicator repl =
                             (PersistentReplicator) topic.getPersistentReplicator(remoteCluster.get());
                     if (repl == null) {
                         return FutureUtil.failedFuture(
                                 new RestException(Status.NOT_FOUND, "Replicator not found"));
                     }
                     return repl.skipMessages(numMessages).thenAccept(unused -> {
                         log.info()
                                 .attr("skipped", numMessages)
                                 .attr("topic", topicName)
                                 .attr("subscription", subName)
                                 .log("Skipped messages");
                         asyncResponse.resume(Response.noContent().build());
                         }
                     );
                 } else {
                     PersistentSubscription sub = topic.getSubscription(subName);
                     if (sub == null) {
                         return FutureUtil.failedFuture(
                                 new RestException(Status.NOT_FOUND,
                                         getSubNotFoundErrorMessage(topicName.toString(), subName)));
                     }
                     return sub.skipMessages(numMessages).thenAccept(unused -> {
                         log.info()
                                 .attr("skipped", numMessages)
                                 .attr("topic", topicName)
                                 .attr("subscription", subName)
                                 .log("Skipped messages");
                         asyncResponse.resume(Response.noContent().build());
                         }
                     );
                 }
             });
         }
        ).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("skip", numMessages)
                        .attr("messages", topicName)
                        .attr("subscription", subName)
                        .exception(ex)
                        .log("Failed to skip messages");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected void internalExpireMessagesForAllSubscriptions(AsyncResponse asyncResponse, int expireTimeInSeconds,
            boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.EXPIRE_MESSAGES)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                .thenCombine(isSuperUserOrTenantAdminAsync(), Pair::of))
        .thenAccept(metadataAndIsAdmin -> {
            final PartitionedTopicMetadata partitionMetadata = metadataAndIsAdmin.getLeft();
            final boolean isAdmin = metadataAndIsAdmin.getRight();
            if (topicName.isPartitioned()) {
                internalExpireMessagesForAllSubscriptionsForNonPartitionedTopic(asyncResponse,
                        partitionMetadata, expireTimeInSeconds, authoritative, !isAdmin);
            } else {
                if (partitionMetadata.partitions > 0) {
                    final List<CompletableFuture<Void>> futures = new ArrayList<>(partitionMetadata.partitions);

                    if (!isAdmin) {
                        futures.add(expireMessagesForAllowedSubscriptionsOfPartitionsAsync(
                                partitionMetadata.partitions, expireTimeInSeconds));
                    } else {
                        // expire messages for each partition topic
                        for (int i = 0; i < partitionMetadata.partitions; i++) {
                            TopicName topicNamePartition = topicName.getPartition(i);
                            try {
                                futures.add(pulsar()
                                        .getAdminClient()
                                        .topics()
                                        .expireMessagesForAllSubscriptionsAsync(
                                                topicNamePartition.toString(), expireTimeInSeconds));
                            } catch (Exception e) {
                                log.error()
                                        .attr("expireTimeInSeconds", expireTimeInSeconds)
                                        .attr("topic", topicNamePartition)
                                        .exception(e)
                                        .log("Failed to expire messages");
                                asyncResponse.resume(new RestException(e));
                                return;
                            }
                        }
                    }

                    waitForPartitionOperations(futures).handle((result, exception) -> {
                        if (exception != null) {
                            Throwable t = FutureUtil.unwrapCompletionException(exception);
                            if (t instanceof PulsarAdminException) {
                                log.warn()
                                        .attr("expireTimeInSeconds", expireTimeInSeconds)
                                        .attr("topic", topicName)
                                        .exceptionMessage(t)
                                        .log("Failed to expire messages");
                            } else {
                                log.error()
                                        .attr("expireTimeInSeconds", expireTimeInSeconds)
                                        .attr("topic", topicName)
                                        .exception(t)
                                        .log("Failed to expire messages");
                            }
                            resumeAsyncResponseExceptionally(asyncResponse, t);
                            return null;
                        }
                        asyncResponse.resume(Response.noContent().build());
                        return null;
                    });
                } else {
                    internalExpireMessagesForAllSubscriptionsForNonPartitionedTopic(asyncResponse,
                            partitionMetadata, expireTimeInSeconds, authoritative, !isAdmin);
                }
            }
        }
        ).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to expire messages for all subscription on topic");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });

    }

    private void internalExpireMessagesForAllSubscriptionsForNonPartitionedTopic(AsyncResponse asyncResponse,
                                                                                 PartitionedTopicMetadata
                                                                                 partitionMetadata,
                                                                                 int expireTimeInSeconds,
                                                                                 boolean authoritative,
                                                                                 boolean onlyAllowedSubscriptions) {
        // validate ownership and redirect if current broker is not owner
        validateTopicOwnershipAsync(topicName, authoritative)
                .thenCompose(__ -> getTopicReferenceAsync(topicName).thenAccept(t -> {
                     if (t == null) {
                         resumeAsyncResponseExceptionally(asyncResponse, new RestException(Status.NOT_FOUND,
                                 getTopicNotFoundErrorMessage(topicName.toString())));
                         return;
                     }
                    if (!(t instanceof PersistentTopic)) {
                        resumeAsyncResponseExceptionally(asyncResponse, new RestException(Status.METHOD_NOT_ALLOWED,
                                "Expire messages for all subscriptions on a non-persistent topic is not allowed"));
                        return;
                    }
                    PersistentTopic topic = (PersistentTopic) t;
                    List<String> subNames = topic.getSubscriptions().keySet().stream().filter(
                            subName -> !subName.equals(Compactor.COMPACTION_SUBSCRIPTION)).toList();
                    CompletableFuture<List<String>> subNamesFuture = onlyAllowedSubscriptions
                            ? filterSubscriptionsAllowedToExpireAsync(subNames)
                            : CompletableFuture.completedFuture(subNames);
                    subNamesFuture.thenCompose(names -> FutureUtil.waitForAll(names.stream()
                            .map(subName -> internalExpireMessagesByTimestampForSinglePartitionAsync(
                                    partitionMetadata, subName, expireTimeInSeconds))
                            .toList())).handle((result, exception) -> {
                        if (exception != null) {
                            Throwable throwable = FutureUtil.unwrapCompletionException(exception);
                            if (throwable instanceof RestException) {
                                log.warn()
                                        .attr("expireTimeInSeconds", expireTimeInSeconds)
                                        .attr("topic", topicName)
                                        .exceptionMessage(throwable)
                                        .log("Failed to expire messages for all subscriptions");
                            } else {
                                log.error()
                                        .attr("expireTimeInSeconds", expireTimeInSeconds)
                                        .attr("topic", topicName)
                                        .exception(throwable)
                                        .log("Failed to expire messages for all subscriptions");
                            }
                            resumeAsyncResponseExceptionally(asyncResponse, throwable);
                            return null;
                        }
                        asyncResponse.resume(Response.noContent().build());
                        return null;
                    });
                        })
                ).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("expireTimeInSeconds", expireTimeInSeconds)
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to expire messages for all subscriptions");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    /**
     * Whether the caller may expire messages of the subscription, checked as for a single subscription.
     */
    private CompletableFuture<Boolean> canExpireSubscriptionAsync(String subName) {
        if (AbstractReplicator.getRemoteCluster(pulsar().getConfiguration().getReplicatorPrefix(), subName)
                .isPresent()) {
            return CompletableFuture.completedFuture(false);
        }
        return isAuthorizedAsync(validateTopicOperationAsync(topicName, TopicOperation.EXPIRE_MESSAGES, subName));
    }

    private CompletableFuture<List<String>> filterSubscriptionsAllowedToExpireAsync(List<String> subNames) {
        List<CompletableFuture<Boolean>> checks = subNames.stream().map(this::canExpireSubscriptionAsync).toList();
        return FutureUtil.waitForAll(checks).thenApply(__ -> {
            List<String> allowed = new ArrayList<>();
            for (int i = 0; i < subNames.size(); i++) {
                if (checks.get(i).join()) {
                    allowed.add(subNames.get(i));
                }
            }
            return allowed;
        });
    }

    /**
     * Expires messages of the partition subscriptions that the caller may expire. Dispatched per subscription,
     * because partition requests are made with the broker's identity.
     */
    private CompletableFuture<Void> expireMessagesForAllowedSubscriptionsOfPartitionsAsync(int partitions,
                                                                                         int expireTimeInSeconds) {
        final PulsarAdmin admin;
        try {
            admin = pulsar().getAdminClient();
        } catch (PulsarServerException e) {
            return CompletableFuture.failedFuture(e);
        }
        final Map<String, CompletableFuture<Boolean>> allowed = new ConcurrentHashMap<>();
        final List<CompletableFuture<Void>> futures = new ArrayList<>(partitions);
        for (int i = 0; i < partitions; i++) {
            final String partition = topicName.getPartition(i).toString();
            futures.add(ignoreNotFound(admin.topics().getSubscriptionsAsync(partition), List.<String>of())
                    .thenCompose(subNames -> waitForPartitionOperations(subNames.stream()
                            .filter(subName -> !subName.equals(Compactor.COMPACTION_SUBSCRIPTION))
                            .map(subName -> allowed.computeIfAbsent(subName, this::canExpireSubscriptionAsync)
                                    .thenCompose(canExpire -> canExpire
                                            ? ignoreNotFound(admin.topics().expireMessagesAsync(partition, subName,
                                                    expireTimeInSeconds), null)
                                            : CompletableFuture.<Void>completedFuture(null)))
                            .toList())));
        }
        return waitForPartitionOperations(futures);
    }

    protected CompletableFuture<Void> internalResetCursorAsync(String subName, long timestamp,
            boolean authoritative) {
        return validateTopicOperationAsync(topicName, TopicOperation.RESET_CURSOR, subName)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(__ -> {
            // If the topic name is a partition name, no need to get partition topic metadata again
            if (topicName.isPartitioned()) {
                return internalResetCursorForNonPartitionedTopic(subName, timestamp, authoritative);
            } else {
                return internalResetCursorForPartitionedTopic(subName, timestamp, authoritative);
            }
        });
    }

    private CompletableFuture<Void> internalResetCursorForPartitionedTopic(String subName, long timestamp,
                                                                           boolean authoritative) {
        return getPartitionedTopicMetadataAsync(topicName, authoritative, false)
            .thenCompose(partitionMetadata -> {
                final int numPartitions = partitionMetadata.partitions;
                if (numPartitions > 0) {
                    final CompletableFuture<Void> future = new CompletableFuture<>();
                    final AtomicInteger count = new AtomicInteger(numPartitions);
                    final AtomicInteger failureCount = new AtomicInteger(0);
                    final AtomicReference<Throwable> partitionException = new AtomicReference<>();
                    final AtomicReference<Throwable> deferredError = new AtomicReference<>();

                    for (int i = 0; i < numPartitions; i++) {
                        TopicName topicNamePartition = topicName.getPartition(i);
                        try {
                            pulsar().getAdminClient().topics()
                                .resetCursorAsync(topicNamePartition.toString(),
                                    subName, timestamp).handle((r, ex) -> {
                                    if (ex != null) {
                                        Throwable cause = FutureUtil.unwrapCompletionException(ex);
                                        if (cause instanceof PreconditionFailedException) {
                                            // throw the last exception if all partitions get this error
                                            // any other exception on partition is reported back to user
                                            failureCount.incrementAndGet();
                                            partitionException.set(cause);
                                        } else if (isNotFoundOrConflict(cause)) {
                                            deferredError.compareAndSet(null, ex);
                                        } else {
                                            log.warn()
                                                    .attr("topicNamePartition", topicNamePartition)
                                                    .attr("subscription", subName)
                                                    .attr("time", timestamp)
                                                    .exception(ex)
                                                    .log("Failed to reset cursor on subscription to time");
                                            future.completeExceptionally(ex);
                                            return null;
                                        }
                                    }

                                    if (count.decrementAndGet() == 0) {
                                        if (deferredError.get() != null) {
                                            future.completeExceptionally(deferredError.get());
                                        } else {
                                            future.complete(null);
                                        }
                                    }

                                    return null;
                                });
                        } catch (Exception e) {
                            log.warn()
                                    .attr("topicNamePartition", topicNamePartition)
                                    .attr("subscription", subName)
                                    .attr("time", timestamp)
                                    .exception(e)
                                    .log("Failed to reset cursor on subscription to time");
                            future.completeExceptionally(e);
                        }
                    }

                    return future.whenComplete((r, ex) -> {
                        // report an error to user if unable to reset for all partitions
                        if (failureCount.get() == numPartitions) {
                            log.warn()
                                    .attr("topic", topicName)
                                    .attr("subscription", subName)
                                    .attr("time", timestamp)
                                    .attr("get", partitionException.get())
                                    .log("Failed to reset cursor on subscription to time");
                            throw new RestException(Status.PRECONDITION_FAILED, partitionException.get().getMessage());
                        } else if (failureCount.get() > 0) {
                            log.warn()
                                    .attr("topic", topicName)
                                    .attr("subscription", subName)
                                    .attr("time", timestamp)
                                    .attr("get", partitionException.get())
                                    .log("Partial errors for reset cursor on subscription to time");
                        }
                    });
                } else {
                    return internalResetCursorForNonPartitionedTopic(subName, timestamp, authoritative);
                }
            });
    }

    private CompletableFuture<Void> internalResetCursorForNonPartitionedTopic(String subName, long timestamp,
                                       boolean authoritative) {
        return validateTopicOwnershipAsync(topicName, authoritative)
            .thenCompose(__ -> validateTopicOperationAsync(topicName, TopicOperation.RESET_CURSOR, subName))
            .thenCompose(__ -> {
                log.info()
                        .attr("topic", topicName)
                        .attr("subscription", subName)
                        .attr("time", timestamp)
                        .log("Received reset cursor on subscription to time");
                return getTopicReferenceAsync(topicName);
            })
            .thenCompose(topic -> {
                Subscription sub = topic.getSubscription(subName);
                if (sub == null) {
                    throw new RestException(Status.NOT_FOUND,
                        getSubNotFoundErrorMessage(topicName.toString(), subName));
                }
                return sub.resetCursor(timestamp);
            })
            .thenRun(() ->
                log.info()
                        .attr("topic", topicName)
                        .attr("subscription", subName)
                        .attr("time", timestamp)
                        .log("Reset cursor on subscription to time"));
    }

    protected void internalCreateSubscription(AsyncResponse asyncResponse, String subscriptionName,
            MessageIdImpl messageId, boolean authoritative, boolean replicated, Map<String, String> properties) {
        validateTopicOperationAsync(topicName, TopicOperation.SUBSCRIBE, subscriptionName)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenAccept(__ -> {
            final MessageIdImpl targetMessageId = messageId == null ? (MessageIdImpl) MessageId.latest : messageId;
            log.info()
                    .attr("topic", topicName)
                    .attr("subscription", subscriptionName)
                    .attr("messageId", targetMessageId)
                    .attr("properties", properties)
                    .log("Creating subscription at message id with properties");
            // If the topic name is a partition name, no need to get partition topic metadata again
            if (topicName.isPartitioned()) {
                internalCreateSubscriptionForNonPartitionedTopic(asyncResponse,
                        subscriptionName, targetMessageId, authoritative, replicated, properties);
            } else {
                pulsar().getBrokerService().isAllowAutoTopicCreationAsync(topicName)
                        .thenCompose(allowAutoTopicCreation -> getPartitionedTopicMetadataAsync(topicName,
                                authoritative, allowAutoTopicCreation).thenAccept(partitionMetadata -> {
                            final int numPartitions = partitionMetadata.partitions;
                            if (numPartitions > 0) {
                                final CompletableFuture<Void> future = new CompletableFuture<>();
                                final AtomicInteger count = new AtomicInteger(numPartitions);
                                final AtomicInteger alreadyExistsCount = new AtomicInteger(0);
                                final AtomicReference<Throwable> partitionException = new AtomicReference<>();

                                // Create the subscription on each partition
                                for (int i = 0; i < numPartitions; i++) {
                                    TopicName topicNamePartition = topicName.getPartition(i);
                                    try {
                                        PulsarAdmin admin = pulsar().getAdminClient();
                                        admin.topics()
                                                .createSubscriptionAsync(topicNamePartition.toString(),
                                                        subscriptionName, targetMessageId, replicated, properties)
                                                .exceptionallyCompose(ex -> {
                                                    Throwable rc = FutureUtil.unwrapCompletionException(ex);
                                                    if (!(rc instanceof PulsarAdminException.ConflictException)) {
                                                        return CompletableFuture.failedFuture(ex);
                                                    }
                                                    return checkSubscriptionsExistAfterConflictAsync(admin,
                                                            topicNamePartition, Map.of(subscriptionName, rc))
                                                            .thenRun(() -> {
                                                                // fail the operation if all the partitions failed
                                                                // due to subscription-already-exist
                                                                if (alreadyExistsCount.incrementAndGet()
                                                                        == numPartitions) {
                                                                    partitionException.set(rc);
                                                                }
                                                            });
                                                })
                                                .whenComplete((r, ex) -> {
                                                    // fail the operation if a partition doesn't have the subscription
                                                    if (ex != null) {
                                                        Throwable rc = FutureUtil.unwrapCompletionException(ex);
                                                        if (rc instanceof PulsarAdminException.ConflictException) {
                                                            // a refusal must not hide the failure of another
                                                            // partition
                                                            partitionException.compareAndSet(null, rc);
                                                        } else {
                                                            partitionException.set(rc);
                                                        }
                                                    }

                                                    if (count.decrementAndGet() == 0) {
                                                        future.complete(null);
                                                    }
                                                });
                                    } catch (Exception e) {
                                        log.warn()
                                                .attr("topicNamePartition", topicNamePartition)
                                                .attr("subscription", subscriptionName)
                                                .attr("messageId", targetMessageId)
                                                .exception(e)
                                                .log("Failed to create subscription at message id");
                                        future.completeExceptionally(e);
                                    }
                                }

                                future.whenComplete((r, ex) -> {
                                    if (ex != null) {
                                        if (ex instanceof PulsarAdminException) {
                                            asyncResponse.resume(new RestException((PulsarAdminException) ex));
                                            return;
                                        } else {
                                            asyncResponse.resume(new RestException(ex));
                                            return;
                                        }
                                    }

                                    if (partitionException.get() != null) {
                                        log.warn()
                                                .attr("topic", topicName)
                                                .attr("subscription", subscriptionName)
                                                .attr("messageId", targetMessageId)
                                                .exceptionMessage(partitionException.get())
                                                .log("Failed to create subscription");
                                        if (partitionException.get() instanceof PulsarAdminException) {
                                            asyncResponse.resume(
                                                    new RestException((PulsarAdminException) partitionException.get()));
                                            return;
                                        } else {
                                            asyncResponse.resume(new RestException(partitionException.get()));
                                            return;
                                        }
                                    }

                                    asyncResponse.resume(Response.noContent().build());
                                });
                            } else {
                                internalCreateSubscriptionForNonPartitionedTopic(asyncResponse,
                                        subscriptionName, targetMessageId, authoritative, replicated, properties);
                            }

                        })).exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("subscription", subscriptionName)
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to create subscription on topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
            }
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("subscription", subscriptionName)
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to create subscription on topic");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    private void internalCreateSubscriptionForNonPartitionedTopic(
            AsyncResponse asyncResponse, String subscriptionName,
            MessageIdImpl targetMessageId, boolean authoritative, boolean replicated,
            Map<String, String> properties) {

        validateTopicOwnershipAsync(topicName, authoritative)
                .thenCompose(__ -> validateTopicOperationAsync(topicName, TopicOperation.SUBSCRIBE, subscriptionName))
                .thenCompose(__ -> pulsar().getBrokerService()
                        .getTopicCreatingIfAllowed(topicName, newTopicCheck(topicName)))
                .thenApply(optTopic -> {
                    if (optTopic.isPresent()) {
                        return optTopic.get();
                    } else {
                        throw new RestException(Status.PRECONDITION_FAILED,
                                "Topic does not exist and cannot be auto-created");
                    }
        }).thenCompose(topic -> {
            if (topic.getSubscriptions().containsKey(subscriptionName)) {
                throw new RestException(Status.CONFLICT, "Subscription already exists for topic");
            }

            // Overlapping requests can all pass the check above: only the one that creates the subscription resets it
            return ((PersistentTopic) topic).createNewSubscription(subscriptionName, InitialPosition.Latest,
                    replicated, properties);
        }).thenCompose(subscription -> {
            // Mark the cursor as "inactive" as it was created without a real consumer connected
            ((PersistentSubscription) subscription).deactivateCursor();
            return subscription.resetCursor(
                    PositionFactory.create(targetMessageId.getLedgerId(), targetMessageId.getEntryId()));
        }).thenRun(() -> {
            log.info()
                    .attr("topic", topicName)
                    .attr("subscription", subscriptionName)
                    .attr("messageId", targetMessageId)
                    .log("Successfully created subscription at message id");
            asyncResponse.resume(Response.noContent().build());
        }).exceptionally(ex -> {
            Throwable t = (ex instanceof CompletionException ? ex.getCause() : ex);
            if (t instanceof SubscriptionAlreadyExistsException) {
                asyncResponse.resume(new RestException(Status.CONFLICT, "Subscription already exists for topic"));
                return null;
            }
            if (!(t instanceof WebApplicationException)) {
                log.warn()
                        .attr("topic", topicName)
                        .attr("subscription", subscriptionName)
                        .attr("messageId", targetMessageId)
                        .exception(t)
                        .log("Failed to create subscription at message id");
            }

            if (t instanceof SubscriptionInvalidCursorPosition) {
                asyncResponse.resume(new RestException(Status.PRECONDITION_FAILED,
                        "Unable to find position for position specified: " + t.getMessage()));
            } else if (t instanceof SubscriptionBusyException) {
                asyncResponse.resume(new RestException(Status.PRECONDITION_FAILED,
                        "Failed for Subscription Busy: " + t.getMessage()));
            } else {
                resumeAsyncResponseExceptionally(asyncResponse, t);
            }
            return null;
        });
    }

    protected void internalUpdateSubscriptionProperties(AsyncResponse asyncResponse, String subName,
                                                        Map<String, String> subscriptionProperties,
                                                        boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.SUBSCRIBE, subName)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative)).thenAccept(__ -> {
            if (topicName.isPartitioned()) {
                internalUpdateSubscriptionPropertiesForNonPartitionedTopic(asyncResponse, subName,
                        subscriptionProperties, authoritative);
            } else {
                getPartitionedTopicMetadataAsync(topicName,
                        authoritative, false).thenAcceptAsync(partitionMetadata -> {
                    if (partitionMetadata.partitions > 0) {
                        final List<CompletableFuture<Void>> futures = new ArrayList<>();

                        for (int i = 0; i < partitionMetadata.partitions; i++) {
                            TopicName topicNamePartition = topicName.getPartition(i);
                            try {
                                futures.add(pulsar().getAdminClient().topics()
                                        .updateSubscriptionPropertiesAsync(topicNamePartition.toString(),
                                                subName, subscriptionProperties));
                            } catch (Exception e) {
                                log.error()
                                        .attr("topic", topicNamePartition)
                                        .attr("subscription", subName)
                                        .exception(e)
                                        .log("Failed to update properties for subscription");
                                asyncResponse.resume(new RestException(e));
                                return;
                            }
                        }

                        waitForPartitionOperations(futures).handle((result, exception) -> {
                            if (exception != null) {
                                Throwable t = FutureUtil.unwrapCompletionException(exception);
                                if (t instanceof NotFoundException) {
                                    asyncResponse.resume(new RestException(Status.NOT_FOUND,
                                            getSubNotFoundErrorMessage(topicName.toString(), subName)));
                                    return null;
                                } else if (t instanceof PreconditionFailedException) {
                                    asyncResponse.resume(new RestException(Status.PRECONDITION_FAILED,
                                            SUBSCRIPTION_BUSY_MESSAGE));
                                    return null;
                                } else {
                                    log.error()
                                            .attr("topic", topicName)
                                            .attr("subscription", subName)
                                            .exception(t)
                                            .log("Failed to update properties for subscription");
                                    asyncResponse.resume(new RestException(t));
                                    return null;
                                }
                            }

                            asyncResponse.resume(Response.noContent().build());
                            return null;
                        });
                    } else {
                        internalUpdateSubscriptionPropertiesForNonPartitionedTopic(asyncResponse, subName,
                                subscriptionProperties, authoritative);
                    }
                }, pulsar().getExecutor()).exceptionally(ex -> {
                    log.error()
                            .attr("subscription", subName)
                            .attr("topic", topicName)
                            .exception(ex)
                            .log("Failed to update properties for subscription from topic");
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
            }
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("subscription", subName)
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to update subscription from topic");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected void internalAnalyzeSubscriptionBacklog(AsyncResponse asyncResponse, String subName,
                                                      Optional<Position> position,
                                                      boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.CONSUME, subName)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> {
                    if (topicName.isPartitioned()) {
                        return CompletableFuture.completedFuture(null);
                    } else {
                        return getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                                .thenAccept(metadata -> {
                                    if (metadata.partitions > 0) {
                                        throw new RestException(Status.METHOD_NOT_ALLOWED,
                                                "Analyze backlog on a partitioned topic is not allowed, "
                                                        + "please try do it on specific topic partition");
                                    }
                                });
                    }
                })
                .thenAccept(__ -> {
                   internalAnalyzeSubscriptionBacklogForNonPartitionedTopic(asyncResponse, subName,
                           position, authoritative);
                })
                .exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("subscription", subName)
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to analyze back log of subscription from topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
        });
    }

    protected void internalGetSubscriptionProperties(AsyncResponse asyncResponse, String subName,
                                                        boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.CONSUME, subName)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative)).thenAccept(__ -> {
            if (topicName.isPartitioned()) {
                internalGetSubscriptionPropertiesForNonPartitionedTopic(asyncResponse, subName,
                        authoritative);
            } else {
                getPartitionedTopicMetadataAsync(topicName,
                        authoritative, false).thenAcceptAsync(partitionMetadata -> {
                    if (partitionMetadata.partitions > 0) {
                        final List<CompletableFuture<Map<String, String>>> futures = new ArrayList<>();

                        for (int i = 0; i < partitionMetadata.partitions; i++) {
                            TopicName topicNamePartition = topicName.getPartition(i);
                            try {
                                futures.add(pulsar().getAdminClient().topics()
                                        .getSubscriptionPropertiesAsync(topicNamePartition.toString(),
                                                subName));
                            } catch (Exception e) {
                                log.error()
                                        .attr("topic", topicNamePartition)
                                        .attr("subscription", subName)
                                        .exception(e)
                                        .log("Failed to update properties for subscription");
                                asyncResponse.resume(new RestException(e));
                                return;
                            }
                        }

                        FutureUtil.waitForAll(futures).handle((result, exception) -> {
                            if (exception != null) {
                                Throwable t = exception.getCause();
                                if (t instanceof NotFoundException) {
                                    asyncResponse.resume(new RestException(Status.NOT_FOUND,
                                            getSubNotFoundErrorMessage(topicName.toString(), subName)));
                                    return null;
                                } else {
                                    log.error()
                                            .attr("topic", topicName)
                                            .attr("subscription", subName)
                                            .exception(t)
                                            .log("Failed to get properties for subscription");
                                    asyncResponse.resume(new RestException(t));
                                    return null;
                                }
                            }

                            Map<String, String> aggregatedResult = new HashMap<>();
                            futures.forEach(f -> {
                                // in theory all the partitions have the same properties
                                try {
                                    aggregatedResult.putAll(f.get());
                                } catch (Exception impossible) {
                                    // we already waited for this Future
                                    asyncResponse.resume(new RestException(impossible));
                                }
                            });

                            asyncResponse.resume(Response.ok(aggregatedResult).build());
                            return null;
                        });
                    } else {
                        internalGetSubscriptionPropertiesForNonPartitionedTopic(asyncResponse, subName,
                                authoritative);
                    }
                }, pulsar().getExecutor()).exceptionally(ex -> {
                    log.error()
                            .attr("subscription", subName)
                            .attr("topic", topicName)
                            .exception(ex)
                            .log("Failed to update properties for subscription from topic");
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
            }
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("subscription", subName)
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to update subscription from topic");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected void internalResetCursorOnPosition(AsyncResponse asyncResponse, String subName, boolean authoritative,
            MessageIdImpl messageId, boolean isExcluded, int batchIndex) {
        validateTopicOperationAsync(topicName, TopicOperation.RESET_CURSOR, subName)
        .thenCompose(__ -> {
            // If the topic name is a partition name, no need to get partition topic metadata again
            if (!topicName.isPartitioned()) {
                return getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                        .thenCompose(topicMetadata -> {
                            if (topicMetadata.partitions > 0) {
                                log.warn()
                                        .attr("topic", topicName)
                                        .attr("subscription", subName)
                                        .log("Not supported operation on partitioned-topic");
                                throw new CompletionException(new RestException(Status.METHOD_NOT_ALLOWED,
                                        "Reset-cursor at position is not allowed for partitioned-topic"));
                            }
                            return CompletableFuture.completedFuture(null);
                        });
            } else {
                return CompletableFuture.completedFuture(null);
            }
        }).thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> {
            log.info()
                    .attr("topic", topicName)
                    .attr("subscription", subName)
                    .attr("position", messageId)
                    .log("received reset cursor on subscription to position");
            return validateTopicOwnershipAsync(topicName, authoritative);
        }).thenCompose(ignore -> getTopicReferenceAsync(topicName))
        .thenAccept(topic -> {
            if (topic == null) {
                asyncResponse.resume(new RestException(Status.NOT_FOUND,
                        getTopicNotFoundErrorMessage(topicName.toString())));
                return;
            }
            PersistentSubscription sub = ((PersistentTopic) topic).getSubscription(subName);
            if (sub == null) {
                asyncResponse.resume(new RestException(Status.NOT_FOUND,
                        getSubNotFoundErrorMessage(topicName.toString(), subName)));
                return;
            }
            CompletableFuture<Integer> batchSizeFuture = new CompletableFuture<>();
            getEntryBatchSize(batchSizeFuture, (PersistentTopic) topic, messageId, batchIndex);
            batchSizeFuture.thenAccept(bi -> {
                Position seekPosition = calculatePositionAckSet(isExcluded, bi, batchIndex,
                        messageId);
                sub.resetCursor(seekPosition).thenRun(() -> {
                    log.info()
                            .attr("topic", topicName)
                            .attr("subscription", subName)
                            .attr("position", messageId)
                            .log("successfully reset cursor on subscription to position");
                    asyncResponse.resume(Response.noContent().build());
                }).exceptionally(ex -> {
                    Throwable t = (ex instanceof CompletionException ? ex.getCause() : ex);
                    log.warn()
                            .attr("topic", topicName)
                            .attr("subscription", subName)
                            .attr("position", messageId)
                            .exception(t)
                            .log("Failed to reset cursor on subscription to position");
                    if (t instanceof SubscriptionInvalidCursorPosition) {
                        asyncResponse.resume(new RestException(Status.PRECONDITION_FAILED,
                                "Unable to find position for position specified: "
                                        + t.getMessage()));
                    } else if (t instanceof SubscriptionBusyException) {
                        asyncResponse.resume(new RestException(Status.PRECONDITION_FAILED,
                                "Failed for Subscription Busy: " + t.getMessage()));
                    } else {
                        resumeAsyncResponseExceptionally(asyncResponse, t);
                    }
                    return null;
                });
            }).exceptionally(e -> {
                asyncResponse.resume(e);
                return null;
            });
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(ex)) {
                log.warn()
                        .attr("topic", topicName)
                        .attr("subscription", subName)
                        .attr("position", messageId)
                        .exception(ex.getCause())
                        .log("Failed to reset cursor on subscription to position");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex.getCause());
            return null;
        });
    }

    private void getEntryBatchSize(CompletableFuture<Integer> batchSizeFuture, PersistentTopic topic,
                                   MessageIdImpl messageId, int batchIndex) {
        if (batchIndex >= 0) {
            try {
                ManagedLedger ledger = topic.getManagedLedger();
                ledger.asyncReadEntry(PositionFactory.create(messageId.getLedgerId(),
                        messageId.getEntryId()), new AsyncCallbacks.ReadEntryCallback() {
                    @Override
                    public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                        // Since we can't read the message from the storage layer,
                        // it might be an already delete message ID or an invalid message ID
                        // We should fall back to non batch index seek.
                        batchSizeFuture.complete(0);
                    }

                    @Override
                    public void readEntryComplete(Entry entry, Object ctx) {
                        try {
                            try {
                                if (entry == null) {
                                    batchSizeFuture.complete(0);
                                } else {
                                    MessageMetadata metadata = entry.getMessageMetadata();
                                    if (metadata == null) {
                                        metadata = Commands.parseMessageMetadata(entry.getDataBuffer());
                                    }
                                    batchSizeFuture.complete(metadata.getNumMessagesInBatch());
                                }
                            } catch (Exception e) {
                                batchSizeFuture.completeExceptionally(new RestException(e));
                            }
                        } finally {
                            if (entry != null) {
                                entry.release();
                            }
                        }
                    }

                    @Override
                    public String toString() {
                        return String.format("Topic [%s] get entry batch size",
                                PersistentTopicsBase.this.topicName);
                    }
                }, null);
            } catch (NullPointerException npe) {
                batchSizeFuture.completeExceptionally(new RestException(Status.NOT_FOUND, "Message not found"));
            } catch (Exception exception) {
                log.error()
                        .attr("ledgerId", messageId.getLedgerId())
                        .attr("entryId", messageId.getEntryId())
                        .attr("topic", topicName)
                        .exception(exception)
                        .log("Failed to get message");
                batchSizeFuture.completeExceptionally(new RestException(exception));
            }
        } else {
            batchSizeFuture.complete(0);
        }
    }

    private Position calculatePositionAckSet(boolean isExcluded, int batchSize,
                                                 int batchIndex, MessageIdImpl messageId) {
        Position seekPosition;
        if (batchSize > 0) {
            long[] ackSet;
            BitSetRecyclable bitSet = BitSetRecyclable.create();
            bitSet.set(0, batchSize);
            if (isExcluded) {
                bitSet.clear(0, Math.max(batchIndex + 1, 0));
                if (bitSet.length() > 0) {
                    ackSet = bitSet.toLongArray();
                    seekPosition = AckSetStateUtil.createPositionWithAckSet(messageId.getLedgerId(),
                            messageId.getEntryId(), ackSet);
                } else {
                    seekPosition = PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId());
                    seekPosition = seekPosition.getNext();
                }
            } else {
                if (batchIndex - 1 >= 0) {
                    bitSet.clear(0, batchIndex);
                    ackSet = bitSet.toLongArray();
                    seekPosition = AckSetStateUtil.createPositionWithAckSet(messageId.getLedgerId(),
                            messageId.getEntryId(), ackSet);
                } else {
                    seekPosition = PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId());
                }
            }
            bitSet.recycle();
        } else {
            seekPosition = PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId());
            seekPosition = isExcluded ? seekPosition.getNext() : seekPosition;
        }
        return seekPosition;
    }

    protected CompletableFuture<Response> internalGetMessageById(long ledgerId, long entryId, boolean authoritative) {
        return validateTopicOperationAsync(topicName, TopicOperation.PEEK_MESSAGES)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> {
            if (topicName.isPartitioned()) {
                return CompletableFuture.completedFuture(null);
            } else {
                return getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                        .thenAccept(topicMetadata -> {
                            if (topicMetadata.partitions > 0) {
                                log.warn()
                                        .attr("topic", topicName)
                                        .log("Not supported getMessageById operation on partitioned-topic");
                                throw new RestException(Status.METHOD_NOT_ALLOWED,
                                        "GetMessageById is not allowed on partitioned-topic");
                            }
                        });
            }
        }).thenCompose(ignore -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(__ -> getTopicReferenceAsync(topicName))
        .thenCompose(topic -> {
            CompletableFuture<Response> results = new CompletableFuture<>();
            ManagedLedger ledger = ((PersistentTopic) topic).getManagedLedger();
            ledger.asyncReadEntry(PositionFactory.create(ledgerId, entryId),
                    new AsyncCallbacks.ReadEntryCallback() {
                        @Override
                        public void readEntryFailed(ManagedLedgerException exception,
                                                    Object ctx) {
                            if (exception instanceof ManagedLedgerException.LedgerNotExistException) {
                                results.completeExceptionally(
                                        new RestException(Status.NOT_FOUND, "Message id not found"));
                                return;
                            }
                            results.completeExceptionally(new RestException(exception));
                        }

                        @Override
                        public void readEntryComplete(Entry entry, Object ctx) {
                            try {
                                results.complete(generateResponseWithEntry(entry, (PersistentTopic) topic));
                            } catch (IOException exception) {
                                results.completeExceptionally(new RestException(exception));
                            } finally {
                                if (entry != null) {
                                    entry.release();
                                }
                            }
                        }

                        @Override
                        public String toString() {
                            return String.format("Topic [%s] internal get message by id",
                                    PersistentTopicsBase.this.topicName);
                        }
                    }, null);
            return results;
        });
    }

    protected CompletableFuture<MessageId> internalGetMessageIdByTimestampAsync(long timestamp, boolean authoritative) {
        return validateTopicOperationAsync(topicName, TopicOperation.PEEK_MESSAGES)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> {
                if (topicName.isPartitioned()) {
                    return CompletableFuture.completedFuture(null);
                } else {
                    return getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                        .thenAccept(metadata -> {
                            if (metadata.partitions > 0) {
                                throw new RestException(Status.METHOD_NOT_ALLOWED,
                                    "Get message ID by timestamp on a partitioned topic is not allowed, "
                                        + "please try do it on specific topic partition");
                            }
                        });
                }
            }).thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
            .thenCompose(__ -> getTopicReferenceAsync(topicName))
            .thenCompose(topic -> {
                if (!(topic instanceof PersistentTopic)) {
                    log.error()
                            .attr("topic", topicName)
                            .log("Not supported operation of non-persistent topic");
                    throw new RestException(Status.METHOD_NOT_ALLOWED,
                        "Get message ID by timestamp on a non-persistent topic is not allowed");
                }
                final PersistentTopic persistentTopic = (PersistentTopic) topic;
                final var compactionService = persistentTopic.getTopicCompactionService();

                return compactionService.getLastMessagePosition().thenCompose(messagePosition -> {
                    if (timestamp == messagePosition.publishTime()) {
                        return CompletableFuture.completedFuture(new MessageIdImpl(messagePosition.ledgerId(),
                                messagePosition.entryId(), topicName.getPartitionIndex()));
                    } else if (timestamp < messagePosition.publishTime()) {
                        return persistentTopic.getTopicCompactionService().findEntryByPublishTime(timestamp)
                                .thenApply(__ -> new MessageIdImpl(__.getLedgerId(), __.getEntryId(),
                                        topicName.getPartitionIndex()));
                    } else {
                        return findMessageIdByPublishTime(timestamp, persistentTopic.getManagedLedger());
                    }
                });
            });
    }

    private CompletableFuture<MessageId> findMessageIdByPublishTime(long timestamp, ManagedLedger managedLedger) {
        return managedLedger.asyncFindPosition(entry -> {
            try {
                long entryTimestamp = entry.getEntryTimestamp();
                return MessageImpl.isEntryPublishedEarlierThan(entryTimestamp, timestamp);
            } catch (Exception e) {
                log.error()
                        .attr("topic", topicName)
                        .exception(e)
                        .log("Error deserializing message for message position find");
            } finally {
                entry.release();
            }
            return false;
        }).thenApply(position -> {
            if (position == null) {
                return null;
            } else {
                return new MessageIdImpl(position.getLedgerId(), position.getEntryId(),
                    topicName.getPartitionIndex());
            }
        });
    }

    protected CompletableFuture<Response> internalPeekNthMessageAsync(String subName, int messagePosition,
                                                                      boolean authoritative) {
        return validateTopicOperationAsync(topicName, TopicOperation.PEEK_MESSAGES, subName)
        .thenCompose(__ -> {
            // If the topic name is a partition name, no need to get partition topic metadata again
            if (!topicName.isPartitioned()) {
                return getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                        .thenCompose(topicMetadata -> {
                            if (topicMetadata.partitions > 0) {
                                throw new RestException(Status.METHOD_NOT_ALLOWED,
                                        "Peek messages on a partitioned topic is not allowed");
                            }
                            return CompletableFuture.completedFuture(null);
                        });
            } else {
                return CompletableFuture.completedFuture(null);
            }
        }).thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(__ -> getTopicReferenceAsync(topicName))
        .thenCompose(topic -> {
            CompletableFuture<Entry> entry;
            if (!(topic instanceof PersistentTopic)) {
                log.error()
                        .attr("topic", topicName)
                        .attr("subscription", subName)
                        .log("Not supported operation of non-persistent topic");
                throw new RestException(Status.METHOD_NOT_ALLOWED,
                        "Peek messages on a non-persistent topic is not allowed");
            } else {
                if (AbstractReplicator.isReplicatorCursor(((PersistentTopic) topic).getReplicatorPrefix(), subName)) {
                    PersistentReplicator repl = getReplicatorReference(subName, (PersistentTopic) topic);
                    entry = repl.peekNthMessage(messagePosition);
                } else {
                    entry = findOrCreateSubscriptionAsync(subName, (PersistentTopic) topic)
                            .thenCompose(sub -> sub.peekNthMessage(messagePosition));
                }
            }
            return entry.thenApply(e -> Pair.of(e, (PersistentTopic) topic));
        }).thenCompose(entryTopicPair -> {
            Entry entry = entryTopicPair.getLeft();
            PersistentTopic persistentTopic = entryTopicPair.getRight();
            try {
                Response response = generateResponseWithEntry(entry, persistentTopic);
                return CompletableFuture.completedFuture(response);
            } catch (NullPointerException npe) {
                throw new RestException(Status.NOT_FOUND, "Message not found");
            } catch (Exception exception) {
                log.error()
                        .attr("position", messagePosition)
                        .attr("topic", topicName)
                        .attr("subscription", subName)
                        .exception(exception)
                        .log("Failed to peek message");
                throw new RestException(exception);
            } finally {
                if (entry != null) {
                    entry.release();
                }
            }
        });
    }

    protected CompletableFuture<Response> internalExamineMessageAsync(String initialPosition, long messagePosition,
                                                                      boolean authoritative) {
        long messagePositionLocal = messagePosition < 1 ? 1 : messagePosition;
        String initialPositionLocal = initialPosition == null ? "latest" : initialPosition;
        return validateTopicOperationAsync(topicName, TopicOperation.PEEK_MESSAGES)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(__ -> {
            if (!topicName.isPartitioned()) {
                return getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                        .thenCompose(partitionedTopicMetadata -> {
                            if (partitionedTopicMetadata.partitions > 0) {
                                throw new RestException(Status.METHOD_NOT_ALLOWED,
                                        "Examine messages on a partitioned topic is not allowed, "
                                                + "please try examine message on specific topic partition");
                            } else {
                                return CompletableFuture.completedFuture(null);
                            }
                        });
            }
            return CompletableFuture.completedFuture(null);
        }).thenCompose(__ -> getTopicReferenceAsync(topicName))
        .thenCompose(topic -> {
            if (!(topic instanceof PersistentTopic)) {
                log.error()
                        .attr("topic", topicName)
                        .log("Not supported operation of non-persistent topic");
                throw new RestException(Status.METHOD_NOT_ALLOWED,
                        "Examine messages on a non-persistent topic is not allowed");
            }
            try {
                PersistentTopic persistentTopic = (PersistentTopic) topic;
                long totalMessage = persistentTopic.getNumberOfEntries();
                if (totalMessage <= 0) {
                    throw new RestException(Status.PRECONDITION_FAILED,
                            "Could not examine messages due to the total message is zero");
                }
                Position startPosition = persistentTopic.getFirstPosition();

                long messageToSkip = initialPositionLocal.equals("earliest") ? messagePositionLocal :
                        totalMessage - messagePositionLocal + 1;
                CompletableFuture<Entry> future = new CompletableFuture<>();
                Position readPosition = persistentTopic.getPositionAfterN(startPosition, messageToSkip);
                persistentTopic.asyncReadEntry(readPosition, new AsyncCallbacks.ReadEntryCallback() {
                    @Override
                    public void readEntryComplete(Entry entry, Object ctx) {
                        future.complete(entry);
                    }

                    @Override
                    public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                        future.completeExceptionally(exception);
                    }

                    @Override
                    public String toString() {
                        return String.format("Topic [%s] internal examine message async",
                                PersistentTopicsBase.this.topicName);
                    }
                }, null);
                return future.thenApply(entry -> Pair.of(entry, (PersistentTopic) topic));
            } catch (ManagedLedgerException exception) {
                log.error()
                        .attr("position", messagePosition)
                        .attr("topic", topicName)
                        .exceptionMessage(exception)
                        .log("Failed to examine message");
                throw new RestException(exception);
            }
        }).thenApply(entryTopicPair -> {
            Entry entry = entryTopicPair.getLeft();
            PersistentTopic persistentTopic = entryTopicPair.getRight();
            try {
                return generateResponseWithEntry(entry, persistentTopic);
            } catch (IOException exception) {
                throw new RestException(exception);
            } finally {
                if (entry != null) {
                    entry.release();
                }
            }
        });
    }

    private Response generateResponseWithEntry(Entry entry, PersistentTopic persistentTopic) throws IOException {
        checkNotNull(entry);
        Position pos = entry.getPosition();
        ByteBuf metadataAndPayload = entry.getDataBuffer();
        boolean isEncrypted = false;

        long totalSize = metadataAndPayload.readableBytes();
        BrokerEntryMetadata brokerEntryMetadata = Commands.peekBrokerEntryMetadataIfExist(metadataAndPayload);
        MessageMetadata metadata = entry.getMessageMetadata();
        if (metadata == null) {
            metadata = Commands.parseMessageMetadata(metadataAndPayload);
        } else {
            Commands.skipMessageMetadata(metadataAndPayload);
        }

        ResponseBuilder responseBuilder = Response.ok();
        responseBuilder.header("X-Pulsar-Message-ID", pos.toString());

        Map<String, String> properties = metadata.getPropertiesList().stream()
                .collect(Collectors.toMap(KeyValue::getKey, KeyValue::getValue, (v1, v2) -> v2));
        responseBuilder.header("X-Pulsar-PROPERTY", new Gson().toJson(properties));

        if (brokerEntryMetadata != null) {
            if (brokerEntryMetadata.hasBrokerTimestamp()) {
                responseBuilder.header("X-Pulsar-Broker-Entry-METADATA-timestamp",
                        DateFormatter.format(brokerEntryMetadata.getBrokerTimestamp()));
            }
            if (brokerEntryMetadata.hasIndex()) {
                responseBuilder.header("X-Pulsar-Broker-Entry-METADATA-index", brokerEntryMetadata.getIndex());
            }
        }
        if (metadata.hasPublishTime()) {
            responseBuilder.header("X-Pulsar-publish-time", DateFormatter.format(metadata.getPublishTime()));
        }
        if (metadata.hasEventTime()) {
            responseBuilder.header("X-Pulsar-event-time", DateFormatter.format(metadata.getEventTime()));
        }
        if (metadata.hasDeliverAtTime()) {
            responseBuilder.header("X-Pulsar-deliver-at-time", DateFormatter.format(metadata.getDeliverAtTime()));
        }
        if (metadata.hasNumMessagesInBatch()) {
            responseBuilder.header("X-Pulsar-num-batch-message", metadata.getNumMessagesInBatch());
            responseBuilder.header("X-Pulsar-batch-size", totalSize
                    - metadata.getSerializedSize());
        }
        if (metadata.hasNullValue()) {
            responseBuilder.header("X-Pulsar-null-value", metadata.isNullValue());
        }
        if (metadata.hasNumChunksFromMsg()) {
            responseBuilder.header("X-Pulsar-PROPERTY-TOTAL-CHUNKS", Integer.toString(metadata.getNumChunksFromMsg()));
            responseBuilder.header("X-Pulsar-PROPERTY-CHUNK-ID", Integer.toString(metadata.getChunkId()));
        }
        responseBuilder.header("X-Pulsar-Is-Encrypted", metadata.getEncryptionKeysCount() > 0);

        if (metadata.hasProducerName()) {
            responseBuilder.header("X-Pulsar-producer-name", metadata.getProducerName());
        }
        if (metadata.hasSequenceId()) {
            responseBuilder.header("X-Pulsar-sequence-id", metadata.getSequenceId());
        }
        if (metadata.hasReplicatedFrom()) {
            responseBuilder.header("X-Pulsar-replicated-from", metadata.getReplicatedFrom());
        }
        for (String replicatedTo : metadata.getReplicateTosList()) {
            responseBuilder.header("X-Pulsar-replicated-to", replicatedTo);
        }
        if (metadata.hasPartitionKey()) {
            responseBuilder.header("X-Pulsar-partition-key", metadata.getPartitionKey());
        }
        if (metadata.hasCompression()) {
            responseBuilder.header("X-Pulsar-compression", metadata.getCompression());
        }
        if (metadata.hasUncompressedSize()) {
            responseBuilder.header("X-Pulsar-uncompressed-size", metadata.getUncompressedSize());
        }
        if (metadata.hasEncryptionAlgo()) {
            responseBuilder.header("X-Pulsar-encryption-algo", metadata.getEncryptionAlgo());
        }
        for (EncryptionKeys encryptionKeys : metadata.getEncryptionKeysList()) {
            responseBuilder.header("X-Pulsar-Base64-encryption-keys",
                    Base64.getEncoder().encodeToString(encryptionKeys.toByteArray()));
            isEncrypted = true;
        }
        if (metadata.hasEncryptionParam()) {
            responseBuilder.header("X-Pulsar-Base64-encryption-param",
                    Base64.getEncoder().encodeToString(metadata.getEncryptionParam()));
        }
        if (metadata.hasSchemaVersion()) {
            responseBuilder.header("X-Pulsar-Base64-schema-version",
                    Base64.getEncoder().encodeToString(metadata.getSchemaVersion()));
        }
        if (metadata.hasPartitionKeyB64Encoded()) {
            responseBuilder.header("X-Pulsar-partition-key-b64-encoded", metadata.isPartitionKeyB64Encoded());
        }
        if (metadata.hasOrderingKey()) {
            responseBuilder.header("X-Pulsar-Base64-ordering-key",
                    Base64.getEncoder().encodeToString(metadata.getOrderingKey()));
        }
        if (metadata.hasMarkerType()) {
            responseBuilder.header("X-Pulsar-marker-type", metadata.getMarkerType());
        }
        if (metadata.hasTxnidLeastBits()) {
            responseBuilder.header("X-Pulsar-txnid-least-bits", metadata.getTxnidLeastBits());
        }
        if (metadata.hasTxnidMostBits()) {
            responseBuilder.header("X-Pulsar-txnid-most-bits", metadata.getTxnidMostBits());
        }
        if (metadata.hasTxnidMostBits() && metadata.hasTxnidLeastBits()) {
            TxnID txnID = new TxnID(metadata.getTxnidMostBits(), metadata.getTxnidLeastBits());
            boolean isTxnAborted = persistentTopic.isTxnAborted(txnID, entry.getPosition());
            responseBuilder.header("X-Pulsar-txn-aborted", isTxnAborted);
            boolean isTxnUncommitted = persistentTopic.isTxnOngoing(txnID);
            responseBuilder.header("X-Pulsar-txn-uncommitted", isTxnUncommitted);
        }
        boolean isTxnConsumable = entry.getPosition()
                .compareTo(persistentTopic.getMaxReadPosition()) <= 0;
        responseBuilder.header("X-Pulsar-txn-consumable", isTxnConsumable);
        if (metadata.hasHighestSequenceId()) {
            responseBuilder.header("X-Pulsar-highest-sequence-id", metadata.getHighestSequenceId());
        }
        if (metadata.hasUuid()) {
            responseBuilder.header("X-Pulsar-uuid", metadata.getUuid());
        }
        if (metadata.hasNumChunksFromMsg()) {
            responseBuilder.header("X-Pulsar-num-chunks-from-msg", metadata.getNumChunksFromMsg());
        }
        if (metadata.hasTotalChunkMsgSize()) {
            responseBuilder.header("X-Pulsar-total-chunk-msg-size", metadata.getTotalChunkMsgSize());
        }
        if (metadata.hasChunkId()) {
            responseBuilder.header("X-Pulsar-chunk-id", metadata.getChunkId());
        }
        if (metadata.hasNullPartitionKey()) {
            responseBuilder.header("X-Pulsar-null-partition-key", metadata.isNullPartitionKey());
        }

        // Decode if needed
        CompressionCodec codec = CompressionCodecProvider
                .getCompressionCodec(isEncrypted ? NONE : metadata.getCompression());
        ByteBuf uncompressedPayload = codec.decode(metadataAndPayload, metadata.getUncompressedSize(),
                persistentTopic.getBrokerService().pulsar().getConfiguration().getMaxMessageUncompressedSize());

        // Copy into a heap buffer for output stream compatibility
        ByteBuf data = PulsarByteBufAllocator.DEFAULT.heapBuffer(uncompressedPayload.readableBytes(),
                uncompressedPayload.readableBytes());
        data.writeBytes(uncompressedPayload);
        uncompressedPayload.release();

        StreamingOutput stream = output -> {
            output.write(data.array(), data.arrayOffset(), data.readableBytes());
            data.release();
        };

        return responseBuilder.entity(stream).build();
    }

    protected CompletableFuture<PersistentOfflineTopicStats> internalGetBacklogAsync(boolean authoritative) {
        // Validate that namespace exists, throw 404 if it doesn't exist
        // note that we do not want to load the topic and hence skip authorization check
        return validateGlobalNamespaceOwnershipAsync(namespaceName)
                .thenCompose(__ -> namespaceResources().getPoliciesAsync(namespaceName))
                .thenCompose(__ -> {
                    PersistentOfflineTopicStats offlineTopicStats =
                            pulsar().getBrokerService().getOfflineTopicStat(topicName);
                    if (offlineTopicStats != null) {
                        // offline topic stat has a cost - so use cached value until TTL
                        long elapsedMs = System.currentTimeMillis() - offlineTopicStats.statGeneratedAt.getTime();
                        if (TimeUnit.MINUTES.convert(elapsedMs, TimeUnit.MILLISECONDS) < OFFLINE_TOPIC_STAT_TTL_MINS) {
                            return CompletableFuture.completedFuture(offlineTopicStats);
                        }
                    }

                    return pulsar().getBrokerService().getManagedLedgerConfig(topicName)
                            .thenCompose(config -> {
                                ManagedLedgerOfflineBacklog offlineTopicBacklog =
                                        new ManagedLedgerOfflineBacklog(config.getDigestType(), config.getPassword(),
                                                pulsar().getAdvertisedAddress(), false);
                                return offlineTopicBacklog.estimateUnloadedTopicBacklogAsync(
                                                pulsar().getBrokerService()
                                                        .getManagedLedgerFactoryForTopic(topicName,
                                                                config.getStorageClassName()),
                                                topicName, pulsar().getExecutor())
                                        .thenApply(estimateOfflineTopicStats -> {
                                            pulsar().getBrokerService()
                                                    .cacheOfflineTopicStats(topicName, estimateOfflineTopicStats);
                                            return estimateOfflineTopicStats;
                                        });
                            });

                });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Map<BacklogQuota.BacklogQuotaType, BacklogQuota>> internalGetBacklogQuota(
            boolean applied, boolean isGlobal) {
        return getTopicPolicyLayersAsyncWithRetry(topicName, applied, isGlobal)
            .thenApply(layers -> {
                Map<BacklogQuota.BacklogQuotaType, BacklogQuota> quotaMap = new HashMap<>();
                // The layers are in the order of precedence: a quota of one type set in an earlier layer wins.
                for (TopicPolicies layer : layers) {
                    if (layer.getBackLogQuotaMap() != null) {
                        layer.getBackLogQuotaMap().forEach((key, value) ->
                                quotaMap.putIfAbsent(BacklogQuota.BacklogQuotaType.valueOf(key), value));
                    }
                }
                if (applied) {
                    // The broker resolves each quota type on its own: the topic value, else the namespace value,
                    // else the broker default. Fill in every type the topic policies do not set.
                    for (BacklogQuota.BacklogQuotaType backlogQuotaType : BacklogQuota.BacklogQuotaType.values()) {
                        quotaMap.computeIfAbsent(backlogQuotaType,
                                type -> namespaceBacklogQuota(namespaceName, type));
                    }
                }
                return quotaMap;
        });
    }

    protected void internalGetBacklogSizeByMessageId(AsyncResponse asyncResponse,
                                                     MessageIdImpl messageId, boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.GET_BACKLOG_SIZE)
        .thenCompose(__ -> {
            // If the topic name is a partition name, no need to get partition topic metadata again
            if (!topicName.isPartitioned()) {
                return getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                        .thenCompose(topicMetadata -> {
                            if (topicMetadata.partitions > 0) {
                                log.warn()
                                        .attr("topic", topicName)
                                        .log("Not supported calculate backlog size operation on partitioned-topic");
                                // Fail the chain so it stops here; the handler below answers with the 405.
                                throw new RestException(Status.METHOD_NOT_ALLOWED,
                                        "calculate backlog size is not allowed for partitioned-topic");
                            }
                            return CompletableFuture.completedFuture(null);
                        });
            } else {
                return CompletableFuture.completedFuture(null);
            }
        }).thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(unused -> getTopicReferenceAsync(topicName))
        .thenAccept(t -> {
            PersistentTopic topic = (PersistentTopic) t;
            Position pos = PositionFactory.create(messageId.getLedgerId(),
                    messageId.getEntryId());
            if (topic == null) {
                asyncResponse.resume(new RestException(Status.NOT_FOUND,
                        getTopicNotFoundErrorMessage(topicName.toString())));
                return;
            }
            ManagedLedger managedLedger = topic.getManagedLedger();
            if (messageId.getLedgerId() == -1) {
                asyncResponse.resume(managedLedger.getTotalSize());
            } else {
                asyncResponse.resume(managedLedger.getEstimatedBacklogSize(pos));
            }
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to get backlog size for topic");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected CompletableFuture<Void> internalSetBacklogQuota(BacklogQuota.BacklogQuotaType backlogQuotaType,
                                                              BacklogQuotaImpl backlogQuota, boolean isGlobal) {
        BacklogQuota.BacklogQuotaType finalBacklogQuotaType = backlogQuotaType == null
                ? BacklogQuota.BacklogQuotaType.destination_storage : backlogQuotaType;
        try {
            // Null value means delete backlog quota.
            if (backlogQuota != null) {
                backlogQuota.validate();
            }
        } catch (IllegalArgumentException e) {
            RestException restException = new RestException(Status.BAD_REQUEST, String.format("Set namespace[%s]"
                + " backlog quota failed because the data validation failed. %s", namespaceName, e.getMessage()));
            return CompletableFuture.failedFuture(restException);
        }

        return validatePoliciesReadOnlyAccessAsync()
                .thenCompose(__ -> getTopicPoliciesAsyncWithRetry(topicName, isGlobal))
                .thenCompose(op -> {
                    TopicPolicies topicPolicies = op.orElseGet(TopicPolicies::new);
                    return getRetentionPoliciesAsync(topicName, topicPolicies)
                            .thenCompose(retentionPolicies -> {
                                if (!checkBacklogQuota(backlogQuota, retentionPolicies)) {
                                    log.warn()
                                            .attr("topic", topicName)
                                            .log("Failed to update backlog configuration for topic: conflicts with"
                                                    + " retention quota");
                                    return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                                            "Backlog Quota exceeds configured retention quota for topic. "
                                                    + "Please increase retention quota and retry"));
                                }
                                return pulsar().getTopicPoliciesService()
                                        .updateTopicPoliciesAsync(topicName, isGlobal, backlogQuota == null,
                                                policies -> {
                                            if (backlogQuota != null) {
                                                policies.getBackLogQuotaMap()
                                                        .put(finalBacklogQuotaType.name(), backlogQuota);
                                            } else {
                                                policies.getBackLogQuotaMap().remove(finalBacklogQuotaType.name());
                                            }
                                            Map<String, BacklogQuotaImpl> backLogQuotaMap =
                                                    policies.getBackLogQuotaMap();
                                            try {
                                                log.info()
                                                        .attr("namespace", namespaceName)
                                                        .attr("topic", topicName.getLocalName())
                                                        .attr("backlogQuotaMap",
                                                                objectWriter().writeValueAsString(backLogQuotaMap))
                                                        .log("Successfully updated backlog quota map");
                                            } catch (JsonProcessingException ignore) {
                                            }
                                        });
                            });
                });
    }

    protected CompletableFuture<Void> internalSetReplicationClusters(List<String> clusterIds, boolean isGlobal) {
        if (CollectionUtils.isEmpty(clusterIds)) {
            return CompletableFuture.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "ClusterIds should not be null or empty"));
        }
        Set<String> replicationClustersSet = Sets.newHashSet(clusterIds);
        return validatePoliciesReadOnlyAccessAsync()
                .thenCompose(__ -> {
                    // Set a topic-level replicated clusters that do not contain local cluster is not meaningful, except
                    // the following scenario: User has two clusters, which enabled Geo-Replication through a global
                    // metadata store, the resources named partitioned topic metadata and the resource namespace-level
                    // "replicated clusters" are shared between multi clusters. Pulsar can hardly delete a specify
                    // partitioned topic. To support this use case, the following steps can implement it:
                    // 1. set a global topic-level replicated clusters that do not contain local cluster.
                    // 2. the local cluster will remove the subtopics automatically, and remove the schemas and local
                    //    topic policies. Just leave the global topic policies there, which prevents the namespace level
                    //    replicated clusters policy taking affect.
                    boolean clustersDoesNotContainsLocal = CollectionUtils.isEmpty(clusterIds)
                            || !clusterIds.contains(pulsar().getConfig().getClusterName());
                    if (clustersDoesNotContainsLocal && !isGlobal) {
                        return FutureUtil.failedFuture(new RestException(Response.Status.PRECONDITION_FAILED,
                                "Can not remove local cluster from the local topic-level replication clusters policy"));
                    }
                    if (isGlobal) {
                        return getNamespacePoliciesAsync(namespaceName).thenCompose(v -> {
                            // Since global policies depends on namespace level replication, users only can set global
                            // policies when namespace level replication exists. Otherwise, the policies will never be
                            // copied to the remote side, which is meaningless.
                            if (v == null || v.replication_clusters.size() < 2) {
                                return FutureUtil.failedFuture(new RestException(Response.Status.PRECONDITION_FAILED,
                                    "Please do not use the global topic level policy when namespace-level replication"
                                    + " is not enabled, because the global level policy relies on namespace-level"
                                    + " replication"));
                            }
                            for (String clusterId : clusterIds) {
                                if (v.replication_clusters.contains(clusterId)) {
                                    continue;
                                }
                                return FutureUtil.failedFuture(new RestException(Response.Status.PRECONDITION_FAILED,
                                    "The policies at the global topic level will only be copied to the clusters"
                                    + " included in the namespace level replication. Therefore, please do not set the"
                                    + " policies including other clusters"));
                            }
                            return CompletableFuture.completedFuture(null);
                        });
                    }
                    return CompletableFuture.completedFuture(null);
                })
                .thenCompose(__ -> clustersAsync())
                .thenCompose(clusters -> {
                    List<CompletableFuture<Void>> futures = new ArrayList<>(replicationClustersSet.size());
                    for (String clusterId : replicationClustersSet) {
                        if (!clusters.contains(clusterId)) {
                            throw new RestException(Status.FORBIDDEN, "Invalid cluster id: " + clusterId);
                        }
                        futures.add(validatePeerClusterConflictAsync(clusterId, replicationClustersSet));
                        futures.add(validateClusterForTenantAsync(namespaceName.getTenant(), clusterId));
                    }
                    return FutureUtil.waitForAll(futures);
                }).thenCompose(__ -> {
                    if (!pulsar().getConfig().isCreateTopicToRemoteClusterForReplication()) {
                        log.info()
                                .attr("topic", topicName)
                                .attr("clusters", replicationClustersSet.stream().filter(v ->
                                        !pulsar().getConfig().getClusterName().equals(v)).collect(Collectors
                                                .toList())).log("Skip creating partitioned for topic for the remote"
                                                        + " clusters");
                        return CompletableFuture.completedFuture(null);
                    }
                    // Sync to create partitioned topic on the remote cluster if needed.
                    TopicName topicNameWithoutPartition = TopicName.get(topicName.getPartitionedTopicName());
                    return pulsar().getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                        .getPartitionedTopicMetadataAsync(topicNameWithoutPartition).thenCompose(topicMetaOp -> {
                            // Skip to create topic if the topic is non-partitioned, because the replicator will create
                            // it automatically.
                            if (topicMetaOp.isEmpty()) {
                                return CompletableFuture.completedFuture(null);
                            }
                                return FutureUtil.waitForAll(
                                        internalCreatePartitionedTopicToReplicatedClustersInBackground(
                                                replicationClustersSet, topicMetaOp.get().partitions).values());
                        });
                })
                .thenCompose(__ -> pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal,
                        false, policies -> {
                    policies.setReplicationClusters(clusterIds);
                    log.info()
                            .attr("namespace", namespaceName)
                            .attr("topic", topicName.getLocalName())
                            .attr("clusters", policies.getReplicationClusters())
                            .log("Successfully set replication clusters");
                })); // Replication clusters are typically local policy
    }

    protected CompletableFuture<Void> internalRemoveReplicationClusters(boolean isGlobal) {
        return validatePoliciesReadOnlyAccessAsync()
                .thenCompose(__ -> pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal,
                        true, policies -> {
                    policies.setReplicationClusters(null);
                    log.info()
                            .attr("namespace", namespaceName)
                            .attr("topic", topicName.getLocalName())
                            .log("Successfully removed replication clusters (set to null)");
                }));
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Boolean> internalGetDeduplication(boolean applied, boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, TopicPolicies::getDeduplicationEnabled)
            .thenApply(op -> op
                .orElseGet(() -> {
                    if (applied) {
                        Boolean enabled = getNamespacePolicies(namespaceName).deduplicationEnabled;
                        return enabled == null ? config().isBrokerDeduplicationEnabled() : enabled;
                    }
                    return null;
                }));
    }

    protected CompletableFuture<Void> internalSetDeduplication(Boolean enabledToSet, boolean isGlobal) {
        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, enabledToSet == null, policies -> {
                    policies.setDeduplicationEnabled(enabledToSet);
                });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Integer> internalGetSubscriptionExpirationTime(boolean applied, boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal,
                TopicPolicies::getSubscriptionExpirationTimeInMinutes)
                .thenApply(op -> op
                        .orElseGet(() -> {
                            if (applied) {
                                Integer namespacePolicy = getNamespacePolicies(namespaceName)
                                        .subscription_expiration_time_minutes;
                                return namespacePolicy == null
                                        ? config().getSubscriptionExpirationTimeMinutes()
                                        : namespacePolicy;
                            }
                            return null;
                        }));
    }

    protected CompletableFuture<Void> internalSetSubscriptionExpirationTime(Integer expirationTimeToSet,
                                                                            boolean isGlobal) {
        if (expirationTimeToSet != null && expirationTimeToSet < 0) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "Invalid value for subscription expiration time"));
        }

        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, expirationTimeToSet == null, policies -> {
                    policies.setSubscriptionExpirationTimeInMinutes(expirationTimeToSet);
                    log.info()
                            .attr("namespace", namespaceName)
                            .attr("topic", topicName.getLocalName())
                            .attr("expirationTime", expirationTimeToSet)
                            .log("Successfully set topic subscription expiration time");
                });
    }

    protected CompletableFuture<Integer> internalGetMessageTTL(boolean applied, boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, TopicPolicies::getMessageTTLInSeconds)
            .thenCompose(op -> {
                Integer topicTTL = op.orElse(null);
                if (topicTTL != null || !applied) {
                    return CompletableFuture.completedFuture(topicTTL);
                }
                return getNamespacePoliciesAsync(namespaceName).thenApply(policies -> {
                    Integer otherLevelTTL = policies.message_ttl_in_seconds;
                    return otherLevelTTL == null ? pulsar().getConfiguration().getTtlDurationDefaultInSeconds()
                            : otherLevelTTL;
                });
            });
    }

    protected CompletableFuture<Void> internalSetMessageTTL(Integer ttlInSecondToSet, boolean isGlobal) {
        //Validate message ttl value.
        if (ttlInSecondToSet != null && ttlInSecondToSet < 0) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "Invalid value for message TTL"));
        }

        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, ttlInSecondToSet == null, policies -> {
                    policies.setMessageTTLInSeconds(ttlInSecondToSet);
                    log.info()
                            .attr("namespace", namespaceName)
                            .attr("topic", topicName.getLocalName())
                            .attr("ttl", ttlInSecondToSet)
                            .log("Successfully set topic message ttl");
                });
    }

    private CompletableFuture<RetentionPolicies> getRetentionPoliciesAsync(TopicName topicName,
                                                                           TopicPolicies topicPolicies) {
        RetentionPolicies retentionPolicies = topicPolicies.getRetentionPolicies();
        if (retentionPolicies != null) {
            return CompletableFuture.completedFuture(retentionPolicies);
        }
        return getNamespacePoliciesAsync(topicName.getNamespaceObject())
                .thenApply(policies -> policies.retention_policies);
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<RetentionPolicies> internalGetRetention(boolean applied, boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, TopicPolicies::getRetentionPolicies)
            .thenApply(op -> op.orElseGet(() -> {
                if (applied) {
                    RetentionPolicies policies = getNamespacePolicies(namespaceName).retention_policies;
                    return policies == null ? new RetentionPolicies(
                            config().getDefaultRetentionTimeInMinutes(), config().getDefaultRetentionSizeInMB())
                            : policies;
                }
                return null;
            }));
    }

    protected CompletableFuture<Void> internalSetRetention(RetentionPolicies retentionToSet, boolean isGlobal) {
        validateRetentionPolicies(retentionToSet);
        if (retentionToSet == null) {
            return CompletableFuture.completedFuture(null);
        }
        return getNamespacePoliciesAsync(topicName.getNamespaceObject())
                .thenCompose(currentNamespacePolicies -> getTopicPoliciesAsyncWithRetry(topicName, isGlobal)
                        .thenCompose(op -> {
                            TopicPolicies currentTopicPolicies = op.orElseGet(TopicPolicies::new);
                            for (BacklogQuota.BacklogQuotaType backlogQuotaType :
                                    BacklogQuota.BacklogQuotaType.values()) {
                                BacklogQuota backlogQuota =
                                        currentTopicPolicies.getBackLogQuotaMap().get(backlogQuotaType.name());
                                if (backlogQuota == null) {
                                    backlogQuota = currentNamespacePolicies.backlog_quota_map.get(backlogQuotaType);
                                }
                                if (!checkBacklogQuota(backlogQuota, retentionToSet)) {
                                    log.warn()
                                            .attr("topic", topicName)
                                            .log("Failed to update retention quota configuration for topic:"
                                                    + " conflicts with retention quota");
                                    return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                                            "Retention Quota must exceed configured backlog quota for topic. "
                                                    + "Please increase retention quota and retry"));
                                }
                            }
                            return pulsar().getTopicPoliciesService()
                                    .updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
                                        policies.setRetentionPolicies(retentionToSet);
                                    });
                        }));
    }

    protected CompletableFuture<Void> internalRemoveRetention(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setRetentionPolicies(null);
        });
    }

    protected CompletableFuture<Void> internalSetDispatcherPauseOnAckStatePersistent(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
            policies.setDispatcherPauseOnAckStatePersistentEnabled(true);
        });
    }

    protected CompletableFuture<Void> internalRemoveDispatcherPauseOnAckStatePersistent(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setDispatcherPauseOnAckStatePersistentEnabled(false);
        });
    }

    protected CompletableFuture<Boolean> internalGetDispatcherPauseOnAckStatePersistent(boolean applied,
                                                                                        boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal,
                TopicPolicies::getDispatcherPauseOnAckStatePersistentEnabled)
            .thenCompose(op -> {
                Boolean topicPolicy = op.orElse(null);
                if (topicPolicy != null) {
                    return CompletableFuture.completedFuture(topicPolicy);
                }
                if (!applied) {
                    return CompletableFuture.completedFuture(false);
                }
                return getNamespacePoliciesAsync(namespaceName).thenApply(namespacePolicies -> {
                    Boolean namespacePolicy = namespacePolicies.dispatcherPauseOnAckStatePersistentEnabled;
                    return namespacePolicy == null
                            ? config().isDispatcherPauseOnAckStatePersistentEnabled()
                            : namespacePolicy;
                });
            });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<PersistencePolicies> internalGetPersistence(boolean applied, boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, TopicPolicies::getPersistence)
            .thenApply(op -> op
                .orElseGet(() -> {
                    if (applied) {
                        PersistencePolicies namespacePolicy = getNamespacePolicies(namespaceName)
                                .persistence;
                        return namespacePolicy == null
                                ? new PersistencePolicies(
                                pulsar().getConfiguration().getManagedLedgerDefaultEnsembleSize(),
                                pulsar().getConfiguration().getManagedLedgerDefaultWriteQuorum(),
                                pulsar().getConfiguration().getManagedLedgerDefaultAckQuorum(),
                                pulsar().getConfiguration().getManagedLedgerDefaultMarkDeleteRateLimit())
                                : namespacePolicy;
                    }
                    return null;
                }));
    }

    protected CompletableFuture<Void> internalSetPersistence(PersistencePolicies persistencePoliciesToSet,
                                                             boolean isGlobal) {
        validatePersistencePolicies(persistencePoliciesToSet);
        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, persistencePoliciesToSet == null, policies -> {
                    policies.setPersistence(persistencePoliciesToSet);
                });
    }

    protected CompletableFuture<Void> internalRemovePersistence(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setPersistence(null);
        });
    }

    protected CompletableFuture<Void> internalSetMaxMessageSize(Integer maxMessageSizeToSet, boolean isGlobal) {
        if (maxMessageSizeToSet != null && (maxMessageSizeToSet < 0
                || maxMessageSizeToSet > config().getMaxMessageSize())) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "topic-level maxMessageSize must be greater than or equal to 0 "
                            + "and must be smaller than that in the broker-level"));
        }

        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, maxMessageSizeToSet == null, policies -> {
                    policies.setMaxMessageSize(maxMessageSizeToSet);
                });
    }

    protected CompletableFuture<Optional<Integer>> internalGetMaxMessageSize(boolean isGlobal) {
        return getTopicPoliciesAsyncWithRetry(topicName, isGlobal)
                .thenApply(op -> op.map(TopicPolicies::getMaxMessageSize));
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Integer> internalGetMaxProducers(boolean applied, boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, TopicPolicies::getMaxProducerPerTopic)
            .thenApply(op -> op
                .orElseGet(() -> {
                    if (applied) {
                        Integer maxProducer = getNamespacePolicies(namespaceName).max_producers_per_topic;
                        return maxProducer == null ? config().getMaxProducersPerTopic() : maxProducer;
                    }
                    return null;
                }));
    }

    protected CompletableFuture<Void> internalSetMaxProducers(Integer maxProducersToSet, boolean isGlobal) {
        if (maxProducersToSet != null && maxProducersToSet < 0) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "maxProducers must be 0 or more"));
        }
        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, maxProducersToSet == null, policies -> {
                    policies.setMaxProducerPerTopic(maxProducersToSet);
                });
    }

    protected CompletableFuture<Optional<Integer>> internalGetMaxSubscriptionsPerTopic(boolean isGlobal) {
        return getTopicPoliciesAsyncWithRetry(topicName, isGlobal)
                .thenApply(op -> op.map(TopicPolicies::getMaxSubscriptionsPerTopic));
    }

    protected CompletableFuture<Void> internalSetMaxSubscriptionsPerTopic(Integer maxSubscriptionsToSet,
                                                                          boolean isGlobal) {
        if (maxSubscriptionsToSet != null && maxSubscriptionsToSet < 0) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "maxSubscriptionsPerTopic must be 0 or more"));
        }

        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, maxSubscriptionsToSet == null, policies -> {
                    policies.setMaxSubscriptionsPerTopic(maxSubscriptionsToSet);
                });
    }

    protected CompletableFuture<DispatchRateImpl> internalGetReplicatorDispatchRate(boolean applied, boolean isGlobal) {
        return getRatePolicyAsync(applied, isGlobal,
                TopicPolicies::getReplicatorDispatchRate,
                (namespacePolicies, clusterName) -> namespacePolicies.replicatorDispatchRate.get(clusterName),
                this::replicatorDispatchRate,
                DispatchRateImpl::normalize);
    }

    protected CompletableFuture<Void> internalSetReplicatorDispatchRate(DispatchRateImpl dispatchRateToSet,
                                                                        boolean isGlobal) {
        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, dispatchRateToSet == null, policies -> {
                    policies.setReplicatorDispatchRate(dispatchRateToSet);
                });
    }

    protected CompletableFuture<Void> preValidation(boolean authoritative) {
        if (!config().isTopicLevelPoliciesEnabled()) {
            return FutureUtil.failedFuture(new RestException(Status.METHOD_NOT_ALLOWED,
                    "Topic level policies is disabled, to enable the topic level policy and retry."));
        }
        if (topicName.isPartitioned()) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "Not allowed to set/get topic policy for a partition"));
        }
        return validateGlobalNamespaceOwnershipAsync(namespaceName)
                .thenCompose(__ -> checkTopicExistsAsync(topicName))
                .thenCompose(topicExistsInfo -> {
                    if (!topicExistsInfo.isExists()) {
                        topicExistsInfo.recycle();
                        throw new RestException(Status.NOT_FOUND, getTopicNotFoundErrorMessage(topicName.toString()));
                    } else {
                        return getPartitionedTopicMetadataAsync(topicName, false, false)
                            .thenCompose(metadata -> {
                                if (metadata.partitions > 0) {
                                    return validateTopicOwnershipAsync(TopicName.get(topicName.toString()
                                    + PARTITIONED_TOPIC_SUFFIX + 0), authoritative);
                                } else {
                                    return validateTopicOwnershipAsync(topicName, authoritative);
                                }
                        });
                    }
        });
    }

    protected CompletableFuture<Void> internalRemoveMaxProducers(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setMaxProducerPerTopic(null);
        });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Integer> internalGetMaxConsumers(boolean applied, boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, TopicPolicies::getMaxConsumerPerTopic)
            .thenApply(op -> op
                .orElseGet(() -> {
                    if (applied) {
                        Integer maxConsumer = getNamespacePolicies(namespaceName).max_consumers_per_topic;
                        return maxConsumer == null ? config().getMaxConsumersPerTopic() : maxConsumer;
                    }
                    return null;
                }));
    }

    protected CompletableFuture<Void> internalSetMaxConsumers(Integer maxConsumersToSet, boolean isGlobal) {
        if (maxConsumersToSet != null && maxConsumersToSet < 0) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "maxConsumers must be 0 or more"));
        }
        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, maxConsumersToSet == null, policies -> {
                    policies.setMaxConsumerPerTopic(maxConsumersToSet);
                });
    }

    protected CompletableFuture<Void> internalRemoveMaxConsumers(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setMaxConsumerPerTopic(null);
        });
    }

    protected CompletableFuture<MessageId> internalTerminateAsync(boolean authoritative) {
        if (SystemTopicNames.isSystemTopic(topicName)) {
            return FutureUtil.failedFuture(new RestException(Status.METHOD_NOT_ALLOWED,
                    "Termination of a system topic is not allowed"));
        }

        return validateTopicOperationAsync(topicName, TopicOperation.TERMINATE)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(__ -> getPartitionedTopicMetadataAsync(topicName, authoritative, false))
        .thenAccept(partitionMetadata -> {
            if (partitionMetadata.partitions > 0) {
                throw new RestException(Status.METHOD_NOT_ALLOWED,
                        "Termination of a partitioned topic is not allowed");
            }
        })
        .thenCompose(__ -> getTopicReferenceAsync(topicName))
        .thenCompose(topic -> {
            if (!(topic instanceof PersistentTopic)) {
                throw new RestException(Status.METHOD_NOT_ALLOWED,
                        "Termination of a non-persistent topic is not allowed");
            }
            return ((PersistentTopic) topic).terminate();
        });
    }

    protected void internalTerminatePartitionedTopic(AsyncResponse asyncResponse, boolean authoritative) {
        if (topicName.isPartitioned()) {
            String msg = "Termination of a non-partitioned topic is not allowed using partitioned-terminate"
                    + ", please use terminate commands";
            log.error().attr("topic", topicName).attr("msg", msg).log("");
            asyncResponse.resume(new RestException(Status.METHOD_NOT_ALLOWED, msg));
            return;
        }
        validateTopicOperationAsync(topicName, TopicOperation.TERMINATE)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(unused -> getPartitionedTopicMetadataAsync(topicName, authoritative, false))
        .thenAccept(partitionMetadata -> {
            if (partitionMetadata.partitions == 0) {
                String msg = "Termination of a non-partitioned topic is not allowed using partitioned-terminate"
                        + ", please use terminate commands";
                log.error().attr("topic", topicName).attr("msg", msg).log("");
                asyncResponse.resume(new RestException(Status.METHOD_NOT_ALLOWED, msg));
                return;
            }
            if (partitionMetadata.partitions > 0) {
                Map<Integer, MessageId> messageIds = new ConcurrentHashMap<>(partitionMetadata.partitions);
                final List<CompletableFuture<MessageId>> futures =
                        new ArrayList<>(partitionMetadata.partitions);

                for (int i = 0; i < partitionMetadata.partitions; i++) {
                    TopicName topicNamePartition = topicName.getPartition(i);
                    try {
                        int finalI = i;
                        futures.add(pulsar().getAdminClient().topics()
                                .terminateTopicAsync(topicNamePartition.toString())
                                .whenComplete((messageId, throwable) -> {
                                    if (throwable != null) {
                                        log.error()
                                                .attr("topic", topicNamePartition)
                                                .exception(throwable)
                                                .log("Failed to terminate topic");
                                    } else {
                                        messageIds.put(finalI, messageId);
                                    }
                                }));
                    } catch (Exception e) {
                        log.error()
                                .attr("topic", topicNamePartition)
                                .exception(e)
                                .log("Failed to terminate topic");
                        throw new RestException(e);
                    }
                }
                FutureUtil.waitForAll(futures).handle((result, exception) -> {
                    if (exception != null) {
                        Throwable t = FutureUtil.unwrapCompletionException(exception);
                        if (t instanceof NotFoundException notFound) {
                            asyncResponse.resume(new RestException(notFound));
                        } else {
                            log.error()
                                    .attr("topic", topicName)
                                    .exception(t)
                                    .log("Failed to terminate topic");
                            resumeAsyncResponseExceptionally(asyncResponse, t);
                        }
                        return null;
                    }
                    asyncResponse.resume(messageIds);
                    return null;
                });
            }
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to terminate topic");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected void internalExpireMessagesByTimestamp(AsyncResponse asyncResponse, String subName,
                                                     int expireTimeInSeconds, boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.EXPIRE_MESSAGES, subName)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(__ ->
            // If the topic name is a partition name, no need to get partition topic metadata again
            getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                    .thenCompose(partitionMetadata -> {
                        if (topicName.isPartitioned()) {
                            return internalExpireMessagesByTimestampForSinglePartitionAsync
                                    (partitionMetadata, subName, expireTimeInSeconds)
                                    .thenAccept(unused3 ->
                                            asyncResponse.resume(Response.noContent().build()));
                        } else {
                            if (partitionMetadata.partitions > 0) {
                                return CompletableFuture.completedFuture(null).thenAccept(unused -> {
                                    final List<CompletableFuture<Void>> futures = new ArrayList<>();

                                    // expire messages for each partition topic
                                    for (int i = 0; i < partitionMetadata.partitions; i++) {
                                        TopicName topicNamePartition = topicName.getPartition(i);
                                        try {
                                            futures.add(pulsar()
                                                    .getAdminClient()
                                                    .topics()
                                                    .expireMessagesAsync(topicNamePartition.toString(),
                                                            subName, expireTimeInSeconds));
                                        } catch (Exception e) {
                                            log.error()
                                                    .attr("expireTimeInSeconds", expireTimeInSeconds)
                                                    .attr("topic", topicNamePartition)
                                                    .exception(e)
                                                    .log("Failed to expire messages");
                                            asyncResponse.resume(new RestException(e));
                                            return;
                                        }
                                    }

                                    waitForPartitionOperations(futures).handle((result, exception) -> {
                                        if (exception != null) {
                                            Throwable t = FutureUtil.unwrapCompletionException(exception);
                                            if (t instanceof NotFoundException) {
                                                asyncResponse.resume(new RestException(Status.NOT_FOUND,
                                                        getSubNotFoundErrorMessage(topicName.toString(),
                                                                subName)));
                                                return null;
                                            } else {
                                                if (t instanceof PulsarAdminException) {
                                                    log.warn()
                                                            .attr("expireTimeInSeconds", expireTimeInSeconds)
                                                            .attr("topic", topicName)
                                                            .exceptionMessage(t)
                                                            .log("Failed to expire messages");
                                                } else {
                                                    log.error()
                                                            .attr("expireTimeInSeconds", expireTimeInSeconds)
                                                            .attr("topic", topicName)
                                                            .exception(t)
                                                            .log("Failed to expire messages");
                                                }
                                                resumeAsyncResponseExceptionally(asyncResponse, t);
                                                return null;
                                            }
                                        }
                                        asyncResponse.resume(Response.noContent().build());
                                        return null;
                                    });
                                });
                            } else {
                                return internalExpireMessagesByTimestampForSinglePartitionAsync
                                        (partitionMetadata, subName, expireTimeInSeconds)
                                        .thenAccept(unused ->
                                                asyncResponse.resume(Response.noContent().build()));
                            }
                        }
                    })
        ).exceptionally(ex -> {
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(cause)) {
                if (cause instanceof RestException) {
                    log.warn()
                            .attr("expireTimeInSeconds", expireTimeInSeconds)
                            .attr("topic", topicName)
                            .exceptionMessage(cause)
                            .log("Failed to expire messages");
                } else {
                    log.error()
                            .attr("expireTimeInSeconds", expireTimeInSeconds)
                            .attr("topic", topicName)
                            .exception(cause)
                            .log("Failed to expire messages");
                }
            }
            resumeAsyncResponseExceptionally(asyncResponse, cause);
            return null;
        });
    }

    private CompletableFuture<Void> internalExpireMessagesByTimestampForSinglePartitionAsync(
            PartitionedTopicMetadata partitionMetadata, String subName, int expireTimeInSeconds) {
        if (!topicName.isPartitioned() && partitionMetadata.partitions > 0) {
            String msg = "This method should not be called for partitioned topic";
            return FutureUtil.failedFuture(new IllegalStateException(msg));
        } else {
            final CompletableFuture<Void> resultFuture = new CompletableFuture<>();
            getTopicReferenceAsync(topicName).thenAccept(t -> {
                 if (t == null) {
                     resultFuture.completeExceptionally(new RestException(Status.NOT_FOUND,
                             getTopicNotFoundErrorMessage(topicName.toString())));
                     return;
                 }
                if (!(t instanceof PersistentTopic)) {
                    resultFuture.completeExceptionally(new RestException(Status.METHOD_NOT_ALLOWED,
                            "Expire messages on a non-persistent topic is not allowed"));
                    return;
                }
                PersistentTopic topic = (PersistentTopic) t;

                final MessageExpirer messageExpirer;
                Optional<String> remoteCluster =
                        AbstractReplicator.getRemoteCluster(topic.getReplicatorPrefix(), subName);
                if (remoteCluster.isPresent()) {
                    messageExpirer = (PersistentReplicator) topic.getPersistentReplicator(remoteCluster.get());
                } else {
                    messageExpirer = topic.getSubscription(subName);
                }
                if (messageExpirer == null) {
                    final String message = remoteCluster.isPresent()
                            ? "Replicator not found" : getSubNotFoundErrorMessage(topicName.toString(), subName);
                    resultFuture.completeExceptionally(new RestException(Status.NOT_FOUND, message));
                    return;
                }
                if (messageExpirer.expireMessages(expireTimeInSeconds)) {
                    log.info()
                            .attr("expireTimeInSeconds", expireTimeInSeconds)
                            .attr("topic", topicName)
                            .attr("subscription", subName)
                            .log("Message expire started up to on");
                    resultFuture.complete(null);
                } else {
                        log.debug()
                                .attr("topic", topicName)
                                .attr("subscription", subName)
                                .log("Expire message by timestamp not issued:"
                                        + " ongoing expiration or subscription"
                                        + " almost caught up");
                                        resultFuture.completeExceptionally(new RestException(Status.CONFLICT,
                                                "Expire message "
                            + "by timestamp not issued on topic " + topicName + " for subscription "
                            + subName + " due to ongoing message expiration not finished or subscription "
                            + "almost catch  up. If it's performed on a partitioned topic operation might"
                            + " succeeded on other partitions, please check stats of individual partition."
                    ));
                    return;
                }
            }).exceptionally(e -> {
                resultFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
                return null;
            });
            return resultFuture;
        }
    }

    protected void internalExpireMessagesByPosition(AsyncResponse asyncResponse, String subName, boolean authoritative,
                                                 MessageIdImpl messageId, boolean isExcluded, int batchIndex) {
        if (messageId.getPartitionIndex() != topicName.getPartitionIndex()) {
            String msg = "Invalid parameter for expire message by position, partition index of "
                    + "passed in message position doesn't match partition index for the topic";
            log.warn()
                    .attr("msg", msg)
                    .attr("topic", topicName)
                    .attr("messageId", messageId)
                    .log(".");
            asyncResponse.resume(new RestException(Status.PRECONDITION_FAILED, msg));
            return;
        }
        validateTopicOperationAsync(topicName, TopicOperation.EXPIRE_MESSAGES, subName)
        .thenCompose(__ -> {
            // If the topic name is a partition name, no need to get partition topic metadata again
            if (!topicName.isPartitioned()) {
                return getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                        .thenCompose(topicMetadata -> {
                            if (topicMetadata.partitions > 0) {
                                String msg = "Expire message at position is not supported for partitioned-topic";
                                log.warn()
                                        .attr("msg", msg)
                                        .attr("topic", topicName)
                                        .attr("messageId", messageId)
                                        .attr("subscription", subName)
                                        .log("");
                                throw new RestException(Status.METHOD_NOT_ALLOWED, msg);
                            }
                            return CompletableFuture.completedFuture(null);
                        });
            } else {
                return CompletableFuture.completedFuture(null);
            }
        }).thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
        .thenCompose(__ -> {
            log.info()
                    .attr("topic", topicName)
                    .attr("subscription", subName)
                    .attr("position", messageId)
                    .log("Received expire messages on subscription to position");
            return internalExpireMessagesNonPartitionedTopicByPosition(asyncResponse, subName,
                    messageId, isExcluded, batchIndex);
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("topic", topicName)
                        .attr("subscription", subName)
                        .attr("position", messageId)
                        .exception(ex)
                        .log("Failed to expire messages up to on subscription to position");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    private CompletableFuture<Void> internalExpireMessagesNonPartitionedTopicByPosition(AsyncResponse asyncResponse,
                                                                                        String subName,
                                                                                        MessageIdImpl messageId,
                                                                                        boolean isExcluded,
                                                                                        int batchIndex) {
        return getTopicReferenceAsync(topicName).thenAccept(t -> {
            PersistentTopic topic = (PersistentTopic) t;
            if (topic == null) {
                asyncResponse.resume(new RestException(Status.NOT_FOUND,
                        getTopicNotFoundErrorMessage(topicName.toString())));
                return;
            }
            try {
                final MessageExpirer messageExpirer;
                Optional<String> remoteCluster =
                        AbstractReplicator.getRemoteCluster(topic.getReplicatorPrefix(), subName);
                if (remoteCluster.isPresent()) {
                    messageExpirer = (PersistentReplicator) topic.getPersistentReplicator(remoteCluster.get());
                } else {
                    messageExpirer = topic.getSubscription(subName);
                }
                if (messageExpirer == null) {
                    final String message = remoteCluster.isPresent()
                            ? "Replicator not found" : getSubNotFoundErrorMessage(topicName.toString(), subName);
                    asyncResponse.resume(new RestException(Status.NOT_FOUND, message));
                    return;
                }

                Position requestedPosition = PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId());
                if (requestedPosition.compareTo(topic.getManagedLedger().getLastConfirmedEntry()) > 0) {
                    throw new RestException(Status.CONFLICT, "Expire message by position not issued on topic "
                            + topicName + " for subscription " + subName
                            + " due to invalid message position provided.");
                }
                CompletableFuture<Integer> batchSizeFuture = new CompletableFuture<>();
                getEntryBatchSize(batchSizeFuture, topic, messageId, batchIndex);

                batchSizeFuture.thenAccept(batchSize -> {
                    // Mark-delete includes its boundary. Only a partial batch needs an ack set.
                    Position position = PositionFactory.create(messageId.getLedgerId(), messageId.getEntryId());
                    int firstRetainedIndex = isExcluded ? batchIndex : batchIndex + 1;
                    if (isExcluded && (batchSize == 0 || batchIndex == 0)) {
                        position = topic.getManagedLedger().getPreviousPosition(position);
                    } else if (firstRetainedIndex > 0 && firstRetainedIndex < batchSize) {
                        position = calculatePositionAckSet(false, batchSize, firstRetainedIndex, messageId);
                    }
                    try {
                        if (messageExpirer.expireMessages(position)) {
                            log.info()
                                    .attr("position", position)
                                    .attr("topic", topicName)
                                    .attr("subscription", subName)
                                    .log("Message expire started up to on");
                        } else {
                                log.debug()
                                        .attr("topic", topicName)
                                        .attr("subscription", subName)
                                        .log("Expire message by position not issued:"
                                                + " ongoing expiration or subscription"
                                                + " almost caught up");
                                throw new RestException(Status.CONFLICT,
                                                                "Expire message by position not issued on topic "
                                    + topicName + " for subscription " + subName + " due to ongoing"
                                    + " message expiration not finished or invalid message position provided.");
                        }
                    } catch (RestException exception) {
                        throw exception;
                    } catch (Exception exception) {
                        throw new RestException(exception);
                    }
                    asyncResponse.resume(Response.noContent().build());
                }).exceptionally(e -> {
                    Throwable throwable = FutureUtil.unwrapCompletionException(e);
                    if (throwable instanceof RestException) {
                        log.warn()
                                .attr("messageId", messageId)
                                .attr("topic", topicName)
                                .attr("subscription", subName)
                                .exceptionMessage(throwable)
                                .log("Failed to expire messages up to on with subscription");
                    } else {
                        log.error()
                                .attr("messageId", messageId)
                                .attr("topic", topicName)
                                .attr("subscription", subName)
                                .exception(throwable)
                                .log("Failed to expire messages up to on with subscription");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, throwable);
                    return null;
                });
            } catch (Exception e) {
                log.warn()
                        .attr("topic", topicName)
                        .attr("messageId", messageId)
                        .attr("subscription", subName)
                        .attr("position", messageId)
                        .exception(e)
                        .log("Failed to expire messages up to on subscription to position");
                resumeAsyncResponseExceptionally(asyncResponse, e);
            }
        }).exceptionally(ex -> {
            Throwable cause = FutureUtil.unwrapCompletionException(ex);
            if (cause instanceof RestException) {
                log.warn()
                        .attr("topic", topicName)
                        .attr("subscription", subName)
                        .attr("position", messageId)
                        .exceptionMessage(cause)
                        .log("Failed to expire messages up to on subscription to position");
            } else {
                log.error()
                        .attr("topic", topicName)
                        .attr("subscription", subName)
                        .attr("position", messageId)
                        .exception(cause)
                        .log("Failed to expire messages up to on subscription to position");
            }
            resumeAsyncResponseExceptionally(asyncResponse, cause);
            return null;
        });
    }

    protected void internalTriggerCompaction(AsyncResponse asyncResponse, boolean authoritative) {
        log.info().attr("topic", topicName).log("Trigger compaction on topic");
        validateTopicOperationAsync(topicName, TopicOperation.COMPACT)
        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
        .thenAccept(__ -> {
            // If the topic name is a partition name, no need to get partition topic metadata again
            if (topicName.isPartitioned()) {
                internalTriggerCompactionNonPartitionedTopic(asyncResponse, authoritative);
            } else {
                getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                        .thenAccept(partitionMetadata -> {
                    final int numPartitions = partitionMetadata.partitions;
                    if (numPartitions > 0) {
                        final List<CompletableFuture<Void>> futures = new ArrayList<>(numPartitions);

                        for (int i = 0; i < numPartitions; i++) {
                            TopicName topicNamePartition = topicName.getPartition(i);
                            try {
                                futures.add(pulsar()
                                        .getAdminClient()
                                        .topics()
                                        .triggerCompactionAsync(topicNamePartition.toString()));
                            } catch (Exception e) {
                                log.error()
                                        .attr("topic", topicNamePartition)
                                        .exception(e)
                                        .log("Failed to trigger compaction on topic");
                                asyncResponse.resume(new RestException(e));
                                return;
                            }
                        }

                        waitForPartitionOperations(futures).handle((result, exception) -> {
                            if (exception != null) {
                                Throwable th = FutureUtil.unwrapCompletionException(exception);
                                if (th instanceof NotFoundException) {
                                    asyncResponse.resume(new RestException(Status.NOT_FOUND, th.getMessage()));
                                    return null;
                                } else if (th instanceof WebApplicationException) {
                                    asyncResponse.resume(th);
                                    return null;
                                } else if (th instanceof PulsarAdminException pae) {
                                    // Keep the status of the partition, e.g. 409 when it is already compacting.
                                    if (pae.getStatusCode() >= Status.INTERNAL_SERVER_ERROR.getStatusCode()) {
                                        log.error()
                                                .attr("topic", topicName)
                                                .exception(exception)
                                                .log("Failed to trigger compaction on topic");
                                    }
                                    // Without an HTTP response (e.g. connection refused) there is no http error,
                                    // so fall back to the exception message to tell the caller what failed.
                                    asyncResponse.resume(new RestException(pae.getStatusCode(),
                                            pae.getHttpError() != null ? pae.getHttpError() : pae.getMessage()));
                                    return null;
                                } else {
                                    log.error()
                                            .attr("topic", topicName)
                                            .exception(exception)
                                            .log("Failed to trigger compaction on topic");
                                    asyncResponse.resume(new RestException(exception));
                                    return null;
                                }
                            }
                            asyncResponse.resume(Response.noContent().build());
                            return null;
                        });
                    } else {
                        internalTriggerCompactionNonPartitionedTopic(asyncResponse, authoritative);
                    }
                }).exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to trigger compaction on topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
            }
        }).exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("topic", topicName)
                        .exception(ex)
                        .log("Failed to validate global namespace ownership to trigger compaction on topic");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    protected void internalTriggerCompactionNonPartitionedTopic(AsyncResponse asyncResponse, boolean authoritative) {
        validateTopicOwnershipAsync(topicName, authoritative)
            .thenCompose(__ -> validateTopicOperationAsync(topicName, TopicOperation.COMPACT))
            .thenCompose(__ -> getTopicReferenceAsync(topicName))
            .thenCompose(topic -> ((PersistentTopic) topic).triggerCompactionWithCheckHasMoreMessages()
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        asyncResponse.resume(Response.noContent().build());
                        return;
                    }
                    ex = FutureUtil.unwrapCompletionException(ex);
                    if (ex instanceof AlreadyRunningException) {
                        resumeAsyncResponseExceptionally(asyncResponse,
                            new RestException(Status.CONFLICT, ex.getMessage()));
                    } else {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to trigger compaction on topic");
                        resumeAsyncResponseExceptionally(asyncResponse, new RestException(ex));
                    }
                })).exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to trigger compaction for");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    protected CompletableFuture<LongRunningProcessStatus> internalCompactionStatusAsync(boolean authoritative) {
        return validateTopicOperationAsync(topicName, TopicOperation.COMPACT)
                .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> getTopicReferenceAsync(topicName))
                .thenApply(topic -> ((PersistentTopic) topic).compactionStatus());
    }

    protected void internalTriggerOffload(AsyncResponse asyncResponse,
                                          boolean authoritative, MessageIdImpl messageId) {
        validateTopicOperationAsync(topicName, TopicOperation.OFFLOAD)
                .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> getTopicReferenceAsync(topicName))
                .thenAccept(topic -> {
                    try {
                        ((PersistentTopic) topic).triggerOffload(messageId);
                        asyncResponse.resume(Response.noContent().build());
                    } catch (AlreadyRunningException e) {
                        resumeAsyncResponseExceptionally(asyncResponse,
                                new RestException(Status.CONFLICT, e.getMessage()));
                        return;
                    } catch (Exception e) {
                        log.warn().exception(e).log("Unexpected error triggering offload");
                        resumeAsyncResponseExceptionally(asyncResponse, new RestException(e));
                        return;
                    }
                }).exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to trigger offload for");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    protected void internalOffloadStatus(AsyncResponse asyncResponse, boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.OFFLOAD)
                .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> getTopicReferenceAsync(topicName))
                .thenAccept(topic -> {
                    OffloadProcessStatus offloadProcessStatus = ((PersistentTopic) topic).offloadStatus();
                    asyncResponse.resume(offloadProcessStatus);
                }).exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to offload status on topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    public CompletableFuture<PartitionedTopicMetadata> getPartitionedTopicMetadata(
            PulsarService pulsar, String clientAppId, String originalPrincipal,
            AuthenticationDataSource authenticationData, AuthenticationDataSource originalAuthenticationData,
            TopicName topicName) {
        CompletableFuture<PartitionedTopicMetadata> metadataFuture = new CompletableFuture<>();
        CompletableFuture<Void> authorizationFuture = new CompletableFuture<>();
        checkAuthorizationAsync(pulsar, topicName, clientAppId, originalPrincipal, authenticationData,
                originalAuthenticationData)
                .thenRun(() -> authorizationFuture.complete(null))
                .exceptionally(e -> {
                    Throwable throwable = FutureUtil.unwrapCompletionException(e);
                    if (throwable instanceof RestException) {
                        validateAdminAccessForTenantAsync(pulsar,
                                clientAppId, originalPrincipal, topicName.getTenant(), authenticationData)
                                .thenRun(() -> {
                                    authorizationFuture.complete(null);
                                }).exceptionally(ex -> {
                                    Throwable throwable2 = FutureUtil.unwrapCompletionException(ex);
                                    if (throwable2 instanceof RestException) {
                                        log.warn()
                                                .attr("authorize", clientAppId)
                                                .attr("topic", topicName)
                                                .log("Failed to authorize on topic");
                                        authorizationFuture.completeExceptionally(new PulsarClientException(
                                                String.format("Authorization failed %s on topic %s with error %s",
                                                clientAppId, topicName, throwable2.getMessage())));
                                    } else {
                                        authorizationFuture.completeExceptionally(throwable2);
                                    }
                                    return null;
                                });
                    } else {
                        // throw without wrapping to PulsarClientException that considers: unknown error marked as
                        // internal server error
                        log.warn()
                                .attr("authorize", clientAppId)
                                .attr("topic", topicName)
                                .exception(throwable)
                                .log("Failed to authorize on topic");
                        authorizationFuture.completeExceptionally(throwable);
                    }
                    return null;
                });

        // validates global-namespace contains local/peer cluster: if peer/local cluster present then lookup can
        // serve/redirect request else fail partitioned-metadata-request so, client fails while creating
        // producer/consumer
        // It is necessary for system topic operations because system topics are used to store metadata
        // and other vital information. Even after namespace starting deletion,,
        // we need to access the metadata of system topics to create readers and clean up topic data.
        // If we don't do this, it can prevent namespace deletion due to inaccessible readers.
        authorizationFuture.thenCompose(__ ->
                        checkLocalOrGetPeerReplicationCluster(pulsar, topicName.getNamespaceObject(),
                                SystemTopicNames.isSystemTopic(topicName)))
                .thenCompose(res -> pulsar.getBrokerService().fetchPartitionedTopicMetadataCheckAllowAutoCreationAsync(
                        topicName, () -> pulsar.getBrokerService().getAuthorizationService()
                                .allowTopicAutoCreationAsync(topicName, originalPrincipal, clientAppId,
                                        originalAuthenticationData, authenticationData)))
                .thenAccept(metadata -> {
                        log.debug()
                                .attr("topic", topicName)
                                .attr("partitions", metadata.partitions)
                                .log("Total number of partitions for topic is");
                                        metadataFuture.complete(metadata);
                })
                .exceptionally(e -> {
                    metadataFuture.completeExceptionally(FutureUtil.unwrapCompletionException(e));
                    return null;
                });
        return metadataFuture;
    }

    /**
     * Get partitioned topic metadata without checking the permission.
     */
    public static CompletableFuture<PartitionedTopicMetadata> unsafeGetPartitionedTopicMetadataAsync(
        PulsarService pulsar, TopicName topicName) {
        return unsafeGetPartitionedTopicMetadataAsync(pulsar, topicName,
                () -> CompletableFuture.completedFuture(true));
    }

    /**
     * Like {@link #unsafeGetPartitionedTopicMetadataAsync(PulsarService, TopicName)}, but auto-creating a topic from
     * nothing is also subject to {@code newTopicCheck}, see
     * {@code BrokerService#fetchPartitionedTopicMetadataCheckAllowAutoCreationAsync(TopicName, Supplier)}.
     */
    public static CompletableFuture<PartitionedTopicMetadata> unsafeGetPartitionedTopicMetadataAsync(
        PulsarService pulsar, TopicName topicName, Supplier<CompletableFuture<Boolean>> newTopicCheck) {
        CompletableFuture<PartitionedTopicMetadata> metadataFuture = new CompletableFuture<>();

        // validates global-namespace contains local/peer cluster: if peer/local cluster present then lookup can
        // serve/redirect request else fail partitioned-metadata-request so, client fails while creating
        // producer/consumer
        // It is necessary for system topic operations because system topics are used to store metadata
        // and other vital information. Even after namespace starting deletion,,
        // we need to access the metadata of system topics to create readers and clean up topic data.
        // If we don't do this, it can prevent namespace deletion due to inaccessible readers.
        checkLocalOrGetPeerReplicationCluster(pulsar, topicName.getNamespaceObject(), isSystemTopic(topicName))
            .thenCompose(res -> pulsar.getBrokerService()
                .fetchPartitionedTopicMetadataCheckAllowAutoCreationAsync(topicName, newTopicCheck))
            .thenAccept(metadata -> {
                    LOG.debug()
                            .attr("topic", topicName)
                            .attr("partitions", metadata.partitions)
                            .log("Total number of partitions for topic is");
                                metadataFuture.complete(metadata);
            }).exceptionally(ex -> {
            metadataFuture.completeExceptionally(ex.getCause());
            return null;
        });

        return metadataFuture;
    }

    private CompletableFuture<Topic> getTopicReferenceAsync(TopicName topicName) {
        return pulsar().getBrokerService().getTopicIfExists(topicName.toString())
                .thenCompose(optTopic -> optTopic
                        .map(CompletableFuture::completedFuture)
                        .orElseGet(() -> topicNotFoundReasonAsync(topicName)));
    }

    private CompletableFuture<Topic> topicNotFoundReasonAsync(TopicName topicName) {
        if (!topicName.isPartitioned()) {
            return FutureUtil.failedFuture(new RestException(Status.NOT_FOUND,
                    getTopicNotFoundErrorMessage(topicName.toString())));
        }

        return getPartitionedTopicMetadataAsync(
                TopicName.get(topicName.getPartitionedTopicName()), false, false)
                .thenAccept(partitionedTopicMetadata -> {
                    if (partitionedTopicMetadata == null || partitionedTopicMetadata.partitions == 0) {
                        final String topicErrorType = partitionedTopicMetadata
                                == null ? "has no metadata" : "has zero partitions";
                        throw new RestException(Status.NOT_FOUND, String.format(
                                "Partitioned Topic not found: %s %s", topicName.toString(), topicErrorType));
                    }
                })
                .thenCompose(__ -> internalGetListAsync(Optional.empty(), null))
                .thenApply(topics -> {
                    if (!topics.contains(topicName.toString())) {
                        throw new RestException(Status.NOT_FOUND,
                                getTopicNotFoundErrorMessage(topicName.toString()));
                    }
                    throw new RestException(Status.NOT_FOUND,
                        getPartitionedTopicNotFoundErrorMessage(topicName.toString()));
            });
    }

    /**
     * Find the subscription or create it when automatic subscription creation is allowed.
     */
    private CompletableFuture<Subscription> findOrCreateSubscriptionAsync(String subName, PersistentTopic topic) {
        Subscription subscription = topic.getSubscription(subName);
        if (subscription != null) {
            return CompletableFuture.completedFuture(subscription);
        }

        return pulsar().getBrokerService().isAllowAutoSubscriptionCreationAsync(topicName)
                .thenCompose(isAllowed -> {
                    Subscription existingSubscription = topic.getSubscription(subName);
                    if (existingSubscription != null) {
                        return CompletableFuture.completedFuture(existingSubscription);
                    }
                    if (!isAllowed) {
                        return CompletableFuture.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                                String.format("Subscription %s does not exist for topic %s and automatic "
                                                + "subscription creation is disabled",
                                        subName, topicName)));
                    }
                    return topic.createSubscription(subName, InitialPosition.Earliest, false, null)
                            .handle((createdSubscription, ex) -> {
                                if (ex != null || createdSubscription == null) {
                                    throw new RestException(Status.NOT_FOUND,
                                            getSubNotFoundErrorMessage(topicName.toString(), subName));
                                }
                                return createdSubscription;
                            });
                });
    }

    /**
     * Get the Replicator object reference from the Topic reference.
     */
    private PersistentReplicator getReplicatorReference(String replName, PersistentTopic topic) {
        try {
            String remoteCluster = AbstractReplicator.getRemoteCluster(topic.getReplicatorPrefix(), replName)
                    .orElseThrow();
            PersistentReplicator repl = (PersistentReplicator) topic.getPersistentReplicator(remoteCluster);
            return checkNotNull(repl);
        } catch (Exception e) {
            throw new RestException(Status.NOT_FOUND, "Replicator not found");
        }
    }

    // as described at : (PR: #836) CPP-client old client lib should not be allowed to connect on partitioned-topic.
    // So, all requests from old-cpp-client (< v1.21) must be rejected.
    // Pulsar client-java lib always passes user-agent as X-Java-$version.
    // However, cpp-client older than v1.20 (PR #765) never used to pass it.
    // So, request without user-agent and Pulsar-CPP-vX (X < 1.21) must be rejected
    protected CompletableFuture<Void> internalValidateClientVersionAsync() {
        if (!pulsar().getConfiguration().isClientLibraryVersionCheckEnabled()) {
            return CompletableFuture.completedFuture(null);
        }
        final String userAgent = httpRequest.getHeader("User-Agent");
        if (StringUtils.isBlank(userAgent)) {
            return FutureUtil.failedFuture(new RestException(Status.METHOD_NOT_ALLOWED,
                    "Client lib is not compatible to"
                            + " access partitioned metadata: version in user-agent is not present"));
        }
        // Version < 1.20 for cpp-client is not allowed
        if (userAgent.contains(DEPRECATED_CLIENT_VERSION_PREFIX)) {
            try {
                // Version < 1.20 for cpp-client is not allowed
                String[] tokens = userAgent.split(DEPRECATED_CLIENT_VERSION_PREFIX);
                String[] splits = tokens.length > 1 ? tokens[1].split("-")[0].trim().split("\\.") : null;
                if (splits != null && splits.length > 1) {
                    if (LEAST_SUPPORTED_CLIENT_VERSION_PREFIX.majorVersion() > Integer.parseInt(splits[0])
                            || LEAST_SUPPORTED_CLIENT_VERSION_PREFIX.minorVersion() > Integer.parseInt(splits[1])) {
                        return FutureUtil.failedFuture(new RestException(Status.METHOD_NOT_ALLOWED,
                                "Client lib is not compatible to access partitioned metadata: version " + userAgent
                                        + " is not supported"));
                    }
                }
            } catch (Exception e) {
                log.warn().attr("version", userAgent).log("Failed to parse version");
            }
        }
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Validate non partition topic name,
     * Validation will fail and throw RestException if
     * 1) Topic name contains partition suffix "-partition-" and the remaining part follow the partition
     * suffix is numeric value larger than the number of partition if there's already a partition topic with same
     * name(the part before suffix "-partition-").
     * 2)Topic name contains partition suffix "-partition-" and the remaining part follow the partition
     * suffix is numeric value but there isn't a partitioned topic with same name.
     *
     * @param topicName
     */
    private CompletableFuture<Void> validateNonPartitionTopicNameAsync(String topicName) {
        CompletableFuture<Void> ret = CompletableFuture.completedFuture(null);
        if (topicName.contains(PARTITIONED_TOPIC_SUFFIX)) {
            try {
                // First check if what's after suffix "-partition-" is number or not, if not number then can create.
                int partitionIndex = topicName.indexOf(PARTITIONED_TOPIC_SUFFIX);
                long suffix = Long.parseLong(topicName.substring(partitionIndex
                        + PARTITIONED_TOPIC_SUFFIX.length()));
                TopicName partitionTopicName = TopicName.get(domain(),
                        namespaceName, topicName.substring(0, partitionIndex));
                ret = getPartitionedTopicMetadataAsync(partitionTopicName, false, false)
                        .thenAccept(metadata -> {
                            // Partition topic index is 0 to (number of partition - 1)
                            if (metadata.partitions > 0 && suffix >= (long) metadata.partitions) {
                                log.warn()
                                        .attr("topic", topicName)
                                        .attr("partitionedTopic", partitionTopicName.getLocalName())
                                        .log("Can't create topic with -partition- followed by"
                                                + " a number smaller than partition count");
                                throw new RestException(Status.PRECONDITION_FAILED,
                                        "Can't create topic " + topicName + " with \"-partition-\" followed by"
                                                + " a number smaller than number of partition of partitioned topic "
                                                + partitionTopicName.getLocalName());
                            } else if (metadata.partitions == 0) {
                                log.warn()
                                        .attr("topic", topicName)
                                        .attr("partitionedTopic", partitionTopicName.getLocalName())
                                        .log("Can't create topic with -partition- followed by"
                                                + " numeric value without a partitioned topic");
                                throw new RestException(Status.PRECONDITION_FAILED,
                                        "Can't create topic " + topicName + " with \"-partition-\" followed by"
                                                + " numeric value if there isn't a partitioned topic "
                                                + partitionTopicName.getLocalName() + " created.");
                            }
                            // If there is a  partitioned topic with the same name and numeric suffix is smaller
                            // than the number of partition for that partitioned topic, validation will pass.
                        });
            } catch (NumberFormatException e) {
                // Do nothing, if value after partition suffix is not pure numeric value,
                // as it can't conflict if user want to create partitioned topic with same
                // topic name prefix in the future.
            }
        }
        return ret;
    }

    protected void internalGetLastMessageId(AsyncResponse asyncResponse, boolean authoritative) {
        validateTopicOperationAsync(topicName, TopicOperation.PEEK_MESSAGES)
                .thenCompose(__ -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> getTopicReferenceAsync(topicName))
                .thenAccept(topic -> {
                    if (topic == null) {
                        asyncResponse.resume(new RestException(Status.NOT_FOUND,
                                getTopicNotFoundErrorMessage(topicName.toString())));
                        return;
                    }
                    if (!(topic instanceof PersistentTopic)) {
                        log.error()
                                .attr("topic", topicName)
                                .log("Not supported operation of non-persistent topic");
                        asyncResponse.resume(new RestException(Status.METHOD_NOT_ALLOWED,
                                "GetLastMessageId on a non-persistent topic is not allowed"));
                        return;
                    }
                    topic.getLastMessageId().whenComplete((v, e) -> {
                        if (e != null) {
                            asyncResponse.resume(new RestException(Status.INTERNAL_SERVER_ERROR, e.getMessage()));
                        } else {
                            asyncResponse.resume(v);
                        }
                    });
                }).exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .exception(ex)
                                .log("Failed to get last messageId");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
        });
    }
    protected CompletableFuture<Void> internalTrimTopic(AsyncResponse asyncResponse, boolean authoritative) {
        if (!topicName.isPersistent()) {
            log.info()
                    .attr("topic", topicName)
                    .log("Trim on a non-persistent topic is not allowed");
            asyncResponse.resume(new RestException(Status.METHOD_NOT_ALLOWED,
                    "Trim on a non-persistent topic is not allowed"));
            return null;
        }
        CompletableFuture<Void> future = validateTopicOperationAsync(topicName, TopicOperation.TRIM_TOPIC);
        if (topicName.isPartitioned()) {
            return future.thenCompose((x)
                    -> trimNonPartitionedTopic(asyncResponse, topicName, authoritative));
        }
        return future
                .thenCompose(__ -> pulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(topicName))
                .thenCompose(metadata -> {
                    if (metadata.partitions > 0) {
                        return trimPartitionedTopic(asyncResponse, metadata);
                    }
                    return trimNonPartitionedTopic(asyncResponse, topicName, authoritative);
                });
    }

    private CompletableFuture<Void> trimNonPartitionedTopic(AsyncResponse asyncResponse,
                                                            TopicName topicName, boolean authoritative) {
        return  validateTopicOwnershipAsync(topicName, authoritative)
                .thenCompose(__ -> getTopicReferenceAsync(topicName))
                .thenCompose(topic -> {
                    if (!(topic instanceof PersistentTopic persistentTopic)) {
                        log.info()
                                .attr("topic", topicName)
                                .log("Trim on a non-persistent topic is not allowed");
                        asyncResponse.resume(new RestException(Status.METHOD_NOT_ALLOWED,
                                "Trim on a non-persistent topic is not allowed"));
                        return CompletableFuture.completedFuture(null);
                    }
                    ManagedLedger managedLedger = persistentTopic.getManagedLedger();
                    if (managedLedger == null) {
                        asyncResponse.resume(null);
                        return CompletableFuture.completedFuture(null);
                    }
                    CompletableFuture<Void> result = new CompletableFuture<>();
                    managedLedger.trimConsumedLedgersInBackground(result);
                    return result.whenComplete((res, e) -> {
                        if (e != null) {
                            asyncResponse.resume(e);
                        } else {
                            asyncResponse.resume(res);
                        }
                    });
                });
    }

    private CompletableFuture<Void> trimPartitionedTopic(AsyncResponse asyncResponse,
                                                         PartitionedTopicMetadata metadata) {
        List<CompletableFuture<Void>> futures = new ArrayList<>(metadata.partitions);
        for (int i = 0; i < metadata.partitions; i++) {
            TopicName topicNamePartition = topicName.getPartition(i);
            try {
                futures.add(pulsar().getAdminClient().topics().trimTopicAsync(topicNamePartition.toString()));
            } catch (Exception e) {
                log.error()
                        .attr("topic", topicNamePartition)
                        .exception(e)
                        .log("Failed to trim topic");
                return FutureUtil.failedFuture(new RestException(e));
            }
        }
        return FutureUtil.waitForAll(futures).thenAccept(asyncResponse::resume);
    }

    // Subscription dispatch normalizes DispatchRateImpl (T) and returns DispatchRate (R).
    private <R, T extends R> CompletableFuture<R> getRatePolicyAsync(
            boolean applied, boolean isGlobal,
            Function<TopicPolicies, T> topicRateGetter,
            BiFunction<Policies, String, T> namespaceRateGetter,
            Supplier<R> brokerDefaultRateSupplier,
            UnaryOperator<T> rateNormalizer) {
        // Normalize each topic layer before selecting the first non-null rate, as AbstractTopic does.
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal,
                applied ? topicRateGetter.andThen(rateNormalizer) : topicRateGetter)
                .thenCompose(topicRate -> {
                    if (!applied || topicRate.isPresent()) {
                        return CompletableFuture.completedFuture(topicRate.orElse(null));
                    }
                    return getNamespacePoliciesAsync(namespaceName).thenApply(namespacePolicies -> {
                        T namespaceRate = rateNormalizer.apply(
                                namespaceRateGetter.apply(namespacePolicies, config().getClusterName()));
                        return namespaceRate == null ? brokerDefaultRateSupplier.get() : namespaceRate;
                    });
                });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<DispatchRateImpl> internalGetDispatchRate(boolean applied, boolean isGlobal) {
        return getRatePolicyAsync(applied, isGlobal,
                TopicPolicies::getDispatchRate,
                (namespacePolicies, clusterName) -> {
                    if (pulsar().getBrokerService().isSystemTopic(topicName)) {
                        return null;
                    }
                    DispatchRateImpl dispatchRate = namespacePolicies.topicDispatchRate.get(clusterName);
                    if (dispatchRate == null) {
                        return namespacePolicies.clusterDispatchRate.get(clusterName);
                    }
                    return dispatchRate;
                },
                this::dispatchRate,
                DispatchRateImpl::normalize);
    }

    protected CompletableFuture<Void> internalSetDispatchRate(DispatchRateImpl dispatchRateToSet, boolean isGlobal) {
        if (dispatchRateToSet == null) {
            return CompletableFuture.completedFuture(null);
        }
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
            policies.setDispatchRate(dispatchRateToSet);
        });
    }

    protected CompletableFuture<Void> internalRemoveDispatchRate(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setDispatchRate(null);
        });
    }

    protected CompletableFuture<DispatchRate> internalGetSubscriptionDispatchRate(boolean applied, boolean isGlobal) {
        return getRatePolicyAsync(applied, isGlobal,
                TopicPolicies::getSubscriptionDispatchRate,
                (namespacePolicies, clusterName) -> namespacePolicies.subscriptionDispatchRate.get(clusterName),
                this::subscriptionDispatchRate,
                DispatchRateImpl::normalize);
    }

    protected CompletableFuture<Void> internalSetSubscriptionDispatchRate
            (DispatchRateImpl dispatchRateToSet, boolean isGlobal) {
        if (dispatchRateToSet == null) {
            return CompletableFuture.completedFuture(null);
        }
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
            policies.setSubscriptionDispatchRate(dispatchRateToSet);
        });
    }

    protected CompletableFuture<Void> internalRemoveSubscriptionDispatchRate(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setSubscriptionDispatchRate(null);
        });
    }

    protected CompletableFuture<DispatchRate> internalGetSubscriptionLevelDispatchRate(String subName, boolean applied,
                                                                                       boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, tp -> {
                    SubscriptionPolicies sp = tp.getSubscriptionPolicies().get(subName);
                    return sp == null ? null : sp.getDispatchRate();
                })
                .thenCompose(otp -> {
                    DispatchRateImpl rate = otp.orElse(null);
                    if (applied && rate == null) {
                        return internalGetSubscriptionDispatchRate(true, isGlobal);
                    } else {
                        return CompletableFuture.completedFuture(rate);
                    }
                });
    }

    protected CompletableFuture<Void> internalSetSubscriptionLevelDispatchRate(String subName,
                                                                               DispatchRateImpl dispatchRate,
                                                                               boolean isGlobal) {
        final DispatchRateImpl newDispatchRateToSet = DispatchRateImpl.normalize(dispatchRate);
        if (newDispatchRateToSet == null) {
            return CompletableFuture.completedFuture(null);
        }
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
            policies.getSubscriptionPolicies()
                    .computeIfAbsent(subName, k -> new SubscriptionPolicies())
                    .setDispatchRate(newDispatchRateToSet);
        });
    }

    protected CompletableFuture<Void> internalRemoveSubscriptionLevelDispatchRate(String subName, boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            SubscriptionPolicies sp = policies.getSubscriptionPolicies().get(subName);
            if (sp != null) {
                sp.setDispatchRate(null);
                if (sp.checkEmpty()) {
                    // cleanup empty SubscriptionPolicies
                    policies.getSubscriptionPolicies().remove(subName, sp);
                }
            }
        });
    }

    protected CompletableFuture<Optional<Integer>> internalGetMaxConsumersPerSubscription(
            boolean applied, boolean isGlobal) {
        return getTopicPoliciesAsyncWithRetry(topicName, isGlobal)
                .thenCompose(op -> {
                    Optional<Integer> limit = op.map(TopicPolicies::getMaxConsumersPerSubscription);
                    if (!applied || limit.isPresent()) {
                        return CompletableFuture.completedFuture(limit);
                    }
                    return getNamespacePoliciesAsync(namespaceName).thenApply(policies ->
                            Optional.of(policies.max_consumers_per_subscription != null
                                    ? policies.max_consumers_per_subscription
                                    : config().getMaxConsumersPerSubscription()));
                });
    }

    protected CompletableFuture<Void> internalSetMaxConsumersPerSubscription(
            Integer maxConsumersPerSubscriptionToSet, boolean isGlobal) {
        if (maxConsumersPerSubscriptionToSet != null && maxConsumersPerSubscriptionToSet < 0) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "Invalid value for maxConsumersPerSubscription"));
        }
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
            policies.setMaxConsumersPerSubscription(maxConsumersPerSubscriptionToSet);
        });
    }

    protected CompletableFuture<Void> internalRemoveMaxConsumersPerSubscription(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setMaxConsumersPerSubscription(null);
        });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<Long> internalGetCompactionThreshold(boolean applied, boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, TopicPolicies::getCompactionThreshold)
            .thenApply(op -> op
                .orElseGet(() -> {
                    if (applied) {
                        Long namespacePolicy = getNamespacePolicies(namespaceName).compaction_threshold;
                        return namespacePolicy == null
                                ? pulsar().getConfiguration().getBrokerServiceCompactionThresholdInBytes()
                                : namespacePolicy;
                    }
                    return null;
                }));
    }

    protected CompletableFuture<Void> internalSetCompactionThreshold(Long compactionThresholdToSet, boolean isGlobal) {
        if (compactionThresholdToSet != null && compactionThresholdToSet < 0) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "Invalid value for compactionThreshold"));
        }

        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
            policies.setCompactionThreshold(compactionThresholdToSet);
        });
    }

    protected CompletableFuture<Void> internalRemoveCompactionThreshold(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setCompactionThreshold(null);
        });
    }

    protected CompletableFuture<Optional<PublishRate>> internalGetPublishRate(boolean isGlobal) {
        return getTopicPoliciesAsyncWithRetry(topicName, isGlobal)
            .thenApply(op -> op.map(TopicPolicies::getPublishRate));
    }

    protected CompletableFuture<Void> internalSetPublishRate(PublishRate publishRateToSet, boolean isGlobal) {
        if (publishRateToSet == null) {
            return CompletableFuture.completedFuture(null);
        }
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
            policies.setPublishRate(publishRateToSet);
        });
    }

    protected CompletableFuture<Optional<List<SubType>>> internalGetSubscriptionTypesEnabled(boolean isGlobal) {
        return getTopicPoliciesAsyncWithRetry(topicName, isGlobal)
            .thenApply(op -> op.map(TopicPolicies::getSubscriptionTypesEnabled));
    }

    protected CompletableFuture<Void> internalSetSubscriptionTypesEnabled(
            Set<SubscriptionType> subscriptionTypesEnabledSet, boolean isGlobal) {
        List<SubType> subTypesToSet = new ArrayList<>();
        subscriptionTypesEnabledSet.forEach(
                subscriptionType -> subTypesToSet.add(SubType.valueOf(subscriptionType.name())));
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
            policies.setSubscriptionTypesEnabled(subTypesToSet);
        });
    }

    protected CompletableFuture<Void> internalRemoveSubscriptionTypesEnabled(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
            policies.setSubscriptionTypesEnabled(new ArrayList<>());
        });
    }

    protected CompletableFuture<Void> internalRemovePublishRate(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setPublishRate(null);
        });
    }

    protected CompletableFuture<SubscribeRate> internalGetSubscribeRate(boolean applied, boolean isGlobal) {
        return getRatePolicyAsync(applied, isGlobal,
                TopicPolicies::getSubscribeRate,
                (namespacePolicies, clusterName) -> namespacePolicies.clusterSubscribeRate.get(clusterName),
                this::subscribeRate,
                SubscribeRate::normalize);
    }

    protected CompletableFuture<Void> internalSetSubscribeRate(SubscribeRate subscribeRateToSet, boolean isGlobal) {
        if (subscribeRateToSet == null) {
            return CompletableFuture.completedFuture(null);
        }
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
            policies.setSubscribeRate(subscribeRateToSet);
        });
    }

    protected CompletableFuture<Void> internalRemoveSubscribeRate(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setSubscribeRate(null);
        });
    }

    protected void handleTopicPolicyException(String methodName, Throwable thr, AsyncResponse asyncResponse) {
        Throwable cause = thr.getCause();
        if (isNot307And4xxException(cause)) {
            log.error()
                    .attr("perform", methodName)
                    .attr("topic", topicName)
                    .exception(cause)
                    .log("Failed to perform on topic");
        }
        resumeAsyncResponseExceptionally(asyncResponse, cause);
    }

    protected CompletableFuture<Void> internalTruncateTopicAsync(boolean authoritative) {
        // Validate tenant admin access once for partitioned, non-partitioned and partition topics
        return validateAdminAccessForTenantAsync(topicName.getTenant()).thenCompose(__ -> {
            // If the topic name is a partition name, no need to get partition topic metadata again
            if (topicName.isPartitioned()) {
                return truncateNonPartitionedTopicWithoutAccessCheckAsync(authoritative);
            }
            return getPartitionedTopicMetadataAsync(topicName, authoritative, false).thenCompose(meta -> {
                if (meta.partitions > 0) {
                    final List<CompletableFuture<Void>> futures = new ArrayList<>(meta.partitions);
                    for (int i = 0; i < meta.partitions; i++) {
                        TopicName topicNamePartition = topicName.getPartition(i);
                        try {
                            futures.add(
                                pulsar().getAdminClient().topics()
                                .truncateAsync(topicNamePartition.toString()));
                        } catch (Exception e) {
                            log.error()
                                    .attr("topic", topicNamePartition)
                                    .exception(e)
                                    .log("Failed to truncate topic");
                            return FutureUtil.failedFuture(new RestException(e));
                        }
                    }
                    return FutureUtil.waitForAll(futures);
                } else {
                    return truncateNonPartitionedTopicWithoutAccessCheckAsync(authoritative);
                }
            });
        });
    }

    private CompletableFuture<Void> truncateNonPartitionedTopicWithoutAccessCheckAsync(boolean authoritative) {
        return validateTopicOwnershipAsync(topicName, authoritative)
            .thenCompose(__ -> getTopicReferenceAsync(topicName))
            .thenCompose(Topic::truncate);
    }

    protected void internalSetReplicatedSubscriptionStatus(AsyncResponse asyncResponse, String subName,
            boolean authoritative, boolean enabled) {
        log.info()
                .attr("enabled", enabled)
                .attr("topic", topicName)
                .attr("subscription", subName)
                .log("Attempting to change replicated subscription status to -");

        // Reject the request if the topic is not persistent
        if (!topicName.isPersistent()) {
            asyncResponse.resume(new RestException(Status.METHOD_NOT_ALLOWED,
                    "Cannot enable/disable replicated subscriptions on non-persistent topics"));
            return;
        }

        // 1.Permission to consume this topic is required
        // 2.Redirect the request to the peer-cluster if the local cluster is not included in the replication clusters
        CompletableFuture<Void> validateFuture =
                validateTopicOperationAsync(topicName, TopicOperation.SET_REPLICATED_SUBSCRIPTION_STATUS, subName)
                        .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName));

        CompletableFuture<Void> resultFuture;
        // If the topic name is a partition name, no need to get partition topic metadata again
        if (topicName.isPartitioned()) {
            resultFuture = validateFuture.thenAccept(
                    __ -> internalSetReplicatedSubscriptionStatusForNonPartitionedTopic(asyncResponse, subName,
                            authoritative, enabled));
        } else {
            resultFuture = validateFuture.
                    thenCompose(__ -> getPartitionedTopicMetadataAsync(topicName, authoritative, false))
                    .thenAccept(partitionMetadata -> {
                        if (partitionMetadata.partitions > 0) {
                            final List<CompletableFuture<Void>> futures = new ArrayList<>();

                            for (int i = 0; i < partitionMetadata.partitions; i++) {
                                TopicName topicNamePartition = topicName.getPartition(i);
                                try {
                                    futures.add(pulsar().getAdminClient().topics().setReplicatedSubscriptionStatusAsync(
                                            topicNamePartition.toString(), subName, enabled));
                                } catch (Exception e) {
                                    log.warn()
                                            .attr("enabled", enabled)
                                            .attr("topicNamePartition", topicNamePartition)
                                            .attr("subscription", subName)
                                            .exception(e)
                                            .log("Failed to change replicated subscription status to -");
                                    resumeAsyncResponseExceptionally(asyncResponse, e);
                                    return;
                                }
                            }

                            waitForPartitionOperations(futures).handle((result, exception) -> {
                                if (exception != null) {
                                    Throwable t = FutureUtil.unwrapCompletionException(exception);
                                    if (t instanceof NotFoundException) {
                                        asyncResponse
                                                .resume(new RestException(Status.NOT_FOUND,
                                                        "Topic or subscription not found"));
                                        return null;
                                    } else if (t instanceof PreconditionFailedException) {
                                        asyncResponse.resume(new RestException(Status.PRECONDITION_FAILED,
                                                "Cannot enable/disable replicated subscriptions on non-global topics"));
                                        return null;
                                    } else if (t instanceof NotAllowedException notAllowed) {
                                        asyncResponse.resume(new RestException(notAllowed));
                                        return null;
                                    } else {
                                        log.warn()
                                                .attr("enabled", enabled)
                                                .attr("topic", topicName)
                                                .attr("subscription", subName)
                                                .exception(t)
                                                .log("Failed to change replicated subscription status to -");
                                        resumeAsyncResponseExceptionally(asyncResponse, t);
                                        return null;
                                    }
                                }

                                asyncResponse.resume(Response.noContent().build());
                                return null;
                            });
                        } else {
                            internalSetReplicatedSubscriptionStatusForNonPartitionedTopic(asyncResponse, subName,
                                    authoritative, enabled);
                        }
                    });
        }

        resultFuture.exceptionally(ex -> {
            // If the exception is not redirect exception we need to log it.
            if (isNot307And404Exception(ex)) {
                log.warn()
                        .attr("enabled", enabled)
                        .attr("topic", topicName)
                        .attr("subscription", subName)
                        .exception(ex)
                        .log("Failed to change replicated subscription status to -");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    private void internalSetReplicatedSubscriptionStatusForNonPartitionedTopic(
            AsyncResponse asyncResponse, String subName, boolean authoritative, boolean enabled) {
        // Redirect the request to the appropriate broker if this broker is not the owner of the topic
        validateTopicOwnershipAsync(topicName, authoritative)
                .thenCompose(__ -> getTopicReferenceAsync(topicName))
                .thenAccept(topic -> {
                            if (topic == null) {
                                asyncResponse.resume(new RestException(Status.NOT_FOUND,
                                        getTopicNotFoundErrorMessage(topicName.toString())));
                                return;
                            }

                            Subscription sub = topic.getSubscription(subName);
                            if (sub == null) {
                                asyncResponse.resume(new RestException(Status.NOT_FOUND,
                                        getSubNotFoundErrorMessage(topicName.toString(), subName)));
                                return;
                            }

                            if (topic instanceof PersistentTopic
                                    && sub instanceof PersistentSubscription persistentSub) {
                                if (enabled) {
                                    Optional<String> rejectionReason =
                                            persistentSub.getReplicatedStatusRejectionReason();
                                    if (rejectionReason.isPresent()) {
                                        asyncResponse.resume(new RestException(Status.METHOD_NOT_ALLOWED,
                                                rejectionReason.get()));
                                        return;
                                    }
                                }
                                if (!persistentSub.setReplicated(enabled)) {
                                    asyncResponse.resume(
                                            new RestException(Status.INTERNAL_SERVER_ERROR,
                                                    "Failed to update cursor properties"));
                                    return;
                                }

                                ((PersistentTopic) topic).checkReplicatedSubscriptionControllerState();
                                log.info()
                                        .attr("enabled", enabled)
                                        .attr("topic", topicName)
                                        .attr("subscription", subName)
                                        .log("Changed replicated subscription status to -");
                                asyncResponse.resume(Response.noContent().build());
                            } else {
                                asyncResponse.resume(new RestException(Status.METHOD_NOT_ALLOWED,
                                        "Cannot enable/disable replicated subscriptions on non-persistent topics"));
                            }
                        }
                ).exceptionally(ex -> {
                    // If the exception is not redirect exception we need to log it.
                    if (isNot307And4xxException(ex)) {
                        log.error()
                                .attr("topic", topicName)
                                .attr("subscription", subName)
                                .exception(ex)
                                .log("Failed to set replicated subscription status on");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    protected void internalGetReplicatedSubscriptionStatus(AsyncResponse asyncResponse,
                                                           String subName,
                                                           boolean authoritative) {
        log.info()
                .attr("topic", topicName)
                .attr("subscription", subName)
                .log("Attempting to get replicated subscription status on");

        // Reject the request if the topic is not persistent
        if (!topicName.isPersistent()) {
            asyncResponse.resume(new RestException(Status.METHOD_NOT_ALLOWED,
                    "Cannot get replicated subscriptions on non-persistent topics"));
            return;
        }

        // Permission to consume this topic is required
        CompletableFuture<Void> validateFuture =
                validateTopicOperationAsync(topicName, TopicOperation.GET_REPLICATED_SUBSCRIPTION_STATUS, subName);

        CompletableFuture<Void> resultFuture;
        // If the topic name is a partition name, no need to get partition topic metadata again
        if (topicName.isPartitioned()) {
            resultFuture = validateFuture.thenAccept(
                    __ -> internalGetReplicatedSubscriptionStatusForNonPartitionedTopic(asyncResponse,
                            subName, authoritative));
        } else {
            resultFuture = validateFuture
                    .thenCompose(__ -> getPartitionedTopicMetadataAsync(topicName, authoritative, false))
                    .thenAccept(partitionMetadata -> {
                        if (partitionMetadata.partitions > 0) {
                            List<CompletableFuture<Void>> futures = new ArrayList<>(partitionMetadata.partitions);
                            Map<String, Boolean> status = new ConcurrentHashMap<>(partitionMetadata.partitions);

                            for (int i = 0; i < partitionMetadata.partitions; i++) {
                                TopicName partition = topicName.getPartition(i);
                                futures.add(
                                    pulsar().getNamespaceService().isServiceUnitOwnedAsync(partition)
                                    .thenCompose(owned -> {
                                        if (owned) {
                                            return getReplicatedSubscriptionStatusFromLocalBroker(partition, subName);
                                        } else {
                                            try {
                                                return pulsar().getAdminClient().topics()
                                                    .getReplicatedSubscriptionStatusAsync(partition.toString(), subName)
                                                    .whenComplete((__, throwable) -> {
                                                        if (throwable != null) {
                                                            log.error()
                                                                    .attr("partition", partition)
                                                                    .attr("subscription", subName)
                                                                    .exception(throwable)
                                                                    .log("Failed to get replicated subscriptions on");
                                                        }
                                                    });
                                            } catch (Exception e) {
                                                log.warn()
                                                        .attr("partition", partition)
                                                        .attr("subscription", subName)
                                                        .exception(e)
                                                        .log("Failed to get replicated subscription status on");
                                                return FutureUtil.failedFuture(e);
                                            }
                                        }
                                    }).thenAccept(status::putAll)
                                );
                            }

                            FutureUtil.waitForAll(futures).handle((result, exception) -> {
                                if (exception != null) {
                                    Throwable t = exception.getCause();
                                    if (t instanceof NotFoundException) {
                                        asyncResponse.resume(new RestException(Status.NOT_FOUND,
                                                "Topic or subscription not found"));
                                    } else if (t instanceof PreconditionFailedException) {
                                        asyncResponse.resume(new RestException(Status.PRECONDITION_FAILED,
                                                "Cannot get replicated subscriptions on non-global topics"));
                                    } else {
                                        log.error()
                                                .attr("topic", topicName)
                                                .attr("subscription", subName)
                                                .exception(t)
                                                .log("Failed to get replicated subscription status on");
                                        asyncResponse.resume(new RestException(t));
                                    }
                                    return null;
                                }
                                asyncResponse.resume(status);
                                return null;
                            });
                        } else {
                            internalGetReplicatedSubscriptionStatusForNonPartitionedTopic(asyncResponse, subName,
                                    authoritative);
                        }
                    });
        }

        resultFuture.exceptionally(ex -> {
            if (isNot307And4xxException(ex)) {
                log.error()
                        .attr("topic", topicName)
                        .attr("subscription", subName)
                        .exception(ex)
                        .log("Failed to get replicated subscription status on");
            }
            resumeAsyncResponseExceptionally(asyncResponse, ex);
            return null;
        });
    }

    private CompletableFuture<Map<String, Boolean>> getReplicatedSubscriptionStatusFromLocalBroker(
            TopicName localTopicName,
            String subName) {
        return getTopicReferenceAsync(localTopicName).thenCompose(topic -> {
            Subscription sub = topic.getSubscription(subName);
            if (sub == null) {
                return FutureUtil.failedFuture(new RestException(Status.NOT_FOUND,
                    getSubNotFoundErrorMessage(localTopicName.toString(), subName)));
            }
            if (topic instanceof PersistentTopic && sub instanceof PersistentSubscription) {
                return CompletableFuture.completedFuture(
                        Collections.singletonMap(localTopicName.toString(), sub.isReplicated()));
            } else {
                return FutureUtil.failedFuture(new RestException(Status.METHOD_NOT_ALLOWED,
                    "Cannot get replicated subscriptions on non-persistent topics"));
            }
        });
    }

    private void internalGetReplicatedSubscriptionStatusForNonPartitionedTopic(
                                                                               AsyncResponse asyncResponse,
                                                                               String subName,
                                                                               boolean authoritative) {
        // Redirect the request to the appropriate broker if this broker is not the owner of the topic
        validateTopicOwnershipAsync(topicName, authoritative)
                .thenCompose(__ -> getReplicatedSubscriptionStatusFromLocalBroker(topicName, subName))
                .whenComplete((res, e) -> {
                    if (e != null) {
                        Throwable cause = FutureUtil.unwrapCompletionException(e);
                        if (isNot307And4xxException(cause)) {
                            log.error()
                                    .attr("topic", topicName)
                                    .attr("subscription", subName)
                                    .exception(cause)
                                    .log("Failed to get replicated subscription status on");
                        }
                        resumeAsyncResponseExceptionally(asyncResponse, e);
                    } else {
                        asyncResponse.resume(res);
                    }
                });
    }

    protected CompletableFuture<SchemaCompatibilityStrategy> internalGetSchemaCompatibilityStrategy(boolean applied) {
        if (applied) {
            return getSchemaCompatibilityStrategyAsync();
    }
        // For non-applied, get specific (global or local depends on default which is local)
        return getTopicPoliciesAsyncWithRetry(topicName).thenApply(op -> {
            if (!op.isPresent()) {
                return null;
            }
            SchemaCompatibilityStrategy strategy = op.get().getSchemaCompatibilityStrategy();
            return SchemaCompatibilityStrategy.isUndefined(strategy) ? null : strategy;
        });
    }

    protected CompletableFuture<Void> internalSetSchemaCompatibilityStrategy(
            SchemaCompatibilityStrategy strategyToSet) {
        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, false, strategyToSet == SchemaCompatibilityStrategy.UNDEFINED,
                        policies -> {
                            policies.setSchemaCompatibilityStrategy(
                                    strategyToSet == SchemaCompatibilityStrategy.UNDEFINED ? null : strategyToSet);
                        });
    }

    protected CompletableFuture<Boolean> internalGetSchemaValidationEnforced(boolean applied) {
        return getTopicPoliciesAsyncWithRetry(topicName)
                .thenCompose(op -> {
                    Boolean topicPolicy = op.map(TopicPolicies::getSchemaValidationEnforced).orElse(null);
                    boolean brokerPolicy = pulsar().getConfiguration().isSchemaValidationEnforced();
                    if (topicPolicy != null) {
                        return CompletableFuture.completedFuture(applied ? topicPolicy || brokerPolicy : topicPolicy);
                    }
                    if (!applied) {
                        return CompletableFuture.completedFuture(false);
                    }
                    return getNamespacePoliciesAsync(namespaceName)
                            .thenApply(policies -> policies.schema_validation_enforced || brokerPolicy);
                });
    }

    protected CompletableFuture<Void> internalSetSchemaValidationEnforced(boolean schemaValidationEnforcedToSet) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, false, false, policies -> {
            policies.setSchemaValidationEnforced(schemaValidationEnforcedToSet);
        }); // Schema validation is typically a local policy
    }

    protected CompletableFuture<EntryFilters> internalGetEntryFilters(boolean applied, boolean isGlobal) {
        if (!applied) {
        return getTopicPoliciesAsyncWithRetry(topicName, isGlobal)
                .thenApply(op -> op.map(TopicPolicies::getEntryFilters).orElse(null));
    }
    if (!pulsar().getConfiguration().isAllowOverrideEntryFilters()) {
            return CompletableFuture.completedFuture(new EntryFilters(String.join(",",
                    pulsar().getConfiguration().getEntryFilterNames())));
        }
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal, TopicPolicies::getEntryFilters)
                .thenCompose(policyEntryFilters -> {
                    if (policyEntryFilters.isPresent()) {
                        return CompletableFuture.completedFuture(policyEntryFilters.get());
                    }
                    return getNamespacePoliciesAsync(namespaceName)
                            .thenApply(policies -> policies.entryFilters)
                            .thenCompose(nsEntryFilters -> {
                                if (nsEntryFilters != null) {
                                    return CompletableFuture.completedFuture(nsEntryFilters);
                                }
                                return CompletableFuture.completedFuture(new EntryFilters(String.join(",",
                                        pulsar().getConfiguration().getEntryFilterNames())));
                            });
                });
    }

    protected CompletableFuture<Void> internalSetEntryFilters(EntryFilters entryFiltersToSet,
                                                              boolean isGlobal) {
        validateEntryFilters(entryFiltersToSet);
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, false, policies -> {
            policies.setEntryFilters(entryFiltersToSet);
        });
    }

    protected CompletableFuture<Void> internalRemoveEntryFilters(boolean isGlobal) {
        return pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, isGlobal, true, policies -> {
            policies.setEntryFilters(null);
        });
    }

    protected CompletableFuture<Void> validateShadowTopics(List<String> shadowTopics) {
        List<CompletableFuture<Void>> futures = new ArrayList<>(shadowTopics.size());
        for (String shadowTopic : shadowTopics) {
            try {
                TopicName shadowTopicName = TopicName.get(shadowTopic);
                if (!shadowTopicName.isPersistent()) {
                    return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                            "Only persistent topic can be set as shadow topic"));
                }
                futures.add(validateShadowTopicTenantAsync(shadowTopicName)
                        .thenCompose(__ -> pulsar().getNamespaceService().checkTopicExistsAsync(shadowTopicName))
                        .thenAccept(info -> {
                            boolean exists = info.isExists();
                            info.recycle();
                            if (!exists) {
                                throw new RestException(Status.PRECONDITION_FAILED,
                                        "Shadow topic [" + shadowTopic + "] not exists.");
                            }
                        }));
            } catch (IllegalArgumentException e) {
                return FutureUtil.failedFuture(new RestException(Status.FORBIDDEN,
                        "Invalid shadow topic name: " + shadowTopic));
            }
        }
        return FutureUtil.waitForAll(futures);
    }

    protected CompletableFuture<Void> internalSetShadowTopic(List<String> shadowTopics) {
        if (!pulsar().getConfiguration().isEnableShadowTopics()) {
            return FutureUtil.failedFuture(new RestException(Status.METHOD_NOT_ALLOWED, "Shadow topics are disabled"));
        }
        if (!topicName.isPersistent()) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "Only persistent source topic is supported with shadow topics."));
        }
        if (CollectionUtils.isEmpty(shadowTopics)) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "Cannot specify empty shadow topics, please use remove command instead."));
        }
        return validatePoliciesReadOnlyAccessAsync()
                .thenCompose(__ -> validateShadowTopics(shadowTopics))
                .thenCompose(__ -> pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, false,
                        false, policies -> {
                    policies.setShadowTopics(shadowTopics);
                })); // Shadow topics are local policy
    }

    protected CompletableFuture<Void> internalDeleteShadowTopics() {
        return validatePoliciesReadOnlyAccessAsync()
                .thenCompose(__ -> pulsar().getTopicPoliciesService().updateTopicPoliciesAsync(topicName, false,
                        true, policies -> {
                    policies.setShadowTopics(null);
                })); // Shadow topics are local policy
    }

    protected CompletableFuture<Void> internalSetAutoSubscriptionCreation(
            AutoSubscriptionCreationOverrideImpl autoSubscriptionCreationOverrideToSet, boolean isGlobal) {
        return pulsar().getTopicPoliciesService()
                .updateTopicPoliciesAsync(topicName, isGlobal, autoSubscriptionCreationOverrideToSet == null,
                        policies -> {
                            policies.setAutoSubscriptionCreationOverride(autoSubscriptionCreationOverrideToSet);
                        });
    }

    @SuppressWarnings("deprecation")
    protected CompletableFuture<AutoSubscriptionCreationOverride> internalGetAutoSubscriptionCreation(boolean applied,
                                                                                                    boolean isGlobal) {
        return getTopicPolicyValueAsyncWithRetry(topicName, applied, isGlobal,
                TopicPolicies::getAutoSubscriptionCreationOverride)
                .thenApply(op -> op
                        .orElseGet(() -> {
                            if (applied) {
                                AutoSubscriptionCreationOverride namespacePolicy = getNamespacePolicies(namespaceName)
                                        .autoSubscriptionCreationOverride;
                                return namespacePolicy == null ? autoSubscriptionCreationOverride()
                                        : (AutoSubscriptionCreationOverrideImpl) namespacePolicy;
                            }
                            return null;
                        }));
    }

    protected CompletableFuture<MessageId> internalGetMessageIDByIndexAsync(Long index, boolean authoritative) {
        if (!pulsar().getBrokerService().isBrokerEntryMetadataEnabled()) {
            return FutureUtil.failedFuture(new RestException(Status.PRECONDITION_FAILED,
                    "GetMessageIDByIndex is not allowed when broker entry metadata is disabled"));
        }
        if (index == null || index < 0) {
            return FutureUtil.failedFuture(new RestException(Status.NOT_FOUND,
                    "Invalid message index: " + index));
        }
        int partitionIndex = topicName.getPartitionIndex();
        return validateTopicOperationAsync(topicName, TopicOperation.PEEK_MESSAGES)
                .thenCompose(__ -> validateGlobalNamespaceOwnershipAsync(namespaceName))
                .thenCompose(__ -> {
                    if (topicName.isPartitioned()) {
                        return CompletableFuture.completedFuture(null);
                    } else {
                        return getPartitionedTopicMetadataAsync(topicName, authoritative, false)
                                .thenAccept(topicMetadata -> {
                                    if (topicMetadata.partitions > 0) {
                                        log.warn()
                                                .attr("topic", topicName)
                                                .log("Not supported getMessageIdByIndex operation on"
                                                        + " partitioned-topic");
                                        throw new RestException(Status.METHOD_NOT_ALLOWED,
                                                "GetMessageIDByIndex is not allowed on partitioned-topic");
                                    }
                                });
                    }
                }).thenCompose(ignore -> validateTopicOwnershipAsync(topicName, authoritative))
                .thenCompose(__ -> getTopicReferenceAsync(topicName))
                .thenCompose(topic -> {
                    if (!(topic instanceof PersistentTopic persistentTopic)) {
                        log.error()
                                .attr("topic", topicName)
                                .log("Get message id by index on a non-persistent topic is not allowed");
                        return FutureUtil.failedFuture(new RestException(Status.METHOD_NOT_ALLOWED,
                                "Get message id by index on a non-persistent topic is not allowed"));
                    }
                    ManagedLedger managedLedger = persistentTopic.getManagedLedger();
                    Position lastPosition = managedLedger.getLastConfirmedEntry();
                    Position firstPosition = managedLedger.getFirstPosition();
                    if (firstPosition == null || lastPosition == null || firstPosition.equals(lastPosition)) {
                        return FutureUtil.failedFuture(new RestException(Status.NOT_FOUND,
                                "No messages found in topic " + topicName));
                    }
                    return findMessageIndexByPosition(
                            PositionFactory.create(firstPosition.getLedgerId(), 0),
                            managedLedger)
                            .thenCompose(firstIndex -> {
                                if (index < firstIndex) {
                                    return CompletableFuture.completedFuture(PositionFactory.EARLIEST);
                                } else {
                                    return managedLedger.asyncFindPosition(entry -> {
                                        try {
                                            Long messageIndex = getIndexFromEntry(entry);
                                            if (messageIndex == null) {
                                                return false; // Skip messages without index
                                            } else {
                                                // If the message index is less than the requested index,
                                                // we continue searching
                                                return messageIndex < index;
                                            }
                                        } catch (Throwable e) {
                                            log.error()
                                                    .exception(e)
                                                    .log("Error deserialize message for message position find");
                                            return false;
                                        } finally {
                                            entry.release();
                                        }
                                    });
                                }
                            }).thenCompose(position -> {
                                if (position.compareTo(lastPosition) > 0) {
                                    return FutureUtil.failedFuture(new RestException(Status.NOT_FOUND,
                                            "Message not found for index " + index));
                                } else {
                                    return CompletableFuture.completedFuture(position);
                                }
                            });
                }).thenCompose(position -> CompletableFuture.completedFuture(
                        new MessageIdImpl(position.getLedgerId(), position.getEntryId(), partitionIndex)));
    }

    protected CompletableFuture<Long> findMessageIndexByPosition(Position position, ManagedLedger managedLedger) {
        CompletableFuture<Long> indexFuture = new CompletableFuture<>();
        managedLedger.asyncReadEntry(position, new AsyncCallbacks.ReadEntryCallback() {
            @Override
            public void readEntryComplete(Entry entry, Object ctx) {
                try {
                    Long index = getIndexFromEntry(entry);
                    if (index == null) {
                        indexFuture.completeExceptionally(new RestException(Status.PRECONDITION_FAILED,
                                "Broker entry metadata is not present in the message"));
                    } else if (index < 0) {
                        indexFuture.completeExceptionally(new RestException(Status.PRECONDITION_FAILED,
                                "Invalid message index: " + index));
                    } else {
                        indexFuture.complete(index);
                    }
                } catch (Throwable e) {
                    indexFuture.completeExceptionally(new RestException(Status.INTERNAL_SERVER_ERROR,
                            "Failed to get index from entry: " + e.getMessage()));
                } finally {
                    entry.release();
                }
            }

            @Override
            public void readEntryFailed(ManagedLedgerException exception, Object ctx) {
                log.error()
                        .attr("position", position)
                        .attr("topic", topicName)
                        .exception(exception)
                        .log("Failed to read position on topic");
                indexFuture.completeExceptionally(exception);
            }
        }, null);
        return indexFuture;
    }

    private static Long getIndexFromEntry(Entry entry) {
        return Commands.peekBrokerEntryMetadataToObject(entry.getDataBuffer(), brokerEntryMetadata -> {
            if (brokerEntryMetadata != null && brokerEntryMetadata.hasIndex()) {
                return brokerEntryMetadata.getIndex();
            } else {
                return null;
            }
        });
    }
}
