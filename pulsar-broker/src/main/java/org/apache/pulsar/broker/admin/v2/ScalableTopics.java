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
package org.apache.pulsar.broker.admin.v2;

import com.google.common.annotations.VisibleForTesting;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.parameters.RequestBody;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.Encoded;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.Suspended;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriBuilder;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.AsyncCallbacks.ManagedLedgerInfoCallback;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo;
import org.apache.pulsar.broker.admin.AdminResource;
import org.apache.pulsar.broker.admin.impl.TopicListResponseMemoryLimiter;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.BrokerServiceException.AlreadyRunningException;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.scalable.AutoScaleConfig;
import org.apache.pulsar.broker.service.scalable.ScalableTopicController;
import org.apache.pulsar.broker.service.scalable.ScalableTopicService;
import org.apache.pulsar.broker.service.scalable.SegmentTopicStatsBuilder;
import org.apache.pulsar.broker.topiclistlimit.TopicListing;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.OffloadProcessStatus;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.PolicyName;
import org.apache.pulsar.common.policies.data.PolicyOperation;
import org.apache.pulsar.common.policies.data.ScalableTopicStats;
import org.apache.pulsar.common.policies.data.SegmentTopicStats;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.scalable.ScalableTopicConstants;
import org.apache.pulsar.common.scalable.SegmentInfo;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.glassfish.jersey.uri.UriComponent;

/**
 * Admin REST API for scalable topics (topic:// domain).
 *
 * <p>Provides operations to create, delete, list, and inspect scalable topics,
 * to manage their permissions, as well as segment split/merge operations.
 */
@CustomLog
@Path("/scalable")
@Produces(MediaType.APPLICATION_JSON)
@Tag(name = "scalable topic", description = "Scalable topic admin APIs")
public class ScalableTopics extends AdminResource {

    private ScalableTopicResources resources() {
        return pulsar().getPulsarResources().getScalableTopicResources();
    }

    private static String decodeTopic(String encodedTopic) {
        return UriComponent.decode(encodedTopic, UriComponent.Type.PATH_SEGMENT);
    }

    // --- List ---

    @GET
    @Path("/{tenant}/{namespace}")
    @Operation(summary = "Get the list of scalable topics under a namespace.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get the list of scalable topics under a namespace.",
                    content = @Content(array = @ArraySchema(schema = @Schema(implementation = String.class)))),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Tenant or namespace doesn't exist"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void getList(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Filter to topics whose properties contain every key=value pair."
                    + " Each repetition of the parameter adds one filter (AND semantics).")
            @QueryParam("property") List<String> properties) {
        validateNamespaceName(tenant, namespace);
        Map<String, String> propertyFilters = parseKeyValuePairs(properties);
        validateNamespaceOperationAsync(namespaceName, NamespaceOperation.GET_TOPICS)
                .thenCompose(__ -> TopicListResponseMemoryLimiter.listTopics(pulsar().getBrokerService(),
                        asyncResponse,
                        TopicListing.scalableTopics(namespaceName.toString()), propertyFilters,
                        () -> propertyFilters.isEmpty()
                                ? resources().listScalableTopicsAsync(namespaceName)
                                : resources().findScalableTopicsByPropertiesAsync(
                                        namespaceName, propertyFilters)))
                .thenAccept(asyncResponse::resume)
                .exceptionally(ex -> {
                    if (!isTopicListLimitRejection(ex) && isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId()).attr("namespace", namespaceName)
                                .exception(ex).log("Failed to list scalable topics");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    /**
     * Parse {@code key=value} entries from a list of query parameter values into a map.
     * Accepts {@code null} / empty input. Rejects malformed entries (no {@code =}, empty
     * key, or empty value) with a 412.
     */
    private static Map<String, String> parseKeyValuePairs(List<String> entries) {
        if (entries == null || entries.isEmpty()) {
            return Map.of();
        }
        Map<String, String> result = new java.util.LinkedHashMap<>(entries.size());
        for (String entry : entries) {
            if (entry == null || entry.isEmpty()) {
                continue;
            }
            int eq = entry.indexOf('=');
            if (eq <= 0 || eq == entry.length() - 1) {
                throw new RestException(Response.Status.fromStatusCode(412),
                        "property filter must be in the form key=value, got: " + entry);
            }
            result.put(entry.substring(0, eq), entry.substring(eq + 1));
        }
        return result;
    }

    // --- Create ---

    @PUT
    @Path("/{tenant}/{namespace}/{topic}")
    @Operation(summary = "Create a new scalable topic.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Scalable topic created successfully"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Namespace does not exist"),
            @ApiResponse(responseCode = "409", description = "Scalable topic already exists, or is being created "
                    + "or migrated to"),
            @ApiResponse(responseCode = "412", description = "Invalid configuration, or a topic name ending with "
                    + "-partition-<index>"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void createScalableTopic(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Number of initial segments")
            @QueryParam("numInitialSegments") @DefaultValue("1") int numInitialSegments,
            @RequestBody(description = "Key value pair properties for the topic metadata")
            Map<String, String> properties) {
        validateNamespaceName(tenant, namespace);
        String decodedTopic = decodeTopic(encodedTopic);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodedTopic);
        validateCreateTopic(tn);
        try {
            ScalableTopicService.validateScalableTopicName(tn);
        } catch (IllegalArgumentException e) {
            throw new RestException(Response.Status.PRECONDITION_FAILED, e.getMessage());
        }

        validateNamespaceOperationAsync(namespaceName, NamespaceOperation.CREATE_TOPIC)
                .thenCompose(__ -> {
                    if (numInitialSegments < 1) {
                        throw new RestException(Response.Status.fromStatusCode(412),
                                "numInitialSegments must be >= 1");
                    }
                    return namespaceResources().refreshAndGetPoliciesAsync(namespaceName);
                })
                .thenCompose(policies -> {
                    if (policies.isEmpty() || policies.get().deleted) {
                        throw new RestException(Response.Status.NOT_FOUND, "Namespace does not exist");
                    }
                    Map<String, String> props = properties != null ? properties : Map.of();
                    ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(
                            numInitialSegments,
                            pulsar().getConfiguration().getScalableTopicEntryBucketBudget(),
                            pulsar().getConfiguration().getScalableTopicEntryBucketMaxPerSegment(),
                            props);
                    // The creation lock keeps the creation from interleaving with a migration of the
                    // regular topic of the same name.
                    return resources().runWithCreationLock(tn,
                                    lock -> resources().createScalableTopicAsync(tn, metadata))
                            .thenCompose(ignored -> createInitialSegmentTopicsAsync(tn, metadata));
                })
                .thenAccept(__ -> {
                    log.info().attr("clientAppId", clientAppId()).attr("topic", tn)
                            .attr("numInitialSegments", numInitialSegments)
                            .log("Created scalable topic");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(ex -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (cause instanceof MetadataStoreException.AlreadyExistsException) {
                        asyncResponse.resume(new RestException(Response.Status.CONFLICT,
                                "Scalable topic already exists: " + tn));
                    } else if (cause instanceof MetadataStoreException.LockBusyException) {
                        asyncResponse.resume(new RestException(Response.Status.CONFLICT,
                                "A migration or another creation of the scalable topic is in progress: " + tn));
                    } else {
                        if (isNot307And4xxException(ex)) {
                            log.error().attr("clientAppId", clientAppId()).attr("topic", tn)
                                    .exception(ex).log("Failed to create scalable topic");
                        }
                        resumeAsyncResponseExceptionally(asyncResponse, ex);
                    }
                    return null;
                });
    }

    /**
     * Create the backing persistent topic for each segment in the initial layout.
     *
     * <p>Segment topics are NEVER auto-created on client connect (see
     * {@code BrokerService.isAllowAutoTopicCreationAsync}); they only come into
     * existence through the controller's explicit-create path. So at scalable-topic
     * creation time we have to materialize the initial segment(s) up front, before
     * any producer or consumer arrives.
     *
     * <p>Routes via the internal admin client so each segment's create lands on
     * its bundle's owning broker (segment bundles can hash to a different broker
     * than the one handling this REST call).
     */
    private CompletableFuture<Void> createInitialSegmentTopicsAsync(
            TopicName parentTopic, ScalableTopicMetadata metadata) {
        try {
            var admin = pulsar().getAdminClient();
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (SegmentInfo seg : metadata.getSegments().values()) {
                String segmentTopic = SegmentTopicName.fromParent(
                        parentTopic, seg.hashRange(), seg.segmentId()).toString();
                futures.add(admin.scalableTopics().createSegmentAsync(segmentTopic, List.of()));
            }
            return FutureUtil.waitForAll(futures);
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    // --- Migrate (PIP-475 regular-to-scalable) ---

    @POST
    @Path("/{tenant}/{namespace}/{topic}/migrate")
    @Operation(summary = "Migrate an existing regular (partitioned or non-partitioned) topic "
            + "to a scalable topic.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Topic migrated successfully"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Topic doesn't exist"),
            @ApiResponse(responseCode = "409", description = "Already a scalable topic, being created as one, or "
                    + "legacy v4 clients are still connected and force was not set"),
            @ApiResponse(responseCode = "500", description = "Internal server error. If the topic is scalable "
                    + "by now, migrate it again to terminate the old topics that are still open")})
    public void migrateToScalable(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Migrate even if legacy v4 clients are still connected to the topic")
            @QueryParam("force") @DefaultValue("false") boolean force) {
        validateNamespaceName(tenant, namespace);
        String decodedTopic = decodeTopic(encodedTopic);
        // The scalable topic's canonical identity uses the topic:// domain; the migration
        // source is the same name in the persistent:// domain.
        TopicName scalableName = parseTopicName(TopicDomain.topic.value(), namespaceName, decodedTopic);
        TopicName persistentBase =
                parseTopicName(TopicDomain.persistent.value(), namespaceName, decodedTopic);

        validateTopicOperationAsync(persistentBase, TopicOperation.MIGRATE_TO_SCALABLE)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> doMigrateToScalableAsync(scalableName, persistentBase, force))
                .thenAccept(__ -> {
                    log.info().attr("clientAppId", clientAppId()).attr("topic", scalableName)
                            .attr("force", force).log("Migrated topic to scalable");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(ex -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (cause instanceof MetadataStoreException.AlreadyExistsException) {
                        asyncResponse.resume(new RestException(Response.Status.CONFLICT,
                                "Topic is already scalable: " + scalableName));
                    } else if (cause instanceof MetadataStoreException.LockBusyException) {
                        asyncResponse.resume(new RestException(Response.Status.CONFLICT,
                                "A creation of the scalable topic, or another migration, is in progress: "
                                        + scalableName));
                    } else {
                        if (isNot307And4xxException(ex)) {
                            log.error().attr("clientAppId", clientAppId()).attr("topic", scalableName)
                                    .exception(ex).log("Failed to migrate topic to scalable");
                        }
                        resumeAsyncResponseExceptionally(asyncResponse, ex);
                    }
                    return null;
                });
    }

    /**
     * Orchestrate a regular-to-scalable migration.
     * <ol>
     *   <li>take the creation lock of the scalable topic, so no creation of the same topic, on any
     *       broker, can interleave with the steps up to the commit (see
     *       {@link ScalableTopicResources#runWithCreationLock});</li>
     *   <li>if scalable metadata already exists, skip to the last step when a migration was interrupted
     *       before it, else reject (see {@link #findUnterminatedLegacyTopicsAsync});</li>
     *   <li>resolve the source topic's existence + partition count;</li>
     *   <li>unless {@code force}, reject if any legacy v4 client is still connected;</li>
     *   <li>build the migrated layout (sealed legacy parents + active children);</li>
     *   <li>create the new child segment topics;</li>
     *   <li>grant on the scalable topic the permissions granted on the regular topic, so the
     *       roles allowed on it keep their access through the new segments;</li>
     *   <li>atomically write the scalable metadata (the commit point — connected V5 lookup
     *       sessions transition from the synthetic layout to the real DAG via the metadata
     *       watch), and release the lock;</li>
     *   <li>terminate the old topics so no further v4 writes can land — they become the
     *       drainable sealed parent segments (see {@link #findLegacyTopicsAsync}).</li>
     * </ol>
     */
    private CompletableFuture<Void> doMigrateToScalableAsync(TopicName scalableName,
                                                             TopicName persistentBase, boolean force) {
        return resources().runWithCreationLock(scalableName,
                        lock -> createMigratedScalableTopicAsync(scalableName, persistentBase, force, lock))
                .thenCompose(metadata -> findLegacyTopicsAsync(persistentBase, metadata))
                .exceptionallyCompose(ex -> {
                    if (!(FutureUtil.unwrapCompletionException(ex)
                            instanceof MetadataStoreException.AlreadyExistsException)) {
                        return CompletableFuture.failedFuture(ex);
                    }
                    // The scalable topic exists, but its old topics may still be open: an earlier migration was
                    // interrupted after its commit, or the store retried the commit of this one after its response
                    // was lost. The migration can't be undone, so finish it, also if v4 clients are connected.
                    return findUnterminatedLegacyTopicsAsync(scalableName, persistentBase)
                            .thenCompose(legacyTopics -> legacyTopics.isEmpty()
                                    ? CompletableFuture.failedFuture(ex)
                                    : CompletableFuture.completedFuture(legacyTopics));
                })
                .thenCompose(this::terminateLegacyTopicsAsync);
    }

    /**
     * The steps of {@link #doMigrateToScalableAsync} that run under the creation lock of the scalable
     * topic, up to its creation. Completes with the metadata of the scalable topic, whose old topics are left to
     * terminate, or fails with {@link MetadataStoreException.AlreadyExistsException} if the scalable topic exists.
     */
    private CompletableFuture<ScalableTopicMetadata> createMigratedScalableTopicAsync(
            TopicName scalableName, TopicName persistentBase, boolean force,
            ScalableTopicResources.CreationLock lock) {
        // Read the store, not the cache, which may miss a creation completed on another broker
        // just before the lock was taken.
        return resources().getScalableTopicMetadataAsync(scalableName, true).thenCompose(existing -> {
            if (existing.isPresent()) {
                return CompletableFuture.failedFuture(new MetadataStoreException.AlreadyExistsException(
                        "Topic is already scalable: " + scalableName));
            }
            return pulsar().getNamespaceService().checkTopicExistsAsync(persistentBase);
        }).thenCompose(existsInfo -> {
            boolean exists = existsInfo.isExists();
            int partitions = existsInfo.getPartitions();
            existsInfo.recycle();
            if (!exists) {
                throw new RestException(Response.Status.NOT_FOUND,
                        "Topic does not exist: " + persistentBase);
            }
            CompletableFuture<Void> precheck = force
                    ? CompletableFuture.completedFuture(null)
                    : checkNoLegacyConnectionsAsync(persistentBase, partitions);
            return precheck.thenApply(__ -> partitions);
        }).thenCompose(partitions -> {
            ScalableTopicMetadata metadata =
                    ScalableTopicController.createMigratedMetadata(persistentBase, partitions,
                            pulsar().getConfiguration().getScalableTopicEntryBucketBudget(),
                            pulsar().getConfiguration().getScalableTopicEntryBucketMaxPerSegment());
            // The new segments are authorized with the permissions of the scalable topic, a distinct
            // identity, while the legacy segments keep those of the persistent:// topics they wrap. So
            // grant the regular topic's permissions on the scalable topic before the commit: the V5
            // clients that follow the layout change are then authorized on the new segments as soon as
            // they see them. Namespace permissions apply to both topics already. Those of a single
            // partition are not copied: the new segments mix its data with the other partitions' data.
            // Both steps check that the creation lock is still held first: a broker that lost it, as when
            // its metadata session expired during the steps above, must not make them.
            return createMigratedChildTopicsAsync(scalableName, metadata)
                    .thenCompose(__ -> lock.checkHeld())
                    .thenCompose(__ -> getAuthorizationService().copyPermissionsAsync(persistentBase, scalableName))
                    .thenCompose(__ -> lock.checkHeld())
                    .thenCompose(__ -> resources().createScalableTopicAsync(scalableName, metadata))
                    .thenApply(__ -> metadata);
        });
    }

    /**
     * The old topics of a migrated topic: those that its sealed legacy segments wrap, and the partitions that the
     * regular topic has now. A partition that was added after the migration read their number is in no segment, so
     * consumers of the scalable topic would miss the messages written to it. Empty for a topic that was created as a
     * scalable topic: a regular topic of the same name is not its old topic.
     */
    private CompletableFuture<List<String>> findLegacyTopicsAsync(TopicName persistentBase,
                                                                  ScalableTopicMetadata metadata) {
        List<String> segmentTopics = metadata.getSegments().values().stream()
                .filter(SegmentInfo::isLegacy)
                .map(SegmentInfo::legacyTopicName)
                .toList();
        if (segmentTopics.isEmpty()) {
            return CompletableFuture.completedFuture(segmentTopics);
        }
        // Read the store, not the cache, which may miss a partition just added on another broker.
        return pulsar().getBrokerService().fetchPartitionedTopicMetadataAsync(persistentBase, true)
                .thenApply(partitionedTopic -> Stream.concat(segmentTopics.stream(),
                                IntStream.range(0, partitionedTopic.partitions)
                                        .mapToObj(partition -> persistentBase.getPartition(partition).toString()))
                        .distinct()
                        .toList());
    }

    /**
     * The old topics of a scalable topic that are left to terminate, because its migration was interrupted.
     * Empty if they are all terminated or gone, and for a topic that was created as a scalable topic.
     */
    private CompletableFuture<List<String>> findUnterminatedLegacyTopicsAsync(TopicName scalableName,
                                                                              TopicName persistentBase) {
        return resources().getScalableTopicMetadataAsync(scalableName, true)
                .thenCompose(metadata -> metadata.isPresent()
                        ? findLegacyTopicsAsync(persistentBase, metadata.get())
                        : CompletableFuture.completedFuture(List.<String>of()))
                .thenCompose(legacyTopics -> {
                    Map<String, CompletableFuture<Boolean>> unterminated = new LinkedHashMap<>();
                    for (String legacyTopic : legacyTopics) {
                        unterminated.put(legacyTopic, isUnterminatedAsync(TopicName.get(legacyTopic)));
                    }
                    return FutureUtil.waitForAll(unterminated.values())
                            .thenApply(__ -> unterminated.entrySet().stream()
                                    .filter(entry -> entry.getValue().join())
                                    .map(Map.Entry::getKey)
                                    .toList());
                });
    }

    /**
     * Whether an old topic exists and has no termination stored in the metadata of its managed ledger. The state
     * in the topic's stats doesn't tell: it's already "Terminated" when a termination failed to be stored, and the
     * topic accepts messages again once it's reloaded.
     */
    private CompletableFuture<Boolean> isUnterminatedAsync(TopicName legacyTopic) {
        return pulsar().getPulsarResources().getTopicResources().persistentTopicExists(legacyTopic)
                .thenCompose(exists -> {
                    if (!exists) {
                        return CompletableFuture.completedFuture(false);
                    }
                    return pulsar().getBrokerService().getManagedLedgerFactoryForTopic(legacyTopic)
                            .thenCompose(factory -> {
                                CompletableFuture<Boolean> unterminated = new CompletableFuture<>();
                                factory.asyncGetManagedLedgerInfo(legacyTopic.getPersistenceNamingEncoding(),
                                        new ManagedLedgerInfoCallback() {
                                            @Override
                                            public void getInfoComplete(ManagedLedgerInfo info, Object ctx) {
                                                unterminated.complete(info.terminatedPosition == null);
                                            }

                                            @Override
                                            public void getInfoFailed(ManagedLedgerException exception, Object ctx) {
                                                unterminated.completeExceptionally(exception);
                                            }
                                        }, null);
                                return unterminated;
                            });
                });
    }

    /**
     * Reject the migration if any producer/consumer attached to the source topic is a legacy
     * v4 client — i.e. its metadata lacks the V5-managed marker. V5 clients (which attach to
     * the synthetic layout's legacy segments and transition transparently) are excluded.
     */
    private CompletableFuture<Void> checkNoLegacyConnectionsAsync(TopicName persistentBase,
                                                                  int partitions) {
        final PulsarAdmin admin;
        try {
            admin = pulsar().getAdminClient();
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
        // For a partitioned topic, inspect per-partition stats rather than the aggregate:
        // aggregation merges publishers by producer name into fresh stat objects that drop
        // per-connection metadata, which would hide the V5-managed marker and make every
        // V5 connection look like a legacy v4 one.
        final CompletableFuture<Long> legacyCount = partitions > 0
                ? admin.topics().getPartitionedStatsAsync(persistentBase.toString(), true)
                        .thenApply(stats -> {
                            long count = 0;
                            for (TopicStats partitionStats : stats.getPartitions().values()) {
                                count += countLegacyConnections(partitionStats);
                            }
                            return count;
                        })
                : admin.topics().getStatsAsync(persistentBase.toString())
                        .thenApply(ScalableTopics::countLegacyConnections);
        return legacyCount.thenAccept(legacy -> {
            if (legacy > 0) {
                throw new RestException(Response.Status.CONFLICT,
                        legacy + " legacy v4 client connection(s) still attached to " + persistentBase
                                + "; disconnect them (or all clients are V5) before migrating, "
                                + "or retry with force=true");
            }
        });
    }

    private static long countLegacyConnections(TopicStats stats) {
        long count = 0;
        for (var publisher : stats.getPublishers()) {
            if (!isV5Managed(publisher.getMetadata())) {
                count++;
            }
        }
        for (var subscription : stats.getSubscriptions().values()) {
            for (var consumer : subscription.getConsumers()) {
                if (!isV5Managed(consumer.getMetadata())) {
                    count++;
                }
            }
        }
        return count;
    }

    private static boolean isV5Managed(Map<String, String> metadata) {
        return metadata != null && ScalableTopicConstants.V5_MANAGED_METADATA_VALUE
                .equals(metadata.get(ScalableTopicConstants.V5_MANAGED_METADATA_KEY));
    }

    /**
     * Create the backing segment topic for each new <i>active child</i> in the migrated layout.
     * The sealed legacy parents are skipped — they wrap existing {@code persistent://} topics
     * that already have managed ledgers.
     */
    private CompletableFuture<Void> createMigratedChildTopicsAsync(
            TopicName scalableName, ScalableTopicMetadata metadata) {
        try {
            var admin = pulsar().getAdminClient();
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (SegmentInfo seg : metadata.getSegments().values()) {
                if (seg.isLegacy()) {
                    continue;
                }
                String segmentTopic = SegmentTopicName.fromParent(
                        scalableName, seg.hashRange(), seg.segmentId()).toString();
                futures.add(admin.scalableTopics().createSegmentAsync(segmentTopic, List.of()));
            }
            return FutureUtil.waitForAll(futures);
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Terminate the old topic(s) so no further v4 writes can land. The terminated topics
     * become the drainable sealed parent segments of the new scalable topic.
     */
    private CompletableFuture<Void> terminateLegacyTopicsAsync(List<String> legacyTopics) {
        try {
            var admin = pulsar().getAdminClient();
            return FutureUtil.waitForAll(legacyTopics.stream()
                    .map(legacyTopic -> admin.topics().terminateTopicAsync(legacyTopic))
                    .toList());
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    // --- Get metadata ---

    @GET
    @Path("/{tenant}/{namespace}/{topic}")
    @Operation(summary = "Get scalable topic metadata.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get scalable topic metadata.",
                    content = @Content(schema = @Schema(implementation = ScalableTopicMetadata.class))),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Scalable topic doesn't exist"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void getScalableTopicMetadata(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateTopicOperationAsync(tn, TopicOperation.GET_METADATA)
                .thenCompose(__ -> resources().getScalableTopicMetadataAsync(tn))
                .thenAccept(optMd -> {
                    if (optMd.isEmpty()) {
                        asyncResponse.resume(new RestException(Response.Status.NOT_FOUND,
                                "Scalable topic not found: " + tn));
                    } else {
                        asyncResponse.resume(optMd.get().withoutRecoveryMetadata());
                    }
                })
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId()).attr("topic", tn)
                                .exception(ex).log("Failed to get metadata for scalable topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    // --- Auto split/merge policy override (PIP-483) ---

    @GET
    @Path("/{tenant}/{namespace}/{topic}/autoScalePolicy")
    @Operation(summary = "Get the per-topic auto split/merge policy override.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "The per-topic auto split/merge policy override.",
                    content = @Content(schema = @Schema(implementation = AutoScalePolicyOverride.class))),
            @ApiResponse(responseCode = "204", description = "No override is set on this topic"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Scalable topic doesn't exist"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void getAutoScalePolicy(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateTopicPolicyOperationAsync(tn, PolicyName.SCALABLE_TOPIC_AUTO_SCALE, PolicyOperation.READ)
                .thenCompose(__ -> resources().getScalableTopicMetadataAsync(tn))
                .thenAccept(optMd -> {
                    if (optMd.isEmpty()) {
                        asyncResponse.resume(new RestException(Response.Status.NOT_FOUND,
                                "Scalable topic not found: " + tn));
                    } else {
                        asyncResponse.resume(optMd.get().getAutoScalePolicy());
                    }
                })
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId()).attr("topic", tn)
                                .exception(ex).log("Failed to get autoScalePolicy for scalable topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    @POST
    @Path("/{tenant}/{namespace}/{topic}/autoScalePolicy")
    @Operation(summary = "Set the per-topic auto split/merge policy override.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Override set successfully"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Scalable topic doesn't exist"),
            @ApiResponse(responseCode = "412",
                    description = "The resolved auto split/merge policy violates an invariant"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void setAutoScalePolicy(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @RequestBody(description = "Auto split/merge policy override", required = true)
            AutoScalePolicyOverride override) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));
        internalSetAutoScalePolicy(asyncResponse, tn, override);
    }

    @DELETE
    @Path("/{tenant}/{namespace}/{topic}/autoScalePolicy")
    @Operation(summary = "Remove the per-topic auto split/merge policy override.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Override removed successfully"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Scalable topic doesn't exist"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void removeAutoScalePolicy(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));
        internalSetAutoScalePolicy(asyncResponse, tn, null);
    }

    private void internalSetAutoScalePolicy(AsyncResponse asyncResponse, TopicName tn,
                                            AutoScalePolicyOverride override) {
        validateTopicPolicyOperationAsync(tn, PolicyName.SCALABLE_TOPIC_AUTO_SCALE, PolicyOperation.WRITE)
                .thenCompose(__ -> {
                    if (override == null) {
                        return CompletableFuture.completedFuture(null);
                    }
                    // Validate the override in combination with the layers it will actually
                    // be resolved with: the broker defaults AND the current namespace
                    // override — two layers that are each valid against the defaults can
                    // still combine into an invalid policy (e.g. the namespace raises a
                    // merge threshold and the topic lowers the matching split threshold).
                    // This check is best-effort: the namespace override can still change
                    // afterwards, and broker defaults can differ across restarts — the
                    // controller handles a combination that has become invalid by falling
                    // back to disabled (see ScalableTopicController.resolveAutoScaleConfig).
                    return pulsar().getPulsarResources().getNamespaceResources()
                            .getPoliciesAsync(namespaceName)
                            .thenAccept(optPolicies -> {
                                AutoScalePolicyOverride nsOverride = optPolicies
                                        .map(p -> p.scalableTopicAutoScalePolicy)
                                        .orElse(null);
                                try {
                                    AutoScaleConfig.resolve(pulsar().getConfig(), nsOverride, override);
                                } catch (IllegalArgumentException e) {
                                    throw new RestException(Response.Status.PRECONDITION_FAILED,
                                            e.getMessage());
                                }
                            });
                })
                .thenCompose(__ -> resources().updateScalableTopicAsync(tn, md -> {
                    md.setAutoScalePolicy(override);
                    return md;
                }))
                .thenAccept(__ -> {
                    log.info().attr("clientAppId", clientAppId()).attr("topic", tn)
                            .attr("removed", override == null)
                            .log("Updated autoScalePolicy on scalable topic");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(e -> {
                    Throwable ex = FutureUtil.unwrapCompletionException(e);
                    if (ex instanceof MetadataStoreException.NotFoundException) {
                        asyncResponse.resume(new RestException(Response.Status.NOT_FOUND,
                                "Scalable topic not found: " + tn));
                        return null;
                    }
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId()).attr("topic", tn)
                                .exception(ex).log("Failed to update autoScalePolicy for scalable topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    // --- Permissions ---

    @GET
    @Path("/{tenant}/{namespace}/{topic}/permissions")
    @Operation(summary = "Get permissions on a scalable topic.",
            description = "Retrieve the effective permissions for a scalable topic. These permissions are defined"
                    + " by the permissions set at the namespace level combined (union) with any eventual specific"
                    + " permission set on the topic, and apply to every segment of the topic."
                    + " Returns a map structure: Map<String, Set<AuthAction>>.")
    @ApiResponses(value = {
            @ApiResponse(
                    responseCode = "200",
                    description = "Get permissions on a scalable topic.",
                    content = @Content(schema = @Schema(type = "object"),
                            additionalPropertiesArraySchema = @ArraySchema(
                                    schema = @Schema(implementation = AuthAction.class), uniqueItems = true))),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Tenant, namespace or scalable topic doesn't exist"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void getPermissions(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateAdminAccessForTenantAsync(tenant)
                .thenCompose(__ -> checkTopicExistsForPermissionsAsync(tn))
                .thenCompose(__ -> getAuthorizationService().getPermissionsAsync(tn))
                .thenAccept(asyncResponse::resume)
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId()).attr("topic", tn)
                                .exception(ex).log("Failed to get permissions on scalable topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    @POST
    @Path("/{tenant}/{namespace}/{topic}/permissions/{role}")
    @Operation(summary = "Grant a new permission to a role on a scalable topic.",
            description = "The permission applies to every segment of the topic.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Operation successful"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Tenant, namespace or scalable topic doesn't exist"),
            @ApiResponse(responseCode = "409", description = "Concurrent modification"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void grantPermissions(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Client role to which grant permissions", required = true)
            @PathParam("role") String role,
            @RequestBody(description = "Actions to be granted (produce,functions,consume)",
                    content = @Content(schema = @Schema(allowableValues = {"produce", "functions", "consume"})))
                    Set<AuthAction> actions) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateAdminAccessForTenantAsync(tenant)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> checkTopicExistsForPermissionsAsync(tn))
                .thenCompose(__ -> getAuthorizationService().grantPermissionAsync(tn, actions, role, null))
                .thenAccept(__ -> asyncResponse.resume(Response.noContent().build()))
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId()).attr("topic", tn).attr("role", role)
                                .exception(ex).log("Failed to grant permissions on scalable topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    @DELETE
    @Path("/{tenant}/{namespace}/{topic}/permissions/{role}")
    @Operation(summary = "Revoke permissions on a scalable topic.",
            description = "Revoke the permissions granted to a role on the topic itself. Permissions granted at"
                    + " the namespace level are not affected.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Operation successful"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Tenant, namespace or scalable topic doesn't exist"),
            @ApiResponse(responseCode = "409", description = "Concurrent modification"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void revokePermissions(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Client role to which revoke permissions", required = true)
            @PathParam("role") String role) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateAdminAccessForTenantAsync(tenant)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> checkTopicExistsForPermissionsAsync(tn))
                .thenCompose(__ -> getAuthorizationService().revokePermissionAsync(tn, role))
                .thenAccept(__ -> asyncResponse.resume(Response.noContent().build()))
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId()).attr("topic", tn).attr("role", role)
                                .exception(ex).log("Failed to revoke permissions on scalable topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    /**
     * Like the permission operations on a regular topic, fail with a 404 if the scalable topic doesn't exist,
     * unless {@code allowAclChangesOnNonExistentTopics} is set.
     */
    private CompletableFuture<Void> checkTopicExistsForPermissionsAsync(TopicName tn) {
        if (pulsar().getConfiguration().isAllowAclChangesOnNonExistentTopics()) {
            return CompletableFuture.completedFuture(null);
        }
        return resources().scalableTopicExistsAsync(tn).thenAccept(exists -> {
            if (!exists) {
                throw new RestException(Response.Status.NOT_FOUND, "Scalable topic not found: " + tn);
            }
        });
    }

    // --- Delete ---

    @DELETE
    @Path("/{tenant}/{namespace}/{topic}")
    @Operation(summary = "Delete a scalable topic and all its segments.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Scalable topic deleted successfully"),
            @ApiResponse(responseCode = "307",
                    description = "Current broker is not the controller leader for this topic"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Scalable topic doesn't exist"),
            @ApiResponse(responseCode = "409", description = "A migration to the scalable topic or a creation of it"
                    + " is in progress"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void deleteScalableTopic(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Force deletion even if topic has active subscriptions")
            @QueryParam("force") @DefaultValue("false") boolean force) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        // Served by the controller leader, so the broker holding the elected controller is the
        // one that stops it below.
        validateNamespaceOperationAsync(namespaceName, NamespaceOperation.DELETE_TOPIC)
                .thenCompose(__ -> validatePoliciesReadOnlyAccessAsync())
                .thenCompose(__ -> redirectToControllerLeaderIfNeeded(tn))
                .thenCompose(__ -> resources().getScalableTopicMetadataAsync(tn))
                .thenCompose(optMd -> {
                    if (optMd.isEmpty()) {
                        // The node with no record that a write under the topic leaves after its delete is no
                        // topic, but the namespace lists it: delete it, with what the write created under it.
                        return resources().deleteScalableTopicWithoutRecordAsync(tn).thenApply(deleted -> {
                            if (!deleted) {
                                throw new RestException(Response.Status.NOT_FOUND,
                                        "Scalable topic not found: " + tn);
                            }
                            return null;
                        });
                    }
                    // Stop the controller before deleting the metadata: still running, its
                    // leader election re-acquires the lock the delete removes, under the deleted
                    // path, and it keeps serving consumers from the deleted layout. Mark the
                    // topic deleted first, so the controllers following it on other brokers
                    // don't take the lock over once it is released. Then remove the permissions
                    // granted on the topic, as deleting a regular topic does, so a topic created
                    // again with the same name doesn't inherit them (a failure leaves the topic
                    // marked, for a retried delete). The topic policies are removed for the same
                    // reason, best-effort. Then delete metadata, then best-effort clean
                    // up segment topics and the schema they share (deleting a segment topic
                    // leaves the schema in place). The segments are read again after the
                    // release, to include those of a split that was still in flight.
                    return resources().markScalableTopicDeletedAsync(tn)
                            .thenCompose(__ -> releaseController(tn))
                            .thenCompose(__ -> resources().getScalableTopicMetadataAsync(tn, true))
                            .thenCompose(latest -> getAuthorizationService().removePermissionsAsync(tn)
                                    // Skip -partition-N names: the policies service would delete the base topic's
                                    .thenCompose(__ -> tn.isPartitioned()
                                            ? CompletableFuture.<Void>completedFuture(null)
                                            : pulsar().getTopicPoliciesService().deleteTopicPoliciesAsync(tn)
                                                    .exceptionally(ex -> {
                                                        log.warn().attr("topic", tn).exceptionMessage(ex)
                                                                .log("Failed to delete topic policies of "
                                                                        + "scalable topic");
                                                        return null;
                                                    }))
                                    .thenCompose(__ -> resources().deleteScalableTopicAsync(tn))
                                    .thenCompose(__ -> deleteSegmentTopics(tn, latest.orElse(optMd.get()),
                                            force)))
                            .thenCompose(__ -> pulsar().getBrokerService().deleteSchema(tn)
                                    .exceptionally(ex -> {
                                        log.warn().attr("topic", tn).exceptionMessage(ex)
                                                .log("Failed to delete schema of scalable topic");
                                        return null;
                                    }));
                })
                .thenAccept(__ -> {
                    log.info().attr("clientAppId", clientAppId()).attr("topic", tn)
                            .log("Deleted scalable topic");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(ex -> {
                    if (FutureUtil.unwrapCompletionException(ex)
                            instanceof MetadataStoreException.LockBusyException) {
                        asyncResponse.resume(new RestException(Response.Status.CONFLICT,
                                "A migration or a creation of the scalable topic is in progress: " + tn));
                        return null;
                    }
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId()).attr("topic", tn)
                                .exception(ex).log("Failed to delete scalable topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    // --- Stats ---

    @GET
    @Path("/{tenant}/{namespace}/{topic}/stats")
    @Operation(summary = "Get the stats of a scalable topic as a whole: the segment DAG with per-segment"
            + " load, the subscriptions with their backlog across segments, and the producers.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "The stats of the scalable topic.",
                    content = @Content(schema = @Schema(implementation = ScalableTopicStats.class))),
            @ApiResponse(responseCode = "307",
                    description = "Current broker is not the controller leader for this topic"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Scalable topic doesn't exist"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void getStats(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        // Served by the controller leader: the STREAM consumer sessions (connected state,
        // segment assignment) only exist in the leader's memory.
        validateTopicOperationAsync(tn, TopicOperation.GET_STATS)
                .thenCompose(__ -> checkScalableTopicExistsAsync(tn))
                .thenCompose(__ -> onControllerLeader(tn, svc -> svc.getStats(tn)))
                .thenAccept(asyncResponse::resume)
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId()).attr("topic", tn)
                                .exception(ex).log("Failed to get stats for scalable topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    @GET
    @Path("/{tenant}/{namespace}/{topic}/segments/{segmentId}/stats")
    @Operation(summary = "Get the stats of a single segment of a scalable topic: the stats of the topic"
            + " backing the segment, trimmed to what matters for a segment, served by its owning broker.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "The stats of the segment's backing topic.",
                    content = @Content(schema = @Schema(implementation = SegmentTopicStats.class))),
            @ApiResponse(responseCode = "307", description = "Current broker doesn't serve the segment"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404",
                    description = "Scalable topic, segment, or the segment's backing topic doesn't exist"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void getSegmentStats(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Segment ID", required = true)
            @PathParam("segmentId") long segmentId,
            @Parameter(description = "Whether leader broker redirected this call to this broker. For internal use.")
            @QueryParam("authoritative") @DefaultValue("false") boolean authoritative) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        resolveSegment(tn, segmentId, authoritative, TopicOperation.GET_STATS)
                .thenCompose(topic -> topic.asyncGetStats(ScalableTopicService.SEGMENT_STATS_OPTIONS)
                        .thenApply(stats -> SegmentTopicStatsBuilder.fromTopicStats(stats,
                                topic instanceof PersistentTopic pt && pt.getManagedLedger().isTerminated(),
                                topic.getSubscriptions())))
                .thenAccept(asyncResponse::resume)
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId()).attr("topic", tn)
                                .attr("segmentId", segmentId)
                                .exception(ex).log("Failed to get segment stats for scalable topic");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    private CompletableFuture<ScalableTopicMetadata> authorizedLayout(TopicName tn, TopicOperation operation) {
        return validateTopicOperationAsync(tn, operation)
                .thenCompose(__ -> resources().getScalableTopicMetadataAsync(tn))
                .thenApply(metadata -> metadata.orElseThrow(() ->
                        new RestException(Response.Status.NOT_FOUND, "Scalable topic not found: " + tn)));
    }

    private CompletableFuture<Topic> resolveSegment(TopicName tn, long segmentId, boolean authoritative,
                                                     TopicOperation operation) {
        return authorizedLayout(tn, operation).thenCompose(metadata -> {
            SegmentInfo segment = metadata.getSegments().get(segmentId);
            if (segment == null) {
                throw new RestException(Response.Status.NOT_FOUND,
                        "Segment " + segmentId + " not found in scalable topic " + tn);
            }
            TopicName backing = TopicName.get(SegmentTopicName.backingTopicName(tn, segment));
            return validateTopicOwnershipAsync(backing, authoritative)
                    .thenCompose(__ -> pulsar().getBrokerService().getTopicIfExists(backing.toString()))
                    .thenApply(topic -> topic.orElseThrow(() ->
                            new RestException(Response.Status.NOT_FOUND, "Segment topic not found: " + backing)));
        });
    }

    // --- Manual offload ---

    private CompletableFuture<PersistentTopic> offloadTarget(TopicName tn, long segmentId, boolean authoritative) {
        return resolveSegment(tn, segmentId, authoritative, TopicOperation.OFFLOAD)
                .thenApply(PersistentTopic.class::cast);
    }

    @VisibleForTesting
    static void triggerClosedLedgers(PersistentTopic topic) {
        var ledger = topic.getManagedLedger();
        // A new writable ledger can be empty, with the last confirmed entry still in the previous ledger.
        // For a terminated ledger the final confirmed position includes the sealed tail in the offload.
        MessageIdImpl boundary;
        if (ledger.isTerminated()) {
            var last = ledger.getLastConfirmedEntry();
            if (last.getEntryId() < 0) {
                return;
            }
            boundary = new MessageIdImpl(last.getLedgerId(), last.getEntryId(), -1);
        } else {
            var current = ledger.getLedgersInfo().lastEntry();
            if (current == null) {
                return;
            }
            boundary = new MessageIdImpl(current.getKey(), 0, -1);
        }
        try {
            topic.triggerOffload(boundary);
        } catch (AlreadyRunningException e) {
            throw new RestException(Response.Status.CONFLICT, e.getMessage());
        }
    }

    @PUT
    @Path("/{tenant}/{namespace}/{topic}/segments/{segmentId}/offload")
    @Operation(summary = "Offload closed ledgers for one segment")
    public void triggerSegmentOffload(
            @Suspended AsyncResponse response,
            @PathParam("tenant") String tenant,
            @PathParam("namespace") String namespace,
            @PathParam("topic") @Encoded String encodedTopic,
            @PathParam("segmentId") long segmentId,
            @QueryParam("authoritative") @DefaultValue("false") boolean authoritative) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));
        offloadTarget(tn, segmentId, authoritative)
                .thenAccept(ScalableTopics::triggerClosedLedgers)
                .thenAccept(__ -> response.resume(Response.noContent().build()))
                .exceptionally(ex -> {
                    resumeAsyncResponseExceptionally(response, ex);
                    return null;
                });
    }

    @GET
    @Path("/{tenant}/{namespace}/{topic}/segments/{segmentId}/offload")
    @Operation(summary = "Get manual offload status for one segment")
    public void getSegmentOffloadStatus(
            @Suspended AsyncResponse response,
            @PathParam("tenant") String tenant,
            @PathParam("namespace") String namespace,
            @PathParam("topic") @Encoded String encodedTopic,
            @PathParam("segmentId") long segmentId,
            @QueryParam("authoritative") @DefaultValue("false") boolean authoritative) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));
        offloadTarget(tn, segmentId, authoritative)
                .thenApply(PersistentTopic::offloadStatus)
                .thenAccept(response::resume)
                .exceptionally(ex -> {
                    resumeAsyncResponseExceptionally(response, ex);
                    return null;
                });
    }

    @PUT
    @Path("/{tenant}/{namespace}/{topic}/offload")
    @Operation(summary = "Offload closed ledgers for all segments in the current layout")
    public void triggerOffload(
            @Suspended AsyncResponse response,
            @PathParam("tenant") String tenant,
            @PathParam("namespace") String namespace,
            @PathParam("topic") @Encoded String encodedTopic) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));
        authorizedLayout(tn, TopicOperation.OFFLOAD)
                .thenCompose(layout -> {
                    try {
                        var admin = pulsar().getAdminClient().scalableTopics();
                        List<CompletableFuture<Void>> requests = new ArrayList<>();
                        for (long id : layout.getSegments().keySet()) {
                            requests.add(admin.triggerSegmentOffloadAsync(tn.toString(), id));
                        }
                        return FutureUtil.waitForAll(requests);
                    } catch (Exception e) {
                        return CompletableFuture.failedFuture(e);
                    }
                })
                .thenAccept(__ -> response.resume(Response.noContent().build()))
                .exceptionally(ex -> {
                    resumeAsyncResponseExceptionally(response, ex);
                    return null;
                });
    }

    @GET
    @Path("/{tenant}/{namespace}/{topic}/offload")
    @Operation(summary = "Get manual offload status for all segments in the current layout")
    public void getOffloadStatus(
            @Suspended AsyncResponse response,
            @PathParam("tenant") String tenant,
            @PathParam("namespace") String namespace,
            @PathParam("topic") @Encoded String encodedTopic) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));
        authorizedLayout(tn, TopicOperation.OFFLOAD)
                .thenCompose(layout -> {
                    try {
                        var admin = pulsar().getAdminClient().scalableTopics();
                        Map<Long, CompletableFuture<OffloadProcessStatus>> requests = new LinkedHashMap<>();
                        for (long id : layout.getSegments().keySet()) {
                            requests.put(id, admin.segmentOffloadStatusAsync(tn.toString(), id));
                        }
                        return FutureUtil.waitForAll(requests.values()).thenApply(__ -> {
                            Map<Long, OffloadProcessStatus> statuses = new LinkedHashMap<>();
                            requests.forEach((id, future) -> statuses.put(id, future.join()));
                            return statuses;
                        });
                    } catch (Exception e) {
                        return CompletableFuture.failedFuture(e);
                    }
                })
                .thenAccept(response::resume)
                .exceptionally(ex -> {
                    resumeAsyncResponseExceptionally(response, ex);
                    return null;
                });
    }

    // --- Subscription operations ---

    @PUT
    @Path("/{tenant}/{namespace}/{topic}/subscriptions/{subscription}")
    @Operation(summary = "Create a subscription on a scalable topic.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Subscription created successfully"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Scalable topic doesn't exist"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void createSubscription(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Subscription name", required = true)
            @PathParam("subscription") String subscription,
            @Parameter(description = "Subscription type: STREAM (controller-managed, ordered) "
                    + "or QUEUE (direct per-segment attach, no controller coordination)")
            @QueryParam("type") @DefaultValue("STREAM")
                    org.apache.pulsar.broker.resources.SubscriptionType type) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateTopicOperationAsync(tn, TopicOperation.SUBSCRIBE, subscription)
                .thenCompose(__ -> checkScalableTopicExistsAsync(tn))
                .thenCompose(__ -> onControllerLeader(tn,
                        svc -> svc.createSubscription(tn, subscription, type)))
                .thenAccept(__ -> {
                    log.info().attr("clientAppId", clientAppId())
                            .attr("subscription", subscription).attr("topic", tn)
                            .log("Created subscription on scalable topic");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId())
                                .attr("subscription", subscription).attr("topic", tn)
                                .exception(ex).log("Failed to create subscription");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    @DELETE
    @Path("/{tenant}/{namespace}/{topic}/subscriptions/{subscription}")
    @Operation(summary = "Delete a subscription from a scalable topic.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Subscription deleted successfully"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Scalable topic or subscription doesn't exist"),
            @ApiResponse(responseCode = "412", description = "Subscription has active consumers. If they are only"
                    + " attached to segments, it may have been deleted from other segments"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void deleteSubscription(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Subscription name", required = true)
            @PathParam("subscription") String subscription) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateTopicOperationAsync(tn, TopicOperation.UNSUBSCRIBE, subscription)
                .thenCompose(__ -> checkScalableTopicExistsAsync(tn))
                .thenCompose(__ -> onControllerLeader(tn,
                        svc -> svc.deleteSubscription(tn, subscription)))
                .thenAccept(__ -> {
                    log.info().attr("clientAppId", clientAppId())
                            .attr("subscription", subscription).attr("topic", tn)
                            .log("Deleted subscription from scalable topic");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId())
                                .attr("subscription", subscription).attr("topic", tn)
                                .exception(ex).log("Failed to delete subscription");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    @POST
    @Path("/{tenant}/{namespace}/{topic}/subscriptions/{subscription}/seek")
    @Operation(summary = "Reset a subscription's cursor on every segment to the given"
            + " wall-clock timestamp. The controller uses each segment's recorded sealed-time"
            + " window to dispatch the cheapest per-segment op.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Cursor reset successfully on all segments"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Scalable topic or subscription doesn't exist"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void seekSubscription(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Subscription name", required = true)
            @PathParam("subscription") String subscription,
            @Parameter(description = "Wall-clock millis since the unix epoch", required = true)
            @QueryParam("timestamp") long timestampMs) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateTopicOperationAsync(tn, TopicOperation.RESET_CURSOR, subscription)
                .thenCompose(__ -> onExistingTopicControllerLeader(tn,
                        svc -> svc.seekSubscription(tn, subscription, timestampMs)))
                .thenAccept(__ -> {
                    log.info().attr("clientAppId", clientAppId())
                            .attr("subscription", subscription).attr("topic", tn)
                            .attr("timestampMs", timestampMs)
                            .log("Sought subscription on scalable topic");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId())
                                .attr("subscription", subscription).attr("topic", tn)
                                .exception(ex).log("Failed to seek subscription");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    @POST
    @Path("/{tenant}/{namespace}/{topic}/subscriptions/{subscription}/skip-all")
    @Operation(summary = "Skip every undelivered message on the subscription, across every"
            + " segment in the DAG (advance each per-segment cursor to the end).")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Backlog cleared successfully on all segments"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission on the namespace"),
            @ApiResponse(responseCode = "404", description = "Scalable topic or subscription doesn't exist"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void clearBacklog(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Subscription name", required = true)
            @PathParam("subscription") String subscription) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateTopicOperationAsync(tn, TopicOperation.SKIP, subscription)
                .thenCompose(__ -> onExistingTopicControllerLeader(tn,
                        svc -> svc.clearBacklog(tn, subscription)))
                .thenAccept(__ -> {
                    log.info().attr("clientAppId", clientAppId())
                            .attr("subscription", subscription).attr("topic", tn)
                            .log("Cleared backlog on scalable topic");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId())
                                .attr("subscription", subscription).attr("topic", tn)
                                .exception(ex).log("Failed to clear subscription backlog");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    // --- Segment operations ---

    @POST
    @Path("/{tenant}/{namespace}/{topic}/split/{segmentId}")
    @Operation(summary = "Split a segment into two halves.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Segment split successfully"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Scalable topic or segment doesn't exist"),
            @ApiResponse(responseCode = "412", description = "Segment is not active or cannot be split"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void splitSegment(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Segment ID to split", required = true)
            @PathParam("segmentId") long segmentId) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateSegmentLayoutOperationAsync(tn)
                .thenCompose(__ -> onExistingTopicControllerLeader(tn, svc -> svc.splitSegment(tn, segmentId)))
                .thenAccept(__ -> {
                    log.info().attr("clientAppId", clientAppId())
                            .attr("segmentId", segmentId).attr("topic", tn)
                            .log("Split segment of scalable topic");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId())
                                .attr("segmentId", segmentId).attr("topic", tn)
                                .exception(ex).log("Failed to split segment");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    @POST
    @Path("/{tenant}/{namespace}/{topic}/rebucket/{segmentId}")
    @Operation(summary = "Rebucket a segment: roll it over to a same-range successor with a new "
            + "entry-bucket count.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Segment rebucketed successfully"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Scalable topic doesn't exist"),
            @ApiResponse(responseCode = "412", description = "Segment is unknown, not active, "
                    + "or the bucket count is invalid or unchanged"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void rebucketSegment(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "Segment ID to rebucket", required = true)
            @PathParam("segmentId") long segmentId,
            @Parameter(description = "Entry-bucket count for the successor segment", required = true)
            @QueryParam("bucketCount") int bucketCount) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateSegmentLayoutOperationAsync(tn)
                .thenCompose(__ -> onExistingTopicControllerLeader(tn,
                        svc -> svc.rebucketSegment(tn, segmentId, bucketCount)))
                .thenAccept(__ -> {
                    log.info().attr("clientAppId", clientAppId())
                            .attr("segmentId", segmentId).attr("bucketCount", bucketCount)
                            .attr("topic", tn)
                            .log("Rebucketed segment of scalable topic");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(ex -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    if (cause instanceof IllegalArgumentException) {
                        // Segment-level validation (unknown, sealed, bad or unchanged bucket
                        // count): a client error, not a server one.
                        log.info().attr("clientAppId", clientAppId())
                                .attr("segmentId", segmentId).attr("topic", tn)
                                .attr("reason", cause.getMessage()).log("Rebucket rejected");
                        asyncResponse.resume(new RestException(
                                Response.Status.PRECONDITION_FAILED, cause.getMessage()));
                        return null;
                    }
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId())
                                .attr("segmentId", segmentId).attr("topic", tn)
                                .exception(ex).log("Failed to rebucket segment");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    @POST
    @Path("/{tenant}/{namespace}/{topic}/merge/{segmentId1}/{segmentId2}")
    @Operation(summary = "Merge two adjacent segments into one.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Segments merged successfully"),
            @ApiResponse(responseCode = "401",
                    description = "Don't have permission to administrate resources on this tenant"),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Scalable topic or segment doesn't exist"),
            @ApiResponse(responseCode = "412", description = "Segments are not active or not adjacent"),
            @ApiResponse(responseCode = "500", description = "Internal server error")})
    public void mergeSegments(
            @Suspended final AsyncResponse asyncResponse,
            @Parameter(description = "Specify the tenant", required = true)
            @PathParam("tenant") String tenant,
            @Parameter(description = "Specify the namespace", required = true)
            @PathParam("namespace") String namespace,
            @Parameter(description = "Specify topic name", required = true)
            @PathParam("topic") @Encoded String encodedTopic,
            @Parameter(description = "First segment ID to merge", required = true)
            @PathParam("segmentId1") long segmentId1,
            @Parameter(description = "Second segment ID to merge", required = true)
            @PathParam("segmentId2") long segmentId2) {
        validateNamespaceName(tenant, namespace);
        TopicName tn = parseTopicName(TopicDomain.topic.value(), namespaceName, decodeTopic(encodedTopic));

        validateSegmentLayoutOperationAsync(tn)
                .thenCompose(__ -> onExistingTopicControllerLeader(tn,
                        svc -> svc.mergeSegments(tn, segmentId1, segmentId2)))
                .thenAccept(__ -> {
                    log.info().attr("clientAppId", clientAppId())
                            .attr("segmentId1", segmentId1).attr("segmentId2", segmentId2)
                            .attr("topic", tn).log("Merged segments of scalable topic");
                    asyncResponse.resume(Response.noContent().build());
                })
                .exceptionally(ex -> {
                    if (isNot307And4xxException(ex)) {
                        log.error().attr("clientAppId", clientAppId())
                                .attr("segmentId1", segmentId1).attr("segmentId2", segmentId2)
                                .attr("topic", tn).exception(ex)
                                .log("Failed to merge segments");
                    }
                    resumeAsyncResponseExceptionally(asyncResponse, ex);
                    return null;
                });
    }

    // --- Internal helpers ---

    private CompletableFuture<Void> checkScalableTopicExistsAsync(TopicName tn) {
        var topicResources = resources();
        // Another broker may have created the topic before the local cache received the notification.
        return topicResources.getScalableTopicMetadataAsync(tn)
                .thenCompose(record -> record.isEmpty()
                        ? topicResources.getScalableTopicMetadataAsync(tn, true)
                        : CompletableFuture.completedFuture(record))
                .thenAccept(record -> {
                    if (record.isEmpty()) {
                        throw new RestException(Response.Status.NOT_FOUND, "Scalable topic not found: " + tn);
                    }
                });
    }

    /**
     * Authorize a manual change of the segment layout (split, merge, rebucket) as the equivalent operation on a
     * partitioned topic, a change of its partition count: by default, tenant admins and super users may make it.
     * Tenant admins already shape the layout through the number of initial segments and the auto split/merge
     * policy override.
     */
    private CompletableFuture<Void> validateSegmentLayoutOperationAsync(TopicName tn) {
        return validateTopicPolicyOperationAsync(tn, PolicyName.PARTITION, PolicyOperation.WRITE);
    }

    /**
     * Resolve the local scalable-topic service and pass it to {@code op}. Surfaces a 503
     * RestException if the service is not available on this broker.
     */
    private <T> CompletableFuture<T> withScalableTopicService(
            Function<ScalableTopicService, CompletableFuture<T>> op) {
        ScalableTopicService svc = pulsar().getBrokerService().getScalableTopicService();
        if (svc == null) {
            return FutureUtil.failedFuture(new RestException(Response.Status.SERVICE_UNAVAILABLE,
                    "Scalable topic service not available"));
        }
        return op.apply(svc);
    }

    /**
     * Invoke {@code op} on the controller leader for {@code tn}. Combines the
     * service-availability check with {@link #redirectToControllerLeaderIfNeeded(TopicName)}
     * so that endpoints requiring the elected controller leader can express the operation
     * as a single chained step.
     */
    private <T> CompletableFuture<T> onControllerLeader(TopicName tn,
            Function<ScalableTopicService, CompletableFuture<T>> op) {
        return withScalableTopicService(svc -> redirectToControllerLeaderIfNeeded(tn)
                .thenCompose(__ -> op.apply(svc)));
    }

    private <T> CompletableFuture<T> onExistingTopicControllerLeader(TopicName tn,
            Function<ScalableTopicService, CompletableFuture<T>> op) {
        return onControllerLeader(tn, svc -> resources().getScalableTopicMetadataAsync(tn)
                // A topic may have just been created through another broker.
                .thenCompose(metadata -> metadata.isPresent() ? CompletableFuture.completedFuture(metadata)
                        : resources().getScalableTopicMetadataAsync(tn, true))
                .thenCompose(metadata -> {
                    if (metadata.isEmpty()) {
                        return FutureUtil.failedFuture(new RestException(Response.Status.NOT_FOUND,
                                "Scalable topic not found: " + tn));
                    }
                    return op.apply(svc);
                }));
    }

    /**
     * If this broker is not the elected controller leader for {@code tn}, redirect the
     * request to the leader via HTTP 307. Needed by every endpoint that mutates the layout
     * or the subscriptions, and by {@code getStats}, which reports the leader's in-memory
     * consumer sessions; purely metadata-backed reads (like {@code getScalableTopicMetadata})
     * don't need it.
     *
     * <p>The leader brokerId is read from the controller lock znode and resolved to an HTTP
     * service URL via {@link org.apache.pulsar.broker.namespace.NamespaceService#createLookupResult}.
     * Returns a future that completes normally when the local broker is the leader (or no
     * leader is elected yet, in which case the caller should proceed and let {@code
     * getOrCreateController} participate in the election). The future completes
     * exceptionally with {@link WebApplicationException} wrapping a 307 redirect when the
     * request must be forwarded to another broker.
     */
    private CompletableFuture<Void> redirectToControllerLeaderIfNeeded(TopicName tn) {
        String lockPath = resources().controllerLockPath(tn);
        return resources().getStore().get(lockPath)
                .thenCompose(optValue -> {
                    if (optValue.isEmpty()) {
                        // No leader elected yet — let the caller's getOrCreateController run
                        // election. It will either become leader on this broker or fail with
                        // IllegalStateException, which the caller surfaces to the client.
                        return CompletableFuture.completedFuture(null);
                    }
                    String leaderBrokerId = deserializeLeaderBrokerId(optValue.get().getValue());
                    if (leaderBrokerId.equals(pulsar().getBrokerId())) {
                        // We are the leader — proceed with the operation locally.
                        return CompletableFuture.completedFuture(null);
                    }
                    // Someone else is the leader — redirect.
                    return pulsar().getNamespaceService()
                            .createLookupResult(leaderBrokerId, false, null)
                            .thenCompose(lookupResult -> {
                                String redirectUrl = isRequestHttps()
                                        ? lookupResult.getLookupData().getHttpUrlTls()
                                        : lookupResult.getLookupData().getHttpUrl();
                                if (redirectUrl == null) {
                                    log.warn().attr("topic", tn).attr("leaderBrokerId", leaderBrokerId)
                                            .attr("https", isRequestHttps())
                                            .log("Cannot redirect scalable-topic admin request: controller"
                                                    + " leader broker has no web service URL configured");
                                    return FutureUtil.failedFuture(new RestException(
                                            Response.Status.PRECONDITION_FAILED,
                                            "Controller leader broker " + leaderBrokerId
                                                    + " has no web service URL configured"));
                                }
                                try {
                                    // Lookup URLs may not be strict URIs; keep URL(String)'s lenient parsing.
                                    @SuppressWarnings("deprecation")
                                    URL url = new URL(redirectUrl);
                                    URI redirect = UriBuilder.fromUri(uri.getRequestUri())
                                            .host(url.getHost())
                                            .port(url.getPort())
                                            .build();
                                    log.debug().attr("topic", tn).attr("redirect", redirect)
                                            .log("Redirecting scalable-topic admin request to controller leader");
                                    return FutureUtil.failedFuture(new WebApplicationException(
                                            Response.temporaryRedirect(redirect).build()));
                                } catch (MalformedURLException ex) {
                                    return FutureUtil.failedFuture(new RestException(ex));
                                }
                            });
                });
    }

    /**
     * The controller-lock znode stores the leader's brokerId as a JSON-encoded string
     * (written by {@link org.apache.pulsar.metadata.api.coordination.LeaderElection#elect}
     * via Jackson), so the raw bytes include the JSON quotes. Decode it back to a plain
     * string.
     */
    static String deserializeLeaderBrokerId(byte[] bytes) {
        try {
            return org.apache.pulsar.common.util.ObjectMapperFactory.getMapper()
                    .reader().readValue(bytes, String.class);
        } catch (java.io.IOException e) {
            throw new RuntimeException(
                    "Invalid controller-leader znode value: " + new String(bytes), e);
        }
    }

    /**
     * Stop this broker's controller for {@code tn}, if it holds one, closing its leader election.
     * Best-effort: a failure is logged and the delete goes on.
     */
    private CompletableFuture<Void> releaseController(TopicName tn) {
        ScalableTopicService svc = pulsar().getBrokerService().getScalableTopicService();
        if (svc == null) {
            return CompletableFuture.completedFuture(null);
        }
        return svc.releaseController(tn).exceptionally(ex -> {
            log.warn().attr("topic", tn).exceptionMessage(ex)
                    .log("Failed to release the controller of the scalable topic being deleted");
            return null;
        });
    }

    /**
     * Best-effort delete the underlying topic for every segment in the DAG. Uses the
     * segment-aware admin endpoint, which routes to the segment-owning broker via the
     * standard bundle-ownership lookup, and for a legacy segment of a migrated topic the
     * regular topic endpoint, which the {@code persistent://} topic it wraps needs.
     */
    private CompletableFuture<Void> deleteSegmentTopics(TopicName parentTopic,
                                                         ScalableTopicMetadata metadata,
                                                         boolean force) {
        try {
            var admin = pulsar().getAdminClient();
            Map<Long, SegmentInfo> segments = new LinkedHashMap<>(metadata.getSegments());
            if (metadata.getPendingLayoutTransition() != null) {
                // Successors can already exist even though their DAG has not been published.
                segments.putAll(metadata.getPendingLayoutTransition().replacements());
            }
            CompletableFuture<?>[] futures = segments.values().stream()
                    .map(seg -> {
                        String segmentTopicName = SegmentTopicName.backingTopicName(parentTopic, seg);
                        CompletableFuture<Void> delete = seg.isLegacy()
                                ? admin.topics().deleteAsync(segmentTopicName, force)
                                : admin.scalableTopics().deleteSegmentAsync(segmentTopicName, force);
                        return delete
                                .exceptionally(ex -> {
                                    log.warn().attr("segment", segmentTopicName).exceptionMessage(ex)
                                            .log("Failed to delete segment topic");
                                    return null;
                                });
                    })
                    .toArray(CompletableFuture[]::new);
            return CompletableFuture.allOf(futures);
        } catch (Exception e) {
            log.warn().attr("topic", parentTopic).exceptionMessage(e)
                    .log("Failed to get admin client for segment cleanup");
            return CompletableFuture.completedFuture(null);
        }
    }
}
