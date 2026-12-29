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
package org.apache.pulsar.broker.admin.v3;

import static jakarta.ws.rs.core.Response.Status.BAD_REQUEST;
import static jakarta.ws.rs.core.Response.Status.METHOD_NOT_ALLOWED;
import static jakarta.ws.rs.core.Response.Status.NOT_FOUND;
import static jakarta.ws.rs.core.Response.Status.SERVICE_UNAVAILABLE;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.ArraySchema;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.Encoded;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.Suspended;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.admin.impl.TransactionsBase;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.transaction.coordinator.v5.TransactionCoordinatorV5;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.policies.data.TransactionBufferInternalStats;
import org.apache.pulsar.common.policies.data.TransactionBufferStats;
import org.apache.pulsar.common.policies.data.TransactionCoordinatorInfo;
import org.apache.pulsar.common.policies.data.TransactionCoordinatorInternalStats;
import org.apache.pulsar.common.policies.data.TransactionCoordinatorStats;
import org.apache.pulsar.common.policies.data.TransactionInBufferStats;
import org.apache.pulsar.common.policies.data.TransactionInPendingAckStats;
import org.apache.pulsar.common.policies.data.TransactionMetadata;
import org.apache.pulsar.common.policies.data.TransactionPendingAckInternalStats;
import org.apache.pulsar.common.policies.data.TransactionPendingAckStats;
import org.apache.pulsar.common.stats.PositionInPendingAckStats;
import org.apache.pulsar.common.util.FutureUtil;
import org.jspecify.annotations.Nullable;

@Path("/transactions")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
@Tag(name = "transactions", description = "Transactions admin apis")
@SuppressWarnings("deprecation")
public class Transactions extends TransactionsBase {

    @GET
    @Path("/coordinators")
    @Operation(summary = "List transaction coordinators.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "List transaction coordinators.",
                    content = @Content(array = @ArraySchema(
                            schema = @Schema(implementation = TransactionCoordinatorInfo.class)))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "503", description = "This Broker is not "
                    + "configured with transactionCoordinatorEnabled=true.")})
    public void listCoordinators(@Suspended final AsyncResponse asyncResponse) {
        checkTransactionCoordinatorEnabled();
        internalListCoordinators(asyncResponse);
    }

    @GET
    @Path("/coordinatorStats")
    @Operation(summary = "Get transaction coordinator stats.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get transaction coordinator stats.",
                    content = @Content(schema = @Schema(implementation = TransactionCoordinatorStats.class))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "503", description = "This Broker is not "
                    + "configured with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "404", description = "Transaction coordinator not found"),
            @ApiResponse(responseCode = "409", description = "Concurrent modification")})
    public void getCoordinatorStats(@Suspended final AsyncResponse asyncResponse,
                                    @QueryParam("authoritative")
                                    @DefaultValue("false") boolean authoritative,
                                    @QueryParam("coordinatorId") Integer coordinatorId) {
        checkTransactionCoordinatorEnabled();
        internalGetCoordinatorStats(asyncResponse, authoritative, coordinatorId);
    }

    @GET
    @Path("/transactionInBufferStats/{tenant}/{namespace}/{topic}/{mostSigBits}/{leastSigBits}")
    @Operation(summary = "Get transaction state in transaction buffer.",
            description = "Use a message ID successfully written by this transaction to this partition. "
                    + "Retry during recovery. When tbState is Ready or NoSnapshot, a missing firstLedgerId or a "
                    + "message ledger ID below firstLedgerId means the message is outside the retained range. "
                    + "Within that range, NoSnapshot means the outcome is unknown. For Ready, "
                    + "a startPosition indicates an ongoing transaction. With no startPosition, "
                    + "aborted is true for an aborted transaction and false for a committed one on this partition.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get transaction state in transaction buffer.",
                    content = @Content(schema = @Schema(implementation = TransactionInBufferStats.class))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Tenant or cluster or namespace or topic doesn't exist"),
            @ApiResponse(responseCode = "503", description = "This Broker is not configured "
                    + "with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "307", description = "Topic is not owned by this broker!"),
            @ApiResponse(responseCode = "400", description = "Topic is not a persistent topic!"
                    + " Or a numeric path parameter is not a valid number."),
            @ApiResponse(responseCode = "409", description = "Concurrent modification")})
    public void getTransactionInBufferStats(@Suspended final AsyncResponse asyncResponse,
                                            @QueryParam("authoritative")
                                            @DefaultValue("false") boolean authoritative,
                                            @PathParam("tenant") String tenant,
                                            @PathParam("namespace") String namespace,
                                            @PathParam("topic") @Encoded String encodedTopic,
                                            @PathParam("mostSigBits") String mostSigBits,
                                            @PathParam("leastSigBits") String leastSigBits) {
        try {
            checkTransactionCoordinatorEnabled();
            validateTopicName(tenant, namespace, encodedTopic);
            internalGetTransactionInBufferStats(authoritative, parseLongPathParam("mostSigBits", mostSigBits),
                    parseLongPathParam("leastSigBits", leastSigBits))
                    .thenAccept(asyncResponse::resume)
                    .exceptionally(ex -> {
                        if (isNot307And4xxException(ex)) {
                            log.error()
                                    .attr("topic", topicName)
                                    .exception(ex)
                                    .log("Failed to get transaction state in transaction buffer");
                        }
                        resumeAsyncResponseExceptionally(asyncResponse, ex);
                        return null;
                    });
        } catch (Exception ex) {
            resumeAsyncResponseExceptionally(asyncResponse, ex);
        }
    }

    @GET
    @Path("/transactionInPendingAckStats/{tenant}/{namespace}/{topic}/{subName}/{mostSigBits}/{leastSigBits}")
    @Operation(summary = "Get transaction state in pending ack.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get transaction state in pending ack.",
                    content = @Content(schema = @Schema(implementation = TransactionInPendingAckStats.class))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Tenant or cluster or namespace or topic doesn't exist"),
            @ApiResponse(responseCode = "503", description = "This Broker is not configured "
                    + "with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "307", description = "Topic is not owned by this broker!"),
            @ApiResponse(responseCode = "400", description = "Topic is not a persistent topic!"
                    + " Or a numeric path parameter is not a valid number."),
            @ApiResponse(responseCode = "409", description = "Concurrent modification")})
    public void getTransactionInPendingAckStats(@Suspended final AsyncResponse asyncResponse,
                                                @QueryParam("authoritative")
                                                @DefaultValue("false") boolean authoritative,
                                                @PathParam("tenant") String tenant,
                                                @PathParam("namespace") String namespace,
                                                @PathParam("topic") @Encoded String encodedTopic,
                                                @PathParam("mostSigBits") String mostSigBits,
                                                @PathParam("leastSigBits") String leastSigBits,
                                                @PathParam("subName") String subName) {
        try {
            checkTransactionCoordinatorEnabled();
            validateTopicName(tenant, namespace, encodedTopic);
            internalGetTransactionInPendingAckStats(authoritative, parseLongPathParam("mostSigBits", mostSigBits),
                    parseLongPathParam("leastSigBits", leastSigBits), subName)
                    .thenAccept(asyncResponse::resume)
                    .exceptionally(ex -> {
                        if (isNot307And4xxException(ex)) {
                            log.error()
                                    .attr("topic", topicName)
                                    .exception(ex)
                                    .log("Failed to get transaction state in pending ack");
                        }
                        resumeAsyncResponseExceptionally(asyncResponse, ex);
                        return null;
                    });
        } catch (Exception ex) {
            resumeAsyncResponseExceptionally(asyncResponse, ex);
        }
    }

    @GET
    @Path("/transactionBufferStats/{tenant}/{namespace}/{topic}")
    @Operation(summary = "Get transaction buffer stats in topic.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get transaction buffer stats in topic.",
                    content = @Content(schema = @Schema(implementation = TransactionBufferStats.class))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Tenant or cluster or namespace or topic doesn't exist"),
            @ApiResponse(responseCode = "503", description = "This Broker is not configured "
                    + "with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "307", description = "Topic is not owned by this broker!"),
            @ApiResponse(responseCode = "400", description = "Topic is not a persistent topic!"),
            @ApiResponse(responseCode = "409", description = "Concurrent modification")})
    public void getTransactionBufferStats(@Suspended final AsyncResponse asyncResponse,
                                          @QueryParam("authoritative")
                                          @DefaultValue("false") boolean authoritative,
                                          @PathParam("tenant") String tenant,
                                          @PathParam("namespace") String namespace,
                                          @PathParam("topic") @Encoded String encodedTopic,
                                          @QueryParam("lowWaterMarks") @DefaultValue("false")
                                                      boolean lowWaterMarks,
                                          @QueryParam("segmentStats") @DefaultValue("false")
                                              boolean segmentStats) {
        try {
            checkTransactionCoordinatorEnabled();
            validateTopicName(tenant, namespace, encodedTopic);
            internalGetTransactionBufferStats(authoritative, lowWaterMarks, segmentStats)
                    .thenAccept(asyncResponse::resume)
                    .exceptionally(ex -> {
                        if (isNot307And4xxException(ex)) {
                            log.error()
                                    .attr("topic", topicName)
                                    .exception(ex)
                                    .log("Failed to get transaction buffer stats in topic");
                        }
                        resumeAsyncResponseExceptionally(asyncResponse, ex);
                        return null;
                    });
        } catch (Exception ex) {
            resumeAsyncResponseExceptionally(asyncResponse, ex);
        }
    }

    @GET
    @Path("/pendingAckStats/{tenant}/{namespace}/{topic}/{subName}")
    @Operation(summary = "Get transaction pending ack stats in topic.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get transaction pending ack stats in topic.",
                    content = @Content(schema = @Schema(implementation = TransactionPendingAckStats.class))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404",
                    description = "Tenant or cluster or namespace or topic or subName doesn't exist"),
            @ApiResponse(responseCode = "503", description = "This Broker is not configured "
                    + "with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "307", description = "Topic is not owned by this broker!"),
            @ApiResponse(responseCode = "400", description = "Topic is not a persistent topic!"),
            @ApiResponse(responseCode = "409", description = "Concurrent modification")})
    public void getPendingAckStats(@Suspended final AsyncResponse asyncResponse,
                                   @QueryParam("authoritative")
                                   @DefaultValue("false") boolean authoritative,
                                   @PathParam("tenant") String tenant,
                                   @PathParam("namespace") String namespace,
                                   @PathParam("topic") @Encoded String encodedTopic,
                                   @PathParam("subName") String subName,
                                   @QueryParam("lowWaterMarks") @DefaultValue("false") boolean lowWaterMarks) {
        try {
            checkTransactionCoordinatorEnabled();
            validateTopicName(tenant, namespace, encodedTopic);
            internalGetPendingAckStats(authoritative, subName, lowWaterMarks)
                    .thenAccept(asyncResponse::resume)
                    .exceptionally(ex -> {
                        if (isNot307And4xxException(ex)) {
                            log.error()
                                    .attr("topic", topicName)
                                    .exception(ex)
                                    .log("Failed to get transaction pending ack stats in topic");
                        }
                        resumeAsyncResponseExceptionally(asyncResponse, ex);
                        return null;
                    });
        } catch (Exception ex) {
            resumeAsyncResponseExceptionally(asyncResponse, ex);
        }
    }

    @GET
    @Path("/transactionMetadata/{mostSigBits}/{leastSigBits}")
    @Operation(summary = "Get transaction metadata")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get transaction metadata",
                    content = @Content(schema = @Schema(implementation = TransactionMetadata.class))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Tenant or cluster or namespace or topic "
                    + "or coordinator or transaction doesn't exist"),
            @ApiResponse(responseCode = "503", description = "This Broker is not configured "
                    + "with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "307", description = "Topic is not owned by this broker!"),
            @ApiResponse(responseCode = "400", description = "Topic is not a persistent topic!"
                    + " Or a numeric path parameter is not a valid number."),
            @ApiResponse(responseCode = "409", description = "Concurrent modification")})
    public void getTransactionMetadata(@Suspended final AsyncResponse asyncResponse,
                                       @QueryParam("authoritative")
                                       @DefaultValue("false") boolean authoritative,
                                       @PathParam("mostSigBits") String mostSigBits,
                                       @PathParam("leastSigBits") String leastSigBits) {
        checkTransactionCoordinatorEnabled();
        internalGetTransactionMetadata(asyncResponse, authoritative, parseIntPathParam("mostSigBits", mostSigBits),
                parseLongPathParam("leastSigBits", leastSigBits));
    }

    @GET
    @Path("/slowTransactions/{timeout}")
    @Operation(summary = "Get slow transactions.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get slow transactions.",
                    content = @Content(schema = @Schema(type = "object",
                            additionalPropertiesSchema = TransactionMetadata.class))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Tenant or cluster or namespace or topic "
                    + "or coordinator or transaction doesn't exist"),
            @ApiResponse(responseCode = "503", description = "This Broker is not configured "
                    + "with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "307", description = "Topic is not owned by this broker!"),
            @ApiResponse(responseCode = "400", description = "Topic is not a persistent topic!"
                    + " Or a numeric path parameter is not a valid number."),
            @ApiResponse(responseCode = "409", description = "Concurrent modification")})
    public void getSlowTransactions(@Suspended final AsyncResponse asyncResponse,
                                    @QueryParam("authoritative")
                                    @DefaultValue("false") boolean authoritative,
                                    @PathParam("timeout") String timeout,
                                    @QueryParam("coordinatorId") Integer coordinatorId) {
        checkTransactionCoordinatorEnabled();
        internalGetSlowTransactions(asyncResponse, authoritative, parseLongPathParam("timeout", timeout),
                coordinatorId);
    }

    // A distinct path also fails closed on older brokers that would ignore a new query parameter.
    @GET
    @Path("/scalable/transactionMetadata/{mostSigBits}/{leastSigBits}")
    @Operation(summary = "Get a scalable transaction header, including its application properties.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Scalable transaction header",
                    content = @Content(schema = @Schema(implementation = TransactionMetadata.class))),
            @ApiResponse(responseCode = "403", description = "Superuser access required"),
            @ApiResponse(responseCode = "404", description = "Scalable transaction not found"),
            @ApiResponse(responseCode = "503", description = "Scalable transaction coordinator disabled")})
    public void getScalableTransactionMetadata(@Suspended AsyncResponse response,
                                                @PathParam("mostSigBits") String mostSigBits,
                                                @PathParam("leastSigBits") String leastSigBits) {
        int coordinatorId = parseIntPathParam("mostSigBits", mostSigBits);
        TxnID id = new TxnID(coordinatorId, parseLongPathParam("leastSigBits", leastSigBits));
        queryScalableTransactions(response, coordinatorId, tc -> tc.getTransactionMetadata(id)
                .thenApply(result -> result.orElseThrow(() ->
                        new RestException(NOT_FOUND, "Scalable transaction not found: " + id))));
    }

    @GET
    @Path("/scalable/slowTransactions/{timeout}")
    @Operation(summary = "List open scalable transactions with a configured timeout above the threshold in ms.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Scalable transaction headers by transaction ID",
                    content = @Content(schema = @Schema(type = "object",
                            additionalPropertiesSchema = TransactionMetadata.class))),
            @ApiResponse(responseCode = "403", description = "Superuser access required"),
            @ApiResponse(responseCode = "404", description = "Scalable coordinator not found"),
            @ApiResponse(responseCode = "503", description = "Scalable transaction coordinator disabled")})
    public void getSlowScalableTransactions(@Suspended AsyncResponse response,
                                             @PathParam("timeout") String timeout,
                                             @QueryParam("coordinatorId") Integer coordinatorId) {
        long timeoutMillis = parseLongPathParam("timeout", timeout);
        queryScalableTransactions(response, coordinatorId, tc -> tc.getSlowTransactions(coordinatorId, timeoutMillis));
    }

    private <T> void queryScalableTransactions(AsyncResponse response, Integer coordinatorId,
                                               Function<TransactionCoordinatorV5, CompletableFuture<T>> query) {
        checkTransactionCoordinatorEnabled();
        validateSuperUserAccessAsync().thenCompose(__ -> {
            TransactionCoordinatorV5 tc = pulsar().getTransactionCoordinatorV5();
            if (tc == null) {
                throw new RestException(SERVICE_UNAVAILABLE, "Scalable transaction coordinator is not enabled");
            }
            if (coordinatorId != null && (coordinatorId < 0
                    || coordinatorId >= pulsar().getConfig().getTransactionCoordinatorScalableTopicsParallelism())) {
                throw new RestException(NOT_FOUND, "Scalable transaction coordinator not found: " + coordinatorId);
            }
            return query.apply(tc);
        }).thenAccept(response::resume).exceptionally(ex -> {
            resumeAsyncResponseExceptionally(response, ex);
            return null;
        });
    }

    @GET
    @Path("/coordinatorInternalStats/{coordinatorId}")
    @Operation(summary = "Get coordinator internal stats.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get coordinator internal stats.",
                    content = @Content(schema =
                            @Schema(implementation = TransactionCoordinatorInternalStats.class))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "503", description = "This Broker is not "
                    + "configured with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "404", description = "Transaction coordinator not found"),
            @ApiResponse(responseCode = "400", description = "coordinatorId is not a valid number"),
            @ApiResponse(responseCode = "405", description = "Broker doesn't use MLTransactionMetadataStore!"),
            @ApiResponse(responseCode = "409", description = "Concurrent modification")})
    public void getCoordinatorInternalStats(@Suspended final AsyncResponse asyncResponse,
                                            @QueryParam("authoritative")
                                            @DefaultValue("false") boolean authoritative,
                                            @PathParam("coordinatorId") String coordinatorId,
                                            @QueryParam("metadata") @DefaultValue("false") boolean metadata) {
        checkTransactionCoordinatorEnabled();
        internalGetCoordinatorInternalStats(asyncResponse, authoritative, metadata,
                parseIntPathParam("coordinatorId", coordinatorId));
    }

    @GET
    @Path("/pendingAckInternalStats/{tenant}/{namespace}/{topic}/{subName}")
    @Operation(summary = "Get transaction pending ack internal stats.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get transaction pending ack internal stats.",
                    content = @Content(schema =
                            @Schema(implementation = TransactionPendingAckInternalStats.class))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Tenant or cluster or namespace or topic "
                    + "or subscription name doesn't exist"),
            @ApiResponse(responseCode = "503", description = "This Broker is not configured "
                    + "with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "307", description = "Topic is not owned by this broker!"),
            @ApiResponse(responseCode = "405", description = "Pending ack handle doesn't use managedLedger!"),
            @ApiResponse(responseCode = "400", description = "Topic is not a persistent topic!"),
            @ApiResponse(responseCode = "409", description = "Concurrent modification")})
    public void getPendingAckInternalStats(@Suspended final AsyncResponse asyncResponse,
                                           @QueryParam("authoritative")
                                           @DefaultValue("false") boolean authoritative,
                                           @PathParam("tenant") String tenant,
                                           @PathParam("namespace") String namespace,
                                           @PathParam("topic") @Encoded String encodedTopic,
                                           @PathParam("subName") String subName,
                                           @QueryParam("metadata") @DefaultValue("false") boolean metadata) {
        try {
            checkTransactionCoordinatorEnabled();
            validateTopicName(tenant, namespace, encodedTopic);
            internalGetPendingAckInternalStats(authoritative, subName, metadata)
                    .thenAccept(asyncResponse::resume)
                    .exceptionally(ex -> {
                        if (isNot307And4xxException(ex)) {
                            log.error()
                                    .attr("topic", topicName)
                                    .exception(ex)
                                    .log("Failed to get pending ack internal stats");
                        }
                        return resumeAsyncResponseWithBrokerException(asyncResponse, ex);
                    });
        } catch (Exception ex) {
            resumeAsyncResponseExceptionally(asyncResponse, ex);
        }
    }

    @Nullable
    private Void resumeAsyncResponseWithBrokerException(@Suspended AsyncResponse asyncResponse,
                                                        Throwable ex) {
        Throwable cause = FutureUtil.unwrapCompletionException(ex);
        if (cause instanceof BrokerServiceException.ServiceUnitNotReadyException) {
            asyncResponse.resume(new RestException(SERVICE_UNAVAILABLE, cause));
        } else if (cause instanceof BrokerServiceException.NotAllowedException) {
            asyncResponse.resume(new RestException(METHOD_NOT_ALLOWED, cause));
        } else if (cause instanceof BrokerServiceException.SubscriptionNotFoundException) {
            asyncResponse.resume(new RestException(NOT_FOUND, cause));
        } else {
            resumeAsyncResponseExceptionally(asyncResponse, cause);
        }
        return null;
    }

    @GET
    @Path("/transactionBufferInternalStats/{tenant}/{namespace}/{topic}")
    @Operation(summary = "Get transaction buffer internal stats.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get transaction buffer internal stats.",
                    content = @Content(schema =
                            @Schema(implementation = TransactionBufferInternalStats.class))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Tenant or cluster or namespace or topic doesn't exist"),
            @ApiResponse(responseCode = "503", description = "This Broker does not have transactions enabled"),
            @ApiResponse(responseCode = "307", description = "Topic is not owned by this broker!"),
            @ApiResponse(responseCode = "405", description = "Transaction buffer doesn't use managedLedger!"),
            @ApiResponse(responseCode = "400", description = "Topic is not a persistent topic!"),
            @ApiResponse(responseCode = "409", description = "Concurrent modification")
    })
    public void getTransactionBufferInternalStats(@Suspended final AsyncResponse asyncResponse,
                                                  @QueryParam("authoritative")
                                                  @DefaultValue("false") boolean authoritative,
                                                  @PathParam("tenant") String tenant,
                                                  @PathParam("namespace") String namespace,
                                                  @PathParam("topic") @Encoded String encodedTopic,
                                                  @QueryParam("metadata") @DefaultValue("false") boolean metadata) {
        try {
            validateTopicName(tenant, namespace, encodedTopic);
            internalGetTransactionBufferInternalStats(authoritative, metadata)
                    .thenAccept(asyncResponse::resume)
                    .exceptionally(ex -> {
                        if (isNot307And4xxException(ex)) {
                            log.error()
                                    .attr("topic", topicName)
                                    .exception(ex)
                                    .log("Failed to get transaction buffer internal stats");
                        }
                        return resumeAsyncResponseWithBrokerException(asyncResponse, ex);
                    });
        } catch (Exception ex) {
            resumeAsyncResponseExceptionally(asyncResponse, ex);
        }
    }

    @POST
    @Path("/transactionCoordinator/replicas")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Operation successful"),
            @ApiResponse(responseCode = "503", description = "This Broker is not configured "
                    + "with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "406", description = "The number of replicas should be more than "
                    + "the current number of transaction coordinator replicas"),
            @ApiResponse(responseCode = "401", description = "This operation requires super-user access")})
    public void scaleTransactionCoordinators(@Suspended final AsyncResponse asyncResponse, int replicas) {
        try {
            checkTransactionCoordinatorEnabled();
            internalScaleTransactionCoordinators(replicas)
                    .thenRun(() -> asyncResponse.resume(Response.noContent().build()))
                    .exceptionally(e -> {
                        resumeAsyncResponseExceptionally(asyncResponse, e);
                        return null;
                    });
        } catch (Exception e) {
            log.warn("Failed to update the scale of transaction coordinators");
            resumeAsyncResponseExceptionally(asyncResponse, e);
        }
    }

    @GET
    @Path("/positionStatsInPendingAck/{tenant}/{namespace}/{topic}/{subName}/{ledgerId}/{entryId}")
    @Operation(summary = "Get position stats in pending ack.")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Get position stats in pending ack.",
                    content = @Content(schema = @Schema(implementation = PositionInPendingAckStats.class))),
            @ApiResponse(responseCode = "403", description = "Don't have admin permission"),
            @ApiResponse(responseCode = "404", description = "Tenant or cluster or namespace or topic "
                    + "or subscription name doesn't exist"),
            @ApiResponse(responseCode = "503", description = "This Broker is not configured "
                    + "with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "307", description = "Topic is not owned by this broker!"),
            @ApiResponse(responseCode = "405", description = "Pending ack handle doesn't use managedLedger!"),
            @ApiResponse(responseCode = "400", description = "Topic is not a persistent topic!"),
            @ApiResponse(responseCode = "409", description = "Concurrent modification")})
    public void getPositionStatsInPendingAck(@Suspended final AsyncResponse asyncResponse,
                                             @QueryParam("authoritative")
                                             @DefaultValue("false") boolean authoritative,
                                             @PathParam("tenant") String tenant,
                                             @PathParam("namespace") String namespace,
                                             @PathParam("topic") @Encoded String encodedTopic,
                                             @PathParam("subName") String subName,
                                             @PathParam("ledgerId") Long ledgerId,
                                             @PathParam("entryId") Long entryId,
                                             @QueryParam("batchIndex") Integer batchIndex) {
        try {
            checkTransactionCoordinatorEnabled();
            validateTopicName(tenant, namespace, encodedTopic);
            Position position = PositionFactory.create(ledgerId, entryId);
            internalGetPositionStatsPendingAckStats(authoritative, subName, position, batchIndex)
                    .thenAccept(asyncResponse::resume)
                    .exceptionally(ex -> {
                        if (isNot307And4xxException(ex)) {
                            log.warn()
                                    .attr("position", position)
                                    .attr("topic", topicName)
                                    .attr("subscription", subName)
                                    .exception(ex)
                                    .log("Failed to check position stats");
                        }
                        resumeAsyncResponseExceptionally(asyncResponse, ex);
                        return null;
                    });
        } catch (Exception ex) {
            log.warn().exception(ex).log("Failed to get position stats in pending ack");
            resumeAsyncResponseExceptionally(asyncResponse, ex);
        }
    }

    @POST
    @Path("/abortTransaction/{mostSigBits}/{leastSigBits}")
    @Operation(summary = "Abort transaction")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "204", description = "Operation successful"),
            @ApiResponse(responseCode = "404", description = "Tenant or cluster or namespace or topic "
                    + "or coordinator or transaction doesn't exist"),
            @ApiResponse(responseCode = "503", description = "This Broker is not configured "
                    + "with transactionCoordinatorEnabled=true."),
            @ApiResponse(responseCode = "307", description = "Topic is not owned by this broker!"),
            @ApiResponse(responseCode = "400", description = "Topic is not a persistent topic!"
                    + " Or a numeric path parameter is not a valid number or mostSigBits is out of range."),
            @ApiResponse(responseCode = "409", description = "Concurrent modification"),
            @ApiResponse(responseCode = "401", description = "This operation requires super-user access "
                    + "or being the owner of the transaction")})
    public void abortTransaction(@Suspended final AsyncResponse asyncResponse,
                                 @QueryParam("authoritative")
                                 @DefaultValue("false") boolean authoritative,
                                 @PathParam("mostSigBits") String mostSigBits,
                                 @PathParam("leastSigBits") String leastSigBits) {
        try {
            checkTransactionCoordinatorEnabled();
            internalAbortTransaction(authoritative, parseLongPathParam("mostSigBits", mostSigBits),
                    parseLongPathParam("leastSigBits", leastSigBits))
                    .thenAccept(__ -> asyncResponse.resume(Response.noContent().build()))
                    .exceptionally(ex -> {
                        resumeAsyncResponseExceptionally(asyncResponse, ex);
                        return null;
                    });
        } catch (Exception e) {
            resumeAsyncResponseExceptionally(asyncResponse, e);
        }
    }

    private static long parseLongPathParam(String name, String value) {
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new RestException(BAD_REQUEST, "Invalid " + name + ": " + value);
        }
    }

    private static int parseIntPathParam(String name, String value) {
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new RestException(BAD_REQUEST, "Invalid " + name + ": " + value);
        }
    }
}
