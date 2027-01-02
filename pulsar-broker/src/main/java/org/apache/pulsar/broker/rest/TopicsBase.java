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
package org.apache.pulsar.broker.rest;

import static java.util.concurrent.TimeUnit.SECONDS;
import com.fasterxml.jackson.databind.ObjectReader;
import io.netty.buffer.ByteBuf;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.sql.Time;
import java.sql.Timestamp;
import java.text.DateFormat;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumReader;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.DatumReader;
import org.apache.avro.io.Decoder;
import org.apache.avro.io.DecoderFactory;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.admin.impl.PersistentTopicsBase;
import org.apache.pulsar.broker.authentication.AuthenticationParameters;
import org.apache.pulsar.broker.lookup.LookupResult;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.schema.SchemaRegistry;
import org.apache.pulsar.broker.service.schema.exceptions.IncompatibleSchemaException;
import org.apache.pulsar.broker.service.schema.exceptions.InvalidSchemaDataException;
import org.apache.pulsar.broker.service.schema.exceptions.SchemaException;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.broker.web.RestProducerContext;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.schema.AutoConsumeSchema;
import org.apache.pulsar.client.impl.schema.AvroBaseStructSchema;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaImpl;
import org.apache.pulsar.client.impl.schema.KeyValueSchemaInfo;
import org.apache.pulsar.client.impl.schema.SchemaInfoImpl;
import org.apache.pulsar.client.impl.schema.StringSchema;
import org.apache.pulsar.client.impl.schema.generic.GenericAvroRecord;
import org.apache.pulsar.client.impl.schema.generic.GenericAvroWriter;
import org.apache.pulsar.client.impl.schema.generic.GenericJsonRecord;
import org.apache.pulsar.client.impl.schema.generic.GenericJsonWriter;
import org.apache.pulsar.common.api.proto.KeyValue;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.schema.SchemaData;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.apache.pulsar.common.schema.KeyValueEncodingType;
import org.apache.pulsar.common.schema.LongSchemaVersion;
import org.apache.pulsar.common.schema.SchemaInfo;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.websocket.data.ProducerAck;
import org.apache.pulsar.websocket.data.ProducerAcks;
import org.apache.pulsar.websocket.data.ProducerMessage;
import org.apache.pulsar.websocket.data.ProducerMessages;

/**
 * Contains methods used by REST api to producer/consumer/read messages to/from pulsar topics.
 */
public class TopicsBase extends PersistentTopicsBase {
    private static String defaultProducerName = "RestProducer";

    protected RestProducerContext restProducerContext() {
        return pulsar().getRestProducerContext();
    }

    // Publish message to a topic, can be partitioned or non-partitioned
    protected void publishMessages(AsyncResponse asyncResponse, ProducerMessages request, boolean authoritative) {
        if (request == null) {
            asyncResponse.resume(new RestException(Status.BAD_REQUEST, "Request body is missing."));
            return;
        }
        String topic = topicName.getPartitionedTopicName();
        if (request.getMessages() == null) {
            asyncResponse.resume(new RestException(Status.BAD_REQUEST, "Request body must contain messages."));
            return;
        }
        try {
            if (restProducerContext().isTopicOwned(topic)
                    || !findOwnerBrokerForTopic(topicName, authoritative, asyncResponse)) {
                // If we've done look up or or after look up this broker owns some of the partitions
                // then proceed to publish message else asyncResponse will be complete by look up.
                addOrGetSchemaForTopic(getSchemaData(request.getKeySchema(), request.getValueSchema()),
                        request.getSchemaVersion() == -1 ? null : new LongSchemaVersion(request.getSchemaVersion()))
                        .thenAccept(schemaMeta -> {
                            // Both schema version and schema data are necessary.
                            if (schemaMeta.getLeft() != null && schemaMeta.getRight() != null) {
                                final var partitionIndexes = restProducerContext().getPartitionIndexes(topic);
                                internalPublishMessages(topicName, request, partitionIndexes, asyncResponse,
                                        AutoConsumeSchema.getSchema(schemaMeta.getLeft().toSchemaInfo()),
                                        schemaMeta.getRight());
                            } else {
                                asyncResponse.resume(new RestException(Status.INTERNAL_SERVER_ERROR,
                                        "Fail to add or retrieve schema."));
                            }
                        }).exceptionally(e -> {
                            log.debug().exceptionMessage(e).log("Fail to publish message");
                            asyncResponse.resume(toPublishFailure(e, "Fail to publish message:"));
                            return null;
                        });
            }
        } catch (Exception e) {
            resumePublishFailure(asyncResponse, e);
        }
    }

    // Publish message to single partition of a partitioned topic.
    protected void publishMessagesToPartition(AsyncResponse asyncResponse, ProducerMessages request,
                                                     boolean authoritative, int partition) {
        if (request == null) {
            asyncResponse.resume(new RestException(Status.BAD_REQUEST, "Request body is missing."));
            return;
        }
        if (topicName.isPartitioned()) {
            asyncResponse.resume(new RestException(Status.BAD_REQUEST, "Topic name can't contain "
                    + "'-partition-' suffix."));
            return;
        }
        if (request.getMessages() == null) {
            asyncResponse.resume(new RestException(Status.BAD_REQUEST, "Request body must contain messages."));
            return;
        }
        String topic = topicName.getPartitionedTopicName();
        try {
            // If broker owns the partition then proceed to publish message, else do look up.
            if (restProducerContext().containsTopicPartition(topic, partition)
                    || !findOwnerBrokerForTopic(topicName.getPartition(partition), authoritative, asyncResponse)) {
                addOrGetSchemaForTopic(getSchemaData(request.getKeySchema(), request.getValueSchema()),
                        request.getSchemaVersion() == -1 ? null : new LongSchemaVersion(request.getSchemaVersion()))
                        .thenAccept(schemaMeta -> {
                            // Both schema version and schema data are necessary.
                            if (schemaMeta.getLeft() != null && schemaMeta.getRight() != null) {
                                internalPublishMessagesToPartition(topicName, request, partition, asyncResponse,
                                        AutoConsumeSchema.getSchema(schemaMeta.getLeft().toSchemaInfo()),
                                        schemaMeta.getRight());
                            } else {
                                asyncResponse.resume(new RestException(Status.INTERNAL_SERVER_ERROR,
                                        "Fail to add or retrieve schema."));
                            }
                        }).exceptionally(e -> {
                        log.debug()
                                .attr("localizedMessage", e.getLocalizedMessage())
                                .log("Fail to publish message to single partition");
                                        asyncResponse.resume(toPublishFailure(e, "Fail to publish message"
                            + "to single partition: "));
                    return null;
                });
            }
        } catch (Exception e) {
            resumePublishFailure(asyncResponse, e);
        }
    }

    private static void resumePublishFailure(AsyncResponse asyncResponse, Exception error) {
        WebApplicationException httpFailure = getHttpFailure(error);
        asyncResponse.resume(httpFailure != null ? httpFailure
                : new RestException(Status.INTERNAL_SERVER_ERROR, "Fail to publish message: " + error.getMessage()));
    }

    private static WebApplicationException getHttpFailure(Throwable error) {
        Throwable cause = FutureUtil.unwrapCompletionException(error);
        // Keep the existing 500 response body, since a wrapped internal failure can contain a stack trace.
        if (cause instanceof WebApplicationException httpFailure
                && httpFailure.getResponse().getStatus() != Status.INTERNAL_SERVER_ERROR.getStatusCode()) {
            return httpFailure;
        }
        return null;
    }

    // Answer a schema error caused by the request with a client error, as the admin schema endpoint does.
    private static RestException toPublishFailure(Throwable e, String messagePrefix) {
        Throwable cause = FutureUtil.unwrapCompletionException(e);
        if (cause instanceof RestException restException) {
            return restException;
        } else if (cause instanceof InvalidSchemaDataException) {
            return new RestException(422 /* Unprocessable Entity */, cause.getMessage());
        } else if (cause instanceof IncompatibleSchemaException) {
            return new RestException(Status.CONFLICT, cause.getMessage());
        }
        return new RestException(Status.INTERNAL_SERVER_ERROR, messagePrefix + e.getMessage());
    }

    private void internalPublishMessagesToPartition(TopicName topicName, ProducerMessages request,
                                                  int partition, AsyncResponse asyncResponse,
                                                  Schema<?> schema, SchemaVersion schemaVersion) {
        try {
            String producerName = null == request.getProducerName() || request.getProducerName().isEmpty()
                    ? defaultProducerName : request.getProducerName();
            List<Message<?>> messages = buildMessage(request, schema, producerName, topicName, schemaVersion);
            List<CompletableFuture<Position>> publishResults = new ArrayList<>();
            List<ProducerAck> produceMessageResults = new ArrayList<>();
            for (int index = 0; index < messages.size(); index++) {
                ProducerAck produceMessageResult = new ProducerAck();
                produceMessageResult.setMessageId(partition + "");
                produceMessageResults.add(produceMessageResult);
                publishResults.add(new CompletableFuture<>());
            }
            publishMessagesToPartition(topicName.getPartition(partition).toString(), producerName, messages,
                    publishResults);
            FutureUtil.waitForAll(publishResults).thenRun(() -> {
                processPublishMessageResults(produceMessageResults, publishResults);
                asyncResponse.resume(Response.ok().entity(new ProducerAcks(produceMessageResults,
                        ((LongSchemaVersion) schemaVersion).getVersion())).build());
            }).exceptionally(e -> {
                // Some message may published successfully, so till return ok with result for each individual message.
                processPublishMessageResults(produceMessageResults, publishResults);
                asyncResponse.resume(Response.ok().entity(new ProducerAcks(produceMessageResults,
                        ((LongSchemaVersion) schemaVersion).getVersion())).build());
                return null;
            });
        } catch (Exception e) {
                log.debug()
                        .attr("topic", topicName)
                        .exception(e.getCause())
                        .log("Fail publish messages to single partition with rest produce message request for topic");
                        asyncResponse.resume(e instanceof RestException ? e
                                : new RestException(Status.INTERNAL_SERVER_ERROR, e.getMessage()));
        }
    }

    private void internalPublishMessages(TopicName topicName, ProducerMessages request,
                                                     List<Integer> partitionIndexes,
                                                     AsyncResponse asyncResponse, Schema<?> schema,
                                                     SchemaVersion schemaVersion) {
        if (partitionIndexes.isEmpty()) {
            asyncResponse.resume(new RestException(Status.INTERNAL_SERVER_ERROR,
                    new BrokerServiceException.TopicNotFoundException("Topic not owned by current broker.")));
            return;
        }
        try {
            String producerName = null == request.getProducerName() || request.getProducerName().isEmpty()
                    ? defaultProducerName : request.getProducerName();
            List<Message<?>> messages = buildMessage(request, schema, producerName, topicName, schemaVersion);
            List<CompletableFuture<Position>> publishResults = new ArrayList<>();
            List<ProducerAck> produceMessageResults = new ArrayList<>();
            // Try to publish messages to all partitions this broker owns in round robin mode.
            Map<Integer, List<Message<?>>> messagesByPartition = new HashMap<>();
            Map<Integer, List<CompletableFuture<Position>>> publishResultsByPartition = new HashMap<>();
            for (int index = 0; index < messages.size(); index++) {
                int partition = partitionIndexes.get(index % partitionIndexes.size());
                ProducerAck produceMessageResult = new ProducerAck();
                produceMessageResult.setMessageId(partition + "");
                produceMessageResults.add(produceMessageResult);
                CompletableFuture<Position> publishResult = new CompletableFuture<>();
                publishResults.add(publishResult);
                messagesByPartition.computeIfAbsent(partition, __ -> new ArrayList<>()).add(messages.get(index));
                publishResultsByPartition.computeIfAbsent(partition, __ -> new ArrayList<>()).add(publishResult);
            }
            messagesByPartition.forEach((partition, partitionMessages) ->
                    publishMessagesToPartition(topicName.getPartition(partition).toString(), producerName,
                            partitionMessages, publishResultsByPartition.get(partition)));
            FutureUtil.waitForAll(publishResults).thenRun(() -> {
                processPublishMessageResults(produceMessageResults, publishResults);
                asyncResponse.resume(Response.ok().entity(new ProducerAcks(produceMessageResults,
                        ((LongSchemaVersion) schemaVersion).getVersion())).build());
            }).exceptionally(e -> {
                // Some message may published successfully, so till return ok with result for each individual message.
                processPublishMessageResults(produceMessageResults, publishResults);
                asyncResponse.resume(Response.ok().entity(new ProducerAcks(produceMessageResults,
                        ((LongSchemaVersion) schemaVersion).getVersion())).build());
                return null;
            });
        } catch (Exception e) {
                log.debug()
                        .attr("topic", topicName)
                        .exceptionMessage(e)
                        .log("Fail to publish messages with rest produce message request");
                        asyncResponse.resume(e instanceof RestException ? e
                                : new RestException(Status.INTERNAL_SERVER_ERROR, e.getMessage()));
        }
    }

    // Check the backlog quota once per partition, as the binary protocol does once per producer, and only then
    // publish the partition's messages, in request order.
    private void publishMessagesToPartition(String topic, String producerName, List<Message<?>> messages,
                                            List<CompletableFuture<Position>> publishResults) {
        pulsar().getBrokerService().getTopic(topic, false)
                .thenCompose(optTopic -> {
                    if (optTopic.isEmpty()) {
                        return CompletableFuture.failedFuture(new BrokerServiceException.TopicNotFoundException(
                                "Topic not owned by current broker."));
                    }
                    Topic topicObj = optTopic.get();
                    return CompletableFuture.allOf(
                            topicObj.checkBacklogQuotaExceeded(producerName,
                                    BacklogQuota.BacklogQuotaType.destination_storage),
                            topicObj.checkBacklogQuotaExceeded(producerName,
                                    BacklogQuota.BacklogQuotaType.message_age))
                            .thenRun(() -> {
                                for (int index = 0; index < messages.size(); index++) {
                                    publishSingleMessage(topicObj, messages.get(index), publishResults.get(index));
                                }
                            });
                })
                .exceptionally(ex -> {
                    Throwable cause = FutureUtil.unwrapCompletionException(ex);
                    log.debug()
                            .attr("topic", topic)
                            .exceptionMessage(cause)
                            .log("Fail to publish messages to topic");
                    publishResults.forEach(publishResult -> publishResult.completeExceptionally(cause));
                    return null;
                });
    }

    private void publishSingleMessage(Topic topic, Message<?> message, CompletableFuture<Position> publishResult) {
        try {
            ByteBuf headersAndPayload = messageToByteBuf(message);
            try {
                topic.publishMessage(headersAndPayload,
                        RestMessagePublishContext.get(publishResult, topic, System.nanoTime()));
            } finally {
                headersAndPayload.release();
            }
        } catch (Exception e) {
            log.debug()
                    .attr("topic", topic.getName())
                    .exceptionMessage(e)
                    .log("Fail to publish single messages to topic");
            publishResult.completeExceptionally(e);
        }
    }

    // Process results for all message publishing attempts
    private void processPublishMessageResults(List<ProducerAck> produceMessageResults,
                                              List<CompletableFuture<Position>> publishResults) {
        // process publish message result
        for (int index = 0; index < publishResults.size(); index++) {
            try {
                Position position = publishResults.get(index).get();
                MessageId messageId = new MessageIdImpl(position.getLedgerId(), position.getEntryId(),
                        Integer.parseInt(produceMessageResults.get(index).getMessageId()));
                produceMessageResults.get(index).setMessageId(messageId.toString());
            } catch (Exception e) {
                log.debug()
                        .attr("publish", index)
                        .attr("topic", topicName)
                        .log("Fail publish message with rest produce message request for topic");
                extractException(e, produceMessageResults.get(index));
            }
        }
    }

    // Return error code depends on exception we got indicating if client should retry with same broker.
    private static void extractException(Exception e, ProducerAck produceMessageResult) {
        if (!(e instanceof BrokerServiceException.TopicFencedException && e instanceof ManagedLedgerException)) {
            produceMessageResult.setErrorCode(2);
        } else {
            produceMessageResult.setErrorCode(1);
        }
        produceMessageResult.setErrorMsg(e.getMessage());
    }

    // Look up topic owner for given topic. Return if asyncResponse has been completed
    // which indicating redirect or exception.
    private boolean findOwnerBrokerForTopic(TopicName topicName, boolean authoritative, AsyncResponse asyncResponse) {
        PartitionedTopicMetadata metadata = internalGetPartitionedMetadata(authoritative, false);
        List<CompletableFuture<Optional<LookupResult>>> lookupFutures = new ArrayList<>();
        // A failed lookup only fails the request when no other lookup returns a broker.
        Queue<Throwable> lookupFailures = new ConcurrentLinkedQueue<>();
        Function<Throwable, Optional<LookupResult>> collectFailure = e -> {
            lookupFailures.add(e);
            return Optional.empty();
        };
        if (!topicName.isPartitioned() && metadata.partitions > 0) {
            // Partitioned topic with multiple partitions, need to do look up for each partition.
            for (int index = 0; index < metadata.partitions; index++) {
                lookupFutures.add(lookUpBrokerForTopic(topicName.getPartition(index), authoritative)
                        .exceptionally(collectFailure));
            }
        } else {
            // Non-partitioned topic or specific topic partition.
            lookupFutures.add(lookUpBrokerForTopic(topicName, authoritative)
                    .exceptionally(collectFailure));
        }

        try {
            FutureUtil.waitForAll(lookupFutures).get();
            Map<String, List<LookupResult>> resultsByBrokerId =
                lookupFutures.stream()
                    .map(CompletableFuture::join)
                    .filter(Optional::isPresent)
                    .map(Optional::get)
                    .collect(Collectors.groupingBy(result -> result.getLookupData().getBrokerId()));

            // if any partition is served by this broker, then return false so that producing happens on this broker.
            if (resultsByBrokerId.containsKey(pulsar().getBrokerId())) {
                return false;
            }

            // redirect to broker with most number of partitions
            List<LookupResult> lookupResults = resultsByBrokerId.entrySet().stream()
                    .max(Comparator.comparingInt(entry -> entry.getValue().size()))
                    .map(Map.Entry::getValue)
                    .orElse(null);
            if (lookupResults != null) {
                LookupResult lookupResult = lookupResults.get(0);
                URI redirectUri = lookupResult.toRedirectUri(uri.getRequestUri());
                asyncResponse.resume(Response.temporaryRedirect(redirectUri).build());
                return true;
            }
        } catch (Exception e) {
            log.debug()
                    .attr("topic", topicName.toString())
                    .log("Fail to lookup topic for rest produce message request for topic .");
            if (!asyncResponse.isDone()) {
                asyncResponse.resume(new RestException(Status.INTERNAL_SERVER_ERROR, "Internal error: "
                        + e.getMessage()));
            }
            return true;
        }
        // No lookup returned a broker, so this broker is not known to own the topic and must not publish to it.
        asyncResponse.resume(toLookupFailure(topicName, lookupFutures.size(), lookupFailures));
        return true;
    }

    // Answer a request for which no lookup returned a broker. One lookup that returns a broker is enough to serve the
    // request, so answer 503 if a retry can help any of them. Like for the topic lookup endpoint, that is a lookup that
    // was throttled, that failed because the broker lost its metadata session, or that found no available broker.
    private static RestException toLookupFailure(TopicName topicName, int lookups, Queue<Throwable> lookupFailures) {
        List<Throwable> causes = lookupFailures.stream().map(TopicsBase::getLookupFailureCause).toList();
        Optional<Throwable> retryable = causes.stream()
                .filter(cause -> cause instanceof BrokerServiceException.TooManyRequestsException
                        || cause instanceof BrokerServiceException.MetadataSessionLostException)
                .findFirst();
        if (retryable.isEmpty() && causes.size() < lookups) {
            return new RestException(Status.SERVICE_UNAVAILABLE,
                    "No broker was found available for topic " + topicName);
        }
        return new RestException(retryable.isPresent() ? Status.SERVICE_UNAVAILABLE : Status.INTERNAL_SERVER_ERROR,
                "Fail to look up the owner broker of topic " + topicName + ": "
                        + retryable.orElseGet(() -> causes.get(0)).getMessage());
    }

    private static Throwable getLookupFailureCause(Throwable e) {
        Throwable cause = FutureUtil.unwrapCompletionException(e);
        if (cause instanceof PulsarServerException
                && FutureUtil.unwrapCompletionException(cause.getCause())
                        instanceof BrokerServiceException.MetadataSessionLostException sessionLost) {
            // The lookup selected this broker, which can't acquire the bundle while its metadata session is lost.
            return sessionLost;
        }
        return cause;
    }

    // Look up topic owner for non-partitioned topic or single topic partition.
    private CompletableFuture<Optional<LookupResult>> lookUpBrokerForTopic(TopicName partitionedTopicName,
                                                                           boolean authoritative) {
        Semaphore lookupRequestSemaphore = pulsar().getBrokerService().getLookupRequestSemaphore();
        if (!lookupRequestSemaphore.tryAcquire()) {
            log.debug().attr("topic", partitionedTopicName).log("Too many concurrent lookup request.");
            return FutureUtil.failedFuture(new BrokerServiceException.TooManyRequestsException("Too many "
                    + "concurrent lookup request"));
        }

        LookupOptions lookupOptions = LookupOptions.builder()
                .webServiceAdvertisedListenerName(getWebServiceListenerName())
                .authoritative(authoritative)
                .build();
        CompletableFuture<Optional<LookupResult>> lookupFuture = pulsar().getNamespaceService()
                .getBrokerServiceUrlAsync(partitionedTopicName, lookupOptions);

        // release semaphore when lookup is complete
        lookupFuture.whenComplete((result, exception) -> {
            lookupRequestSemaphore.release();
            if (exception != null) {
                log.debug()
                        .attr("topic", partitionedTopicName)
                        .exception(exception)
                        .log("Fail to look up the owner broker of topic for rest produce message request");
            }
        });

        // Register the topic eagerly when this broker is the owner so that subsequent steps see it
        // in RestProducerContext without racing the asynchronous TopicEvent.LOAD listener notification.
        return lookupFuture.thenCompose(optResult -> {
            if (optResult.isPresent()
                    && pulsar().getBrokerId().equals(optResult.get().getLookupData().getBrokerId())) {
                String name = partitionedTopicName.toString();
                restProducerContext().addTopic(name);
                // An unload may have already run while the lookup was in flight. Check after insertion
                // so that a subsequent unload can always evict the entry.
                return pulsar().getNamespaceService().isServiceUnitOwnedAsync(partitionedTopicName)
                        .whenComplete((owned, error) -> {
                            if (error != null || !owned) {
                                restProducerContext().removeTopic(name);
                            }
                        }).thenApply(owned -> owned ? optResult : Optional.empty());
            }
            return CompletableFuture.completedFuture(optResult);
        });
    }

    private CompletableFuture<Pair<SchemaData, SchemaVersion>> addOrGetSchemaForTopic(SchemaData schemaData,
                                                                                      LongSchemaVersion schemaVersion) {
        CompletableFuture<Pair<SchemaData, SchemaVersion>> future = new CompletableFuture<>();
        // If schema version presents try to fetch existing schema.
        if (null != schemaVersion) {
            String id = TopicName.get(topicName.getPartitionedTopicName()).getSchemaName();
            SchemaRegistry.SchemaAndMetadata schemaAndMetadata;
            try {
                schemaAndMetadata = pulsar().getSchemaRegistryService().getSchema(id, schemaVersion).get();
                if (schemaAndMetadata == null) {
                    // The schema registry completes with null when the version is not stored for the topic.
                    future.completeExceptionally(new RestException(Status.NOT_FOUND,
                            "Schema version " + schemaVersion.getVersion() + " not found for topic " + topicName));
                } else {
                    future.complete(Pair.of(schemaAndMetadata.schema, schemaAndMetadata.version));
                }
            } catch (Exception e) {
                    log.debug()
                            .attr("version", schemaVersion.getVersion())
                            .attr("topic", topicName)
                            .exceptionMessage(e)
                            .log("Fail to retrieve schema of version for topic");
                                future.completeExceptionally(e);
            }
        } else if (null != schemaData) {
            // Else try to add schema to topic.
            SchemaVersion sv;
            try {
                sv = addSchema(schemaData).get();
                future.complete(Pair.of(schemaData, sv));
            } catch (Exception e) {
                    byte[] schemaBytes = schemaData.getData();
                    log.debug()
                            .attr("schema", schemaBytes == null ? "" : new String(schemaBytes))
                            .attr("topic", topicName)
                            .exceptionMessage(e)
                            .log("Fail to add schema for topic");
                                future.completeExceptionally(e);
            }
        } else {
            // The key or value schema of the request could not be parsed.
            future.completeExceptionally(new RestException(Status.BAD_REQUEST,
                    "Fail to parse the key or value schema of the request."));
        }
        return future;
    }

    // Add a new schema to schema registry for a topic
    private CompletableFuture<SchemaVersion> addSchema(SchemaData schemaData) {
        // Only need to add to first partition the broker owns since the schema id in schema registry are
        // same for all partitions which is the partitionedTopicName
        String topic1 = topicName.getPartitionedTopicName();
        List<Integer> partitions = restProducerContext().getPartitionIndexes(topic1);
        CompletableFuture<SchemaVersion> result = new CompletableFuture<>();
        Throwable lastFailure = null;
        for (int index = 0; index < partitions.size(); index++) {
            String topicPartitionName = topicName.getPartition(partitions.get(index)).toString();
            // Compose instead of completing a separate future in a callback, so that a failure to get the topic
            // or an exception thrown by addSchema() fails this future instead of leaving the wait below hanging.
            CompletableFuture<SchemaVersion> future = pulsar().getBrokerService()
                    .getTopic(topicPartitionName, false)
                    .thenCompose(topic -> topic.isEmpty()
                            ? FutureUtil.failedFuture(new BrokerServiceException.TopicNotFoundException(
                                    "Topic " + topicPartitionName + " not found"))
                            : topic.get().addSchema(schemaData));
            try {
                result.complete(future.get());
                break;
            } catch (Exception e) {
                    lastFailure = FutureUtil.unwrapCompletionException(e);
                    log.debug()
                            .attr("partitionedTopicName", topicName.getPartitionedTopicName())
                            .attr("value", partitions.get(index))
                            .log("Fail to add schema to topic for partition for REST produce request.");
                            }
        }
        // Not able to add schema to any partition
        if (!result.isDone()) {
            // Keep the cause, so that the caller can tell an invalid or incompatible schema from a broker failure
            result.completeExceptionally(lastFailure != null ? lastFailure
                    : new SchemaException("Unable to add schema " + schemaData
                    + " to topic " + topicName.getPartitionedTopicName()));
        }
        return result;
    }

    private static final ObjectReader SCHEMA_INFO_READER =
            ObjectMapperFactory.getMapper().reader().forType(SchemaInfoImpl.class);

    // Build schemaData from passed in schema string.
    private SchemaData getSchemaData(String keySchema, String valueSchema) {
        try {
            SchemaInfoImpl valueSchemaInfo = valueSchema == null || valueSchema.isEmpty()
                    ? (SchemaInfoImpl) StringSchema.utf8().getSchemaInfo() :
                    SCHEMA_INFO_READER.readValue(valueSchema);
            if (valueSchemaInfo == null || valueSchemaInfo.getType() == null) {
                throw new IOException("The value schema has no type");
            }
            if (null == valueSchemaInfo.getName()) {
                valueSchemaInfo.setName(valueSchemaInfo.getType().toString());
            }
            // A schema without schema data is treated as empty data, so that the schema
            // validator checks it instead of a later step failing on null.
            if (null == valueSchemaInfo.getSchema()) {
                valueSchemaInfo.setSchema(new byte[0]);
            }
            // Value schema only
            if (keySchema == null || keySchema.isEmpty()) {
                return SchemaData.builder()
                        .data(valueSchemaInfo.getSchema())
                        .isDeleted(false)
                        .user("Rest Producer")
                        .timestamp(System.currentTimeMillis())
                        .type(valueSchemaInfo.getType())
                        .props(valueSchemaInfo.getProperties())
                        .build();
            } else {
                // Key_Value schema
                SchemaInfoImpl keySchemaInfo = SCHEMA_INFO_READER.readValue(keySchema);
                if (keySchemaInfo == null || keySchemaInfo.getType() == null) {
                    throw new IOException("The key schema has no type");
                }
                if (null == keySchemaInfo.getName()) {
                    keySchemaInfo.setName(keySchemaInfo.getType().toString());
                }
                if (null == keySchemaInfo.getSchema()) {
                    keySchemaInfo.setSchema(new byte[0]);
                }
                SchemaInfo schemaInfo = KeyValueSchemaInfo.encodeKeyValueSchemaInfo("KVSchema-"
                                + topicName.getPartitionedTopicName(),
                        keySchemaInfo, valueSchemaInfo,
                        KeyValueEncodingType.SEPARATED);
                return SchemaData.builder()
                        .data(schemaInfo.getSchema())
                        .isDeleted(false)
                        .user("Rest Producer")
                        .timestamp(System.currentTimeMillis())
                        .type(schemaInfo.getType())
                        .props(schemaInfo.getProperties())
                        .build();
            }
        } catch (IOException e) {
            log.debug()
                    .attr("keySchema", keySchema)
                    .attr("valueSchema", valueSchema)
                    .exception(e)
                    .log("Failed to parse schema info for rest produce request");
            return null;
        }
    }

    // Convert message to ByteBuf
    public ByteBuf messageToByteBuf(Message<?> message) {
        checkArgument(message instanceof MessageImpl, "Message must be type of MessageImpl.");

        MessageImpl<?> msg = (MessageImpl<?>) message;
        MessageMetadata messageMetadata = msg.getMessageBuilder();
        ByteBuf payload = msg.getDataBuffer();
        messageMetadata.setCompression(CompressionCodecProvider.convertToWireProtocol(CompressionType.NONE));
        messageMetadata.setUncompressedSize(payload.readableBytes());

        return Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, messageMetadata, payload);
    }

    // Build pulsar message from REST request.
    private List<Message<?>> buildMessage(ProducerMessages producerMessages, Schema<?> schema,
                                       String producerName, TopicName topicName, SchemaVersion schemaVersion) {
        List<ProducerMessage> messages;
        List<Message<?>> pulsarMessages = new ArrayList<>();

        messages = producerMessages.getMessages();
        for (ProducerMessage message : messages) {
            if (message == null) {
                throw new RestException(Status.BAD_REQUEST, "Messages list contains a null message.");
            }
            MessageMetadata messageMetadata = new MessageMetadata();
            messageMetadata.setProducerName(producerName);
            messageMetadata.setPublishTime(System.currentTimeMillis());
            messageMetadata.setSequenceId(message.getSequenceId());
            messageMetadata.setSchemaVersion(schemaVersion.bytes());
            if (null != message.getReplicationClusters()) {
                for (String cluster : message.getReplicationClusters()) {
                    if (cluster == null) {
                        throw new RestException(Status.BAD_REQUEST, "Replication cluster must not be null");
                    }
                }
                messageMetadata.addAllReplicateTos(message.getReplicationClusters());
            }

            if (null != message.getProperties()) {
                messageMetadata.addAllProperties(message.getProperties().entrySet().stream().map(entry -> {
                    if (entry.getValue() == null) {
                        throw new RestException(Status.BAD_REQUEST,
                                "Value of property '" + entry.getKey() + "' must not be null");
                    }
                    KeyValue keyValue = new KeyValue();
                    keyValue.setKey(entry.getKey());
                    keyValue.setValue(entry.getValue());
                    return keyValue;
                }).collect(Collectors.toList()));
            }
            byte[] keyBytes = null;
            if (null != message.getKey()) {
                // If has key schema, encode partition key, else use plain text.
                if (schema.getSchemaInfo().getType() == SchemaType.KEY_VALUE) {
                    KeyValueSchemaImpl<?, ?> kvSchema = (KeyValueSchemaImpl<?, ?>) schema;
                    keyBytes = encodeWithSchema("key", message.getKey(), kvSchema.getKeySchema());
                    messageMetadata.setPartitionKey(Base64.getEncoder().encodeToString(keyBytes));
                    messageMetadata.setPartitionKeyB64Encoded(true);
                } else {
                    messageMetadata.setPartitionKey(message.getKey());
                    messageMetadata.setPartitionKeyB64Encoded(false);
                }
            }
            if (null != message.getEventTime() && !message.getEventTime().isEmpty()) {
                long eventTime;
                try {
                    eventTime = Long.parseLong(message.getEventTime());
                } catch (NumberFormatException e) {
                    throw new RestException(Status.BAD_REQUEST, "Invalid eventTime: " + message.getEventTime());
                }
                messageMetadata.setEventTime(eventTime);
            }
            if (message.isDisableReplication()) {
                messageMetadata.clearReplicateTo();
                messageMetadata.addReplicateTo("__local__");
            }
            if (message.getDeliverAt() != 0 && messageMetadata.hasEventTime()) {
                messageMetadata.setDeliverAtTime(message.getDeliverAt());
            } else if (message.getDeliverAfterMs() != 0) {
                messageMetadata.setDeliverAtTime(messageMetadata.getEventTime() + message.getDeliverAfterMs());
            }
            if (null == message.getPayload()) {
                throw new RestException(Status.BAD_REQUEST, "Message payload is missing.");
            }
            if (schema.getSchemaInfo().getType() == SchemaType.KEY_VALUE) {
                KeyValueSchemaImpl<?, ?> kvSchema = (KeyValueSchemaImpl<?, ?>) schema;
                byte[] payload = encodeWithSchema("payload", message.getPayload(), kvSchema.getValueSchema());
                if (kvSchema.getKeyValueEncodingType() == KeyValueEncodingType.INLINE) {
                    // The imported KeyValue is the protobuf type for message properties.
                    payload = org.apache.pulsar.common.schema.KeyValue.encode(
                            keyBytes, Schema.BYTES, payload, Schema.BYTES);
                }
                pulsarMessages.add(MessageImpl.create(messageMetadata, ByteBuffer.wrap(payload),
                        schema, topicName.toString()));
            } else {
                pulsarMessages.add(MessageImpl.create(messageMetadata,
                        ByteBuffer.wrap(encodeWithSchema("payload", message.getPayload(), schema)), schema,
                        topicName.toString()));
            }
        }

        return pulsarMessages;
    }

    // Encode message with corresponding schema, do necessary conversion before encoding
    @SuppressWarnings("unchecked")
    private byte[] encodeWithSchema(String field, String input, Schema<?> schemaParam) {
        Schema<Object> schema = (Schema<Object>) schemaParam;
        try {
            switch (schema.getSchemaInfo().getType()) {
                case INT8:
                    return schema.encode(Byte.parseByte(input));
                case INT16:
                    return schema.encode(Short.parseShort(input));
                case INT32:
                    return schema.encode(Integer.parseInt(input));
                case INT64:
                    return schema.encode(Long.parseLong(input));
                case STRING:
                    return schema.encode(input);
                case FLOAT:
                    return schema.encode(Float.parseFloat(input));
                case DOUBLE:
                    return schema.encode(Double.parseDouble(input));
                case BOOLEAN:
                    // Boolean.parseBoolean() turns any other value into false
                    if (!"true".equalsIgnoreCase(input) && !"false".equalsIgnoreCase(input)) {
                        throw new IllegalArgumentException("Expected true or false");
                    }
                    return schema.encode(Boolean.parseBoolean(input));
                case BYTES:
                    return schema.encode(input.getBytes());
                case DATE:
                    return schema.encode(DateFormat.getDateInstance().parse(input));
                case TIME:
                    return schema.encode(new Time(Long.parseLong(input)));
                case TIMESTAMP:
                    return schema.encode(new Timestamp(Long.parseLong(input)));
                case INSTANT:
                    return schema.encode(Instant.parse(input));
                case LOCAL_DATE:
                    return schema.encode(LocalDate.parse(input));
                case LOCAL_TIME:
                    return schema.encode(LocalTime.parse(input));
                case LOCAL_DATE_TIME:
                    return schema.encode(LocalDateTime.parse(input));
                case JSON:
                    GenericJsonWriter jsonWriter = new GenericJsonWriter();
                    return jsonWriter.write(new GenericJsonRecord(null, null,
                          ObjectMapperFactory.getMapper().reader().readTree(input), schema.getSchemaInfo()));
                case AVRO:
                    AvroBaseStructSchema<?> avroSchema = (AvroBaseStructSchema<?>) schema;
                    Decoder decoder = DecoderFactory.get().jsonDecoder(avroSchema.getAvroSchema(), input);
                    DatumReader<GenericData.Record> reader =
                            new GenericDatumReader<GenericData.Record>(avroSchema.getAvroSchema());
                    GenericRecord genericRecord = reader.read(null, decoder);
                    GenericAvroWriter avroWriter = new GenericAvroWriter(avroSchema.getAvroSchema());
                    return avroWriter.write(new GenericAvroRecord(null,
                            avroSchema.getAvroSchema(), null, genericRecord));
                case PROTOBUF_NATIVE:
                case KEY_VALUE:
                default:
                    throw new PulsarClientException.InvalidMessageException("");
            }
        } catch (Exception e) {
            log.debug()
                    .exceptionMessage(e)
                    .attr("value", input)
                    .attr("schema", new String(schema.getSchemaInfo().getSchema()))
                    .log("Fail to encode value with schema for rest produce request");
            // The message names the field and the schema only: the cause and the input can be large
            throw new RestException(Status.BAD_REQUEST, "Invalid message " + field + " for "
                    + schema.getSchemaInfo().getType() + " schema.");
        }
    }

    public void validateProducePermission() throws Exception {
        if (pulsar().getConfiguration().isAuthenticationEnabled()
                && pulsar().getBrokerService().isAuthorizationEnabled()) {
            if (!isClientAuthenticated(clientAppId())) {
                throw new RestException(Status.UNAUTHORIZED, "Need to authenticate to perform the request");
            }
            AuthenticationParameters authParams = authParams();
            boolean isAuthorized;
            try {
                isAuthorized = pulsar().getBrokerService().getAuthorizationService()
                        .allowTopicOperationAsync(topicName, TopicOperation.PRODUCE, authParams)
                        .get(config().getMetadataStoreOperationTimeoutSeconds(), SECONDS);
            } catch (TimeoutException e) {
                log.warn()
                        .attr("timeoutSec", config().getMetadataStoreOperationTimeoutSeconds())
                        .attr("topic", topicName)
                        .log("Timeout while checking authorization");
                throw new RestException(Status.INTERNAL_SERVER_ERROR, "Time-out while checking authorization");
            } catch (Exception e) {
                WebApplicationException httpFailure = getHttpFailure(e);
                if (httpFailure != null) {
                    throw httpFailure;
                }
                log.warn()
                        .attr("role", authParams.getClientRole())
                        .attr("originalPrincipal", authParams.getOriginalPrincipal())
                        .attr("topic", topicName)
                        .exceptionMessage(e)
                        .log("Producer-client with Role - failed to get permissions for topic - .");
                throw new RestException(Status.INTERNAL_SERVER_ERROR, "Failed to get permissions");
            }

            if (!isAuthorized) {
                throw new RestException(Status.UNAUTHORIZED, "Unauthorized to produce to topic " + topicName);
            }
        }
    }

}
