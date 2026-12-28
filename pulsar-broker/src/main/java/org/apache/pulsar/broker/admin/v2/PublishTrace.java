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

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.Suspended;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;
import jakarta.ws.rs.core.UriBuilder;
import java.net.ConnectException;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import lombok.CustomLog;
import org.apache.pulsar.broker.admin.AdminResource;
import org.apache.pulsar.broker.authentication.AuthenticationDataAnonymous;
import org.apache.pulsar.broker.lookup.LookupResult;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.namespace.NamespaceService.BundleUnloadingException;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.broker.service.PublishTraceRule;
import org.apache.pulsar.broker.service.PublishTraceRule.Scope;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.TopicsImpl;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.policies.data.PublishTraceResponse;
import org.apache.pulsar.common.policies.data.PublishTraceResponse.Result;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.common.util.FutureUtil;

@Path("/publish-trace")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
@CustomLog
public class PublishTrace extends AdminResource {
    private static final String FANOUT_AUTH_REQUIRED = "Logical publish tracing requires authentication to be enabled"
            + " and the internal broker client to have superuser privileges";

    @POST
    @Path("/topics")
    public void topics(@Suspended AsyncResponse response, JsonNode body) {
        respond(response, validateSuperUserAccessAsync().thenCompose(__ -> {
            var request = parse(body, false);
            long expires = deadline(request);
            TopicName name = topicName(request.target());
            if (name.isScalable()) {
                return scalable(name, request, expires);
            }
            if (name.isSegment() || name.isPartitioned()) {
                return physical(name, request, Scope.EXACT, expires);
            }
            var partitions = namespaceResources().getPartitionedTopicResources();
            return available(partitions.getPartitionedTopicMetadataAsync(name)).thenCompose(metadata -> {
                if (metadata.isPresent() && metadata.get().partitions > 0) {
                    return routeLogicalPartitioned(name).thenCompose(v ->
                            logical(name, request, expires, () -> partitions.getPartitionedTopicMetadataAsync(name)
                                    .thenApply(current -> IntStream.range(0,
                                                    current.orElseThrow(() -> unknown(name)).partitions)
                                            .mapToObj(i -> name.getPartition(i).toString()).toList()),
                                    () -> pulsar().getNamespaceService().isServiceUnitOwnedAsync(name)));
                }
                return getPulsarResources().getTopicResources().persistentTopicExists(name).thenCompose(exists -> {
                    if (!exists) {
                        throw unknown(name);
                    }
                    return physical(name, request, Scope.LOGICAL, expires);
                });
            });
        }));
    }

    @POST
    @Path("/brokers")
    public void brokers(@Suspended AsyncResponse response, JsonNode body) {
        respond(response, validateSuperUserAccessAsync().thenCompose(__ -> {
            var request = parse(body, false);
            String broker = request.target();
            if (broker.equals(pulsar().getBrokerId())) {
                return CompletableFuture.completedFuture(one(pulsar().getBrokerService().startBrokerPublishTrace(
                        broker, new PublishTraceRule(Scope.BROKER, request, deadline(request)))));
            }
            return pulsar().getLoadManager().get().getAvailableBrokersAsync().thenCompose(ids -> {
                if (!ids.contains(broker)) {
                    throw new RestException(Status.NOT_FOUND, "Unknown broker " + broker);
                }
                return redirectBroker(broker).thenApply(v -> (PublishTraceResponse) null);
            });
        }));
    }

    @GET
    @Path("/internal/access")
    public void fanoutAccess(@Suspended AsyncResponse response) {
        respond(response, authorizeFanout().thenApply(__ -> true));
    }

    @POST
    @Path("/internal/topics")
    public void apply(@Suspended AsyncResponse response, JsonNode body) {
        respond(response, authorizeFanout().thenCompose(__ -> {
            var request = parse(body, true);
            TopicName name = topicName(request.target());
            if (name.isScalable()) {
                throw new RestException(Status.BAD_REQUEST, "Expected a physical target");
            }
            return physical(name, request, Scope.LOGICAL, body.get("expires_at_epoch_ms").longValue());
        }));
    }

    private CompletableFuture<Void> authorizeFanout() {
        if (!config().isAuthenticationEnabled() || clientAppId() == null
                || clientAuthData() instanceof AuthenticationDataAnonymous) {
            return CompletableFuture.failedFuture(new RestException(Status.FORBIDDEN, FANOUT_AUTH_REQUIRED));
        }
        return checkSuperUserAccessAsync();
    }

    private CompletableFuture<PublishTraceResponse> scalable(TopicName name, PublishTraceRequest request,
                                                            long expires) {
        var resources = getPulsarResources().getScalableTopicResources();
        var service = pulsar().getBrokerService().getScalableTopicService();
        if (service == null) {
            return CompletableFuture.failedFuture(new RestException(Status.SERVICE_UNAVAILABLE,
                    "Scalable topics are unavailable"));
        }
        return available(resources.getScalableTopicMetadataAsync(name)).thenCompose(metadata -> {
            if (metadata.isEmpty() || metadata.get().isDeleted()) {
                throw unknown(name);
            }
            return available(resources.getStore().get(resources.controllerLockPath(name)));
        }).thenCompose(lock -> {
            if (lock.isPresent()) {
                String leader = ScalableTopics.deserializeLeaderBrokerId(lock.get().getValue());
                if (!leader.equals(pulsar().getBrokerId())) {
                    return redirectBroker(leader);
                }
            }
            return CompletableFuture.completedFuture(null);
        }).thenCompose(__ -> available(service.getOrCreateController(name))).thenCompose(controller -> {
            if (!controller.isLeader()) {
                return controller.getLeaderBrokerId().thenCompose(id -> {
                    if (id.isPresent() && !id.get().equals(pulsar().getBrokerId())) {
                        return redirectBroker(id.get()).thenApply(v -> null);
                    }
                    throw new RestException(Status.SERVICE_UNAVAILABLE, "Controller ownership changed");
                });
            }
            return logical(name, request, expires, () -> controller.getLayout().thenApply(layout ->
                    layout.getActiveSegments()
                    .values().stream().map(segment -> SegmentTopicName.backingTopicName(name, segment)).toList()),
                    () -> CompletableFuture.completedFuture(controller.isLeader()));
        });
    }

    private CompletableFuture<Void> routeLogicalPartitioned(TopicName name) {
        var ns = pulsar().getNamespaceService();
        var options = LookupOptions.builder().authoritative(true)
                .webServiceAdvertisedListenerName(getWebServiceListenerName()).build();
        return available(ns.getLookupResultForWebRequestAsync(name, options)).thenCompose(owner -> {
            var route = owner.orElseThrow(() ->
                    new RestException(Status.SERVICE_UNAVAILABLE, "No logical topic owner"));
            return ns.isServiceUnitOwnedAsync(name).thenAccept(local -> {
                if (!local) {
                    redirect(route);
                }
            });
        });
    }

    private CompletableFuture<Void> redirectBroker(String id) {
        var options = LookupOptions.builder()
                .webServiceAdvertisedListenerName(getWebServiceListenerName()).build();
        return pulsar().getNamespaceService().createLookupResult(id, false, options).thenAccept(this::redirect);
    }

    private void redirect(LookupResult owner) {
        URI location = UriBuilder.fromUri(owner.toRedirectUri(uri.getRequestUri())).replaceQuery(null).build();
        throw new WebApplicationException(Response.temporaryRedirect(location).build());
    }

    private CompletableFuture<PublishTraceResponse> physical(TopicName name, PublishTraceRequest request,
                                                             Scope scope, long expires) {
        var ns = pulsar().getNamespaceService();
        var options = LookupOptions.builder().authoritative(true).readOnly(true)
                .webServiceAdvertisedListenerName(getWebServiceListenerName()).build();
        return ns.getLookupResultForWebRequestAsync(name, options).thenCompose(owner -> {
            if (owner.isEmpty()) {
                return unloaded(name);
            }
            return ns.isServiceUnitOwnedAsync(name).thenCompose(local -> {
                if (!local) {
                    redirect(owner.get());
                }
                var instance = pulsar().getBrokerService().getTopicReference(name.toString()).orElse(null);
                if (!(instance instanceof PersistentTopic pt) || pt.isFenced() || pt.isTransferring()) {
                    return unloaded(name);
                }
                var result = pt.startPublishTrace(new PublishTraceRule(scope, request, expires));
                return pt.isFenced() || pt.isTransferring()
                        || pulsar().getBrokerService().getTopicReference(name.toString()).orElse(null) != pt
                        ? unloaded(name) : CompletableFuture.completedFuture(one(result));
            });
        }).exceptionallyCompose(error -> {
            Throwable cause = FutureUtil.unwrapCompletionException(error);
            if (cause instanceof BundleUnloadingException || cause instanceof ServiceUnitNotReadyException) {
                return unloaded(name);
            }
            return CompletableFuture.failedFuture(error);
        });
    }

    private CompletableFuture<PublishTraceResponse> logical(TopicName name, PublishTraceRequest request, long deadline,
            Supplier<CompletableFuture<List<String>>> enumerate, Supplier<CompletableFuture<Boolean>> stillOwner) {
        return pulsar().getBrokerService().serializePublishTraceStart(name, () -> {
            TopicsImpl client;
            try {
                client = (TopicsImpl) pulsar().getAdminClient().topics();
            } catch (Exception error) {
                throw new RestException(Status.SERVICE_UNAVAILABLE, "Broker admin client is unavailable");
            }
            return client.checkPublishTraceFanoutAsync().exceptionally(error -> {
                Throwable cause = FutureUtil.unwrapCompletionException(error);
                if (cause instanceof PulsarAdminException admin
                        && (admin.getStatusCode() == 401 || admin.getStatusCode() == 403)) {
                    throw new RestException(Status.FORBIDDEN, FANOUT_AUTH_REQUIRED);
                }
                throw new RestException(Status.SERVICE_UNAVAILABLE, "Unable to verify broker client access");
            }).thenCompose(__ -> available(enumerate.get()))
                    .thenCompose(targets -> {
                        var rows = targets.stream().map(target -> {
                            var physical = new PublishTraceRequest(target, request.sampleRate(),
                                    request.minDurationMs(), request.periodSeconds());
                            return client.startLogicalPublishTraceAsync(physical, deadline).handle((reply, error) -> {
                                if (error != null) {
                                    return dispatchFailure(target, error);
                                }
                                if (reply == null || reply.results() == null || reply.results().size() != 1
                                        || reply.results().get(0) == null
                                        || !target.equals(reply.results().get(0).target())) {
                                    return unconfirmed(target);
                                }
                                return reply.results().get(0);
                            });
                        }).toList();
                        return FutureUtil.waitForAll(rows).thenApply(__ -> new PublishTraceResponse(
                                rows.stream().map(CompletableFuture::join).toList()));
                    }).thenCompose(result -> stillOwner.get().handle((owned, error) -> {
                        if (Boolean.FALSE.equals(owned)) {
                            log.warn().attr("topic", name)
                                    .log("Publish trace fan-out finished after ownership transfer");
                        }
                        return result;
                    }));
        });
    }

    static Result dispatchFailure(String target, Throwable error) {
        Throwable cause = FutureUtil.unwrapCompletionException(error);
        // A client-side PulsarAdminException also defaults to 500. Only an HTTP response establishes rejection.
        if (cause instanceof PulsarAdminException admin
                && (admin.getHttpError() != null || admin.getCause() instanceof WebApplicationException)) {
            int code = admin.getStatusCode();
            if (code == 502 || code == 504) {
                return unconfirmed(target);
            }
            return Result.failed(target, "Topic owner returned HTTP " + code, code >= 500);
        }
        for (Throwable t = cause; t != null; t = t.getCause()) {
            if (t instanceof ConnectException || t instanceof UnknownHostException
                    || t instanceof PulsarAdminException.GettingAuthenticationDataException) {
                return Result.failed(target, "Could not connect or authenticate to the topic owner", true);
            }
        }
        return unconfirmed(target);
    }

    private static Result unconfirmed(String target) {
        return new Result(target, "unconfirmed", null, null, null, "No confirmation from the topic owner", true);
    }

    private static <T> CompletableFuture<T> available(CompletableFuture<T> future) {
        return future.exceptionallyCompose(error -> {
            Throwable cause = FutureUtil.unwrapCompletionException(error);
            if (cause instanceof WebApplicationException) {
                return CompletableFuture.failedFuture(cause);
            }
            return CompletableFuture.failedFuture(new RestException(Status.SERVICE_UNAVAILABLE,
                    "Unable to enumerate or dispatch trace targets: " + cause.getMessage()));
        });
    }

    static PublishTraceRequest parse(JsonNode body, boolean internal) {
        if (body == null || !body.isObject() || body.size() != (internal ? 5 : 4)
                || !body.path("target").isTextual() || body.get("target").textValue().isBlank()
                || !body.path("sample_rate").isNumber() || !integer(body.path("min_duration_ms"))
                || !integer(body.path("period_seconds")) || internal && !integer(body.path("expires_at_epoch_ms"))) {
            throw new RestException(Status.BAD_REQUEST, "Invalid or missing publish trace request fields");
        }
        var request = new PublishTraceRequest(body.get("target").textValue(), body.get("sample_rate").doubleValue(),
                body.get("min_duration_ms").longValue(), body.get("period_seconds").longValue());
        if (!Double.isFinite(request.sampleRate()) || request.sampleRate() < 0 || request.sampleRate() > 1
                || request.minDurationMs() < 0 || request.periodSeconds() <= 0) {
            throw new RestException(Status.BAD_REQUEST, "Invalid sample rate, duration threshold or period");
        }
        deadline(request);
        return request;
    }

    private static boolean integer(JsonNode node) {
        return node.isIntegralNumber() && node.canConvertToLong();
    }

    private static long deadline(PublishTraceRequest request) {
        try {
            return Math.addExact(System.currentTimeMillis(), Math.multiplyExact(request.periodSeconds(), 1000));
        } catch (ArithmeticException overflow) {
            throw new RestException(Status.BAD_REQUEST, "Period is too large");
        }
    }

    private static TopicName topicName(String target) {
        try {
            TopicName name = TopicName.get(target);
            if (name.toString().equals(target) && (name.getDomain() == TopicDomain.persistent
                    || name.isSegment() || name.isScalable())) {
                return name;
            }
        } catch (IllegalArgumentException ignored) {
            // Report malformed names as request-wide validation errors.
        }
        throw new RestException(Status.BAD_REQUEST, "Expected a full persistent://, topic:// or segment:// name");
    }

    private static RestException unknown(TopicName name) {
        return new RestException(Status.NOT_FOUND, "Unknown topic " + name);
    }

    private CompletableFuture<PublishTraceResponse> unloaded(TopicName name) {
        String target = name.toString();
        return pulsar().getBrokerService().isShadowTopicAsync(name).handle((shadow, error) -> {
            if (error != null) {
                return one(Result.failed(target, "Could not read metadata for the unloaded target", true));
            }
            return one(shadow ? PublishTraceRule.unsupportedShadowTopic(target)
                    : Result.failed(target, "Target is not fully loaded on its owner", true));
        });
    }

    private static PublishTraceResponse one(Result result) {
        return new PublishTraceResponse(List.of(result));
    }

    private static void respond(AsyncResponse response, CompletableFuture<?> future) {
        future.whenComplete((value, error) -> {
            if (error == null) {
                response.resume(value);
            } else {
                resumeAsyncResponseExceptionally(response, error);
            }
        });
    }
}
