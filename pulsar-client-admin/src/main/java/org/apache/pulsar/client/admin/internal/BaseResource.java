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
package org.apache.pulsar.client.admin.internal;

import jakarta.ws.rs.ClientErrorException;
import jakarta.ws.rs.ServerErrorException;
import jakarta.ws.rs.ServiceUnavailableException;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.client.Invocation.Builder;
import jakarta.ws.rs.client.InvocationCallback;
import jakarta.ws.rs.client.WebTarget;
import jakarta.ws.rs.core.GenericType;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.net.URI;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import lombok.CustomLog;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.PulsarAdminException.ConflictException;
import org.apache.pulsar.client.admin.PulsarAdminException.ConnectException;
import org.apache.pulsar.client.admin.PulsarAdminException.GettingAuthenticationDataException;
import org.apache.pulsar.client.admin.PulsarAdminException.NotAllowedException;
import org.apache.pulsar.client.admin.PulsarAdminException.NotAuthorizedException;
import org.apache.pulsar.client.admin.PulsarAdminException.NotFoundException;
import org.apache.pulsar.client.admin.PulsarAdminException.PreconditionFailedException;
import org.apache.pulsar.client.admin.PulsarAdminException.ServerSideErrorException;
import org.apache.pulsar.client.admin.internal.http.AsyncHttpConnector;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.auth.v5.AsyncHttpAuthenticationProvider;
import org.apache.pulsar.client.impl.auth.v5.HttpAuthenticationDriver;
import org.apache.pulsar.client.impl.auth.v5.HttpChallengeTransport;
import org.apache.pulsar.client.impl.auth.v5.V5AuthContexts;
import org.apache.pulsar.common.policies.data.ErrorData;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;

/**
 * Abstract base class for all admin resources.
 */
@CustomLog
public abstract class BaseResource {

    protected final Authentication auth;
    protected final long requestTimeoutMs;
    // PIP-478: the owning admin's bounded blocking executor, where the deprecated v4 credential composition
    // runs. Lent by PulsarAdminImpl right after construction rather than threaded through the constructors
    // of all 23 resource classes, and never mutated afterwards. Null for a resource built outside a
    // PulsarAdmin (tests, embedders), which has no admin pool to borrow and falls back to the framework's
    // shared one — still off the caller thread.
    private volatile Executor blockingAuthExecutor;
    // The owning admin's challenge transport, backed by an AsyncHttpClient built from the admin's own
    // configuration, so the SASL warmup rounds are made with its TLS, proxy and timeout settings. Lent the
    // same way as the executor above, and null for a resource built outside a PulsarAdmin (tests,
    // embedders), which falls back to the plugin's own default transport.
    private volatile HttpChallengeTransport challengeTransport;

    protected BaseResource(Authentication auth, long requestTimeoutMs) {
        this.auth = auth;
        this.requestTimeoutMs = requestTimeoutMs;
    }

    /**
     * Lend this resource the owning admin's bounded blocking authentication executor (PIP-478), so a
     * stalled identity provider reached through this admin's plugin cannot occupy the process-wide shared
     * pool that every other client in the JVM depends on. Called once by {@link PulsarAdminImpl}, before
     * the resource is published.
     *
     * @param blockingAuthExecutor the owning admin's blocking authentication executor
     */
    void setBlockingAuthExecutor(Executor blockingAuthExecutor) {
        this.blockingAuthExecutor = blockingAuthExecutor;
    }

    /**
     * The executor lent by {@link PulsarAdminImpl}, or {@code null} when none was (VisibleForTesting). The
     * lending is opt-in per construction site, and a resource that misses it still works — it just falls
     * back to the shared pool — so the only thing that can catch a resource added without it is a test that
     * reads this.
     *
     * @return the lent blocking authentication executor, or {@code null}
     */
    Executor blockingAuthExecutorForTest() {
        return blockingAuthExecutor;
    }

    /**
     * The executor for blocking work that follows authentication, such as opening a download's destination
     * file: the owning admin's bounded blocking executor, or the framework's shared one for a resource built
     * outside a PulsarAdmin. Authentication can complete on the connector's IO thread, so such work must not
     * run in a plain continuation of it.
     *
     * @return the executor for blocking work
     */
    protected final Executor blockingExecutor() {
        return V5AuthContexts.blockingExecutorOrShared(blockingAuthExecutor);
    }

    /**
     * Lend this resource the owning admin's HTTP challenge transport, so the SASL-style warmup rounds go
     * over an HTTP client that admin built rather than one the plugin builds for itself. Called once by
     * {@link PulsarAdminImpl}, before the resource is published.
     *
     * @param challengeTransport the owning admin's challenge transport
     */
    void setChallengeTransport(HttpChallengeTransport challengeTransport) {
        this.challengeTransport = challengeTransport;
    }

    /**
     * The transport lent by {@link PulsarAdminImpl}, or {@code null} when none was (VisibleForTesting).
     * Lending is opt-in per construction site, and a resource that misses it still authenticates — it just
     * falls back to the plugin's own HTTP client — so the only thing that can catch a resource added
     * without it is a test that reads this.
     *
     * @return the lent challenge transport, or {@code null}
     */
    HttpChallengeTransport challengeTransportForTest() {
        return challengeTransport;
    }

    public Builder request(final WebTarget target) throws PulsarAdminException {
        try {
            return requestAsync(target).get();
        } catch (ExecutionException e) {
            // requestAsync fails with an IllegalArgumentException only when it rejects the request path
            if (e.getCause() instanceof IllegalArgumentException invalidPath) {
                throw new PulsarAdminException(invalidPath);
            }
            throw new GettingAuthenticationDataException(e);
        } catch (Exception e) {
            throw new GettingAuthenticationDataException(e);
        }
    }

    /**
     * Run {@code action} on the authenticated request builder without waiting for the authentication
     * exchange on the calling thread, failing {@code future} if it cannot be built.
     *
     * <p>The blocking {@link #request(WebTarget)} is kept for the synchronous APIs, but an {@code *Async}
     * method must not use it: a v5 SASL warmup goes over the same connector that completes these requests,
     * and {@code AsyncHttpConnector} invokes Jersey's response callback straight from the AsyncHttpClient
     * callback, with no executor hop. A caller chaining one admin operation onto another's future therefore
     * runs here on the connector's IO thread, where waiting holds the very loop the warmup needs.
     */
    protected void withAuthentication(final WebTarget target, final CompletableFuture<?> future,
                                      final Consumer<Builder> action) {
        final long authStartNanos = System.nanoTime();
        requestAsync(target).whenComplete((builder, ex) -> {
            if (ex != null) {
                future.completeExceptionally(authenticationFailure(ex));
                return;
            }
            if (authenticationOutlivedRequestTimeout(authStartNanos)) {
                future.completeExceptionally(authenticationTimedOut());
                return;
            }
            try {
                action.accept(builder);
            } catch (Throwable t) {
                future.completeExceptionally(getApiException(t));
            }
        });
    }

    /**
     * The {@link InvocationCallback} counterpart of
     * {@link #withAuthentication(WebTarget, CompletableFuture, Consumer)}, for the helpers that report
     * through a callback rather than a future.
     */
    protected <T> void withAuthentication(final WebTarget target, final InvocationCallback<T> callback,
                                          final Consumer<Builder> action) {
        final long authStartNanos = System.nanoTime();
        requestAsync(target).whenComplete((builder, ex) -> {
            if (ex != null) {
                callback.failed(authenticationFailure(ex));
                return;
            }
            if (authenticationOutlivedRequestTimeout(authStartNanos)) {
                callback.failed(authenticationTimedOut());
                return;
            }
            try {
                action.accept(builder);
            } catch (Throwable t) {
                callback.failed(getApiException(t));
            }
        });
    }

    /**
     * Whether an authentication stage that started at {@code authStartNanos} finished only after the
     * request timeout had elapsed, in which case the request it was preparing must not be sent.
     *
     * <p>The {@code *Async} methods return before their authentication stage completes, so a synchronous
     * wrapper's {@link #sync(Supplier)} can time out and report it while that stage is still pending. The
     * stage starts before {@code sync} begins its timed wait, with the same timeout, so any stage that
     * completes after {@code sync} gave up has also outlived this check, and the request is dropped instead
     * of being sent after the caller was told it timed out. A request already submitted is not recalled.
     */
    protected final boolean authenticationOutlivedRequestTimeout(long authStartNanos) {
        return requestTimeoutMs > 0
                && System.nanoTime() - authStartNanos >= TimeUnit.MILLISECONDS.toNanos(requestTimeoutMs);
    }

    /**
     * The failure for a request dropped by {@link #authenticationOutlivedRequestTimeout(long)}: the same
     * subtype {@link #sync(Supplier)} reports for the timeout, so a caller sees one exception either way.
     */
    protected final PulsarAdminException authenticationTimedOut() {
        return new PulsarAdminException.TimeoutException(new TimeoutException(
                "Authentication did not complete within the request timeout of " + requestTimeoutMs
                        + " ms, so the request was not sent"));
    }

    /**
     * The auth-stage counterpart of {@link #mapInvocationFailure(Throwable)}: an admin exception that
     * {@link #requestAsync(WebTarget)} already raised is kept, a rejected request path becomes a plain
     * {@link PulsarAdminException} as in {@link #request(WebTarget)}, and anything else becomes the subtype the
     * blocking {@link #request(WebTarget)} used to throw, so a caller's {@code catch} still matches.
     */
    private static PulsarAdminException authenticationFailure(Throwable ex) {
        Throwable cause = FutureUtil.unwrapCompletionException(ex);
        if (cause instanceof PulsarAdminException adminException) {
            return adminException;
        }
        // requestAsync fails with an IllegalArgumentException only when it rejects the request path
        if (cause instanceof IllegalArgumentException invalidPath) {
            return new PulsarAdminException(invalidPath);
        }
        return new GettingAuthenticationDataException(cause);
    }

    // do the authentication stage, and once authentication completed return a Builder
    public CompletableFuture<Builder> requestAsync(final WebTarget target) {
        CompletableFuture<Builder> builderFuture = new CompletableFuture<>();
        try {
            URI uri = target.getUri();
            try {
                // check the path before the authentication stage, which can send requests to the same URI
                AsyncHttpConnector.validateRequestPath(uri);
            } catch (IllegalArgumentException e) {
                builderFuture.completeExceptionally(e);
                return builderFuture;
            }
            computeAuthHeaders(uri).whenComplete((authHeaders, ex) -> {
                if (ex != null) {
                    log.warn().attr("uri", target.getUri())
                            .exceptionMessage(ex)
                            .log("Failed to perform http request at auth stage");
                    builderFuture.completeExceptionally(new PulsarClientException(unwrapCompletion(ex)));
                    return;
                }

                try {
                    Builder builder = target.request(MediaType.APPLICATION_JSON);
                    if (authHeaders != null) {
                        authHeaders.forEach((name, value) -> builder.header(name, value));
                    }
                    builderFuture.complete(builder);
                } catch (Throwable t) {
                    builderFuture.completeExceptionally(new GettingAuthenticationDataException(t));
                }
            });
        } catch (Throwable t) {
            builderFuture.completeExceptionally(new GettingAuthenticationDataException(t));
        }

        return builderFuture;
    }

    /**
     * Compute the authentication headers to attach to the outgoing admin request, or a future of
     * {@code null} when the plugin contributes none (PIP-478).
     *
     * <p>When the plugin exposes the v5-native SASL-over-HTTP capability (via the
     * {@link AsyncHttpAuthenticationProvider} bridge), the framework {@link HttpAuthenticationDriver} runs
     * the bounded {@code 401}→resubmit→{@code 200} exchange over the transport this resource was lent — a
     * bodiless {@code GET} to the original URI each round, exactly what the v4
     * {@code authenticationStage(...)} does today — and yields the validated role-token headers. Otherwise
     * the deprecated v4 {@code authenticationStage(...)} / {@code newRequestHeader(...)} hooks run
     * verbatim, preserving behaviour for third-party plugins and single-pass built-ins — but off the
     * calling thread.
     */
    protected CompletableFuture<Map<String, String>> computeAuthHeaders(URI uri) {
        try {
            if (auth instanceof AsyncHttpAuthenticationProvider provider) {
                Optional<HttpAuthenticationDriver> driver = provider.httpAuthenticationDriver()
                        .filter(HttpAuthenticationDriver::supportsHttpChallenge);
                if (driver.isPresent()) {
                    Duration budget = Duration.ofMillis(requestTimeoutMs > 0 ? requestTimeoutMs : 60_000L);
                    // The warmup goes over the transport the owning admin lent, backed by an AsyncHttpClient
                    // built from the same configuration as the real request's: the plugin's own default
                    // transport is a bare JAX-RS client that would, for instance, reject a broker certificate
                    // signed by a private CA this admin was configured to trust. A null transport — a
                    // resource built outside a PulsarAdmin — still falls back to that default.
                    return driver.get().authenticateAsync(uri, challengeTransport, budget)
                            .thenApply(headers -> (headers == null || headers.isEmpty()) ? null : headers.asMap());
                }
            }
            // The deprecated v4 hooks may block — an OAuth2 or Athenz shim's getAuthData() refreshes its
            // credential with a synchronous HTTP exchange — and this method runs on whatever thread issued the
            // admin call, which for a broker calling its own admin client is a request-handling thread.
            // HttpClient.computeAuthHeaders off-loads the identical composition for the lookup path and names
            // the self-deadlock it avoids; this was the last caller-thread credential resolution left, and the
            // one place PIP-478's "every synchronous v4 plugin call is off-loaded" was still an overstatement.
            //
            // It runs on the owning admin's own bounded pool, the same one a services-aware plugin is lent, so
            // the work that can actually stall — a KDC or IdP round trip inside the plugin — stays isolated
            // per admin: were this the framework's process-wide shared pool, one admin's stalled provider
            // would throttle authentication for every other client in the JVM. A resource built outside a
            // PulsarAdmin has no pool to borrow and falls back to that shared one, which is still off the
            // caller thread.
            Executor executor = V5AuthContexts.blockingExecutorOrShared(blockingAuthExecutor);
            return V5AuthContexts.supplyBlocking(executor, () -> v4AuthHeaders(uri, executor))
                    .thenCompose(headers -> headers);
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t);
        }
    }

    /**
     * The deprecated v4 HTTP authentication composition, run on a blocking executor by
     * {@link #computeAuthHeaders(URI)}.
     *
     * @param uri the request URI
     * @param blockingExecutor the executor this composition runs on, for the continuation below
     * @return a future of the headers, or of {@code null} when the plugin contributes none
     */
    private CompletableFuture<Map<String, String>> v4AuthHeaders(URI uri, Executor blockingExecutor) {
        try {
            AuthenticationDataProvider authData = auth.getAuthData(uri.getHost());
            if (!authData.hasDataForHttp()) {
                return CompletableFuture.completedFuture(null);
            }
            CompletableFuture<Map<String, String>> stage = new CompletableFuture<>();
            auth.authenticationStage(uri.toString(), authData, null, stage);
            // thenApplyAsync, not thenApply: newRequestHeader is the second synchronous v4 hook, and a plugin
            // that completes the stage asynchronously — the multi-round challenge shape — completes it from
            // its own HTTP callback thread. A plain continuation would run that hook there, which off-loading
            // the resolution alone would not cover. In-tree that path now belongs to the v5 driver above, so
            // this is for third-party v4 plugins; where the stage completes inline (the single-pass default)
            // the hop is to a sibling task on this same executor.
            return stage.thenApplyAsync(respHeaders -> {
                try {
                    Set<Entry<String, String>> headers = auth.newRequestHeader(uri.toString(), authData, respHeaders);
                    if (headers == null) {
                        return null;
                    }
                    Map<String, String> map = new LinkedHashMap<>();
                    headers.forEach(entry -> map.put(entry.getKey(), entry.getValue()));
                    return map;
                } catch (Exception e) {
                    throw new CompletionException(e);
                }
            }, blockingExecutor);
        } catch (Throwable t) {
            return CompletableFuture.failedFuture(t);
        }
    }

    private static Throwable unwrapCompletion(Throwable ex) {
        return (ex instanceof CompletionException && ex.getCause() != null) ? ex.getCause() : ex;
    }

    public <T> CompletableFuture<Void> asyncPutRequest(final WebTarget target, Entity<T> entity) {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        withAuthentication(target, future, builder -> builder.async().put(entity,
                new InvocationCallback<ErrorData>() {

                @Override
                public void completed(ErrorData response) {
                    future.complete(null);
                }

                @Override
                public void failed(Throwable throwable) {
                    log.warn().attr("uri", target.getUri())
                            .exceptionMessage(throwable)
                            .log("Failed to perform http put request");
                    future.completeExceptionally(getApiException(throwable.getCause()));
                }

            }));
        return future;
    }

    public <T, R> void asyncPostRequestWithResponse(final WebTarget target, Entity<T> entity,
                                                                    InvocationCallback<R> callback) {
        withAuthentication(target, callback, builder -> builder.async().post(entity, callback));
    }

    protected <T, R> CompletableFuture<R> asyncPostRequest(WebTarget target, Entity<T> entity,
                                                           FutureCallback<R> callback) {
        return asyncPostRequest(requestAsync(target), entity, callback);
    }

    protected <T, R> CompletableFuture<R> asyncPostRequest(CompletableFuture<Builder> request, Entity<T> entity,
                                                           FutureCallback<R> callback) {
        return request.exceptionallyCompose(error ->
                CompletableFuture.failedFuture(new GettingAuthenticationDataException(error)))
                .thenCompose(builder -> {
                    builder.async().post(entity, callback);
                    return callback.future();
                });
    }

    public <T> CompletableFuture<Void> asyncPostRequest(final WebTarget target, Entity<T> entity) {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        withAuthentication(target, future, builder -> builder.async().post(entity,
                new InvocationCallback<ErrorData>() {

                @Override
                public void completed(ErrorData response) {
                    future.complete(null);
                }

                @Override
                public void failed(Throwable throwable) {
                    log.warn().attr("uri", target.getUri())
                            .exceptionMessage(throwable)
                            .log("Failed to perform http post request");
                    future.completeExceptionally(getApiException(throwable.getCause()));
                }

            }));
        return future;
    }

    public <T> void asyncGetRequest(final WebTarget target, InvocationCallback<T> callback) {
        withAuthentication(target, callback, builder -> builder.async().get(callback));
    }

    public <T> CompletableFuture<T> asyncGetRequest(final WebTarget target, FutureCallback<T> callback) {
        asyncGetRequest(target, (InvocationCallback<T>) callback);
        return callback.future();
    }

    protected <T> CompletableFuture<T> asyncGetRequest(final WebTarget target, Class<? extends T> type) {
        return asyncGetRequest(target, response -> response.readEntity(type));
    }

    protected <T> CompletableFuture<T> asyncGetRequest(final WebTarget target, GenericType<T> type) {
        return asyncGetRequest(target, response -> response.readEntity(type));
    }

    private <T> CompletableFuture<T> asyncGetRequest(final WebTarget target, Function<Response, T> readResponse) {
        final CompletableFuture<T> future = new CompletableFuture<>();
        asyncGetRequest(target,
                new InvocationCallback<Response>() {
                    @Override
                    public void completed(Response response) {
                        int status = response.getStatus();
                        // Accept both 200 OK and 204 No Content as success
                        if (status != Response.Status.OK.getStatusCode()
                                && status != Response.Status.NO_CONTENT.getStatusCode()) {
                            future.completeExceptionally(getApiException(response));
                        } else {
                            try {
                                // Handle 204 No Content - no response body to read
                                if (status == Response.Status.NO_CONTENT.getStatusCode()) {
                                    future.complete(null);
                                } else {
                                    future.complete(readResponse.apply(response));
                                }
                            } catch (Exception e) {
                                future.completeExceptionally(getApiException(e));
                            }
                        }
                    }

                    @Override
                    public void failed(Throwable throwable) {
                        future.completeExceptionally(mapInvocationFailure(throwable));
                    }
                });
        return future;
    }

    public CompletableFuture<Void> asyncDeleteRequest(final WebTarget target) {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        withAuthentication(target, future, builder -> builder.async().delete(
                new InvocationCallback<ErrorData>() {

                @Override
                public void completed(ErrorData response) {
                    future.complete(null);
                }

                @Override
                public void failed(Throwable throwable) {
                    log.warn().attr("uri", target.getUri())
                            .exceptionMessage(throwable)
                            .log("Failed to perform http delete request");
                    future.completeExceptionally(getApiException(throwable.getCause()));
                }
            }));
        return future;
    }

    public <T> void asyncDeleteRequest(final WebTarget target, InvocationCallback<T> callback) {
        withAuthentication(target, callback, builder -> builder.async().delete(callback));
    }

    static PulsarAdminException mapInvocationFailure(Throwable failure) {
        // Preserve admin exceptions raised during request preparation, such as GettingAuthenticationDataException.
        // For HTTP 403, Jersey wraps ForbiddenException in ResponseProcessingException.
        // Mapping the cause gives callers the expected NotAuthorizedException.
        if (failure instanceof PulsarAdminException adminException) {
            return adminException;
        }
        Throwable cause = failure.getCause();
        return getApiException(cause != null ? cause : failure);
    }

    public static PulsarAdminException getApiException(Throwable e) {
        if (e instanceof PulsarAdminException) {
            return (PulsarAdminException) e;
        } else if (e instanceof ServiceUnavailableException) {
            if (e.getCause() instanceof java.net.ConnectException) {
                return new ConnectException(e.getCause());
            } else {
                ServerErrorException see = (ServerErrorException) e;
                int statusCode = see.getResponse().getStatus();
                String httpError = getReasonFromServer(see);
                return new PulsarAdminException(e, httpError, statusCode);
            }
        } else if (e instanceof WebApplicationException) {
            // Handle 5xx exceptions
            if (e instanceof ServerErrorException) {
                ServerErrorException see = (ServerErrorException) e;
                int statusCode = see.getResponse().getStatus();
                String httpError = getReasonFromServer(see);
                return new ServerSideErrorException(see, httpError, httpError, statusCode);
            } else if (e instanceof ClientErrorException) {
                // Handle 4xx exceptions
                ClientErrorException cee = (ClientErrorException) e;
                int statusCode = cee.getResponse().getStatus();
                String httpError = getReasonFromServer(cee);
                switch (statusCode) {
                    case 401:
                    case 403:
                        return new NotAuthorizedException(cee, httpError, statusCode);
                    case 404:
                        return new NotFoundException(cee, httpError, statusCode);
                    case 405:
                        return new NotAllowedException(cee, httpError, statusCode);
                    case 409:
                        return new ConflictException(cee, httpError, statusCode);
                    case 412:
                        return new PreconditionFailedException(cee, httpError, statusCode);
                    default:
                        return new PulsarAdminException(httpError, cee, httpError, statusCode);
                }
            } else {
                WebApplicationException wae = (WebApplicationException) e;
                int statusCode = wae.getResponse().getStatus();
                String httpError = getReasonFromServer(wae);
                return new PulsarAdminException(httpError, wae, httpError, statusCode);
            }
        } else {
            return new PulsarAdminException(e);
        }
    }

    public PulsarAdminException getApiException(Response response) {
        if (response.getStatus() == Response.Status.OK.getStatusCode()) {
            return null;
        }
        try {
            if (response.getStatus() >= 500) {
                throw new ServerErrorException(response);
            } else if (response.getStatus() >= 400) {
                throw new ClientErrorException(response);
            } else {
                throw new WebApplicationException(response);
            }
        } catch (Exception e) {
            return getApiException(e);
        }
    }

    public static String getReasonFromServer(WebApplicationException e) {
        String reason = parseErrorDataReason(readBody(e.getResponse()));
        if (reason == null) {
            reason = parseErrorDataReason(e.getMessage());
        }
        return reason != null ? reason : e.getMessage();
    }

    private static String readBody(Response response) {
        try {
            // Read an inbound entity only once: any read attempt closes its stream
            return response.readEntity(String.class);
        } catch (Exception ex) {
            // Responses built in-process (e.g. by FunctionsImpl) are outbound and carry the body as their entity
            try {
                return response.getEntity() instanceof String body ? body : null;
            } catch (Exception ex1) {
                return null;
            }
        }
    }

    private static String parseErrorDataReason(String json) {
        try {
            return ObjectMapperFactory.getMapper().reader().readValue(json, ErrorData.class).reason;
        } catch (Exception ex) {
            // could not parse output to ErrorData class
            return null;
        }
    }

    protected <T> T sync(Supplier<CompletableFuture<T>> executor) throws PulsarAdminException {
        try {
            return executor.get().get(this.requestTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
           Thread.currentThread().interrupt();
          throw new PulsarAdminException(e);
        } catch (TimeoutException e) {
          throw new PulsarAdminException.TimeoutException(e);
        } catch (ExecutionException e) {
            // we want to have a stacktrace that points to this point, in order to return a meaningful
            // stacktrace to the user, otherwise we will have a stacktrace
            // related to another thread, because all Admin API calls are async
            throw PulsarAdminException.wrap(getApiException(e.getCause()));
        } catch (Exception e) {
            throw PulsarAdminException.wrap(getApiException(e));
        }
    }

    /**
     * InvocationCallback that creates a CompletableFuture and completes it based on the response.
     * Must be subclassed to provide runtime type information to the ReST client library.
     * @param <T> type to which the response body is parsed in case of success
     */
    abstract static class FutureCallback<T> implements InvocationCallback<T> {
        private final CompletableFuture<T> future = new CompletableFuture<>();

        @Override
        public void completed(T value) {
            future.complete(value);
        }

        @Override
        public void failed(Throwable throwable) {
            future.completeExceptionally(mapInvocationFailure(throwable));
        }

        public CompletableFuture<T> future() {
            return future;
        }

    }
}
