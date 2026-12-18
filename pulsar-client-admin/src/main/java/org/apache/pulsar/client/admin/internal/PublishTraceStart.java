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

import io.netty.util.concurrent.GlobalEventExecutor;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import javax.ws.rs.client.Entity;
import javax.ws.rs.client.Invocation.Builder;
import javax.ws.rs.client.WebTarget;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.BaseResource.FutureCallback;
import org.apache.pulsar.client.admin.internal.http.AsyncHttpConnector;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.policies.data.PublishTraceResponse;
import org.apache.pulsar.common.policies.data.PublishTraceResponse.Result;
import org.apache.pulsar.common.util.FutureUtil;

/** One public start operation. Only one attempt is outstanding at a time. */
final class PublishTraceStart {
    private static final int MAX_RETRIES = 3;
    private final Map<String, Result> results = new LinkedHashMap<>();
    private final CompletableFuture<PublishTraceResponse> response = new CompletableFuture<>();
    private final BaseResource resource;
    private final WebTarget target;
    private final PublishTraceRequest request;
    private final long startNanos = System.nanoTime();

    private PublishTraceStart(BaseResource resource, WebTarget target, PublishTraceRequest request) {
        this.resource = resource;
        this.target = target;
        this.request = request;
    }

    static CompletableFuture<PublishTraceResponse> execute(BaseResource resource, WebTarget target,
                                                            PublishTraceRequest request) {
        PublishTraceStart start = new PublishTraceStart(resource, target, request);
        start.attempt(0);
        return start.response;
    }

    private void attempt(int retries) {
        if (response.isDone()) {
            return;
        }
        // Repeat the original logical start. Retrying a partition by name could install an exact override.
        CompletableFuture<Builder> builder = resource.requestAsync(target)
                .thenApply(b -> b.property(AsyncHttpConnector.DISABLE_RETRIES, true));
        resource.asyncPostRequest(builder, Entity.json(request), new FutureCallback<PublishTraceResponse>() { })
                .thenApply(this::merge)
                .whenComplete((pending, error) -> {
                    if (error != null && !isTransient(error)) {
                        response.completeExceptionally(error);
                        return;
                    }
                    boolean retry = error != null || pending;
                    long delayMs = 100L << retries;
                    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                    if (retry && retries < MAX_RETRIES
                            && (resource.requestTimeoutMs <= 0 || elapsedMs + delayMs < resource.requestTimeoutMs)) {
                        GlobalEventExecutor.INSTANCE.schedule(() -> attempt(retries + 1), delayMs,
                                TimeUnit.MILLISECONDS);
                    } else if (error != null && results.isEmpty()) {
                        response.completeExceptionally(error);
                    } else {
                        response.complete(new PublishTraceResponse(new ArrayList<>(results.values())));
                    }
                });
    }

    private boolean merge(PublishTraceResponse reply) {
        boolean retry = false;
        for (Result row : reply.results()) {
            Result previous = results.get(row.target());
            if (previous != null && ("started".equals(previous.status()) || "retained".equals(previous.status()))) {
                continue;
            }
            // A subsequent rejection cannot rule out an installation whose reply was lost.
            if (previous == null || !"unconfirmed".equals(previous.status()) || !"failed".equals(row.status())) {
                results.put(row.target(), row);
            }
            retry |= Boolean.TRUE.equals(row.retryable());
        }
        return retry;
    }

    private static boolean isTransient(Throwable error) {
        Throwable cause = FutureUtil.unwrapCompletionException(error);
        if (cause instanceof PulsarAdminException) {
            PulsarAdminException admin = (PulsarAdminException) cause;
            int status = admin.getStatusCode();
            return status == 502 || status == 503 || status == 504
                    || admin.getCause() instanceof AsyncHttpConnector.RetryException
                    || admin.getCause() instanceof TimeoutException;
        }
        return cause instanceof TimeoutException;
    }
}
