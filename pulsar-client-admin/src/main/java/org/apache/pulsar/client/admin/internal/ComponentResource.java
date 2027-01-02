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

import static org.asynchttpclient.Dsl.get;
import com.fasterxml.jackson.databind.ObjectReader;
import com.fasterxml.jackson.databind.ObjectWriter;
import jakarta.ws.rs.client.WebTarget;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.http.AsyncHttpConnector;
import org.apache.pulsar.client.admin.internal.http.AsyncHttpRequestExecutor;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.asynchttpclient.AsyncCompletionHandlerBase;
import org.asynchttpclient.HttpResponseBodyPart;
import org.asynchttpclient.Request;
import org.asynchttpclient.RequestBuilder;

/**
 * Abstract base class for component resources.
 */
public class ComponentResource extends BaseResource {

    protected ComponentResource(Authentication auth, long requestTimeoutMs) {
        super(auth, requestTimeoutMs);
    }

    /**
     * Returns the URL of the target for a request that is built directly with AsyncHttpClient, after the same
     * path check that {@link AsyncHttpConnector} applies to the other requests.
     *
     * @throws IllegalArgumentException if a segment of the path is "." or ".."
     */
    protected static String requestUrl(WebTarget target) {
        URI uri = target.getUri();
        AsyncHttpConnector.validateRequestPath(uri);
        return uri.toASCIIString();
    }

    /**
     * Attach the authentication headers for {@code target} to {@code requestBuilder}, completing once they
     * are known.
     *
     * <p>Composing them asynchronously keeps the operations that submit over the raw AsyncHttpClient off the
     * blocking path the v4 hooks used to take here. It matters since the v5 SASL warmup goes over the same
     * connector those operations submit over (PIP-478): waiting for it on the calling thread deadlocks a
     * caller that chains an admin operation onto a previous admin future, because that continuation runs on
     * the connector's IO thread and the warmup needs the very loop it would hold.
     *
     * <p>Headers that only arrive after the request timeout fail the future instead, as in
     * {@link BaseResource#withAuthentication}, so a synchronous wrapper that has already reported the
     * timeout does not see its upload sent afterwards.
     */
    public CompletableFuture<RequestBuilder> addAuthHeaders(WebTarget target, RequestBuilder requestBuilder) {
        if (auth == null) {
            return CompletableFuture.completedFuture(requestBuilder);
        }
        CompletableFuture<RequestBuilder> future = new CompletableFuture<>();
        final long authStartNanos = System.nanoTime();
        try {
            computeAuthHeaders(target.getUri()).whenComplete((headers, ex) -> {
                if (ex != null) {
                    future.completeExceptionally(new PulsarAdminException.GettingAuthenticationDataException(
                            FutureUtil.unwrapCompletionException(ex)));
                    return;
                }
                if (authenticationOutlivedRequestTimeout(authStartNanos)) {
                    future.completeExceptionally(authenticationTimedOut());
                    return;
                }
                try {
                    if (headers != null) {
                        headers.forEach(requestBuilder::addHeader);
                    }
                    future.complete(requestBuilder);
                } catch (Throwable t) {
                    future.completeExceptionally(new PulsarAdminException.GettingAuthenticationDataException(t));
                }
            });
        } catch (Throwable t) {
            future.completeExceptionally(new PulsarAdminException.GettingAuthenticationDataException(t));
        }
        return future;
    }

    /**
     * Opens the destination file of a download.
     */
    @FunctionalInterface
    protected interface DownloadDestination {
        FileChannel open() throws IOException;
    }

    /**
     * Download {@code url} into the file that {@code destination} opens, authenticating for {@code authTarget}.
     *
     * <p>The file is opened only once the auth headers are known, since adding them can fail and nothing would
     * close a file opened before. It is opened on {@link #blockingExecutor()}: the auth headers can arrive on
     * the connector's IO thread, after a SASL warmup over that connector, and creating directories and opening
     * a file there would stall every request that loop serves. The file is closed once the response completes,
     * or right away if the request cannot be sent. A download whose turn on that executor comes only after the
     * request timeout fails there, before the file is opened, so a caller told it timed out does not see its
     * file truncated and the request sent afterwards.
     */
    protected CompletableFuture<Void> downloadToFile(AsyncHttpRequestExecutor executor, WebTarget authTarget,
                                                     String url, DownloadDestination destination) {
        final CompletableFuture<Void> future = new CompletableFuture<>();
        final long authStartNanos = System.nanoTime();
        try {
            addAuthHeaders(authTarget, get(url))
                    .thenComposeAsync(builder -> authenticationOutlivedRequestTimeout(authStartNanos)
                                    ? CompletableFuture.failedFuture(authenticationTimedOut())
                                    : openAndSend(executor, builder.build(), destination, future),
                            blockingExecutor())
                    .thenAccept(response -> {
                        if (response.getStatusCode() < 200 || response.getStatusCode() >= 300) {
                            future.completeExceptionally(
                                    getApiException(Response
                                            .status(response.getStatusCode())
                                            .entity(response.getStatusText())
                                            .build()));
                        } else {
                            future.complete(null);
                        }
                    })
                    .exceptionally(throwable -> {
                        future.completeExceptionally(getApiException(FutureUtil.unwrapCompletionException(throwable)));
                        return null;
                    });
        } catch (Exception e) {
            future.completeExceptionally(getApiException(e));
        }
        return future;
    }

    private CompletableFuture<org.asynchttpclient.Response> openAndSend(AsyncHttpRequestExecutor executor,
            Request request, DownloadDestination destination, CompletableFuture<Void> future) {
        FileChannel os;
        try {
            os = destination.open();
        } catch (IOException e) {
            return CompletableFuture.failedFuture(e);
        }
        CompletableFuture<org.asynchttpclient.Response> responseFuture;
        try {
            responseFuture = executor.executeRequest(request, () -> new AsyncCompletionHandlerBase() {

                @Override
                public State onBodyPartReceived(HttpResponseBodyPart bodyPart) throws Exception {
                    os.write(bodyPart.getBodyByteBuffer());
                    return State.CONTINUE;
                }
            });
        } catch (Exception e) {
            // the response future, which closes the file, does not exist: close it here
            try {
                os.close();
            } catch (IOException closeException) {
                e.addSuppressed(closeException);
            }
            return CompletableFuture.failedFuture(e);
        }
        return responseFuture.whenComplete((response, throwable) -> {
            try {
                os.close();
            } catch (IOException e) {
                future.completeExceptionally(getApiException(e));
            }
        });
    }

    protected ObjectWriter objectWriter() {
        return ObjectMapperFactory.getMapper().writer();
    }

    protected ObjectReader objectReader() {
        return ObjectMapperFactory.getMapper().reader();
    }
}
