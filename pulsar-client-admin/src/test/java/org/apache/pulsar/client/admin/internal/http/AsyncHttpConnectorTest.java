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
package org.apache.pulsar.client.admin.internal.http;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.absent;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.extension.ResponseTransformerV2;
import com.github.tomakehurst.wiremock.stubbing.ServeEvent;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import lombok.Cleanup;
import org.apache.pulsar.client.api.v5.auth.HttpAuthHeaders;
import org.apache.pulsar.client.impl.auth.v5.HttpChallengeTransport;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.common.tls.impl.TlsContextAcquisition;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.tls.PulsarTlsFactory;
import org.apache.pulsar.tls.TlsFactoryInitContext;
import org.apache.pulsar.tls.TlsHandle;
import org.apache.pulsar.tls.TlsPurpose;
import org.asynchttpclient.Request;
import org.asynchttpclient.RequestBuilder;
import org.asynchttpclient.Response;
import org.asynchttpclient.config.AsyncHttpClientConfigHelper;
import org.glassfish.jersey.client.ClientConfig;
import org.glassfish.jersey.client.ClientRequest;
import org.glassfish.jersey.client.ClientResponse;
import org.glassfish.jersey.client.JerseyClient;
import org.glassfish.jersey.client.JerseyClientBuilder;
import org.glassfish.jersey.client.spi.AsyncConnectorCallback;
import org.glassfish.jersey.internal.MapPropertiesDelegate;
import org.glassfish.jersey.internal.PropertiesDelegate;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class AsyncHttpConnectorTest {
    WireMockServer server;
    ConcurrencyTestTransformer concurrencyTestTransformer = new ConcurrencyTestTransformer();

    private static class CopyRequestBodyToResponseBodyTransformer implements ResponseTransformerV2 {
        @Override
        public com.github.tomakehurst.wiremock.http.Response transform(
                com.github.tomakehurst.wiremock.http.Response response, ServeEvent serveEvent) {
            return com.github.tomakehurst.wiremock.http.Response.Builder.like(response)
                    .body(serveEvent.getRequest().getBodyAsString())
                    .build();
        }

        @Override
        public String getName() {
            return "copy-body";
        }

        @Override
        public boolean applyGlobally() {
            return false;
        }
    }

    private static class ConcurrencyTestTransformer implements ResponseTransformerV2 {
        private static final long DELAY_MS = 100;
        private final AtomicInteger concurrencyCounter = new AtomicInteger(0);
        private final AtomicInteger maxConcurrency = new AtomicInteger(0);

        @Override
        public com.github.tomakehurst.wiremock.http.Response transform(
                com.github.tomakehurst.wiremock.http.Response response, ServeEvent serveEvent) {
            int currentCounter = concurrencyCounter.incrementAndGet();
            maxConcurrency.updateAndGet(v -> Math.max(v, currentCounter));
            try {
                try {
                    Thread.sleep(DELAY_MS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return com.github.tomakehurst.wiremock.http.Response.Builder.like(response)
                        .body(String.valueOf(currentCounter))
                        .build();
            } finally {
                concurrencyCounter.decrementAndGet();
            }
        }

        public int getMaxConcurrency() {
            return maxConcurrency.get();
        }

        @Override
        public String getName() {
            return "concurrency-test";
        }

        @Override
        public boolean applyGlobally() {
            return false;
        }
    }

    @BeforeClass(alwaysRun = true)
    void beforeClass() throws IOException {
        server = new WireMockServer(WireMockConfiguration.wireMockConfig()
                .extensions(new CopyRequestBodyToResponseBodyTransformer(), concurrencyTestTransformer)
                .containerThreads(100)
                .port(0));
        server.start();
    }

    @AfterClass(alwaysRun = true)
    void afterClass() {
        if (server != null) {
            server.stop();
        }
    }

    static class TestClientRequest extends ClientRequest {
        public TestClientRequest(URI uri, ClientConfig clientConfig, PropertiesDelegate propertiesDelegate) {
            super(uri, clientConfig, propertiesDelegate);
        }
    }

    @Test
    public void testShouldStopRetriesWhenTimeoutOccurs() throws IOException, ExecutionException, InterruptedException {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());

        int requestTimeout = 500;

        List<CompletableFuture<Response>> attempts = new CopyOnWriteArrayList<>();
        @Cleanup
        AsyncHttpConnector connector = new AsyncHttpConnector(5000, requestTimeout,
                requestTimeout, 0, conf, false, null) {
            @Override
            protected CompletableFuture<Response> oneShot(InetSocketAddress host, ClientRequest request) {
                // keep the attempt in flight until the test completes it, so that the request times out first
                CompletableFuture<Response> attempt = new CompletableFuture<>();
                attempts.add(attempt);
                return attempt;
            }
        };

        JerseyClient jerseyClient = JerseyClientBuilder.createClient();
        ClientConfig clientConfig = jerseyClient.getConfiguration();
        PropertiesDelegate propertiesDelegate = new MapPropertiesDelegate();
        URI requestUri = URI.create("http://localhost:" + server.port() + "/admin/v2/clusters");
        ClientRequest request = new TestClientRequest(requestUri, clientConfig, propertiesDelegate);
        request.setMethod("GET");
        CompletableFuture<ClientResponse> future = new CompletableFuture<>();
        connector.apply(request, new AsyncConnectorCallback() {
            @Override
            public void response(ClientResponse response) {
                future.complete(response);
            }

            @Override
            public void failure(Throwable failure) {
                future.completeExceptionally(failure);
            }
        });
        assertThatThrownBy(() -> future.get(10, TimeUnit.SECONDS))
                .as("the request fails with the request timeout")
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(TimeoutException.class);

        // whether or not the connector has already cancelled it, a failure of the in-flight attempt must not
        // trigger a retry
        attempts.get(0).completeExceptionally(new IOException("Connection reset"));
        assertThat(attempts.size()).as("attempts sent for the request").isEqualTo(1);
    }

    @Test
    public void testShouldNotRetryAfterRequestTimeoutHasElapsed() {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());

        // the connector's own timer doesn't fire during the test: the deadline is driven by the clock below
        int requestTimeout = 60_000;

        AtomicLong clock = new AtomicLong();
        List<CompletableFuture<Response>> attempts = new CopyOnWriteArrayList<>();
        @Cleanup
        AsyncHttpConnector connector = new AsyncHttpConnector(5000, requestTimeout,
                requestTimeout, 0, conf, false, null) {
            @Override
            protected CompletableFuture<Response> oneShot(InetSocketAddress host, ClientRequest request) {
                CompletableFuture<Response> attempt = new CompletableFuture<>();
                attempts.add(attempt);
                return attempt;
            }

            @Override
            long nanoTime() {
                return clock.get();
            }
        };

        JerseyClient jerseyClient = JerseyClientBuilder.createClient();
        URI requestUri = URI.create("http://localhost:" + server.port() + "/admin/v2/clusters");
        ClientRequest request = new TestClientRequest(requestUri, jerseyClient.getConfiguration(),
                new MapPropertiesDelegate());
        request.setMethod("GET");
        CompletableFuture<ClientResponse> future = new CompletableFuture<>();
        connector.apply(request, new AsyncConnectorCallback() {
            @Override
            public void response(ClientResponse response) {
                future.complete(response);
            }

            @Override
            public void failure(Throwable failure) {
                future.completeExceptionally(failure);
            }
        });

        // an attempt that fails before the request timeout has elapsed is retried
        attempts.get(0).completeExceptionally(new IOException("Connection reset"));
        assertThat(attempts.size()).as("attempts sent for the request").isEqualTo(2);

        // AsyncHttpClient times out every attempt after the same duration as the request, and can do so before the
        // connector's own timer fires: once the request timeout has elapsed, a failed attempt is not retried
        clock.addAndGet(TimeUnit.MILLISECONDS.toNanos(requestTimeout));
        attempts.get(1).completeExceptionally(
                new TimeoutException("Request timeout to localhost after " + requestTimeout + " ms"));
        assertThat(attempts.size()).as("attempts sent for the request").isEqualTo(2);
        assertThatThrownBy(() -> future.get(10, TimeUnit.SECONDS))
                .as("the request fails with the request timeout")
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(TimeoutException.class)
                .hasMessage("Request timeout");
    }

    @DataProvider
    public static Object[][] pathsWithDotSegments() {
        return new Object[][]{
                {"/."}, {"/.."}, {"/admin/v2/./clusters"}, {"/admin/v2/../clusters"}, {"/admin/v2/clusters/."},
                {"/admin/v2/clusters/.."}, {"/admin/v2/clusters/./"}, {"/admin/v2/clusters/../"},
                {"/admin/v2/a//../b"},
        };
    }

    @Test(dataProvider = "pathsWithDotSegments")
    public void testRequestPathWithDotSegmentIsRejected(String path) {
        assertThatThrownBy(() -> AsyncHttpConnector.validateRequestPath(URI.create("http://localhost:8080" + path)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(path);
    }

    @DataProvider
    public static Object[][] pathsWithoutDotSegments() {
        return new Object[][]{
                {""}, {"/"}, {"/admin/v2/clusters"}, {"/admin/v2/clusters/"}, {"/admin/v2/a.b/c"}, {"/admin/v2/.a/b."},
                {"/admin/v2/.../b"}, {"/admin/v2/..a/a.."}, {"/admin/v2/%2e/%2E%2E"}, {"/admin/v2//clusters"},
                {"/admin/v2/clusters?path=../a"}, {"/admin/v2/clusters?."},
        };
    }

    @Test(dataProvider = "pathsWithoutDotSegments")
    public void testRequestPathWithoutDotSegmentIsAccepted(String path) {
        AsyncHttpConnector.validateRequestPath(URI.create("http://localhost:8080" + path));
    }

    @Test
    public void testRequestWithDotSegmentIsNotSent() throws IOException {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());

        AtomicInteger attempts = new AtomicInteger();
        @Cleanup
        AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000, 5000, 0, conf, false, null) {
            @Override
            protected CompletableFuture<Response> oneShot(InetSocketAddress host, ClientRequest request) {
                attempts.incrementAndGet();
                return super.oneShot(host, request);
            }
        };

        @Cleanup
        JerseyClient jerseyClient = JerseyClientBuilder.createClient();
        URI requestUri = URI.create("http://localhost:" + server.port() + "/admin/v2/clusters/a/../b");
        ClientRequest request = new TestClientRequest(requestUri, jerseyClient.getConfiguration(),
                new MapPropertiesDelegate());
        request.setMethod("GET");
        CompletableFuture<ClientResponse> future = new CompletableFuture<>();
        connector.apply(request, new AsyncConnectorCallback() {
            @Override
            public void response(ClientResponse response) {
                future.complete(response);
            }

            @Override
            public void failure(Throwable failure) {
                future.completeExceptionally(failure);
            }
        });
        assertThatThrownBy(() -> future.get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(attempts.get()).as("attempts sent for the request").isZero();
    }

    @Test
    void testMaxRedirects() {
        // Redirect to itself to test max redirects
        server.stubFor(get(urlEqualTo("/admin/v2/clusters"))
                .willReturn(aResponse()
                        .withStatus(301)
                        .withHeader("Location", "http://localhost:" + server.port() + "/admin/v2/clusters")));

        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());

        @Cleanup
        AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000,
                5000, 0, conf, false, null);

        Request request = new RequestBuilder("GET")
                .setUrl("http://localhost:" + server.port() + "/admin/v2/clusters")
                .build();

        try {
            connector.executeRequest(request).get();
            fail();
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof AsyncHttpConnector.MaxRedirectException);
        } catch (InterruptedException e) {
            fail();
        }
    }

    @Test
    void tlsFactoryPathBoundsPooledConnectionTtl() throws Exception {
        // PIP-478: on the https (new TLS-factory) path the AHC connection TTL must be set so a pooled
        // HTTPS connection cannot keep pre-rotation TLS material indefinitely — new connections pick up
        // rotation, and this TTL bounds how long an established one survives. Inject a short TTL and assert it
        // is honored (the default is 5 minutes).
        int injectedTtlMs = 1234;
        String property = TlsContextAcquisition.HTTP_TLS_ROTATION_CONNECTION_TTL_PROPERTY;
        String previous = System.getProperty(property);
        System.setProperty(property, Integer.toString(injectedTtlMs));
        try {
            ClientConfigurationData conf = new ClientConfigurationData();
            conf.setServiceUrl("https://localhost:65535");
            @Cleanup
            AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000, 5000, 0, conf, false, null);
            assertTrue(connector.getTlsFactory() != null, "https uses the new PIP-478 TLS-factory path");
            assertEquals(connector.getConnectionTtlMs(), injectedTtlMs,
                    "pooled HTTPS connection TTL is bounded on the rotating factory path");
        } finally {
            if (previous == null) {
                System.clearProperty(property);
            } else {
                System.setProperty(property, previous);
            }
        }
    }

    @Test
    void testRelativeRedirect() throws ExecutionException, InterruptedException {
        doTestRedirect("path2");
    }

    @Test
    void testAbsoluteRedirect() throws ExecutionException, InterruptedException {
        doTestRedirect("/path2");
    }

    @Test
    void testUrlRedirect() throws ExecutionException, InterruptedException {
        doTestRedirect("http://localhost:" + server.port() + "/path2");
    }

    private void doTestRedirect(String location) throws InterruptedException, ExecutionException {
        server.stubFor(get(urlEqualTo("/path1"))
                .willReturn(aResponse()
                        .withStatus(301)
                        .withHeader("Location", location)));

        server.stubFor(get(urlEqualTo("/path2"))
                .willReturn(aResponse()
                        .withBody("OK")));

        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());

        @Cleanup
        AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000,
                5000, 0, conf, false, null);

        Request request = new RequestBuilder("GET")
                .setUrl("http://localhost:" + server.port() + "/path1")
                .build();

        Response response = connector.executeRequest(request).get();
        assertEquals(response.getResponseBody(), "OK");
    }

    /**
     * Locks in that AsyncHttpConnector forwards the {@code Authorization} header across a cross-origin
     * HTTP redirect (different host:port — serverA → serverB). The admin connector disables AHC's
     * built-in follow-redirect and runs its own redirect loop that copies the original request headers,
     * so it must remain unaffected by the async-http-client &gt;= 2.14.5 {@code Authorization} stripping
     * on cross-origin redirects (CVE-2026-40490 fix). Regressing {@code setFollowRedirect(true)} would
     * break this test.
     */
    @Test
    void testAuthorizationHeaderOnCrossOriginRedirect() throws ExecutionException, InterruptedException {
        WireMockServer serverB = new WireMockServer(WireMockConfiguration.wireMockConfig().port(0));
        serverB.start();
        try {
            server.stubFor(get(urlEqualTo("/admin/v2/clusters"))
                    .willReturn(aResponse()
                            .withStatus(307)
                            .withHeader("Location",
                                    "http://127.0.0.1:" + serverB.port() + "/admin/v2/clusters")));

            serverB.stubFor(get(urlEqualTo("/admin/v2/clusters"))
                    .atPriority(2)
                    .willReturn(aResponse().withStatus(401).withBody("missing auth")));
            serverB.stubFor(get(urlEqualTo("/admin/v2/clusters"))
                    .atPriority(1)
                    .withHeader("Authorization", equalTo("Bearer test-token"))
                    .willReturn(aResponse()
                            .withStatus(200)
                            .withHeader("Content-Type", "application/json")
                            .withBody("[\"test-cluster\"]")));

            ClientConfigurationData conf = new ClientConfigurationData();
            conf.setServiceUrl("http://127.0.0.1:" + server.port());

            @Cleanup
            AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000,
                    5000, 0, conf, false, null);

            Request request = new RequestBuilder("GET")
                    .setUrl("http://127.0.0.1:" + server.port() + "/admin/v2/clusters")
                    .addHeader("Authorization", "Bearer test-token")
                    .build();

            Response response = connector.executeRequest(request).get();

            assertEquals(response.getStatusCode(), 200,
                    "cross-origin redirect should forward Authorization and return the stubbed body");
            assertEquals(response.getResponseBody(), "[\"test-cluster\"]");
            serverB.verify(getRequestedFor(urlEqualTo("/admin/v2/clusters"))
                    .withHeader("Authorization", equalTo("Bearer test-token")));
        } finally {
            serverB.stop();
        }
    }

    @Test
    void testRedirectWithBody() throws ExecutionException, InterruptedException {
        server.stubFor(post(urlEqualTo("/path1"))
                .willReturn(aResponse()
                        .withStatus(307)
                        .withHeader("Location", "/path2")));

        server.stubFor(post(urlEqualTo("/path2"))
                .willReturn(aResponse()
                        .withTransformers("copy-body")));

        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());

        @Cleanup
        AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000,
                5000, 0, conf, false, null);

        Request request = new RequestBuilder("POST")
                .setUrl("http://localhost:" + server.port() + "/path1")
                .setBody("Hello world!")
                .build();

        Response response = connector.executeRequest(request).get();
        assertEquals(response.getResponseBody(), "Hello world!");
    }

    @Test
    void testMaxConnections() throws ExecutionException, InterruptedException {
        server.stubFor(post(urlEqualTo("/concurrency-test"))
                .willReturn(aResponse()
                        .withTransformers("concurrency-test")));

        ClientConfigurationData conf = new ClientConfigurationData();
        int maxConnections = 10;
        conf.setConnectionsPerBroker(maxConnections);
        conf.setServiceUrl("http://localhost:" + server.port());

        @Cleanup
        AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000,
                5000, 0, conf, false, null);

        Request request = new RequestBuilder("POST")
                .setUrl("http://localhost:" + server.port() + "/concurrency-test")
                .build();

        List<CompletableFuture<Response>> futures = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            futures.add(connector.executeRequest(request));
        }
        FutureUtil.waitForAll(futures).get();
        int maxConcurrency = concurrencyTestTransformer.getMaxConcurrency();
        assertTrue(maxConcurrency > maxConnections / 2 && maxConcurrency <= maxConnections,
                "concurrency didn't get limited as expected (max: " + maxConcurrency + ")");
    }

    @Test(timeOut = 60_000)
    void testNoDeadlockWhenIdleConnectionIsClosedWhileEventLoopIsBusy() {
        server.stubFor(get(urlEqualTo("/idle-close")).willReturn(aResponse().withStatus(200)));

        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());
        conf.setConnectionsPerBroker(1);
        conf.setNumIoThreads(1);
        conf.setConnectionMaxIdleSeconds(1);

        @Cleanup
        AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000, 5000, 0, conf, false, null);

        // The first request returns its connection to the pool. Its completion callback runs on the event loop and
        // keeps it busy until the pool has closed the idle connection, then chains another request, like a caller
        // that does some work before its next call. The close of the idle connection is waiting for the busy event
        // loop, so the chained request needs a new connection while the only connection is still open.
        CompletableFuture<Response> chained = connector.executeRequest(request("/idle-close"))
                .thenCompose(response -> {
                    try {
                        Thread.sleep(2_500);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return connector.executeRequest(request("/idle-close"));
                });

        assertThat(chained).as("the chained request completes").succeedsWithin(10, TimeUnit.SECONDS);
    }

    @Test
    void testConnectionsPerBrokerNotLimitedByAsyncHttpClientDefaults() {
        server.stubFor(get(urlEqualTo("/overlapping")).willReturn(aResponse().withFixedDelay(200)));

        String property = "org.asynchttpclient.maxConnectionsPerHost";
        String previous = System.getProperty(property);
        // a JVM-wide AsyncHttpClient default that is smaller than the connections per broker
        System.setProperty(property, "1");
        AsyncHttpClientConfigHelper.reloadProperties();
        try {
            ClientConfigurationData conf = new ClientConfigurationData();
            conf.setServiceUrl("http://localhost:" + server.port());
            conf.setConnectionsPerBroker(2);

            @Cleanup
            AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000, 5000, 0, conf, false, null);

            CompletableFuture<Response> first = connector.executeRequest(request("/overlapping"));
            CompletableFuture<Response> second = connector.executeRequest(request("/overlapping"));

            assertThat(CompletableFuture.allOf(first, second))
                    .as("both requests, which the connections per broker allow, succeed")
                    .succeedsWithin(10, TimeUnit.SECONDS);
        } finally {
            if (previous == null) {
                System.clearProperty(property);
            } else {
                System.setProperty(property, previous);
            }
            AsyncHttpClientConfigHelper.reloadProperties();
        }
    }

    /**
     * The SASL challenge rounds run over this connector's AsyncHttpClient so that they are made with the
     * TLS, proxy and timeout configuration the admin was built with. Driven against a real server
     * because what matters is the request that reaches the wire: with no shared resources configured there
     * is no name resolver to set, and setting a null one on the request would fail it outright.
     */
    @Test
    public void testChallengeTransportIssuesABodilessGetOverTheConnectorsClient() throws Exception {
        server.stubFor(get(urlEqualTo("/admin/v2/clusters"))
                .willReturn(aResponse().withStatus(401).withHeader("SASL-State", "negotiate")));

        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());

        @Cleanup
        AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000,
                5000, 0, conf, false, null);

        HttpChallengeTransport.Result result = connector.getChallengeTransport()
                .get(URI.create("http://localhost:" + server.port() + "/admin/v2/clusters"),
                        HttpAuthHeaders.of("SASL-Token", "initial"), Duration.ofSeconds(10))
                .get(30, TimeUnit.SECONDS);

        assertEquals(result.statusCode(), 401);
        assertThat(result.responseHeaders().get("SASL-State")).contains("negotiate");
        server.verify(getRequestedFor(urlEqualTo("/admin/v2/clusters"))
                .withHeader("SASL-Token", equalTo("initial"))
                .withHeader("Accept", equalTo("application/json"))
                .withRequestBody(absent()));
    }

    /**
     * The warmup is submitted through {@link AsyncHttpConnector#executeRequest(Request)} rather than straight
     * to the AsyncHttpClient, which is built with {@code setFollowRedirect(false)}. So a {@code 3xx} in front
     * of the broker — an ingress normalising the path, say — is followed here, as it is for the admin request
     * the warmup precedes, instead of reaching the driver as an unexpected status.
     */
    @Test
    public void testChallengeTransportFollowsARedirectInFrontOfTheBroker() throws Exception {
        server.stubFor(get(urlEqualTo("/admin/v2/clusters"))
                .willReturn(aResponse().withStatus(307).withHeader("Location", "/normalised/clusters")));
        server.stubFor(get(urlEqualTo("/normalised/clusters"))
                .willReturn(aResponse().withStatus(401).withHeader("SASL-State", "negotiate")));

        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());

        @Cleanup
        AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000,
                5000, 0, conf, false, null);

        HttpChallengeTransport.Result result = connector.getChallengeTransport()
                .get(URI.create("http://localhost:" + server.port() + "/admin/v2/clusters"),
                        HttpAuthHeaders.of("SASL-Token", "initial"), Duration.ofSeconds(10))
                .get(30, TimeUnit.SECONDS);

        assertEquals(result.statusCode(), 401);
        assertThat(result.responseHeaders().get("SASL-State")).contains("negotiate");
        server.verify(getRequestedFor(urlEqualTo("/normalised/clusters"))
                .withHeader("SASL-Token", equalTo("initial")));
    }

    /**
     * Submitting the warmup through {@code executeRequest} also puts it in the per-host
     * {@code ConcurrencyReducer} queue, which the direct {@code httpClient} call bypassed. The driver bounds
     * the exchange with {@code orTimeout} on the future this returns, and the reducer drops a queued job only
     * when its own future is cancelled, so that expiry has to reach the request: otherwise the caller sees the
     * authentication timeout and the obsolete round is still sent once a permit frees up.
     */
    @Test
    public void testAnExpiredChallengeRoundIsNotSentAfterAPermitFrees() throws Exception {
        server.stubFor(get(urlEqualTo("/slow"))
                .willReturn(aResponse().withStatus(200).withFixedDelay(2000)));
        server.stubFor(get(urlEqualTo("/admin/v2/clusters"))
                .willReturn(aResponse().withStatus(401).withHeader("SASL-State", "negotiate")));

        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("http://localhost:" + server.port());
        conf.setConnectionsPerBroker(1);

        @Cleanup
        AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000,
                5000, 0, conf, false, null);

        // Occupy the single per-host permit.
        CompletableFuture<Response> inFlight = connector.executeRequest(request("/slow"));

        CompletableFuture<HttpChallengeTransport.Result> warmup = connector.getChallengeTransport()
                .get(URI.create("http://localhost:" + server.port() + "/admin/v2/clusters"),
                        HttpAuthHeaders.of("SASL-Token", "initial"), Duration.ofSeconds(10));

        // The driver's budget expires while the round is still queued behind the upload.
        warmup.cancel(false);

        inFlight.get(30, TimeUnit.SECONDS);
        Thread.sleep(500);

        assertEquals(server.findAll(getRequestedFor(urlEqualTo("/admin/v2/clusters"))).size(), 0,
                "the expired challenge round must not be sent once the permit frees up");
    }

    /**
     * Cancelling the future {@code executeRequest} returns used to reach only the first hop, which has already
     * completed by the time a redirect is being followed. A warmup that is redirected to a host whose single
     * permit is busy therefore stayed queued there after the driver's budget expired, and the obsolete round was
     * sent once that permit freed up. The cancellation has to reach the hop that is queued now.
     */
    @Test
    public void testAnExpiredChallengeRoundIsNotSentAfterARedirectHopIsQueued() throws Exception {
        WireMockServer redirectTarget = new WireMockServer(WireMockConfiguration.wireMockConfig().port(0));
        redirectTarget.start();
        try {
            redirectTarget.stubFor(get(urlEqualTo("/slow"))
                    .willReturn(aResponse().withStatus(200).withFixedDelay(2000)));
            redirectTarget.stubFor(get(urlEqualTo("/normalised/clusters"))
                    .willReturn(aResponse().withStatus(401).withHeader("SASL-State", "negotiate")));
            server.stubFor(get(urlEqualTo("/admin/v2/clusters"))
                    .willReturn(aResponse().withStatus(307).withHeader("Location",
                            "http://localhost:" + redirectTarget.port() + "/normalised/clusters")));

            ClientConfigurationData conf = new ClientConfigurationData();
            conf.setServiceUrl("http://localhost:" + server.port());
            conf.setConnectionsPerBroker(1);

            @Cleanup
            AsyncHttpConnector connector = new AsyncHttpConnector(5000, 5000,
                    5000, 0, conf, false, null);

            // Occupy the redirect destination's single per-host permit.
            CompletableFuture<Response> inFlight = connector.executeRequest(new RequestBuilder("GET")
                    .setUrl("http://localhost:" + redirectTarget.port() + "/slow").build());

            CompletableFuture<HttpChallengeTransport.Result> warmup = connector.getChallengeTransport()
                    .get(URI.create("http://localhost:" + server.port() + "/admin/v2/clusters"),
                            HttpAuthHeaders.of("SASL-Token", "initial"), Duration.ofSeconds(10));

            // The first hop is answered with the redirect, and the second one queues behind the slow request.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (server.findAll(getRequestedFor(urlEqualTo("/admin/v2/clusters"))).isEmpty()
                    && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(server.findAll(getRequestedFor(urlEqualTo("/admin/v2/clusters"))).size(), 1);
            Thread.sleep(300);

            // The driver's budget expires while that hop is still queued.
            warmup.cancel(false);

            inFlight.get(30, TimeUnit.SECONDS);
            Thread.sleep(500);

            assertEquals(redirectTarget.findAll(getRequestedFor(urlEqualTo("/normalised/clusters"))).size(), 0,
                    "the expired challenge round must not be sent to the redirect destination once its permit frees");
        } finally {
            redirectTarget.stop();
        }
    }

    @Test
    void testResolveNewTlsFactoryShutdownExecutorOnFailure() throws Exception {
        ClientConfigurationData conf = new ClientConfigurationData();
        conf.setServiceUrl("https://localhost:" + server.port());

        AtomicReference<Thread> executorThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);
        PulsarTlsFactory failingFactory = new PulsarTlsFactory() {
            @Override
            public CompletableFuture<Void> initialize(TlsFactoryInitContext context) {
                context.scheduler().execute(() -> {
                    executorThread.set(Thread.currentThread());
                    latch.countDown();
                });
                try {
                    latch.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return CompletableFuture.failedFuture(new RuntimeException("Simulated TLS factory failure"));
            }

            @Override
            public <T> CompletableFuture<Optional<TlsHandle<T>>> createInstance(
                    TlsPurpose purpose, Class<T> instanceClass) {
                return CompletableFuture.completedFuture(Optional.empty());
            }

            @Override
            public <T> CompletableFuture<Optional<TlsHandle<T>>> createInstance(
                    TlsPurpose purpose, Class<T> instanceClass, Consumer<T> onLoadOrReload) {
                return CompletableFuture.completedFuture(Optional.empty());
            }

            @Override
            public void close() {
            }
        };
        conf.setTlsFactory(failingFactory);

        assertThatThrownBy(() -> new AsyncHttpConnector(conf, 0, false))
                .hasMessageContaining("Simulated TLS factory failure");

        Thread thread = executorThread.get();
        assertThat(thread).isNotNull();
        assertThat(thread.getName()).startsWith("pulsar-admin-tls-factory");
        thread.join(1000);
        assertThat(thread.isAlive())
                .as("Thread %s should be terminated after resolution failure", thread.getName())
                .isFalse();
    }

    private Request request(String path) {
        return new RequestBuilder("GET").setUrl("http://localhost:" + server.port() + path).build();
    }
}
