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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import jakarta.ws.rs.client.AsyncInvoker;
import jakarta.ws.rs.client.Invocation.Builder;
import jakarta.ws.rs.client.InvocationCallback;
import jakarta.ws.rs.client.WebTarget;
import jakarta.ws.rs.core.MediaType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException.GettingAuthenticationDataException;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.auth.oauth2.AuthenticationOAuth2;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats.CursorStats;
import org.mockito.ArgumentMatchers;
import org.testng.annotations.Test;

/**
 * PIP-478: the admin's v4 authentication composition must not run on the thread that issued the admin
 * call.
 *
 * <p>{@code HttpClient} (the lookup path) has off-loaded the identical composition since the core
 * migration, naming the self-deadlock it avoids; {@code BaseResource} was the one place left where a
 * blocking {@code getAuthData()} — an OAuth2 or Athenz shim refreshing its credential over synchronous
 * HTTP — ran wherever the caller happened to be, which for a broker calling its own admin client is a
 * request-handling thread.
 */
public class AdminAuthOffloadTest {

    /**
     * A v4 plugin whose credential call records the thread it ran on, standing in for one that blocks
     * there.
     */
    private static class ThreadRecordingAuthentication implements Authentication {

        final AtomicReference<Thread> getAuthDataThread = new AtomicReference<>();

        @Override
        public String getAuthMethodName() {
            return "thread-recording";
        }

        @Override
        @Deprecated
        public AuthenticationDataProvider getAuthData() {
            getAuthDataThread.set(Thread.currentThread());
            return new AuthenticationDataProvider() {
                @Override
                public boolean hasDataForHttp() {
                    return true;
                }

                @Override
                public Set<Map.Entry<String, String>> getHttpHeaders() {
                    return Set.of(Map.entry("X-Test", "value"));
                }
            };
        }

        @Override
        @Deprecated
        public void configure(Map<String, String> authParams) {
        }

        @Override
        public void start() throws PulsarClientException {
        }

        @Override
        public void close() {
        }
    }

    /**
     * A v4 plugin of the multi-round shape: it completes the authentication stage from a thread of its own,
     * the way a challenge-response plugin completes it from its HTTP callback thread, and records where the
     * second hook — {@code newRequestHeader} — then ran.
     */
    private static class AsyncStageAuthentication extends ThreadRecordingAuthentication {

        private final CompletableFuture<CompletableFuture<Map<String, String>>> stage = new CompletableFuture<>();
        private final AtomicReference<Thread> newRequestHeaderThread = new AtomicReference<>();

        @Override
        public void authenticationStage(String requestUrl, AuthenticationDataProvider authData,
                                        Map<String, String> previousResHeaders,
                                        CompletableFuture<Map<String, String>> authFuture) {
            // Hand the stage back to the test rather than completing it here, so the continuation is
            // registered before the completion happens. Completing it from a thread started here would race:
            // an already-completed stage runs a plain continuation on the *registering* thread, which is the
            // blocking executor, and the assertion below would then hold whether or not the hop exists.
            stage.complete(authFuture);
        }

        @Override
        public Set<Map.Entry<String, String>> newRequestHeader(String hostName,
                                                               AuthenticationDataProvider authData,
                                                               Map<String, String> previousResHeaders) {
            newRequestHeaderThread.set(Thread.currentThread());
            return Set.of(Map.entry("X-Test", "value"));
        }
    }

    /** The minimal concrete resource needed to reach the protected header composition. */
    private static class TestResource extends BaseResource {
        TestResource(Authentication auth) {
            super(auth, 30_000L);
        }

        CompletableFuture<Map<String, String>> headers(URI uri) {
            return computeAuthHeaders(uri);
        }
    }

    @Test
    public void v4CredentialResolutionRunsOffTheCallerThread() throws Exception {
        ThreadRecordingAuthentication auth = new ThreadRecordingAuthentication();
        TestResource resource = new TestResource(auth);

        Map<String, String> headers = resource.headers(URI.create("http://broker.example:8080/admin/v2/clusters"))
                .get(30, TimeUnit.SECONDS);

        // The composition still produces the plugin's headers verbatim — off-loading must not change what
        // a third-party v4 plugin contributes.
        assertThat(headers).containsExactly(Map.entry("X-Test", "value"));
        assertThat(auth.getAuthDataThread.get())
                .as("the v4 credential must be resolved off the thread that issued the admin call")
                .isNotNull()
                .isNotSameAs(Thread.currentThread());
    }

    @Test
    public void aPluginContributingNoHttpDataStillYieldsNoHeaders() throws Exception {
        Authentication auth = new ThreadRecordingAuthentication() {
            @Override
            public AuthenticationDataProvider getAuthData() {
                return new AuthenticationDataProvider() {
                    @Override
                    public boolean hasDataForHttp() {
                        return false;
                    }
                };
            }
        };

        Map<String, String> headers = new TestResource(auth)
                .headers(URI.create("http://broker.example:8080/admin/v2/clusters")).get(30, TimeUnit.SECONDS);

        assertThat(headers).isNull();
    }

    /**
     * The composition belongs on the pool of the admin that owns the plugin, not on the framework's
     * process-wide fallback: a stalled identity provider reached by one admin must not occupy the threads
     * every other client in the JVM shares. Built through a real {@link PulsarAdminImpl} so what is pinned
     * is that the admin actually lends its pool to the resources it constructs, not merely that
     * {@link BaseResource} would use one if given it.
     */
    @Test
    public void theV4CompositionRunsOnTheOwningAdminsOwnPool() throws Exception {
        ThreadRecordingAuthentication auth = new ThreadRecordingAuthentication();
        try (PulsarAdmin admin = PulsarAdmin.builder()
                .serviceHttpUrl("http://broker.example:8080")
                .authentication(auth)
                .build()) {
            // Same package, so the protected composition is reachable on the admin's own resource. No request
            // is issued: computeAuthHeaders is the pre-request stage.
            BaseResource resource = (BaseResource) admin.clusters();
            resource.computeAuthHeaders(URI.create("http://broker.example:8080/admin/v2/clusters"))
                    .get(30, TimeUnit.SECONDS);

            assertThat(auth.getAuthDataThread.get()).isNotNull();
            assertThat(auth.getAuthDataThread.get().getName())
                    .as("the v4 credential must resolve on the admin's own bounded pool")
                    .startsWith("pulsar-admin-auth-blocking");
        }
    }

    /**
     * Lending is opt-in per construction site, so a resource added to {@link PulsarAdminImpl} later without
     * the wrapper would compile, run, and silently fall back to the shared pool — the fix undone with no
     * symptom. Walking the admin's own accessors is what turns that into a test failure; pinning one
     * resource would not, since the twenty-fourth is the one that would be missed.
     */
    @Test
    public void everyResourceTheAdminExposesIsLentThePool() throws Exception {
        try (PulsarAdmin admin = PulsarAdmin.builder().serviceHttpUrl("http://broker.example:8080").build()) {
            Executor pool = ((PulsarAdminImpl) admin).blockingAuthExecutorForTest();
            List<String> notLent = new ArrayList<>();
            int checked = 0;

            for (Method accessor : PulsarAdmin.class.getMethods()) {
                if (accessor.getParameterCount() != 0 || Modifier.isStatic(accessor.getModifiers())
                        || accessor.getReturnType() == void.class) {
                    continue;
                }
                if (accessor.invoke(admin) instanceof BaseResource resource) {
                    checked++;
                    if (resource.blockingAuthExecutorForTest() != pool) {
                        notLent.add(accessor.getName());
                    }
                }
            }
            // The one resource accessor that takes an argument, so the loop above cannot reach it.
            checked++;
            if (((BaseResource) admin.topicPolicies(true)).blockingAuthExecutorForTest() != pool) {
                notLent.add("topicPolicies(true)");
            }

            assertThat(notLent).as("admin resources left on the shared pool").isEmpty();
            assertThat(checked)
                    .as("the walk must actually reach the admin's resources, not silently filter them all out")
                    .isGreaterThanOrEqualTo(20);
        }
    }

    /**
     * {@code newRequestHeader} is the second synchronous v4 hook. A plugin that completes the stage
     * asynchronously completes it from a thread of its own — its HTTP callback thread — and a plain
     * continuation would run the hook there, so off-loading the credential resolution alone would leave half
     * the composition where PIP-478 says it must not be.
     */
    @Test
    public void theNewRequestHeaderHookIsOffLoadedToo() throws Exception {
        AsyncStageAuthentication auth = new AsyncStageAuthentication();
        ExecutorService lentPool = Executors.newSingleThreadExecutor(
                runnable -> new Thread(runnable, "lent-auth-pool"));
        try {
            TestResource resource = new TestResource(auth);
            resource.setBlockingAuthExecutor(lentPool);

            CompletableFuture<Map<String, String>> composed =
                    resource.headers(URI.create("http://broker.example:8080/admin/v2/clusters"));

            // The plugin's own thread completes the stage, standing in for its HTTP callback thread.
            CompletableFuture<Map<String, String>> stage = auth.stage.get(30, TimeUnit.SECONDS);
            Thread completer = new Thread(() -> stage.complete(Map.of()), "stage-completer");
            completer.start();
            completer.join();

            assertThat(composed.get(30, TimeUnit.SECONDS)).containsExactly(Map.entry("X-Test", "value"));
            assertThat(auth.newRequestHeaderThread.get())
                    .as("the second v4 hook must not run on the thread the plugin completed the stage from")
                    .isNotNull()
                    .isNotSameAs(completer);
            assertThat(auth.newRequestHeaderThread.get().getName()).isEqualTo("lent-auth-pool");
        } finally {
            lentPool.shutdownNow();
        }
    }

    @Test
    public void subscriptionCursorStatsReturnsBeforeAuthenticationCompletes() throws Exception {
        AsyncStageAuthentication auth = new AsyncStageAuthentication();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try (PulsarAdmin admin = PulsarAdmin.builder()
                .serviceHttpUrl("http://broker.example:8080")
                .authentication(auth)
                .build()) {
            var call = caller.submit(() -> admin.topics().getSubscriptionCursorInternalStatsAsync(
                    "persistent://tenant/ns/physical-topic", "sub"));
            CompletableFuture<Map<String, String>> stage = auth.stage.get(10, TimeUnit.SECONDS);
            try {
                var request = call.get(5, TimeUnit.SECONDS);
                assertThat(request).isNotDone();

                stage.completeExceptionally(new PulsarClientException("Authentication failed"));
                assertThatThrownBy(() -> request.get(5, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(GettingAuthenticationDataException.class);
            } finally {
                stage.cancel(false);
            }
        } finally {
            caller.shutdownNow();
        }
    }

    @Test
    public void customOAuth2CredentialOverrideRunsWithoutHoldingPluginMonitor() throws Exception {
        List<Boolean> monitorHeld = new ArrayList<>();
        AuthenticationDataProvider authData = mock(AuthenticationDataProvider.class);
        try (var auth = new AuthenticationOAuth2() {
            @Override
            public AuthenticationDataProvider getAuthData(String brokerHostName) {
                monitorHeld.add(Thread.holdsLock(this));
                return authData;
            }
        }) {
            TestResource resource = new TestResource(auth);
            resource.setBlockingAuthExecutor(Runnable::run);
            WebTarget target = mock(WebTarget.class);
            when(target.getUri()).thenReturn(URI.create("http://broker.example:8080/admin/v2"));
            Builder builder = mock(Builder.class);
            when(target.request(MediaType.APPLICATION_JSON)).thenReturn(builder);

            assertThat(resource.requestAsync(target).get(5, TimeUnit.SECONDS)).isSameAs(builder);
            assertThat(resource.requestAsync(target, new CompletableFuture<>()).get(5, TimeUnit.SECONDS))
                    .isSameAs(builder);
            assertThat(monitorHeld).containsExactly(false, false);
        }
    }

    @Test
    public void subscriptionCursorStatsCancellationSkipsQueuedAuthHooks() throws Exception {
        var queued = new ArrayDeque<Runnable>();
        var auth = new AsyncStageAuthentication();
        WebTarget target = mock(WebTarget.class, RETURNS_SELF);
        when(target.getUri()).thenReturn(URI.create("http://broker.example:8080/admin/v2"));
        var topics = new TopicsImpl(target, auth, 30_000L);
        topics.setBlockingAuthExecutor(queued::add);
        String topic = "persistent://tenant/ns/physical-topic";
        var first = topics.getLocalSubscriptionCursorInternalStatsAsync(topic, "sub", false);
        var second = topics.getLocalSubscriptionCursorInternalStatsAsync(topic, "sub", false);

        assertThat(queued).hasSize(2);
        assertThat(first.cancel(false)).isTrue();
        queued.remove().run();
        assertThat(auth.getAuthDataThread.get()).isNull();

        queued.remove().run();
        auth.stage.get(5, TimeUnit.SECONDS).complete(Map.of());
        assertThat(queued).hasSize(1);
        assertThat(second.cancel(false)).isTrue();
        queued.remove().run();
        assertThat(auth.newRequestHeaderThread.get()).isNull();
    }

    @Test
    public void cancellingPartitionRequestWhileGetStartsCancelsJerseyInvocation() {
        var builderReady = new CompletableFuture<Builder>();
        var topics = spy(new TopicsImpl(mock(WebTarget.class, RETURNS_SELF), null, 30_000L));
        doReturn(builderReady).when(topics).requestAsync(any(WebTarget.class), any());
        var request = topics.getLocalSubscriptionCursorInternalStatsAsync(
                "persistent://tenant/ns/physical-topic-partition-0", "sub", false);

        var builder = mock(Builder.class);
        var invoker = mock(AsyncInvoker.class);
        var invocation = new CompletableFuture<CursorStats>();
        when(builder.async()).thenReturn(invoker);
        when(invoker.get(ArgumentMatchers.<InvocationCallback<CursorStats>>any())).thenAnswer(ignored -> {
            request.cancel(false);
            return invocation;
        });

        builderReady.complete(builder);
        assertThat(invocation).isCancelled();
    }
}
