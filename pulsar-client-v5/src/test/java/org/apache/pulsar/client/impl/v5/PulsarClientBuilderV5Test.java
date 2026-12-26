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
package org.apache.pulsar.client.impl.v5;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import javax.net.ssl.SSLContext;
import org.apache.pulsar.client.api.AuthenticationDataProvider;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.PulsarClientBuilder;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.auth.Authentication;
import org.apache.pulsar.client.api.v5.config.BackoffPolicy;
import org.apache.pulsar.client.api.v5.config.ConnectionPolicy;
import org.apache.pulsar.client.api.v5.config.MemorySize;
import org.apache.pulsar.client.impl.auth.v5.LegacyV4AuthenticationAdapter;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.tls.PulsarTlsFactory;
import org.apache.pulsar.tls.TlsFactoryInitContext;
import org.apache.pulsar.tls.TlsHandle;
import org.apache.pulsar.tls.TlsPolicy;
import org.apache.pulsar.tls.TlsPurpose;
import org.testng.annotations.Test;

/**
 * Service-URL validation on the V5 client builder. The v5 client only speaks the
 * broker binary protocol, so {@code pulsar://} / {@code pulsar+ssl://} are the
 * only valid schemes — anything else (especially the admin/web service URL) gets
 * rejected at configure-time with a message that points to the right URL.
 */
public class PulsarClientBuilderV5Test {

    @Test
    public void testAcceptsPulsarScheme() {
        // Must not throw — these are the valid forms.
        PulsarClient.builder().serviceUrl("pulsar://localhost:6650");
        PulsarClient.builder().serviceUrl("pulsar+ssl://localhost:6651");
        PulsarClient.builder().serviceUrl("pulsar://h1:6650,h2:6650,h3:6650");
    }

    @Test
    public void testRejectsHttpWithGuidance() {
        IllegalArgumentException e = assertThrowsIAE(() ->
                PulsarClient.builder().serviceUrl("http://localhost:8080"));
        assertTrue(e.getMessage().contains("pulsar://"),
                "error must point at the correct scheme: " + e.getMessage());
        assertTrue(e.getMessage().toLowerCase().contains("admin")
                        || e.getMessage().toLowerCase().contains("web"),
                "error must call out the http→admin-URL confusion: " + e.getMessage());
        assertTrue(e.getMessage().contains("6650"),
                "error must hint at the broker port: " + e.getMessage());
    }

    @Test
    public void testRejectsHttpsWithGuidance() {
        IllegalArgumentException e = assertThrowsIAE(() ->
                PulsarClient.builder().serviceUrl("https://localhost:8443"));
        assertTrue(e.getMessage().contains("pulsar+ssl://"),
                "error must mention the TLS broker scheme: " + e.getMessage());
    }

    @Test
    public void testRejectsUnknownScheme() {
        IllegalArgumentException e = assertThrowsIAE(() ->
                PulsarClient.builder().serviceUrl("ws://localhost:6650"));
        assertTrue(e.getMessage().contains("pulsar://"),
                "error must point at the correct scheme: " + e.getMessage());
    }

    @Test
    public void testRejectsNullAndBlank() {
        assertThrows(IllegalArgumentException.class,
                () -> PulsarClient.builder().serviceUrl(null));
        assertThrows(IllegalArgumentException.class,
                () -> PulsarClient.builder().serviceUrl(""));
        assertThrows(IllegalArgumentException.class,
                () -> PulsarClient.builder().serviceUrl("   "));
    }

    @Test
    public void testProxyServiceUrlIsValidatedToo() {
        PulsarClientBuilder builder = PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650");

        ConnectionPolicy badProxy = ConnectionPolicy.builder()
                .proxy("http://proxy:8080", null)
                .build();

        IllegalArgumentException e = assertThrowsIAE(() -> builder.connectionPolicy(badProxy));
        assertTrue(e.getMessage().contains("proxyServiceUrl"),
                "error must name the offending field: " + e.getMessage());
    }

    @Test
    public void testMaxMessageUncompressedSize() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        assertNull(builder.getConfForTesting().getMaxMessageUncompressedSize(), "not set by default");
        builder.maxMessageUncompressedSize(MemorySize.ofMegabytes(10));
        assertEquals(builder.getConfForTesting().getMaxMessageUncompressedSize().longValue(), 10L * 1024 * 1024);
        builder.maxMessageUncompressedSize(MemorySize.ofBytes(0));
        assertEquals(builder.getConfForTesting().getMaxMessageUncompressedSize().longValue(), 0L,
                "0 disables the limit");
    }

    /**
     * {@code ConnectionPolicy.connectionBackoff} is documented as the reconnection strategy, but the
     * builder used to ignore it and leave the v4 defaults (100 ms / 60 s) in place.
     */
    @Test
    public void connectionBackoffInitialAndMaxAreApplied() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.connectionPolicy(ConnectionPolicy.builder()
                .connectionBackoff(BackoffPolicy.exponential(Duration.ofSeconds(5), Duration.ofSeconds(30)))
                .build());

        ClientConfigurationData conf = builder.getConfForTesting();
        assertEquals(conf.getInitialBackoffIntervalNanos(), Duration.ofSeconds(5).toNanos(),
                "initial reconnection backoff must come from BackoffPolicy");
        assertEquals(conf.getMaxBackoffIntervalNanos(), Duration.ofSeconds(30).toNanos(),
                "max reconnection backoff must come from BackoffPolicy");
    }

    @Test
    public void connectionPolicyRejectsInvalidConnectionTimeout() {
        for (Duration invalid : new Duration[]{
                Duration.ofMillis(-1),
                Duration.ofDays(30),
                Duration.ofDays(50),
                Duration.ofMillis(Integer.MAX_VALUE + 1L)}) {
            IllegalArgumentException e = assertThrowsIAE(() ->
                    ConnectionPolicy.builder().connectionTimeout(invalid).build());
            assertTrue(e.getMessage().contains("connectionTimeout"),
                    "error must name the offending field: " + e.getMessage());
        }

        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.connectionPolicy(ConnectionPolicy.builder()
                .connectionTimeout(Duration.ofMillis(Integer.MAX_VALUE))
                .build());
        assertThat(builder.getConfForTesting().getConnectionTimeoutMs()).isEqualTo(Integer.MAX_VALUE);

        builder.connectionPolicy(ConnectionPolicy.builder()
                .connectionTimeout(Duration.ofNanos(500_000))
                .build());
        assertThat(builder.getConfForTesting().getConnectionTimeoutMs()).isEqualTo(1);

        builder.connectionPolicy(ConnectionPolicy.builder()
                .connectionTimeout(Duration.ZERO)
                .build());
        assertThat(builder.getConfForTesting().getConnectionTimeoutMs()).isZero();
    }

    @Test
    public void connectionBackoffRejectsNonPositiveInitialInterval() {
        for (Duration invalid : new Duration[]{
                Duration.ZERO,
                Duration.ofMillis(-1),
                Duration.ofNanos(-1)}) {
            IllegalArgumentException e = assertThrowsIAE(() ->
                    BackoffPolicy.exponential(invalid, Duration.ofSeconds(1)));
            assertTrue(e.getMessage().contains("initialInterval"),
                    "error must name the offending field: " + e.getMessage());
            assertThrowsIAE(() -> BackoffPolicy.fixed(invalid, Duration.ofSeconds(1)));
            assertThrowsIAE(() -> BackoffPolicy.builder()
                    .initialInterval(invalid)
                    .maxInterval(Duration.ofSeconds(1))
                    .build());
        }
    }

    @Test
    public void connectionBackoffRoundsPositiveSubMillisecondInitialIntervalUpToOneMillisecond() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.connectionPolicy(ConnectionPolicy.builder()
                .connectionBackoff(BackoffPolicy.exponential(Duration.ofNanos(500_000), Duration.ofSeconds(1)))
                .build());
        assertThat(builder.getConfForTesting().getInitialBackoffIntervalNanos())
                .isEqualTo(Duration.ofMillis(1).toNanos());

        Duration oneAndAHalfMilliseconds = Duration.ofMillis(1).plusNanos(500_000);
        builder.connectionPolicy(ConnectionPolicy.builder()
                .connectionBackoff(BackoffPolicy.exponential(oneAndAHalfMilliseconds, Duration.ofSeconds(1)))
                .build());
        assertThat(builder.getConfForTesting().getInitialBackoffIntervalNanos())
                .isEqualTo(oneAndAHalfMilliseconds.toNanos());
    }

    @Test
    public void connectionBackoffRejectsMultiplierAndJitterTheClientCannotApply() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        ConnectionPolicy fixed = ConnectionPolicy.builder()
                .connectionBackoff(BackoffPolicy.fixed(Duration.ofSeconds(5), Duration.ofSeconds(5)))
                .build();
        ConnectionPolicy customJitter = ConnectionPolicy.builder()
                .connectionBackoff(BackoffPolicy.builder()
                        .initialInterval(Duration.ofSeconds(5))
                        .maxInterval(Duration.ofSeconds(30))
                        .jitterPercent(0)
                        .build())
                .build();

        IllegalArgumentException fixedError = assertThrowsIAE(() -> builder.connectionPolicy(fixed));
        assertTrue(fixedError.getMessage().contains("multiplier"),
                "error must say the multiplier cannot be applied: " + fixedError.getMessage());
        IllegalArgumentException jitterError = assertThrowsIAE(() -> builder.connectionPolicy(customJitter));
        assertTrue(jitterError.getMessage().contains("jitter"),
                "error must say the jitter cannot be applied: " + jitterError.getMessage());
    }

    /**
     * PIP-478 stage 3b: on the v5-builder TLS path a bad {@link TlsPolicy} (here a non-existent trust
     * cert file) fails the client build fast — at {@code build()} time, before any connection is
     * attempted — with an actionable error, rather than surfacing later as an opaque handshake failure.
     */
    @Test
    public void testTlsPolicyBadPathFailsClientBuild() {
        String badPath = "/nonexistent/pip478/ca-does-not-exist.pem";
        PulsarClientException e = null;
        try {
            PulsarClient.builder()
                    .serviceUrl("pulsar+ssl://localhost:6651")
                    .tlsPolicy(TlsPolicy.pem(badPath, null, null))
                    .build();
            fail("expected the client build to fail fast on the bad TLS policy");
        } catch (PulsarClientException ex) {
            e = ex;
        }
        assertNotNull(e, "a bad TLS policy must fail the client build");
        assertTrue(allMessages(e).toLowerCase().contains("tls"),
                "the failure must be actionable and mention TLS: " + allMessages(e));
    }

    /**
     * PIP-478 stage 3c: a bridged third-party v4 plugin (not a built-in TLS class) that reports
     * {@code hasDataForTls()} with file-based cert/key must have that material folded into
     * {@link TlsPurpose#CLIENT_DEFAULT} at build time. Proven here by pointing the plugin at a non-existent
     * cert file: the fold makes the client build fail fast on the missing file; without the fold the
     * system-default CLIENT_DEFAULT policy would build cleanly.
     */
    @Test
    public void genericV4TlsFilePluginMaterialIsFoldedIntoClientDefault() {
        AuthenticationDataProvider data = new AuthenticationDataProvider() {
            @Override
            public boolean hasDataForTls() {
                return true;
            }

            @Override
            public String getTlsCertificateFilePath() {
                return "/nonexistent/pip478/generic-cert.pem";
            }

            @Override
            public String getTlsPrivateKeyFilePath() {
                return "/nonexistent/pip478/generic-key.pem";
            }
        };
        Authentication v5 = LegacyV4AuthenticationAdapter.wrap(new GenericTlsV4Auth("custom-tls", data));

        PulsarClientException e = null;
        try {
            PulsarClient.builder()
                    .serviceUrl("pulsar+ssl://localhost:6651")
                    .authentication(v5)
                    .tlsPolicy(TlsPolicy.pem(null, null, null))
                    .build();
            fail("expected the client build to fail fast on the folded generic TLS material");
        } catch (PulsarClientException ex) {
            e = ex;
        }
        assertNotNull(e, "the folded generic cert path must fail the client build");
        assertTrue(allMessages(e).toLowerCase().contains("tls"),
                "the failure must be actionable and mention TLS: " + allMessages(e));
    }

    /**
     * PIP-478 stage 3c: a generic v4 plugin exposing only in-memory TLS material cannot be represented in a
     * file-path {@link TlsPolicy}; it is logged rather than folded, and the client build still succeeds
     * (the material simply is not applied on this path).
     */
    @Test
    public void genericV4InMemoryOnlyTlsMaterialDoesNotFailBuild() throws Exception {
        AuthenticationDataProvider inMemoryOnly = new AuthenticationDataProvider() {
            @Override
            public boolean hasDataForTls() {
                return true;
            }
            // No file paths and no keystore params — only (notional) in-memory material.
        };
        Authentication v5 = LegacyV4AuthenticationAdapter.wrap(new GenericTlsV4Auth("custom-tls", inMemoryOnly));

        try (PulsarClient client = PulsarClient.builder()
                .serviceUrl("pulsar+ssl://localhost:6651")
                .authentication(v5)
                .tlsPolicy(TlsPolicy.pem(null, null, null))
                .build()) {
            assertNotNull(client, "an in-memory-only generic TLS plugin must not fail the client build");
        }
    }

    @Test
    public void testTlsPolicyFieldsPropagate() {
        // Build a fully-populated TlsPolicy and confirm the policy — every field intact — lands on the
        // underlying v4 ClientConfigurationData. Used to be a stub that only set useTls=true; under
        // PIP-478 the policy rides conf.tlsPolicyMap under TlsPurpose.CLIENT_DEFAULT (consumed by the
        // client TLS factory) instead of the legacy per-field TLS settings.
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        TlsPolicy policy = TlsPolicy.builder()
                .trustCertsFilePath("/path/to/ca.pem")
                .keyFilePath("/path/to/client.key")
                .certificateFilePath("/path/to/client.cert")
                .allowInsecureConnection(true)
                .enableHostnameVerification(false)
                .build();

        builder.tlsPolicy(policy);

        ClientConfigurationData conf = builder.getConfForTesting();
        assertTrue(conf.isUseTls());
        TlsPolicy applied = conf.getTlsPolicyMap().get(TlsPurpose.CLIENT_DEFAULT);
        assertNotNull(applied, "the policy must land on the conf under CLIENT_DEFAULT");
        assertEquals(applied.trustCertsFilePath(), "/path/to/ca.pem");
        assertEquals(applied.keyFilePath(), "/path/to/client.key");
        assertEquals(applied.certificateFilePath(), "/path/to/client.cert");
        assertTrue(applied.allowInsecureConnection());
        assertFalse(applied.enableHostnameVerification());
    }

    /**
     * PIP-478: "{@code tlsFactory(PulsarTlsFactory)} likewise supplies material for all purposes without
     * enabling transport TLS." Adopting a factory used to set {@code useTls}, so a client that adopted one
     * to serve {@code CLIENT_OAUTH2} — an HTTPS identity provider behind a private CA — attempted a TLS
     * handshake against its plaintext {@code pulsar://} broker port and could not connect. The factory must
     * still be recorded: {@code PulsarClientImpl.needsClientTlsFactory()} composes it on its own arm.
     */
    @Test
    public void testTlsFactoryDoesNotEnableTransportTls() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        PulsarTlsFactory factory = new NoOpTlsFactory();

        builder.serviceUrl("pulsar://localhost:6650").tlsFactory(factory);

        ClientConfigurationData conf = builder.getConfForTesting();
        assertFalse(conf.isUseTls(), "adopting a factory must not switch the broker transport to TLS");
        assertEquals(conf.getTlsFactory(), factory, "the adopted factory must still reach the conf");
    }

    /** The transport is still enabled the normal way — by the service URL scheme. */
    @Test
    public void testTlsFactoryLeavesAnSslUrlEnabled() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();

        builder.serviceUrl("pulsar+ssl://localhost:6651").tlsFactory(new NoOpTlsFactory());

        assertTrue(builder.getConfForTesting().isUseTls(), "pulsar+ssl:// still selects TLS");
    }

    /**
     * PIP-478: two clients built from one v5 builder must not share a TLS factory.
     *
     * <p>{@code PulsarClientImpl} stores the factory it composes back onto the {@code
     * ClientConfigurationData} it was given, so while {@code build()} handed over the builder's own
     * instance a second build adopted and re-initialized the first client's live factory, and closing
     * either client closed TLS for the other — the survivor still reporting itself open while every
     * connect and reconnect failed with "closed". This is the builder where it matters most: {@code
     * tlsFactory(...)} and {@code tlsPolicy(...)} exist only here, so it is the only path that reaches
     * the adopted-factory arm deliberately, and the one that turns on the fail-fast probe whose failure
     * handler closes the factory. Nothing in {@link PulsarClientBuilder} makes {@code build()}
     * single-use.
     */
    @Test
    public void twoClientsFromOneBuilderDoNotShareATlsFactory() throws Exception {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.serviceUrl("pulsar+ssl://localhost:6651")
                .tlsPolicy(TlsPolicy.builder().allowInsecureConnection(true).build());

        PulsarClient first = builder.build();
        PulsarClient second = builder.build();
        try {
            PulsarTlsFactory firstFactory =
                    ((PulsarClientV5) first).v4Client().getConfiguration().getTlsFactory();
            PulsarTlsFactory secondFactory =
                    ((PulsarClientV5) second).v4Client().getConfiguration().getTlsFactory();
            assertNotNull(firstFactory);
            assertNotSame(secondFactory, firstFactory, "each client must compose its own factory");

            first.close();

            assertTrue(secondFactory.createInstance(TlsPurpose.CLIENT_DEFAULT, SSLContext.class)
                            .get().isPresent(),
                    "closing the first client must leave the second client's TLS working");
        } finally {
            second.close();
        }
    }

    /**
     * PIP-478: an adopted {@link PulsarTlsFactory} instance belongs to one client.
     *
     * <p>Copying the configuration gives each client its own <em>composed</em> factory, but an adopted one is
     * the caller's instance and the copy carries the same reference. A second client would have the framework
     * {@code initialize()} it twice and {@code close()} it twice — the SPI says exactly once and at most once
     * — and would leave whichever client is closed second serving TLS from a closed factory while still
     * reporting itself open. So {@code build()} says so at the point where the mistake is cheap to fix, and a
     * fresh instance re-arms the builder.
     */
    @Test
    public void anAdoptedTlsFactoryIsHandedToOneClientOnly() throws Exception {
        AdoptableTlsFactory adopted = new AdoptableTlsFactory();
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.serviceUrl("pulsar+ssl://localhost:6651").tlsFactory(adopted);

        PulsarClient first = builder.build();
        try {
            assertThatThrownBy(builder::build)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("already been adopted")
                    .hasMessageContaining("fresh instance");
            assertThat(adopted.initialized).as("and the rejected build must not re-initialize it").hasValue(1);
        } finally {
            first.close();
        }
        assertThat(adopted.closed).as("the client that adopted it closes it").hasValue(1);

        AdoptableTlsFactory rearmed = new AdoptableTlsFactory();
        builder.tlsFactory(rearmed);
        builder.build().close();
        assertThat(rearmed.closed).as("a fresh instance re-arms the builder").hasValue(1);
    }

    /**
     * PIP-478: the two sides of what "handed over" means.
     *
     * <p>A build that fails <em>before</em> the construction — the missing {@code serviceUrl} below — has not
     * touched the factory, so the builder must still accept it. A build that fails <em>after</em>
     * {@code setupClientTlsFactory()} has initialized it, and the failure path closed it (the probe's own
     * handler, or {@code shutdown()} for anything later), so the builder must refuse it: the alternative is
     * handing the next client a closed factory instead of telling the caller.
     */
    @Test
    public void aBuildThatReachedTheFactorySpendsItAndOneThatDidNotDoesNot() throws Exception {
        AdoptableTlsFactory adopted = new AdoptableTlsFactory();
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.tlsFactory(adopted);

        assertThatThrownBy(builder::build)
                .as("no serviceUrl: rejected before the construction that adopts")
                .isInstanceOf(PulsarClientException.class);
        assertThat(adopted.initialized).as("so nothing consumed the factory").hasValue(0);

        // Now let the build reach the factory and fail there: it refuses to serve CLIENT_DEFAULT, which is
        // what the v5-builder path probes for.
        adopted.failClientDefault = true;
        builder.serviceUrl("pulsar+ssl://localhost:6651");
        assertThatThrownBy(builder::build).as("the build must fail at the factory for this to be the case")
                .isNotNull();
        assertThat(adopted.initialized).as("but this time it was initialized").hasValue(1);
        assertThat(adopted.closed).as("and closed on the way out").hasValue(1);

        adopted.failClientDefault = false;
        assertThatThrownBy(builder::build)
                .as("so the instance is spent, even though no client exists")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("already been adopted");
    }

    /**
     * PIP-478: the adoption guard must be atomic, not check-then-act.
     *
     * <p>The guard used to {@code contains()} on the way in and {@code add()} in the {@code finally}, so the
     * window between them spanned the whole build. Concurrent {@code build()} calls carrying one factory all
     * found the set empty, all proceeded, and all adopted — {@code initialize()} several times and
     * {@code close()} several times, against an SPI that says exactly once and at most once, leaving whoever
     * closed last on a closed factory while still reporting itself open. Synchronizing the set does not fix
     * it: that makes each operation atomic, not the pair.
     *
     * <p>Asserting {@code initialized <= 1} cannot false-fail — claiming with {@code add()} lets exactly one
     * caller through, so a green run is never luck. It can only under-detect, which is the right direction
     * for a concurrency test: it fails on the old code when the interleaving happens and never fails on the
     * new code.
     */
    @Test
    public void anAdoptedFactoryIsClaimedByOneBuildEvenUnderConcurrentBuilds() throws Exception {
        int threads = 8;
        AdoptableTlsFactory adopted = new AdoptableTlsFactory();
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.tlsFactory(adopted);
        builder.serviceUrl("pulsar+ssl://localhost:6651");

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<PulsarClient>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return builder.build();
                }));
            }
            start.countDown();
            List<PulsarClient> built = new ArrayList<>();
            List<Throwable> rejected = new ArrayList<>();
            for (Future<PulsarClient> f : futures) {
                try {
                    built.add(f.get());
                } catch (ExecutionException e) {
                    rejected.add(e.getCause());
                }
            }
            try {
                // Exactly one, not "at most one": a losing thread must be REJECTED, not silently given
                // nothing, and the winner must actually build. Asserting <= 1 would pass on a run where
                // every thread failed for some unrelated reason, which is how a concurrency test quietly
                // stops testing anything.
                assertThat(built).as("exactly one build may walk away owning the factory").hasSize(1);
                assertThat(adopted.initialized)
                        .as("and it is initialized exactly once, however many builds raced for it")
                        .hasValue(1);
                assertThat(rejected)
                        .as("every other build must be rejected by the guard, not fail some other way")
                        .hasSize(threads - 1)
                        .allSatisfy(t -> assertThat(t).isInstanceOf(IllegalStateException.class)
                                .hasMessageContaining("tlsFactory"));
            } finally {
                for (PulsarClient c : built) {
                    c.close();
                }
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * PIP-478: cleaning up after a failed {@code initialize()} must not lose the reason the build failed.
     *
     * <p>{@code closeQuietly} attaches a close failure to the error being propagated, which breaks when one
     * exception object reaches it as <em>both</em> — as it does here, where the factory latches a single
     * "why I am unusable" failure and hands it back from {@code initialize()} and again from
     * {@code close()}, and nothing on the way wraps it. {@code addSuppressed} rejects self-suppression, so
     * the resulting {@code IllegalArgumentException("Self-suppression not permitted")} escapes the cleanup
     * and replaces the real failure: the caller is told about an exception it did not cause and cannot act
     * on.
     *
     * <p>Pinned on that arrival condition rather than on any particular call, deliberately: whether a given
     * path preserves the factory's own instance or wraps it is incidental and has already changed once.
     */
    @Test
    public void aFactoryThatFailsInitializeAndCloseWithOneExceptionKeepsTheRealFailure() throws Exception {
        AdoptableTlsFactory adopted = new AdoptableTlsFactory();
        adopted.failInitialize = true;
        // The same instance out of initialize() and out of close() — one latched failure, as a factory that
        // records why it is unusable and refuses every call with it would have.
        adopted.latchedFailure = new IllegalStateException("HSM unavailable");
        adopted.rethrowLatchedFailureOnClose = true;
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.tlsFactory(adopted);
        builder.serviceUrl("pulsar+ssl://localhost:6651");

        Throwable thrown = catchThrowable(builder::build);
        assertThat(thrown).as("the build must fail").isNotNull();
        // Asserting on the ROOT cause would not see this: addSuppressed builds its
        // IllegalArgumentException with the offending throwable AS ITS CAUSE, so the real failure stays at
        // the bottom of the chain either way. What changes is what sits above it — an exception the caller
        // never caused and cannot act on, displacing the one it would have matched on.
        List<Throwable> chain = new ArrayList<>();
        for (Throwable t = thrown; t != null && !chain.contains(t); t = t.getCause()) {
            chain.add(t);
        }
        assertThat(chain)
                .as("cleanup must not push a self-suppression error in front of the real failure")
                .noneMatch(t -> t instanceof IllegalArgumentException
                        && String.valueOf(t.getMessage()).contains("Self-suppression"));
        assertThat(chain).as("and the real failure must still be reported").contains(adopted.latchedFailure);
        assertThat(adopted.closed).as("with the cleanup itself having run").hasValue(1);
    }

    /**
     * PIP-478: an adopted factory whose {@code initialize()} fails must still be closed.
     *
     * <p>This is the retry-worthy failure — an HSM session that cannot be opened, a KMS that is briefly
     * unreachable — and it used to be the one that leaked. The mark that spends the instance is set before
     * {@code initialize()}, correctly: the SPI calls {@code initialize} exactly once, so an instance whose
     * initialization was attempted cannot honestly be offered to a second client. But nothing then closed it.
     * {@code resolveClientTlsFactory} only guarded the fail-fast probe, and by the time it threw,
     * {@code setupClientTlsFactory()} had not yet set {@code ownsTlsFactory}, so {@code shutdown()} skipped
     * it too — leaving the caller an instance that was initialized, never released, and that the builder will
     * not take back, with whatever {@code initialize()} registered before failing still registered.
     */
    @Test
    public void anAdoptedFactoryWhoseInitializeFailsIsStillClosed() throws Exception {
        AdoptableTlsFactory adopted = new AdoptableTlsFactory();
        adopted.failInitialize = true;
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.tlsFactory(adopted);
        builder.serviceUrl("pulsar+ssl://localhost:6651");

        assertThatThrownBy(builder::build)
                .as("a factory that cannot initialize must fail the build")
                .isNotNull();
        assertThat(adopted.initialized).as("initialization was attempted").hasValue(1);
        assertThat(adopted.closed)
                .as("so the factory must be released: close() is the only signal it gets that it will never "
                        + "be used, and no client exists to send it later")
                .hasValue(1);

        adopted.failInitialize = false;
        assertThatThrownBy(builder::build)
                .as("and it is spent all the same — initialize() is called exactly once")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("already been adopted");
        assertThat(adopted.initialized).as("the rejected build must not re-initialize it").hasValue(1);
        assertThat(adopted.closed).as("nor close it twice").hasValue(1);
    }

    /**
     * PIP-478: a build that failed before reaching the factory hands over nothing, so it must still be usable.
     *
     * <p>The guard used to record the instance before the construction, which made any failure on the way to
     * the TLS factory poison the builder against a factory that was never initialized and never closed — a
     * blank {@code serviceUrl} is rejected by {@code PulsarClientImpl}'s constructor well before
     * {@code setupClientTlsFactory()}. With no way to clear the slot ({@code tlsFactory(null)} throws), a
     * typo in a URL cost the caller a whole new factory: for the HSM- and KMS-backed factories this seam
     * exists to serve, that is not free.
     */
    @Test
    public void aFailedBuildLeavesTheAdoptedFactoryUsable() throws Exception {
        AdoptableTlsFactory adopted = new AdoptableTlsFactory();
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.tlsFactory(adopted);

        // No serviceUrl: rejected during construction, before the TLS factory is looked at.
        assertThatThrownBy(builder::build).isInstanceOf(PulsarClientException.class);
        assertThat(adopted.initialized).as("nothing consumed the factory").hasValue(0);
        assertThat(adopted.closed).hasValue(0);

        builder.serviceUrl("pulsar+ssl://localhost:6651");
        PulsarClient client = builder.build();
        try {
            assertThat(adopted.initialized).as("the retry adopts the same instance").hasValue(1);
        } finally {
            client.close();
        }
        assertThat(adopted.closed).hasValue(1);
        assertThatThrownBy(builder::build)
                .as("and it is spent once a client has actually taken it")
                .isInstanceOf(IllegalStateException.class);
    }

    /**
     * PIP-478: {@code build()} must resolve the authentication into the client's own configuration.
     *
     * <p>The copy handed to the client used to be taken <em>after</em> {@code applyAuthentication()}, which
     * writes: it puts the resolved plugin in one of the two authentication slots and folds a bridged v4
     * plugin's certificate and key into {@code CLIENT_DEFAULT}. Both writes landed on the builder, so they
     * outlived the client — a second client built after swapping to a plugin with no file-based material of
     * its own kept presenting the first plugin's client certificate, and silently authenticated as it.
     *
     * <p>A factory is adopted here only so the two builds succeed without real certificate files: it serves
     * {@code CLIENT_DEFAULT} itself, so the fail-fast probe never reads the folded paths. The fold is
     * unaffected — it happens before the factory is resolved, and the policy is what the assertions read.
     */
    @Test
    public void aSecondClientDoesNotInheritTheFirstPluginsCertificate() throws Exception {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.serviceUrl("pulsar+ssl://localhost:6651")
                .tlsPolicy(TlsPolicy.builder().trustCertsFilePath("/path/to/ca.pem").build())
                .tlsFactory(new AdoptableTlsFactory());
        builder.authentication(LegacyV4AuthenticationAdapter.wrap(
                new org.apache.pulsar.client.impl.auth.AuthenticationTls(
                        "/path/to/first.cert", "/path/to/first.key")));

        PulsarClient first = builder.build();
        try {
            assertThat(clientDefaultOf(first).certificateFilePath())
                    .as("the first client's own policy does carry its plugin's identity")
                    .isEqualTo("/path/to/first.cert");
            assertThat(builder.getConfForTesting().getTlsPolicyMap().get(TlsPurpose.CLIENT_DEFAULT)
                    .certificateFilePath())
                    .as("but the builder's policy must not have been folded into")
                    .isNull();

            builder.tlsFactory(new AdoptableTlsFactory());
            builder.authentication(LegacyV4AuthenticationAdapter.wrap(
                    new org.apache.pulsar.client.impl.auth.AuthenticationDisabled()));
            PulsarClient second = builder.build();
            try {
                assertThat(clientDefaultOf(second).certificateFilePath())
                        .as("so the second client must not authenticate as the first client's plugin")
                        .isNull();
                assertThat(clientDefaultOf(second).trustCertsFilePath())
                        .as("while the trust material the caller configured is still carried")
                        .isEqualTo("/path/to/ca.pem");
            } finally {
                second.close();
            }
        } finally {
            first.close();
        }
    }

    private static TlsPolicy clientDefaultOf(PulsarClient client) {
        return ((PulsarClientV5) client).v4Client().getConfiguration().getTlsPolicyMap()
                .get(TlsPurpose.CLIENT_DEFAULT);
    }

    /** Serves {@link TlsPurpose#CLIENT_DEFAULT}, so a client can actually adopt it, and counts its lifecycle. */
    private static final class AdoptableTlsFactory implements PulsarTlsFactory {

        private final AtomicInteger initialized = new AtomicInteger();
        private final AtomicInteger closed = new AtomicInteger();
        /** Makes the fail-fast probe fail, so a build gets past initialize() and then throws. */
        private volatile boolean failClientDefault;
        /** Makes initialize() itself fail — an HSM session that cannot be opened, an unreachable KMS. */
        private volatile boolean failInitialize;
        /** When set, the ONE exception instance both initialize() and close() fail with. */
        private volatile RuntimeException latchedFailure;
        /** Makes close() rethrow {@link #latchedFailure}, the instance initialize() already failed with. */
        private volatile boolean rethrowLatchedFailureOnClose;

        @Override
        public CompletableFuture<Void> initialize(TlsFactoryInitContext context) {
            initialized.incrementAndGet();
            if (failInitialize) {
                return CompletableFuture.failedFuture(latchedFailure != null ? latchedFailure
                        : new IllegalStateException("cannot initialize"));
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public <T> CompletableFuture<Optional<TlsHandle<T>>> createInstance(TlsPurpose purpose,
                Class<T> instanceClass) {
            if (failClientDefault && TlsPurpose.CLIENT_DEFAULT.equals(purpose)) {
                return CompletableFuture.failedFuture(new IllegalStateException("cannot serve CLIENT_DEFAULT"));
            }
            if (instanceClass != SslContext.class) {
                return CompletableFuture.completedFuture(Optional.empty());
            }
            try {
                SslContext context = SslContextBuilder.forClient().build();
                TlsHandle<T> handle = new TlsHandle<>() {
                    @Override
                    @SuppressWarnings("unchecked")
                    public T get() {
                        return (T) context;
                    }

                    @Override
                    public void dispose() {
                    }
                };
                return CompletableFuture.completedFuture(Optional.of(handle));
            } catch (Exception e) {
                return CompletableFuture.failedFuture(e);
            }
        }

        @Override
        public <T> CompletableFuture<Optional<TlsHandle<T>>> createInstance(TlsPurpose purpose,
                Class<T> instanceClass, Consumer<T> onLoadOrReload) {
            return createInstance(purpose, instanceClass).thenApply(opt -> {
                opt.ifPresent(handle -> onLoadOrReload.accept(handle.get()));
                return opt;
            });
        }

        @Override
        public void close() {
            closed.incrementAndGet();
            if (rethrowLatchedFailureOnClose && latchedFailure != null) {
                throw latchedFailure;
            }
        }
    }

    /** A factory that is never initialized or asked for an instance — the builder wiring is what is tested. */
    private static final class NoOpTlsFactory implements PulsarTlsFactory {
        @Override
        public CompletableFuture<Void> initialize(TlsFactoryInitContext context) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public <T> CompletableFuture<Optional<TlsHandle<T>>> createInstance(TlsPurpose purpose,
                Class<T> instanceClass) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public <T> CompletableFuture<Optional<TlsHandle<T>>> createInstance(TlsPurpose purpose,
                Class<T> instanceClass, Consumer<T> onLoadOrReload) {
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public void close() {
        }
    }

    @Test
    public void testPositiveConnectionPolicyDurationsBelowOneUnitStayEnabled() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.connectionPolicy(ConnectionPolicy.builder()
                .connectionTimeout(Duration.ofNanos(500_000))
                .keepAliveInterval(Duration.ofMillis(500))
                .connectionMaxIdleTime(Duration.ofMillis(500))
                .build());

        ClientConfigurationData conf = builder.getConfForTesting();
        assertThat(conf.getConnectionTimeoutMs()).as("connection timeout in ms").isEqualTo(1);
        assertThat(conf.getKeepAliveIntervalSeconds()).as("keep-alive interval in seconds").isEqualTo(1);
        assertThat(conf.getConnectionMaxIdleSeconds()).as("max idle time in seconds").isEqualTo(1);

        builder.connectionPolicy(ConnectionPolicy.builder()
                .connectionTimeout(Duration.ZERO)
                .keepAliveInterval(Duration.ZERO)
                .connectionMaxIdleTime(Duration.ZERO)
                .build());
        assertThat(conf.getConnectionTimeoutMs()).as("explicit zero connection timeout").isZero();
        assertThat(conf.getKeepAliveIntervalSeconds()).as("explicit zero keep-alive interval").isZero();
        assertThat(conf.getConnectionMaxIdleSeconds()).as("explicit zero max idle time").isZero();
    }

    @Test
    public void testTlsPolicyInsecureShortcut() {
        // TlsPolicy.insecure() is the dev convenience that disables verification.
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.tlsPolicy(TlsPolicy.insecure());

        ClientConfigurationData conf = builder.getConfForTesting();
        assertTrue(conf.isUseTls());
        TlsPolicy applied = conf.getTlsPolicyMap().get(TlsPurpose.CLIENT_DEFAULT);
        assertNotNull(applied, "the insecure policy must land on the conf under CLIENT_DEFAULT");
        assertTrue(applied.allowInsecureConnection());
        assertFalse(applied.enableHostnameVerification());
    }

    @Test
    public void testAuthenticationPluginAndParamsInstantiatesAuthentication() throws Exception {
        // Regression for a bug where authentication(plugin, params) only set the strings and
        // never instantiated the plugin. PulsarClientImpl reads the actual Authentication instance
        // via conf.getAuthentication() at connect time — without it, the client connects with no
        // credentials and the broker rejects the handshake. Under PIP-478 the plugin is built eagerly
        // at authentication(...) and resolved into conf.authentication at build();
        // resolveAuthenticationForTest() runs that resolution. Use the v4 AuthenticationDisabled stub
        // which always exists on the classpath; we only care that *some* instance lands on the conf.
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.authentication(
                "org.apache.pulsar.client.impl.auth.AuthenticationDisabled", "");

        ClientConfigurationData conf = builder.getConfForTesting();
        assertEquals(conf.getAuthPluginClassName(),
                "org.apache.pulsar.client.impl.auth.AuthenticationDisabled");
        assertNotNull(builder.resolveAuthenticationForTest(),
                "Authentication instance must be created and attached to the conf");
        assertNotNull(conf.getAuthentication(),
                "Authentication instance must be created and attached to the conf");
    }

    @Test
    public void testAuthenticationPluginNotFoundIsWrapped() {
        // A bad plugin class name should surface as the V5 PulsarClientException of its category (not a
        // v4 exception type leaking through the surface).
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        assertThrows(PulsarClientException.UnsupportedAuthenticationException.class, () ->
                builder.authentication("com.example.NoSuchAuth", ""));
    }

    @Test
    public void testBuildWithMalformedServiceUrlFailsWithInvalidServiceUrl() {
        // The pulsar:// scheme passes the builder's check; the client rejects the port when it is built.
        PulsarClientBuilder builder = PulsarClient.builder().serviceUrl("pulsar://localhost:not-a-port");
        assertThrows(PulsarClientException.InvalidServiceURLException.class, builder::build);
    }

    /**
     * PIP-478: a cross-format TLS-material fold must fail loud, not silently drop trust anchors. A PEM
     * {@code tlsPolicy(...)} carrying a private-CA {@code trustCertsFilePath} combined with a keystore-format
     * auth plugin ({@link org.apache.pulsar.client.impl.auth.AuthenticationKeyStoreTls}) would, if folded into a
     * keystore policy, drop the PEM truststore and fall back to the system trust store. Reject it at build time
     * (matching {@code TlsPolicy.build()}'s fail-loud format validation) and point at the remedy.
     */
    @Test
    public void testCrossFormatFoldPemTrustWithKeyStoreIdentityFailsLoud() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.tlsPolicy(TlsPolicy.pem("/path/to/private-ca.pem", null, null));
        builder.authentication(LegacyV4AuthenticationAdapter.wrap(
                new org.apache.pulsar.client.impl.auth.AuthenticationKeyStoreTls(
                        "PKCS12", "/path/to/client-keystore.p12", "changeit")));

        IllegalArgumentException e = assertThrowsIAE(builder::resolveAuthenticationForTest);
        assertTrue(e.getMessage().contains("trustCertsFilePath"),
                "the failure must name the dropped PEM truststore: " + e.getMessage());
        assertTrue(e.getMessage().toLowerCase().contains("same format"),
                "the failure must point at the same-format remedy: " + e.getMessage());
    }

    /**
     * PIP-478: the reverse cross-format fold — a keystore {@code tlsPolicy(...)} carrying a private-CA
     * {@code trustStorePath} combined with a PEM-format auth plugin
     * ({@link org.apache.pulsar.client.impl.auth.AuthenticationTls}) — would drop the keystore truststore if
     * folded into a PEM policy. It must fail loud for the same reason.
     */
    @Test
    public void testCrossFormatFoldKeyStoreTrustWithPemIdentityFailsLoud() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.tlsPolicy(TlsPolicy.keyStore("/path/to/truststore.jks", "changeit", null, null, "JKS"));
        builder.authentication(LegacyV4AuthenticationAdapter.wrap(
                new org.apache.pulsar.client.impl.auth.AuthenticationTls(
                        "/path/to/client.cert", "/path/to/client.key")));

        IllegalArgumentException e = assertThrowsIAE(builder::resolveAuthenticationForTest);
        assertTrue(e.getMessage().contains("trustStorePath"),
                "the failure must name the dropped keystore truststore: " + e.getMessage());
        assertTrue(e.getMessage().toLowerCase().contains("same format"),
                "the failure must point at the same-format remedy: " + e.getMessage());
    }

    /**
     * PIP-478: a same-format fold is the supported case and must succeed with trust preserved. A PEM
     * {@code tlsPolicy(...)} truststore combined with a PEM auth plugin folds the plugin's client identity into
     * {@link TlsPurpose#CLIENT_DEFAULT} while keeping the configured {@code trustCertsFilePath}.
     */
    @Test
    public void testSameFormatFoldPreservesPemTrust() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.tlsPolicy(TlsPolicy.pem("/path/to/private-ca.pem", null, null));
        builder.authentication(LegacyV4AuthenticationAdapter.wrap(
                new org.apache.pulsar.client.impl.auth.AuthenticationTls(
                        "/path/to/client.cert", "/path/to/client.key")));

        builder.resolveAuthenticationForTest();

        TlsPolicy applied = builder.getConfForTesting().getTlsPolicyMap().get(TlsPurpose.CLIENT_DEFAULT);
        assertNotNull(applied, "the folded policy must land under CLIENT_DEFAULT");
        assertEquals(applied.format(), TlsPolicy.Format.PEM);
        assertEquals(applied.trustCertsFilePath(), "/path/to/private-ca.pem",
                "the configured PEM trust must be preserved across the fold");
        assertEquals(applied.certificateFilePath(), "/path/to/client.cert");
        assertEquals(applied.keyFilePath(), "/path/to/client.key");
    }

    /**
     * PIP-478: the same-format keystore fold likewise preserves the configured keystore truststore while
     * folding the plugin's keystore client identity.
     */
    @Test
    public void testSameFormatFoldPreservesKeyStoreTrust() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.tlsPolicy(TlsPolicy.builder()
                .format(TlsPolicy.Format.KEYSTORE)
                .trustStorePath("/path/to/truststore.jks")
                .trustStorePassword("changeit")
                .trustStoreType("JKS")
                .build());
        builder.authentication(LegacyV4AuthenticationAdapter.wrap(
                new org.apache.pulsar.client.impl.auth.AuthenticationKeyStoreTls(
                        "PKCS12", "/path/to/client-keystore.p12", "keypw")));

        builder.resolveAuthenticationForTest();

        TlsPolicy applied = builder.getConfForTesting().getTlsPolicyMap().get(TlsPurpose.CLIENT_DEFAULT);
        assertNotNull(applied, "the folded policy must land under CLIENT_DEFAULT");
        assertEquals(applied.format(), TlsPolicy.Format.KEYSTORE);
        assertEquals(applied.trustStorePath(), "/path/to/truststore.jks",
                "the configured keystore trust must be preserved across the fold");
        assertEquals(applied.trustStoreType(), "JKS",
                "the configured truststore type must be preserved across the fold");
        assertEquals(applied.keyStorePath(), "/path/to/client-keystore.p12");
        assertEquals(applied.keyStoreType(), "PKCS12");
    }

    /**
     * PIP-478: the pinned JSSE (SSLContext) provider on a {@code tlsPolicy(...)} — as a FIPS deployment
     * configures — must survive the bridged-v4 auth fold. The fold rebuilds the CLIENT_DEFAULT policy from the
     * base flags; a PEM auth plugin folded on top must keep {@code jsseProvider} so the transport still pins the
     * engine instead of falling back to the default JDK provider.
     */
    @Test
    public void testFoldPreservesJsseProvider() {
        PulsarClientBuilderV5 builder = new PulsarClientBuilderV5();
        builder.tlsPolicy(TlsPolicy.builder()
                .trustCertsFilePath("/path/to/private-ca.pem")
                .jsseProvider("BCJSSE")
                .build());
        builder.authentication(LegacyV4AuthenticationAdapter.wrap(
                new org.apache.pulsar.client.impl.auth.AuthenticationTls(
                        "/path/to/client.cert", "/path/to/client.key")));

        builder.resolveAuthenticationForTest();

        TlsPolicy applied = builder.getConfForTesting().getTlsPolicyMap().get(TlsPurpose.CLIENT_DEFAULT);
        assertNotNull(applied, "the folded policy must land under CLIENT_DEFAULT");
        assertEquals(applied.jsseProvider(), "BCJSSE",
                "the pinned JSSE provider must be preserved across the fold");
        assertEquals(applied.certificateFilePath(), "/path/to/client.cert");
        assertEquals(applied.keyFilePath(), "/path/to/client.key");
    }

    /** A minimal generic (non-built-in) v4 TLS plugin for the fold tests. */
    @SuppressWarnings("deprecation")
    private static final class GenericTlsV4Auth implements org.apache.pulsar.client.api.Authentication {
        private final String methodName;
        private final AuthenticationDataProvider data;

        GenericTlsV4Auth(String methodName, AuthenticationDataProvider data) {
            this.methodName = methodName;
            this.data = data;
        }

        @Override
        public String getAuthMethodName() {
            return methodName;
        }

        @Override
        public AuthenticationDataProvider getAuthData() {
            return data;
        }

        @Override
        public void configure(Map<String, String> authParams) {
        }

        @Override
        public void start() {
        }

        @Override
        public void close() {
        }
    }

    private static String allMessages(Throwable t) {
        StringBuilder sb = new StringBuilder();
        for (Throwable c = t; c != null && c != c.getCause(); c = c.getCause()) {
            if (c.getMessage() != null) {
                sb.append(c.getMessage()).append(" | ");
            }
        }
        return sb.toString();
    }

    private static IllegalArgumentException assertThrowsIAE(Runnable r) {
        try {
            r.run();
            fail("expected IllegalArgumentException");
            return null; // unreachable
        } catch (IllegalArgumentException e) {
            return e;
        }
    }

    @Test
    public void anIdpOnlyPolicyDoesNotEnableBrokerTls() {
        // CLIENT_OAUTH2 is a separate trust domain (the identity provider); useTls governs the binary broker
        // transport. Setting only an IdP policy against a plaintext pulsar:// broker used to turn broker TLS
        // on, so the connection pool attempted TLS against a plaintext port.
        PulsarClientBuilderV5 builder = (PulsarClientBuilderV5) PulsarClient.builder()
                .serviceUrl("pulsar://my-pulsar:6650")
                .tlsPolicy(TlsPurpose.CLIENT_OAUTH2, TlsPolicy.builder()
                        .trustCertsFilePath("/tls/idp-ca.pem").build());

        ClientConfigurationData conf = builder.getConfForTesting();
        assertFalse(conf.isUseTls(), "an IdP-only policy must leave the broker transport plaintext");
        assertNotNull(conf.getTlsPolicyMap().get(TlsPurpose.CLIENT_OAUTH2),
                "the IdP policy must still be registered so its factory is built");
    }

    @Test
    public void anIdpOnlyPolicySurvivesTheClientBuild() throws Exception {
        // Registering the policy on the config is only half of it: PulsarClientImpl separately decides whether
        // to compose the client TLS factory at all, and used to gate that on broker TLS (or an auth plugin
        // carrying its own IdP material). An explicit IdP policy on a plaintext broker therefore satisfied
        // neither arm, so the factory stayed unset and the framework HTTP client fell back to platform-default
        // trust — silently dropping the trust domain the caller configured. Assert through build().
        PulsarClientBuilderV5 builder = (PulsarClientBuilderV5) PulsarClient.builder()
                .serviceUrl("pulsar://my-pulsar:6650")
                .tlsPolicy(TlsPurpose.CLIENT_OAUTH2, TlsPolicy.builder()
                        .trustCertsFilePath("/tls/idp-ca.pem").build());

        // build() hands PulsarClientImpl a copy of the config, so the composed factory lands on the
        // client's own instance rather than back on the builder's (see
        // twoClientsFromOneBuilderDoNotShareATlsFactory for why it must not be shared). Assert there.
        try (PulsarClient client = builder.build()) {
            assertNotNull(client);
            ClientConfigurationData conf = ((PulsarClientV5) client).v4Client().getConfiguration();
            assertFalse(conf.isUseTls(), "an IdP-only policy must leave the broker transport plaintext");
            assertNotNull(conf.getTlsFactory(),
                    "an explicitly configured CLIENT_OAUTH2 policy must compose the client TLS factory, so the "
                            + "framework HTTP client uses the configured IdP trust and not the platform default");
        }
    }

    @Test
    public void aTransportPolicyStillEnablesBrokerTls() {
        PulsarClientBuilderV5 builder = (PulsarClientBuilderV5) PulsarClient.builder()
                .serviceUrl("pulsar+ssl://my-pulsar:6651")
                .tlsPolicy(TlsPolicy.builder().trustCertsFilePath("/tls/ca.pem").build());

        assertTrue(builder.getConfForTesting().isUseTls(),
                "a CLIENT_DEFAULT policy configures the broker transport and must enable TLS");
    }
}
