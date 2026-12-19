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
package org.apache.pulsar.common.tls.impl;

import static org.apache.pulsar.common.tls.impl.TlsTestSupport.handshake;
import static org.apache.pulsar.common.tls.impl.TlsTestSupport.resource;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.ssl.SslContext;
import io.netty.util.concurrent.DefaultThreadFactory;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import org.apache.pulsar.common.tls.TlsClientAuthMode;
import org.apache.pulsar.common.util.tls.JdkSslContexts;
import org.apache.pulsar.common.util.tls.PemReader;
import org.apache.pulsar.common.util.tls.TlsNamedGroups;
import org.apache.pulsar.tls.PulsarTlsFactory;
import org.apache.pulsar.tls.TlsFactoryInitContext;
import org.apache.pulsar.tls.TlsHandle;
import org.apache.pulsar.tls.TlsPurpose;
import org.testng.SkipException;
import org.testng.annotations.Test;

/**
 * PIP-478: a factory that supplies only a JDK {@code SSLContext} may accompany it with a
 * {@code javax.net.ssl.SSLParameters} companion carrying the engine-level baseline a bare {@code SSLContext}
 * cannot express (protocols, cipher suites, endpoint identification, server client-auth mode). This exercises
 * the framework's composition of that companion into the synthesized Netty context — both directly through
 * {@link TlsContexts} and end-to-end through {@link TlsContextAcquisition} — per the documented merge order.
 */
public class SslParametersSynthesisTest {

    private static final String CA = resource("certificate-authority/certs/ca.cert.pem");
    private static final String SERVER_CERT = resource("certificate-authority/server-keys/broker.cert.pem");
    private static final String SERVER_KEY = resource("certificate-authority/server-keys/broker.key-pk8.pem");
    // A client identity with the clientAuth EKU, trusted by the shared CA above.
    private static final String CLIENT_CERT = resource("certificate-authority/client-keys/admin.cert.pem");
    private static final String CLIENT_KEY = resource("certificate-authority/client-keys/admin.key-pk8.pem");

    private static SSLContext serverJdkContext() throws Exception {
        return JdkSslContexts.createSslContext(false, CA, SERVER_CERT, SERVER_KEY, null);
    }

    private static SSLContext clientJdkContextWithCert() throws Exception {
        return JdkSslContexts.createSslContext(false, CA, CLIENT_CERT, CLIENT_KEY, null);
    }

    private static SSLContext clientJdkContextTrustOnly() throws Exception {
        return JdkSslContexts.createSslContext(false, PemReader.loadCertificatesFromPemFile(CA), null);
    }

    // ---- (a) protocol restriction from the factory companion ----

    @Test
    public void factoryProtocolsRestrictSynthesizedClientEngine() throws Exception {
        SSLParameters baseline = new SSLParameters();
        baseline.setProtocols(new String[] {"TLSv1.2"});

        SslContext context = TlsContexts.synthesizeNettyClientFromJdk(clientJdkContextTrustOnly(), false, baseline);
        SSLEngine engine = context.newEngine(ByteBufAllocator.DEFAULT);

        assertThat(engine.getEnabledProtocols()).containsExactly("TLSv1.2");
    }

    @Test
    public void factoryProtocolRestrictionHonoredAtHandshake() throws Exception {
        // Matching TLSv1.2-only baselines on both ends complete the handshake...
        SslContext client = TlsContexts.synthesizeNettyClientFromJdk(
                clientJdkContextTrustOnly(), false, protocols("TLSv1.2"));
        SslContext server = TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(), TlsClientAuthMode.OPTIONAL,
                protocols("TLSv1.2"));
        handshake(client.newEngine(ByteBufAllocator.DEFAULT), server.newEngine(ByteBufAllocator.DEFAULT));

        // ...but a TLSv1.3-only client against a TLSv1.2-only server has no shared protocol and fails.
        SslContext client13 = TlsContexts.synthesizeNettyClientFromJdk(
                clientJdkContextTrustOnly(), false, protocols("TLSv1.3"));
        SslContext server12 = TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(), TlsClientAuthMode.OPTIONAL,
                protocols("TLSv1.2"));
        assertThatThrownBy(() -> handshake(client13.newEngine(ByteBufAllocator.DEFAULT),
                server12.newEngine(ByteBufAllocator.DEFAULT)))
                .isInstanceOf(SSLException.class);
    }

    // ---- default protocol floor: unset -> {TLSv1.3, TLSv1.2}, not the provider default ----

    @Test
    public void synthesizedClientWithoutCompanionPinsDefaultProtocols() throws Exception {
        SslContext context = TlsContexts.synthesizeNettyClientFromJdk(clientJdkContextTrustOnly(), false, null);
        assertThat(context.newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols())
                .containsExactlyInAnyOrder("TLSv1.3", "TLSv1.2");
    }

    @Test
    public void synthesizedClientWithCompanionMissingProtocolsPinsDefault() throws Exception {
        // A companion that sets other members but no protocols still gets the default floor.
        SSLParameters companion = new SSLParameters();
        companion.setEndpointIdentificationAlgorithm("HTTPS");
        SslContext context = TlsContexts.synthesizeNettyClientFromJdk(clientJdkContextTrustOnly(), false, companion);
        assertThat(context.newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols())
                .containsExactlyInAnyOrder("TLSv1.3", "TLSv1.2");
    }

    @Test
    public void synthesizedServerWithoutCompanionPinsDefaultProtocols() throws Exception {
        SslContext context = TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(), TlsClientAuthMode.OPTIONAL,
                null);
        assertThat(context.newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols())
                .containsExactlyInAnyOrder("TLSv1.3", "TLSv1.2");
    }

    // ---- (b) endpoint identification: factory value wins, else the consumer flag applies "HTTPS" ----

    @Test
    public void factoryEndpointIdentificationAlgorithmWinsOverConsumerFlag() throws Exception {
        SSLParameters baseline = new SSLParameters();
        baseline.setEndpointIdentificationAlgorithm("HTTPS");

        // Consumer hostname verification disabled, but the factory pins HTTPS -> the factory wins.
        SslContext context = TlsContexts.synthesizeNettyClientFromJdk(clientJdkContextTrustOnly(), false, baseline);
        SSLEngine engine = context.newEngine(ByteBufAllocator.DEFAULT);
        assertThat(engine.getSSLParameters().getEndpointIdentificationAlgorithm()).isEqualTo("HTTPS");
    }

    @Test
    public void consumerFlagAppliesHttpsWhenFactoryLeavesAlgorithmNull() throws Exception {
        // Companion present but with no endpoint-identification algorithm -> the consumer flag applies "HTTPS".
        SslContext verifying = TlsContexts.synthesizeNettyClientFromJdk(
                clientJdkContextTrustOnly(), true, new SSLParameters());
        assertThat(verifying.newEngine(ByteBufAllocator.DEFAULT).getSSLParameters()
                .getEndpointIdentificationAlgorithm()).isEqualTo("HTTPS");

        // Companion present, algorithm null, consumer flag off -> no endpoint identification.
        SslContext plain = TlsContexts.synthesizeNettyClientFromJdk(
                clientJdkContextTrustOnly(), false, new SSLParameters());
        assertThat(plain.newEngine(ByteBufAllocator.DEFAULT).getSSLParameters()
                .getEndpointIdentificationAlgorithm()).isNull();

        // No companion at all, consumer flag on -> "HTTPS" (unchanged pre-companion behavior).
        SslContext noCompanion = TlsContexts.synthesizeNettyClientFromJdk(clientJdkContextTrustOnly(), true, null);
        assertThat(noCompanion.newEngine(ByteBufAllocator.DEFAULT).getSSLParameters()
                .getEndpointIdentificationAlgorithm()).isEqualTo("HTTPS");
    }

    // ---- (c) server client-auth mode: factory companion is authoritative (merge rule 4) ----

    @Test
    public void serverNeedClientAuthFromFactoryEnforcedAtHandshake() throws Exception {
        // Consumer requests only OPTIONAL client auth (requireTrustedClientCert=false), but the factory
        // companion sets needClientAuth -> the factory wins and the server requires a client certificate.
        SSLParameters serverBaseline = protocols("TLSv1.2");
        serverBaseline.setNeedClientAuth(true);
        SslContext server = TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(), TlsClientAuthMode.OPTIONAL,
                serverBaseline);
        assertThat(server.newEngine(ByteBufAllocator.DEFAULT).getNeedClientAuth()).isTrue();

        // A client that presents a trusted certificate completes the handshake.
        SslContext clientWithCert = TlsContexts.synthesizeNettyClientFromJdk(
                clientJdkContextWithCert(), false, protocols("TLSv1.2"));
        handshake(clientWithCert.newEngine(ByteBufAllocator.DEFAULT),
                TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(), TlsClientAuthMode.OPTIONAL,
                        needClientAuthTls12())
                        .newEngine(ByteBufAllocator.DEFAULT));

        // A client that presents no certificate is rejected by the client-auth-requiring server.
        SslContext clientNoCert = TlsContexts.synthesizeNettyClientFromJdk(
                clientJdkContextTrustOnly(), false, protocols("TLSv1.2"));
        assertThatThrownBy(() -> handshake(clientNoCert.newEngine(ByteBufAllocator.DEFAULT),
                TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(), TlsClientAuthMode.OPTIONAL,
                        needClientAuthTls12())
                        .newEngine(ByteBufAllocator.DEFAULT)))
                .isInstanceOf(SSLException.class);
    }

    @Test
    public void factoryClientAuthOverridesConsumerRequireBothWays() throws Exception {
        // Consumer would REQUIRE a trusted client cert, but the factory companion states NONE (need=want=false)
        // -> the factory is authoritative and the server requests no client certificate.
        SslContext server = TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(), TlsClientAuthMode.REQUIRE,
                new SSLParameters());
        SSLEngine engine = server.newEngine(ByteBufAllocator.DEFAULT);
        assertThat(engine.getNeedClientAuth()).isFalse();
        assertThat(engine.getWantClientAuth()).isFalse();
    }

    // ---- (f) the factory companion is mutable: a later mutation must not affect an acquired context ----

    @Test
    public void mutationAfterSupplyDoesNotAffectAcquiredContext() throws Exception {
        SSLParameters baseline = new SSLParameters();
        baseline.setProtocols(new String[] {"TLSv1.2"});

        SslContext context = TlsContexts.synthesizeNettyClientFromJdk(clientJdkContextTrustOnly(), false, baseline);

        // Mutate the factory's original object after the context was synthesized.
        baseline.setProtocols(new String[] {"TLSv1.3"});
        baseline.setEndpointIdentificationAlgorithm("HTTPS");

        // Engines produced after the mutation still reflect the snapshot taken at synthesis time.
        SSLEngine engine = context.newEngine(ByteBufAllocator.DEFAULT);
        assertThat(engine.getEnabledProtocols()).containsExactly("TLSv1.2");
        assertThat(engine.getSSLParameters().getEndpointIdentificationAlgorithm()).isNull();
    }

    // ---- end-to-end: the acquisition helper requests and threads the companion ----

    @Test
    public void acquisitionThreadsFactorySuppliedCompanion() throws Exception {
        SSLParameters companion = new SSLParameters();
        companion.setProtocols(new String[] {"TLSv1.2"});
        companion.setEndpointIdentificationAlgorithm("HTTPS");
        CompanionFactory factory = new CompanionFactory(clientJdkContextTrustOnly(), companion);

        TlsHandle<SslContext> handle = TlsContextAcquisition.acquireNettyContext(
                factory, TlsPurpose.CLIENT_DEFAULT, TlsSynthesisSpec.client(false)).join().orElseThrow();

        SSLEngine engine = handle.get().newEngine(ByteBufAllocator.DEFAULT);
        assertThat(engine.getEnabledProtocols()).containsExactly("TLSv1.2");
        assertThat(engine.getSSLParameters().getEndpointIdentificationAlgorithm()).isEqualTo("HTTPS");
        assertThat(factory.companionRequests).as("the framework requested the SSLParameters companion").isPositive();
        handle.dispose();
    }

    @Test
    public void subscribingAcquisitionReRequestsCompanionOnEachRotation() throws Exception {
        SSLParameters companion = new SSLParameters();
        companion.setProtocols(new String[] {"TLSv1.2"});
        CompanionFactory factory = new CompanionFactory(serverJdkContext(), companion);

        TlsHandle<SslContext> handle = TlsContextAcquisition.acquireNettyContext(
                factory, TlsPurpose.BROKER, TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL), ctx -> { })
                .join().orElseThrow();

        // The first delivery reflects the initial companion (TLSv1.2), fetched once by the outer pre-fetch that
        // serves the synchronous first delivery.
        assertThat(handle.get().newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols()).containsExactly("TLSv1.2");
        assertThat(factory.companionRequests).as("companion fetched once for the first delivery").isEqualTo(1);

        // Rotate material AND engine policy (TLSv1.3). The companion must be re-requested on the rotation
        // delivery (PIP-478: engine policy rotates WITH the material), so the new floor takes effect.
        factory.rotate(serverJdkContext(), protocols("TLSv1.3"));
        assertThat(factory.companionRequests).as("companion re-requested on the rotation delivery").isEqualTo(2);
        assertThat(handle.get().newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols()).containsExactly("TLSv1.3");
        handle.dispose();
    }

    @Test
    public void subscribingRotationKeepsLastGoodCompanionWhenReRequestFails() throws Exception {
        CompanionFactory factory = new CompanionFactory(serverJdkContext(), protocols("TLSv1.2"));

        TlsHandle<SslContext> handle = TlsContextAcquisition.acquireNettyContext(
                factory, TlsPurpose.BROKER, TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL), ctx -> { })
                .join().orElseThrow();
        assertThat(handle.get().newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols()).containsExactly("TLSv1.2");

        // On the rotation delivery the companion re-request fails; engine policy must not be downgraded — the
        // last-good TLSv1.2 floor is retained even though the material rotated.
        factory.failCompanionRequests();
        factory.rotate(serverJdkContext(), protocols("TLSv1.3"));
        assertThat(handle.get().newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols())
                .as("a failed companion re-request retains the last-good engine policy")
                .containsExactly("TLSv1.2");
        handle.dispose();
    }

    @Test
    public void staleOutOfOrderCompanionCannotRegressTheLastGoodBaseline() throws Exception {
        CompanionFactory factory = new CompanionFactory(serverJdkContext(), protocols("TLSv1.2"));
        TlsHandle<SslContext> handle = TlsContextAcquisition.acquireNettyContext(
                factory, TlsPurpose.BROKER, TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL), ctx -> { })
                .join().orElseThrow();

        // Two rotations whose companion requests stay pending, then complete OUT OF ORDER: the newer
        // (generation-3) companion first, the stale generation-2 one late.
        factory.deferCompanionRequests();
        factory.rotate(serverJdkContext(), null);
        factory.rotate(serverJdkContext(), null);
        factory.completePendingCompanion(1, protocols("TLSv1.3"));
        assertThat(handle.get().newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols())
                .containsExactly("TLSv1.3");
        factory.completePendingCompanion(0, protocols("TLSv1.2"));

        // A further rotation whose companion request FAILS must republish the last-good generation-3 policy;
        // the stale generation-2 completion above must not have regressed it.
        factory.failCompanionRequests();
        factory.rotate(serverJdkContext(), null);
        assertThat(handle.get().newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols())
                .as("the stale out-of-order companion must not regress the retained last-good policy")
                .containsExactly("TLSv1.3");
        handle.dispose();
    }

    @Test
    public void disposeWaitsForAnInFlightCallback() throws Exception {
        CompanionFactory factory = new CompanionFactory(clientJdkContextTrustOnly(), protocols("TLSv1.2"));
        AtomicInteger deliveries = new AtomicInteger();
        CountDownLatch callbackStarted = new CountDownLatch(1);
        CountDownLatch finishCallback = new CountDownLatch(1);
        CountDownLatch callbackCompleted = new CountDownLatch(1);
        TlsHandle<SslContext> handle = TlsContextAcquisition.acquireNettyContext(
                factory, TlsPurpose.CLIENT_DEFAULT, TlsSynthesisSpec.client(false), ctx -> {
                    if (deliveries.incrementAndGet() > 1) {
                        callbackStarted.countDown();
                        try {
                            assertThat(finishCallback.await(10, TimeUnit.SECONDS)).isTrue();
                            callbackCompleted.countDown();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                }).get(5, TimeUnit.SECONDS).orElseThrow();
        ExecutorService publisher = Executors.newSingleThreadExecutor(new DefaultThreadFactory("tls-publish-test"));
        FutureTask<Void> disposal = new FutureTask<>(handle::dispose, null);
        Thread disposer = new DefaultThreadFactory("tls-dispose-test").newThread(disposal);
        try {
            factory.deferCompanionRequests();
            factory.rotate(clientJdkContextTrustOnly(), null);
            Future<?> publication = publisher.submit(() -> factory.completePendingCompanion(0, protocols("TLSv1.3")));
            assertThat(callbackStarted.await(5, TimeUnit.SECONDS)).isTrue();
            disposer.start();
            // Wait until disposal either encounters the running callback or incorrectly finishes ahead of it.
            await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> disposer.getState() == Thread.State.BLOCKED || disposal.isDone());
            assertThat(disposal.isDone()).as("dispose must wait for the running callback").isFalse();
            assertThat(factory.jdkHandleDisposals).hasValue(0);

            finishCallback.countDown();
            publication.get(5, TimeUnit.SECONDS);
            disposal.get(5, TimeUnit.SECONDS);
            assertThat(callbackCompleted.getCount()).as("the callback must have completed normally").isZero();
            assertThat(deliveries).hasValue(2);
            assertThat(factory.jdkHandleDisposals).hasValue(1);
        } finally {
            finishCallback.countDown();
            disposer.join(TimeUnit.SECONDS.toMillis(5));
            publisher.shutdownNow();
            assertThat(publisher.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            assertThat(disposer.isAlive()).isFalse();
            handle.dispose();
            factory.close();
        }
    }

    @Test
    public void companionCompletingAfterDisposeDoesNotPublish() throws Exception {
        CompanionFactory factory = new CompanionFactory(clientJdkContextTrustOnly(), protocols("TLSv1.2"));
        AtomicInteger deliveries = new AtomicInteger();
        TlsHandle<SslContext> handle = TlsContextAcquisition.acquireNettyContext(
                factory, TlsPurpose.CLIENT_DEFAULT, TlsSynthesisSpec.client(false),
                ctx -> deliveries.incrementAndGet()).get(5, TimeUnit.SECONDS).orElseThrow();
        try {
            factory.deferCompanionRequests();
            factory.rotate(clientJdkContextTrustOnly(), null);
            handle.dispose();

            factory.completePendingCompanion(0, protocols("TLSv1.3"));
            assertThat(deliveries).as("the pending rotation must not publish after disposal").hasValue(1);
        } finally {
            handle.dispose();
            factory.close();
        }
    }

    @Test
    public void companionFailureReleasesTheAcquiredJdkHandle() throws Exception {
        CompanionFactory factory = new CompanionFactory(clientJdkContextTrustOnly(), protocols("TLSv1.2"));
        factory.failCompanionRequests();

        assertThatThrownBy(() -> TlsContextAcquisition.acquireNettyContext(
                factory, TlsPurpose.CLIENT_DEFAULT, TlsSynthesisSpec.client(false)).join())
                .hasMessageContaining("companion unavailable");
        assertThat(factory.jdkHandleDisposals.get())
                .as("the already-acquired JDK handle is released when the companion request fails")
                .isEqualTo(1);
    }

    // ---- T4: LIVE handshakes driven through the full factory -> acquisition path (not the low-level
    // synthesize helper, and not just getters): the factory-supplied companion actually decides a real
    // handshake outcome after flowing through TlsContextAcquisition.acquireNettyContext. ----

    @Test
    public void acquiredCompanionProtocolRestrictionEnforcedAtHandshake() throws Exception {
        // A companion pinning TLSv1.2 on contexts obtained through the acquisition path completes a matching
        // TLSv1.2 handshake and rejects a TLSv1.3-only peer.
        TlsHandle<SslContext> server = acquireServer(serverJdkContext(), protocols("TLSv1.2"));
        TlsHandle<SslContext> okClient = acquireClient(clientJdkContextTrustOnly(), protocols("TLSv1.2"));
        handshake(okClient.get().newEngine(ByteBufAllocator.DEFAULT),
                server.get().newEngine(ByteBufAllocator.DEFAULT));

        TlsHandle<SslContext> badClient = acquireClient(clientJdkContextTrustOnly(), protocols("TLSv1.3"));
        assertThatThrownBy(() -> handshake(badClient.get().newEngine(ByteBufAllocator.DEFAULT),
                server.get().newEngine(ByteBufAllocator.DEFAULT)))
                .as("a TLSv1.3-only client cannot handshake with the companion-pinned TLSv1.2 server")
                .isInstanceOf(SSLException.class);

        server.dispose();
        okClient.dispose();
        badClient.dispose();
    }

    @Test
    public void acquiredCompanionNeedClientAuthEnforcedAtHandshake() throws Exception {
        // The consumer requests only OPTIONAL client auth (server(false)); the companion's needClientAuth is
        // authoritative through the acquisition path — a client presenting a trusted certificate completes the
        // handshake, a client presenting none is rejected.
        TlsHandle<SslContext> server = acquireServer(serverJdkContext(), needClientAuthTls12());
        TlsHandle<SslContext> clientWithCert = acquireClient(clientJdkContextWithCert(), protocols("TLSv1.2"));
        handshake(clientWithCert.get().newEngine(ByteBufAllocator.DEFAULT),
                server.get().newEngine(ByteBufAllocator.DEFAULT));

        TlsHandle<SslContext> clientNoCert = acquireClient(clientJdkContextTrustOnly(), protocols("TLSv1.2"));
        assertThatThrownBy(() -> handshake(clientNoCert.get().newEngine(ByteBufAllocator.DEFAULT),
                server.get().newEngine(ByteBufAllocator.DEFAULT)))
                .as("the companion's needClientAuth rejects a client presenting no certificate")
                .isInstanceOf(SSLException.class);

        server.dispose();
        clientWithCert.dispose();
        clientNoCert.dispose();
    }

    // ---- consumer TLS named groups: carried through the synthesis when the factory supplies only an
    // SSLContext, with the companion's named groups taking precedence ----

    private static void requireNamedGroupsApi() {
        if (!TlsNamedGroups.isSslParametersNamedGroupsSupported()) {
            throw new SkipException("SSLParameters named groups need Java 20+");
        }
    }

    private static SSLParameters namedGroups(String... namedGroups) {
        SSLParameters params = new SSLParameters();
        TlsNamedGroups.setNamedGroups(params, namedGroups);
        return params;
    }

    private static String[] engineNamedGroups(TlsHandle<SslContext> handle) {
        return TlsNamedGroups.getNamedGroups(handle.get().newEngine(ByteBufAllocator.DEFAULT).getSSLParameters());
    }

    @Test
    public void consumerNamedGroupsApplyWhenTheFactorySuppliesNoCompanion() throws Exception {
        requireNamedGroupsApi();
        TlsHandle<SslContext> server = TlsContextAcquisition.acquireNettyContext(
                new CompanionFactory(serverJdkContext(), null), TlsPurpose.BROKER,
                TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL, List.of("NoSuchGroup", "secp384r1"))).join()
                .orElseThrow();
        TlsHandle<SslContext> client = TlsContextAcquisition.acquireNettyContext(
                new CompanionFactory(clientJdkContextTrustOnly(), null), TlsPurpose.CLIENT_DEFAULT,
                TlsSynthesisSpec.client(false, List.of("secp384r1", "NoSuchGroup"))).join().orElseThrow();

        assertThat(engineNamedGroups(server)).as("the groups the provider supports").containsExactly("secp384r1");
        assertThat(engineNamedGroups(client)).containsExactly("secp384r1");
        server.dispose();
        client.dispose();
    }

    @Test
    public void consumerNamedGroupsEnforcedAtHandshake() throws Exception {
        requireNamedGroupsApi();
        TlsHandle<SslContext> server = TlsContextAcquisition.acquireNettyContext(
                new CompanionFactory(serverJdkContext(), null), TlsPurpose.BROKER,
                TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL, List.of("secp384r1"))).join().orElseThrow();
        TlsHandle<SslContext> matching = TlsContextAcquisition.acquireNettyContext(
                new CompanionFactory(clientJdkContextTrustOnly(), null), TlsPurpose.CLIENT_DEFAULT,
                TlsSynthesisSpec.client(false, List.of("secp384r1"))).join().orElseThrow();
        handshake(matching.get().newEngine(ByteBufAllocator.DEFAULT),
                server.get().newEngine(ByteBufAllocator.DEFAULT));

        TlsHandle<SslContext> other = TlsContextAcquisition.acquireNettyContext(
                new CompanionFactory(clientJdkContextTrustOnly(), null), TlsPurpose.CLIENT_DEFAULT,
                TlsSynthesisSpec.client(false, List.of("x25519"))).join().orElseThrow();
        assertThatThrownBy(() -> handshake(other.get().newEngine(ByteBufAllocator.DEFAULT),
                server.get().newEngine(ByteBufAllocator.DEFAULT)))
                .as("a client restricted to another group shares no key exchange group with the server")
                .isInstanceOf(SSLException.class);

        server.dispose();
        matching.dispose();
        other.dispose();
    }

    @Test
    public void companionNamedGroupsWinOverConsumerNamedGroups() throws Exception {
        requireNamedGroupsApi();
        TlsHandle<SslContext> server = TlsContextAcquisition.acquireNettyContext(
                new CompanionFactory(serverJdkContext(), namedGroups("secp521r1", "NoSuchGroup")),
                TlsPurpose.BROKER, TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL, List.of("secp384r1")))
                .join().orElseThrow();
        assertThat(engineNamedGroups(server))
                .as("the companion's named groups, checked against the provider like the consumer's")
                .containsExactly("secp521r1");
        server.dispose();
    }

    @Test
    public void consumerNamedGroupsApplyOnEveryDelivery() throws Exception {
        requireNamedGroupsApi();
        CompanionFactory factory = new CompanionFactory(serverJdkContext(), null);
        TlsHandle<SslContext> handle = TlsContextAcquisition.acquireNettyContext(factory, TlsPurpose.BROKER,
                TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL, List.of("secp384r1")), ctx -> { })
                .join().orElseThrow();
        assertThat(engineNamedGroups(handle)).containsExactly("secp384r1");

        // A rotation that brings a companion with named groups: the companion wins.
        factory.rotate(serverJdkContext(), namedGroups("secp521r1"));
        assertThat(engineNamedGroups(handle)).containsExactly("secp521r1");

        // The next rotation drops the companion: the consumer's groups apply again, not the engine defaults.
        factory.rotate(serverJdkContext(), null);
        assertThat(engineNamedGroups(handle)).containsExactly("secp384r1");
        handle.dispose();
    }

    @Test
    public void unsupportedConsumerNamedGroupsFailTheAcquisition() throws Exception {
        requireNamedGroupsApi();
        CompanionFactory oneShot = new CompanionFactory(serverJdkContext(), null);
        assertThatThrownBy(() -> TlsContextAcquisition.acquireNettyContext(oneShot, TlsPurpose.BROKER,
                TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL, List.of("NoSuchGroup"))).join())
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("NoSuchGroup");

        // The subscribing form synthesizes inside the first delivery: its failure must fail the acquisition
        // too, rather than leave the consumer with a handle that holds no context.
        CompanionFactory subscribing = new CompanionFactory(serverJdkContext(), null);
        assertThatThrownBy(() -> TlsContextAcquisition.acquireNettyContext(subscribing, TlsPurpose.BROKER,
                TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL, List.of("NoSuchGroup")), ctx -> { }).join())
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("NoSuchGroup");
        assertThat(subscribing.jdkHandleDisposals).as("the SSLContext subscription is released").hasValue(1);
    }

    // ---- named groups that exist only in TLS 1.3 limit a synthesized context to TLS 1.3 ----

    private static final String HYBRID = "X25519MLKEM768";

    private static void requireHybrid() throws Exception {
        requireNamedGroupsApi();
        try {
            TlsNamedGroups.filterSupported(serverJdkContext(), List.of(HYBRID));
        } catch (IllegalArgumentException e) {
            throw new SkipException("The JDK TLS provider has no " + HYBRID + " support (Java "
                    + Runtime.version() + ")");
        }
    }

    private static String[] engineProtocols(SslContext context) {
        return context.newEngine(ByteBufAllocator.DEFAULT).getEnabledProtocols();
    }

    private static SSLParameters namedGroupsAndProtocols(String namedGroup, String... protocols) {
        SSLParameters params = namedGroups(namedGroup);
        params.setProtocols(protocols);
        return params;
    }

    /**
     * TLS 1.2 has no post-quantum key exchange, so a synthesized context restricted to the hybrid group
     * drops TLS 1.2 from the default floor, whether the groups are the consumer's or the companion's, and a
     * TLS 1.2 peer cannot connect.
     */
    @Test
    public void hybridOnlyNamedGroupsLimitTheDefaultProtocolsToTls13() throws Exception {
        requireHybrid();
        SslContext consumerServer = TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(),
                TlsClientAuthMode.NONE, null, List.of(HYBRID, "NoSuchGroup"));
        assertThat(engineProtocols(consumerServer)).containsExactly("TLSv1.3");
        SslContext companionServer = TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(),
                TlsClientAuthMode.NONE, namedGroups(HYBRID), List.of("secp384r1"));
        assertThat(engineProtocols(companionServer)).containsExactly("TLSv1.3");
        SslContext client = TlsContexts.synthesizeNettyClientFromJdk(clientJdkContextTrustOnly(), false, null,
                List.of(HYBRID));
        assertThat(engineProtocols(client)).containsExactly("TLSv1.3");

        SslContext tls12Client = TlsContexts.synthesizeNettyClientFromJdk(clientJdkContextTrustOnly(), false,
                protocols("TLSv1.2"));
        SSLEngine clientEngine = tls12Client.newEngine(ByteBufAllocator.DEFAULT);
        SSLEngine serverEngine = consumerServer.newEngine(ByteBufAllocator.DEFAULT);
        assertThatThrownBy(() -> handshake(clientEngine, serverEngine)).isInstanceOf(SSLException.class);
    }

    /** The default floor is unchanged without named groups, and with a classical group among them. */
    @Test
    public void defaultProtocolsKeepTls12WithoutNamedGroupsOrWithAClassicalGroup() throws Exception {
        requireHybrid();
        assertThat(engineProtocols(TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(),
                TlsClientAuthMode.NONE, null)))
                .containsExactly("TLSv1.3", "TLSv1.2");
        SslContext withFallback = TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(),
                TlsClientAuthMode.NONE, null, List.of(HYBRID, "secp256r1"));
        assertThat(engineProtocols(withFallback)).containsExactly("TLSv1.3", "TLSv1.2");

        SslContext tls12Client = TlsContexts.synthesizeNettyClientFromJdk(clientJdkContextTrustOnly(), false,
                protocols("TLSv1.2"));
        SSLEngine clientEngine = tls12Client.newEngine(ByteBufAllocator.DEFAULT);
        SSLEngine serverEngine = withFallback.newEngine(ByteBufAllocator.DEFAULT);
        handshake(clientEngine, serverEngine);
        assertThat(clientEngine.getSession().getProtocol()).isEqualTo("TLSv1.2");
    }

    /**
     * A companion that enables TLS 1.2 while the groups in force are the hybrid only asks for two things that
     * exclude each other. The synthesis fails rather than dropping one of them; a companion that pins TLS 1.3
     * is fine.
     */
    @Test
    public void companionProtocolsBeforeTls13AreRejectedWithHybridOnlyNamedGroups() throws Exception {
        requireHybrid();
        assertThatThrownBy(() -> TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(),
                TlsClientAuthMode.NONE, protocols("TLSv1.3", "TLSv1.2"), List.of(HYBRID)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(HYBRID)
                .hasMessageContaining("TLSv1.2");
        assertThatThrownBy(() -> TlsContexts.synthesizeNettyClientFromJdk(clientJdkContextTrustOnly(), false,
                namedGroupsAndProtocols(HYBRID, "TLSv1.2")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(engineProtocols(TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(),
                TlsClientAuthMode.NONE, protocols("TLSv1.3"), List.of(HYBRID))))
                .containsExactly("TLSv1.3");

        // On a rotation the rejected delivery publishes nothing and the last-good context stays.
        CompanionFactory factory = new CompanionFactory(serverJdkContext(), namedGroups(HYBRID));
        List<SslContext> deliveries = new ArrayList<>();
        TlsHandle<SslContext> handle = TlsContextAcquisition.acquireNettyContext(factory, TlsPurpose.BROKER,
                TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL), deliveries::add).join().orElseThrow();
        SslContext lastGood = handle.get();
        factory.rotate(serverJdkContext(), namedGroupsAndProtocols(HYBRID, "TLSv1.2"));
        assertThat(handle.get()).isSameAs(lastGood);
        assertThat(deliveries).containsExactly(lastGood);
        assertThat(engineProtocols(handle.get())).containsExactly("TLSv1.3");
        handle.dispose();
    }

    /**
     * An empty named-groups array is not "the defaults" for {@code SSLParameters}: it leaves an engine
     * without any key exchange group. A companion carrying one is rejected, on a first delivery and on a
     * rotation, where the last-good context stays.
     */
    @Test
    public void emptyCompanionNamedGroupsAreRejected() throws Exception {
        requireNamedGroupsApi();
        assertThatThrownBy(() -> TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(),
                TlsClientAuthMode.NONE, namedGroups(), List.of("secp384r1")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("empty array of named groups");
        assertThatThrownBy(() -> TlsContexts.synthesizeNettyClientFromJdk(clientJdkContextTrustOnly(), false,
                namedGroups()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("empty array of named groups");

        CompanionFactory factory = new CompanionFactory(serverJdkContext(), namedGroups("secp384r1"));
        List<SslContext> deliveries = new ArrayList<>();
        TlsHandle<SslContext> handle = TlsContextAcquisition.acquireNettyContext(factory, TlsPurpose.BROKER,
                TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL), deliveries::add).join().orElseThrow();
        SslContext lastGood = handle.get();
        factory.rotate(serverJdkContext(), namedGroups());
        assertThat(handle.get()).as("the rejected rotation publishes nothing").isSameAs(lastGood);
        assertThat(deliveries).containsExactly(lastGood);
        assertThat(engineNamedGroups(handle)).containsExactly("secp384r1");

        // The rejected companion is not retained either: a rotation that cannot fetch its companion falls
        // back to the last one that produced a context.
        factory.failCompanionRequests();
        factory.rotate(serverJdkContext(), null);
        assertThat(handle.get()).as("the next rotation is published").isNotSameAs(lastGood);
        assertThat(engineNamedGroups(handle)).containsExactly("secp384r1");
        handle.dispose();
    }

    @Test
    public void synthesisSpecWithoutNamedGroupsKeepsTheEngineDefaults() throws Exception {
        assertThat(TlsSynthesisSpec.client(true).namedGroups()).isEmpty();
        assertThat(TlsSynthesisSpec.server(TlsClientAuthMode.REQUIRE).namedGroups()).isEmpty();
        assertThat(new TlsSynthesisSpec(true, TlsClientAuthMode.NONE).namedGroups()).isEmpty();
        assertThat(TlsSynthesisSpec.client(true, null).namedGroups()).isEmpty();

        TlsHandle<SslContext> server = acquireServer(serverJdkContext(), null);
        SSLParameters defaults = serverJdkContext().createSSLEngine().getSSLParameters();
        assertThat(engineNamedGroups(server)).isEqualTo(TlsNamedGroups.getNamedGroups(defaults));
        server.dispose();
    }

    private static TlsHandle<SslContext> acquireServer(SSLContext jdkContext, SSLParameters companion)
            throws Exception {
        return TlsContextAcquisition.acquireNettyContext(new CompanionFactory(jdkContext, companion),
                TlsPurpose.BROKER, TlsSynthesisSpec.server(TlsClientAuthMode.OPTIONAL)).join().orElseThrow();
    }

    private static TlsHandle<SslContext> acquireClient(SSLContext jdkContext, SSLParameters companion)
            throws Exception {
        return TlsContextAcquisition.acquireNettyContext(new CompanionFactory(jdkContext, companion),
                TlsPurpose.CLIENT_DEFAULT, TlsSynthesisSpec.client(false)).join().orElseThrow();
    }

    private static SSLParameters protocols(String... protocols) {
        SSLParameters params = new SSLParameters();
        params.setProtocols(protocols);
        return params;
    }

    private static SSLParameters needClientAuthTls12() {
        SSLParameters params = protocols("TLSv1.2");
        params.setNeedClientAuth(true);
        return params;
    }

    /**
     * A minimal factory that supplies only the JDK {@code SSLContext} (returning {@code empty()} for the Netty
     * class, forcing synthesis) plus a fixed {@code SSLParameters} companion, counting companion requests.
     */
    private static final class CompanionFactory implements PulsarTlsFactory {
        private volatile SSLContext jdkContext;
        private volatile SSLParameters companion;
        private volatile Consumer<SSLContext> sslContextSubscriber;
        private volatile boolean failCompanion;
        private volatile boolean deferCompanion;
        private final List<CompletableFuture<Optional<TlsHandle<SSLParameters>>>> pendingCompanions =
                Collections.synchronizedList(new ArrayList<>());
        private final AtomicInteger jdkHandleDisposals = new AtomicInteger();
        private int companionRequests;

        CompanionFactory(SSLContext jdkContext, SSLParameters companion) {
            this.jdkContext = jdkContext;
            this.companion = companion;
        }

        @Override
        public CompletableFuture<Void> initialize(TlsFactoryInitContext context) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        @SuppressWarnings({"unchecked", "rawtypes"})
        public <T> CompletableFuture<Optional<TlsHandle<T>>> createInstance(TlsPurpose purpose,
                                                                            Class<T> instanceClass) {
            if (instanceClass == SSLParameters.class && failCompanion) {
                companionRequests++;
                return CompletableFuture.failedFuture(new IllegalStateException("companion unavailable"));
            }
            if (instanceClass == SSLParameters.class && deferCompanion) {
                companionRequests++;
                CompletableFuture<Optional<TlsHandle<SSLParameters>>> pending = new CompletableFuture<>();
                pendingCompanions.add(pending);
                return (CompletableFuture) pending;
            }
            return CompletableFuture.completedFuture(instanceFor(instanceClass));
        }

        /** Make subsequent one-shot {@code SSLParameters} companion requests complete exceptionally. */
        void failCompanionRequests() {
            this.failCompanion = true;
        }

        /** Leave subsequent companion requests uncompleted; complete them manually (possibly out of order). */
        void deferCompanionRequests() {
            this.deferCompanion = true;
        }

        void completePendingCompanion(int index, SSLParameters params) {
            pendingCompanions.get(index).complete(Optional.of(handleOf(params)));
        }

        @Override
        @SuppressWarnings("unchecked")
        public <T> CompletableFuture<Optional<TlsHandle<T>>> createInstance(
                TlsPurpose purpose, Class<T> instanceClass, Consumer<T> onLoadOrReload) {
            if (instanceClass == SSLContext.class) {
                this.sslContextSubscriber = (Consumer<SSLContext>) onLoadOrReload;
            }
            Optional<TlsHandle<T>> instance = instanceFor(instanceClass);
            instance.ifPresent(handle -> onLoadOrReload.accept(handle.get()));
            return CompletableFuture.completedFuture(instance);
        }

        /** Push a new material + engine-policy delivery to the SSLContext subscriber, simulating a rotation. */
        void rotate(SSLContext newContext, SSLParameters newCompanion) {
            this.jdkContext = newContext;
            this.companion = newCompanion;
            sslContextSubscriber.accept(newContext);
        }

        @SuppressWarnings("unchecked")
        private <T> Optional<TlsHandle<T>> instanceFor(Class<T> instanceClass) {
            if (instanceClass == SSLContext.class) {
                SSLContext context = jdkContext;
                return Optional.of((TlsHandle<T>) new TlsHandle<SSLContext>() {
                    @Override
                    public SSLContext get() {
                        return context;
                    }

                    @Override
                    public void dispose() {
                        jdkHandleDisposals.incrementAndGet();
                    }
                });
            }
            if (instanceClass == SSLParameters.class) {
                companionRequests++;
                return Optional.of((TlsHandle<T>) handleOf(companion));
            }
            // Netty SslContext and anything else: unsupported -> the framework synthesizes from the SSLContext.
            return Optional.empty();
        }

        private static <V> TlsHandle<V> handleOf(V value) {
            return new TlsHandle<>() {
                @Override
                public V get() {
                    return value;
                }

                @Override
                public void dispose() {
                }
            };
        }

        @Override
        public void close() {
        }
    }

    @Test
    public void consumerClientAuthModeAppliesWithoutCompanion() throws Exception {
        for (TlsClientAuthMode mode : TlsClientAuthMode.values()) {
            SSLEngine engine = TlsContexts.synthesizeNettyServerFromJdk(serverJdkContext(), mode, null)
                    .newEngine(ByteBufAllocator.DEFAULT);
            assertThat(engine.getNeedClientAuth()).as("need, %s", mode)
                    .isEqualTo(mode == TlsClientAuthMode.REQUIRE);
            assertThat(engine.getWantClientAuth()).as("want, %s", mode)
                    .isEqualTo(mode == TlsClientAuthMode.OPTIONAL);
        }
    }
}
