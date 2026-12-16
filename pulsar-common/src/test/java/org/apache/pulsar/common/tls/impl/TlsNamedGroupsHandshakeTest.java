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
import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.OpenSslContextOption;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.netty.util.ReferenceCountUtil;
import java.security.Provider;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import org.apache.pulsar.common.tls.TlsClientAuthMode;
import org.apache.pulsar.common.util.tls.JcaProviders;
import org.apache.pulsar.common.util.tls.JdkSslContexts;
import org.apache.pulsar.common.util.tls.PemReader;
import org.apache.pulsar.common.util.tls.TlsNamedGroups;
import org.apache.pulsar.tls.TlsPolicy;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Post-quantum key exchange on the TLS engines Pulsar builds contexts for: Netty's OpenSSL engine
 * (BoringSSL), the JDK engine on the platform JSSE provider, and the JDK engine on Conscrypt.
 *
 * <p>A handshake does not report the negotiated group, so the tests pin one side to the hybrid
 * {@code X25519MLKEM768} group only: a handshake with an unpinned peer then succeeds only when that peer
 * offers (as a client) or accepts (as a server) the hybrid by default. A peer pinned to a classical group
 * must fail against it, which shows the pinning is in force.
 */
public class TlsNamedGroupsHandshakeTest {

    static final String HYBRID = "X25519MLKEM768";
    // The hybrid groups standardized for TLS 1.3; the JDK enables only the first one by default.
    static final List<String> HYBRIDS = List.of(HYBRID, "SecP256r1MLKEM768", "SecP384r1MLKEM1024");

    private static final String CA = resource("certificate-authority/certs/ca.cert.pem");
    private static final String SERVER_CERT = resource("certificate-authority/server-keys/broker.cert.pem");
    private static final String SERVER_KEY = resource("certificate-authority/server-keys/broker.key-pk8.pem");

    enum Engine {
        OPENSSL(SslProvider.OPENSSL_REFCNT, null),
        JDK(SslProvider.JDK, null),
        CONSCRYPT(SslProvider.JDK, "Conscrypt");

        final SslProvider provider;
        final String jsseProvider;

        Engine(SslProvider provider, String jsseProvider) {
            this.provider = provider;
            this.jsseProvider = jsseProvider;
        }

        boolean supportsHybrid() {
            return switch (this) {
                case OPENSSL -> OpenSsl.isAvailable();
                case CONSCRYPT -> JcaProviders.ensureConscryptRegistered();
                case JDK -> jdkSupportsHybrid();
            };
        }
    }

    private static boolean jdkSupportsHybrid() {
        if (!TlsNamedGroups.isSslParametersNamedGroupsSupported()) {
            return false;
        }
        try {
            String[] supported = TlsNamedGroups.getNamedGroups(SSLContext.getDefault().getSupportedSSLParameters());
            return supported != null && Arrays.asList(supported).contains(HYBRID);
        } catch (Exception e) {
            return false;
        }
    }

    private static Engine require(Engine engine) {
        if (!engine.supportsHybrid()) {
            throw new SkipException(engine + " has no " + HYBRID + " support on this platform (Java "
                    + Runtime.version() + ")");
        }
        return engine;
    }

    @DataProvider
    public static Object[][] enginePairs() {
        List<Object[]> pairs = new ArrayList<>();
        for (Engine client : Engine.values()) {
            for (Engine server : Engine.values()) {
                pairs.add(new Object[] {client, server});
            }
        }
        return pairs.toArray(new Object[0][]);
    }

    @DataProvider
    public static Object[][] engines() {
        return Arrays.stream(Engine.values()).map(engine -> new Object[] {engine}).toArray(Object[][]::new);
    }

    @DataProvider
    public static Object[][] engineHybrids() {
        List<Object[]> cases = new ArrayList<>();
        for (Engine engine : Engine.values()) {
            for (String group : HYBRIDS) {
                cases.add(new Object[] {engine, group});
            }
        }
        return cases.toArray(new Object[0][]);
    }

    /**
     * Whether the engine implements the group, found out with the engine's own API rather than with the code
     * under test: Netty's OpenSSL engine rejects a context for a group it does not know, and two JSSE engines
     * pinned to the group either complete a handshake or not.
     */
    private static boolean implementsGroup(Engine engine, String group) throws Exception {
        if (engine == Engine.OPENSSL) {
            try {
                ReferenceCountUtil.release(SslContextBuilder.forClient().sslProvider(engine.provider)
                        .option(OpenSslContextOption.GROUPS, new String[] {group}).build());
                return true;
            } catch (SSLException | IllegalArgumentException e) {
                return false;
            }
        }
        Provider provider = JcaProviders.resolveNamedProvider(engine.jsseProvider);
        X509Certificate[] ca = PemReader.loadCertificatesFromPemFile(CA);
        SSLEngine server = JdkSslContexts.createSslContextWithProvider(false, ca,
                PemReader.loadCertificatesFromPemFile(SERVER_CERT), PemReader.loadPrivateKeyFromPemFile(SERVER_KEY),
                provider).createSSLEngine();
        SSLEngine client = JdkSslContexts.createSslContextWithProvider(false, ca, (KeyManager[]) null, provider)
                .createSSLEngine();
        try {
            server.setUseClientMode(false);
            client.setUseClientMode(true);
            for (SSLEngine sslEngine : List.of(client, server)) {
                SSLParameters parameters = sslEngine.getSSLParameters();
                TlsNamedGroups.setNamedGroups(parameters, new String[] {group});
                sslEngine.setSSLParameters(parameters);
            }
            handshake(client, server);
            return true;
        } catch (SSLException | IllegalArgumentException e) {
            return false;
        } finally {
            client.closeOutbound();
            server.closeOutbound();
        }
    }

    /**
     * Every hybrid group an engine implements can be configured, also one the engine does not enable by
     * default (on the JDK engine, every hybrid but {@code X25519MLKEM768}).
     */
    @Test(dataProvider = "engineHybrids")
    public void configuredHybridGroupIsNegotiated(Engine engine, String group) throws Exception {
        require(engine);
        if (!implementsGroup(engine, group)) {
            throw new SkipException(engine + " does not implement " + group + " (Java " + Runtime.version() + ")");
        }
        assertThat(handshakes(engine, List.of(group), engine, List.of(group)))
                .as("%s peers restricted to %s must complete a handshake", engine, group)
                .isTrue();
        String otherHybrid = group.equals(HYBRID) ? "SecP256r1MLKEM768" : HYBRID;
        if (implementsGroup(engine, otherHybrid)) {
            assertThat(handshakes(engine, List.of(otherHybrid), engine, List.of(group)))
                    .as("a %s server restricted to %s must reject a client offering only %s", engine, group,
                            otherHybrid)
                    .isFalse();
        }
    }

    /** The case the JDK's enabled defaults hide: a group the JDK implements without enabling it. */
    @Test
    public void jdkGroupAbsentFromDefaultsIsSupported() throws Exception {
        String group = "SecP256r1MLKEM768";
        if (!TlsNamedGroups.isSslParametersNamedGroupsSupported() || !implementsGroup(Engine.JDK, group)) {
            throw new SkipException("The JDK TLS provider does not implement " + group + " (Java "
                    + Runtime.version() + ")");
        }
        SSLContext context = SSLContext.getDefault();
        assertThat(TlsNamedGroups.getNamedGroups(context.getSupportedSSLParameters()))
                .as("the JDK does not enable %s by default", group)
                .doesNotContain(group);
        assertThat(TlsNamedGroups.filterSupported(context, List.of(group))).containsExactly(group);
    }

    @Test(dataProvider = "enginePairs")
    public void defaultClientOffersHybridKeyExchange(Engine client, Engine server) throws Exception {
        require(client);
        require(server);
        assertThat(handshakes(client, List.of(), server, List.of(HYBRID)))
                .as("a %s client with default groups must offer %s to a %s server", client, HYBRID, server)
                .isTrue();
    }

    @Test(dataProvider = "enginePairs")
    public void defaultServerAcceptsHybridKeyExchange(Engine client, Engine server) throws Exception {
        require(client);
        require(server);
        assertThat(handshakes(client, List.of(HYBRID), server, List.of()))
                .as("a %s server with default groups must accept %s from a %s client", server, HYBRID, client)
                .isTrue();
    }

    @Test(dataProvider = "enginePairs")
    public void hybridOnlyPeerRejectsClassicalOnlyPeer(Engine client, Engine server) throws Exception {
        require(client);
        require(server);
        assertThat(handshakes(client, List.of("x25519"), server, List.of(HYBRID)))
                .as("a hybrid-only %s server must reject a classical-only %s client", server, client)
                .isFalse();
        assertThat(handshakes(client, List.of(HYBRID), server, List.of("x25519")))
                .as("a hybrid-only %s client must reject a classical-only %s server", client, server)
                .isFalse();
    }

    @Test(dataProvider = "engines")
    public void unsupportedGroupsAreSkipped(Engine engine) throws Exception {
        require(engine);
        assertThat(handshakes(engine, List.of("NoSuchGroup", HYBRID), engine, List.of(HYBRID))).isTrue();
    }

    /** A group listed twice must not break the context: JSSE rejects a repeated name per engine. */
    @Test(dataProvider = "engines")
    public void duplicateGroupsAreUsedOnce(Engine engine) throws Exception {
        require(engine);
        assertThat(handshakes(engine, List.of(HYBRID, "x25519", HYBRID), engine, List.of(HYBRID, HYBRID)))
                .isTrue();
    }

    @Test(dataProvider = "engines")
    public void noSupportedGroupFailsTheBuild(Engine engine) throws Exception {
        require(engine);
        TlsPolicy policy = serverPolicy(engine, List.of("NoSuchGroup"));
        TlsMaterial material = new TlsMaterialSource(policy).refresh().material();
        assertThatThrownBy(() -> TlsContexts.buildNettyServerContext(material, policy, engine.provider,
                TlsClientAuthMode.NONE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("NoSuchGroup");
    }

    // ---- post-quantum groups exist only in TLS 1.3: a context restricted to them must not speak TLS 1.2,
    // where the key exchange would use none of them ----

    private static final List<String> TLS12 = List.of("TLSv1.2");

    /**
     * TLS 1.2 stays enabled by default, and in TLS 1.2 a peer restricted to post-quantum groups would fall
     * back to a key exchange without any of them (finite-field Diffie-Hellman with the JDK provider). So a
     * server restricted to the hybrid group must not complete a handshake with a TLS 1.2 client.
     */
    @Test(dataProvider = "enginePairs")
    public void hybridOnlyServerRejectsTls12Client(Engine client, Engine server) throws Exception {
        require(client);
        require(server);
        assertThat(negotiate(client, clientPolicy(client, List.of(), TLS12), server,
                serverPolicy(server, List.of(HYBRID))))
                .as("a hybrid-only %s server must reject a TLS 1.2 %s client", server, client)
                .isNull();
    }

    @Test(dataProvider = "enginePairs")
    public void hybridOnlyClientRejectsTls12Server(Engine client, Engine server) throws Exception {
        require(client);
        require(server);
        assertThat(negotiate(client, clientPolicy(client, List.of(HYBRID)), server,
                serverPolicy(server, List.of(), TLS12)))
                .as("a hybrid-only %s client must reject a TLS 1.2 %s server", client, server)
                .isNull();
    }

    /** The defaults are untouched: without configured groups TLS 1.2 is still negotiated. */
    @Test(dataProvider = "enginePairs")
    public void defaultGroupsStillAcceptTls12(Engine client, Engine server) throws Exception {
        require(client);
        require(server);
        assertThat(negotiate(client, clientPolicy(client, List.of(), TLS12), server,
                serverPolicy(server, List.of())))
                .isEqualTo("TLSv1.2");
        assertThat(negotiate(client, clientPolicy(client, List.of()), server,
                serverPolicy(server, List.of(), TLS12)))
                .isEqualTo("TLSv1.2");
    }

    /** A classical group next to the hybrid one is a configured fallback, also for TLS 1.2. */
    @Test(dataProvider = "enginePairs")
    public void hybridWithClassicalFallbackStillAcceptsTls12(Engine client, Engine server) throws Exception {
        require(client);
        require(server);
        assertThat(negotiate(client, clientPolicy(client, List.of(), TLS12), server,
                serverPolicy(server, List.of(HYBRID, "secp256r1"))))
                .isEqualTo("TLSv1.2");
    }

    @Test(dataProvider = "engines")
    public void hybridOnlyContextEnablesOnlyTls13(Engine engine) throws Exception {
        require(engine);
        // An unsupported classical name does not keep TLS 1.2: only the groups in force count.
        TlsPolicy serverPolicy = serverPolicy(engine, List.of(HYBRID, "NoSuchGroup"));
        TlsPolicy clientPolicy = clientPolicy(engine, List.of(HYBRID), List.of("TLSv1.3"));
        SslContext server = TlsContexts.buildNettyServerContext(
                new TlsMaterialSource(serverPolicy).refresh().material(), serverPolicy, engine.provider,
                TlsClientAuthMode.NONE);
        SslContext client = TlsContexts.buildNettyClientContext(
                new TlsMaterialSource(clientPolicy).refresh().material(), clientPolicy, engine.provider);
        SSLEngine serverEngine = server.newEngine(ByteBufAllocator.DEFAULT);
        SSLEngine clientEngine = client.newEngine(ByteBufAllocator.DEFAULT);
        try {
            // Netty's OpenSSL engine also lists the SSLv2Hello pseudo-protocol, which is no protocol version.
            assertThat(serverEngine.getEnabledProtocols()).as("no protocols configured")
                    .contains("TLSv1.3").doesNotContain("TLSv1.2", "TLSv1.1", "TLSv1", "SSLv3");
            assertThat(clientEngine.getEnabledProtocols()).as("TLSv1.3 configured")
                    .contains("TLSv1.3").doesNotContain("TLSv1.2", "TLSv1.1", "TLSv1", "SSLv3");
        } finally {
            ReferenceCountUtil.release(serverEngine);
            ReferenceCountUtil.release(clientEngine);
            ReferenceCountUtil.release(server);
            ReferenceCountUtil.release(client);
        }
    }

    /**
     * Configuring a protocol older than TLS 1.3 together with post-quantum groups only asks for two things
     * that exclude each other, so the context is not built.
     */
    @Test(dataProvider = "engines")
    public void hybridOnlyGroupsWithConfiguredTls12FailTheBuild(Engine engine) throws Exception {
        require(engine);
        TlsPolicy serverPolicy = serverPolicy(engine, List.of(HYBRID), List.of("TLSv1.3", "TLSv1.2"));
        TlsMaterial serverMaterial = new TlsMaterialSource(serverPolicy).refresh().material();
        assertThatThrownBy(() -> TlsContexts.buildNettyServerContext(serverMaterial, serverPolicy, engine.provider,
                TlsClientAuthMode.NONE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(HYBRID)
                .hasMessageContaining("TLSv1.2");
        TlsPolicy clientPolicy = clientPolicy(engine, List.of(HYBRID), TLS12);
        TlsMaterial clientMaterial = new TlsMaterialSource(clientPolicy).refresh().material();
        assertThatThrownBy(() -> TlsContexts.buildNettyClientContext(clientMaterial, clientPolicy, engine.provider))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TLSv1.2");
    }

    /** A custom factory's {@code SSLParameters} companion carries named groups to synthesized engines. */
    @Test
    public void synthesizedContextAppliesCompanionNamedGroups() throws Exception {
        if (!TlsNamedGroups.isSslParametersNamedGroupsSupported()) {
            throw new SkipException("SSLParameters named groups need Java 20+");
        }
        SSLParameters companion = new SSLParameters();
        TlsNamedGroups.setNamedGroups(companion, new String[] {"secp384r1"});
        SSLContext jdkContext = JdkSslContexts.createSslContext(false, PemReader.loadCertificatesFromPemFile(CA),
                null);
        SslContext client = TlsContexts.synthesizeNettyClientFromJdk(jdkContext, false, companion);
        SslContext server = TlsContexts.synthesizeNettyServerFromJdk(jdkContext, TlsClientAuthMode.NONE, companion);
        assertThat(TlsNamedGroups.getNamedGroups(client.newEngine(ByteBufAllocator.DEFAULT).getSSLParameters()))
                .containsExactly("secp384r1");
        assertThat(TlsNamedGroups.getNamedGroups(server.newEngine(ByteBufAllocator.DEFAULT).getSSLParameters()))
                .containsExactly("secp384r1");
    }

    private static TlsPolicy serverPolicy(Engine engine, List<String> namedGroups) {
        return serverPolicy(engine, namedGroups, List.of());
    }

    private static TlsPolicy serverPolicy(Engine engine, List<String> namedGroups, List<String> protocols) {
        return TlsPolicy.builder()
                .trustCertsFilePath(CA)
                .certificateFilePath(SERVER_CERT)
                .keyFilePath(SERVER_KEY)
                .jsseProvider(engine.jsseProvider)
                .namedGroups(namedGroups)
                .protocols(protocols)
                .build();
    }

    private static TlsPolicy clientPolicy(Engine engine, List<String> namedGroups) {
        return clientPolicy(engine, namedGroups, List.of());
    }

    private static TlsPolicy clientPolicy(Engine engine, List<String> namedGroups, List<String> protocols) {
        return TlsPolicy.builder()
                .trustCertsFilePath(CA)
                .enableHostnameVerification(false)
                .jsseProvider(engine.jsseProvider)
                .namedGroups(namedGroups)
                .protocols(protocols)
                .build();
    }

    /**
     * Build the contexts through the production path ({@link TlsContexts}) and run one in-memory handshake.
     *
     * @return whether the handshake completed
     */
    static boolean handshakes(Engine clientEngine, List<String> clientGroups, Engine serverEngine,
                              List<String> serverGroups) throws Exception {
        String protocol = negotiate(clientEngine, clientPolicy(clientEngine, clientGroups), serverEngine,
                serverPolicy(serverEngine, serverGroups));
        if (protocol != null) {
            assertThat(protocol).isEqualTo("TLSv1.3");
        }
        return protocol != null;
    }

    /**
     * Build the contexts through the production path ({@link TlsContexts}) and run one in-memory handshake.
     *
     * @return the negotiated protocol version, or {@code null} when the handshake failed
     */
    static String negotiate(Engine clientEngine, TlsPolicy clientPolicy, Engine serverEngine,
                            TlsPolicy serverPolicy) throws Exception {
        SslContext server = TlsContexts.buildNettyServerContext(
                new TlsMaterialSource(serverPolicy).refresh().material(), serverPolicy, serverEngine.provider,
                TlsClientAuthMode.NONE);
        SslContext client = TlsContexts.buildNettyClientContext(
                new TlsMaterialSource(clientPolicy).refresh().material(), clientPolicy, clientEngine.provider);
        SSLEngine clientSslEngine = client.newEngine(ByteBufAllocator.DEFAULT);
        SSLEngine serverSslEngine = server.newEngine(ByteBufAllocator.DEFAULT);
        try {
            handshake(clientSslEngine, serverSslEngine);
            return clientSslEngine.getSession().getProtocol();
        } catch (SSLException e) {
            return null;
        } finally {
            ReferenceCountUtil.release(clientSslEngine);
            ReferenceCountUtil.release(serverSslEngine);
            ReferenceCountUtil.release(client);
            ReferenceCountUtil.release(server);
        }
    }
}
