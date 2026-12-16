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
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslProvider;
import io.netty.util.ReferenceCountUtil;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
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
        return TlsPolicy.builder()
                .trustCertsFilePath(CA)
                .certificateFilePath(SERVER_CERT)
                .keyFilePath(SERVER_KEY)
                .jsseProvider(engine.jsseProvider)
                .namedGroups(namedGroups)
                .build();
    }

    private static TlsPolicy clientPolicy(Engine engine, List<String> namedGroups) {
        return TlsPolicy.builder()
                .trustCertsFilePath(CA)
                .enableHostnameVerification(false)
                .jsseProvider(engine.jsseProvider)
                .namedGroups(namedGroups)
                .build();
    }

    /**
     * Build the contexts through the production path ({@link TlsContexts}) and run one in-memory handshake.
     *
     * @return whether the handshake completed
     */
    static boolean handshakes(Engine clientEngine, List<String> clientGroups, Engine serverEngine,
                              List<String> serverGroups) throws Exception {
        TlsPolicy serverPolicy = serverPolicy(serverEngine, serverGroups);
        TlsPolicy clientPolicy = clientPolicy(clientEngine, clientGroups);
        SslContext server = TlsContexts.buildNettyServerContext(
                new TlsMaterialSource(serverPolicy).refresh().material(), serverPolicy, serverEngine.provider,
                TlsClientAuthMode.NONE);
        SslContext client = TlsContexts.buildNettyClientContext(
                new TlsMaterialSource(clientPolicy).refresh().material(), clientPolicy, clientEngine.provider);
        SSLEngine clientSslEngine = client.newEngine(ByteBufAllocator.DEFAULT);
        SSLEngine serverSslEngine = server.newEngine(ByteBufAllocator.DEFAULT);
        try {
            handshake(clientSslEngine, serverSslEngine);
            assertThat(clientSslEngine.getSession().getProtocol()).isEqualTo("TLSv1.3");
            return true;
        } catch (SSLException e) {
            return false;
        } finally {
            ReferenceCountUtil.release(clientSslEngine);
            ReferenceCountUtil.release(serverSslEngine);
            ReferenceCountUtil.release(client);
            ReferenceCountUtil.release(server);
        }
    }
}
