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
import static org.apache.pulsar.common.tls.impl.TlsTestSupport.initContext;
import static org.apache.pulsar.common.tls.impl.TlsTestSupport.resource;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.OpenSslContextOption;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import java.io.File;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import org.apache.pulsar.tls.TlsPolicy;
import org.apache.pulsar.tls.TlsPurpose;
import org.testng.SkipException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Verifies that TLS clients built by {@link FileBasedTlsFactory} negotiate the hybrid post-quantum key exchange
 * {@code X25519MLKEM768} (TLS 1.3) without any group configuration, and still fall back to a classical group
 * against a server that does not offer it.
 *
 * <p>The peer is a server restricted to a given list of key-exchange groups, so a successful handshake against a
 * hybrid-only server proves the client offered the hybrid group. The negotiated group itself cannot be read back
 * through {@code SSLEngine} / {@code SSLSession}, which is why the tests assert by enforcement rather than by
 * inspecting the handshake.
 */
public class PostQuantumKeyExchangeTest {

    private static final String HYBRID = "X25519MLKEM768";
    private static final String CLASSICAL = "x25519";

    private static final String RSA_CA = resource("certificate-authority/certs/ca.cert.pem");
    private static final String BROKER_CERT = resource("certificate-authority/server-keys/broker.cert.pem");
    private static final String BROKER_KEY = resource("certificate-authority/server-keys/broker.key-pk8.pem");

    private ScheduledExecutorService scheduler;
    private final Executor directExecutor = Runnable::run;

    @BeforeMethod
    public void setUp() {
        scheduler = Executors.newSingleThreadScheduledExecutor();
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() {
        scheduler.shutdownNow();
    }

    /**
     * The native (BoringSSL) engine, which is what Pulsar's components select by default when netty-tcnative is
     * available, offers the hybrid on any JDK.
     */
    @Test
    public void nativeEngineClientReachesHybridOnlyServer() throws Exception {
        assumeNativeOpenSsl();
        FileBasedTlsFactory client = clientFactory(TlsPolicy.builder().trustCertsFilePath(RSA_CA)
                .enableHostnameVerification(false).build(), SslProvider.OPENSSL_REFCNT);

        SSLEngine clientEngine = clientEngine(client);
        assertThat(clientEngine.getClass().getName()).as("the native engine was selected").contains("OpenSsl");

        handshake(clientEngine, serverEngine(HYBRID));
        client.close();
    }

    @Test
    public void nativeEngineClientFallsBackToClassicalAgainstServerWithoutHybrid() throws Exception {
        assumeNativeOpenSsl();
        FileBasedTlsFactory client = clientFactory(TlsPolicy.builder().trustCertsFilePath(RSA_CA)
                .enableHostnameVerification(false).build(), SslProvider.OPENSSL_REFCNT);

        handshake(clientEngine(client), serverEngine(CLASSICAL));
        client.close();
    }

    /** Control: proves the hybrid-only server really refuses a client that cannot offer the hybrid group. */
    @Test
    public void hybridOnlyServerRefusesClassicalOnlyClient() throws Exception {
        assumeNativeOpenSsl();
        SslContext classicalOnlyClient = SslContextBuilder.forClient()
                .sslProvider(SslProvider.OPENSSL)
                .trustManager(InsecureTrustManagerFactory.INSTANCE)
                .protocols("TLSv1.3")
                .option(OpenSslContextOption.GROUPS, new String[] {CLASSICAL})
                .build();
        SSLEngine clientEngine = classicalOnlyClient.newEngine(ByteBufAllocator.DEFAULT);

        assertThatThrownBy(() -> handshake(clientEngine, serverEngine(HYBRID)))
                .isInstanceOf(SSLException.class);
    }

    /**
     * The JDK engine offers the hybrid only on JDK builds that implement it (JEP 527, JDK 27 and its backports
     * such as 25.0.5). Elsewhere it silently falls back to classical groups, so this runs only where the running
     * JDK advertises the group.
     */
    @Test
    public void jdkEngineClientReachesHybridOnlyServerOnCapableJdk() throws Exception {
        assumeNativeOpenSsl(); // the hybrid-only peer is a native server
        if (!jdkSupportsNamedGroup(HYBRID)) {
            throw new SkipException("The JDK in use does not support " + HYBRID + " in its JSSE provider");
        }
        FileBasedTlsFactory client = clientFactory(TlsPolicy.builder().trustCertsFilePath(RSA_CA)
                .enableHostnameVerification(false).jsseProvider("SunJSSE").build(), SslProvider.JDK);

        handshake(clientEngine(client), serverEngine(HYBRID));
        client.close();
    }

    private FileBasedTlsFactory clientFactory(TlsPolicy policy, SslProvider engine) {
        FileBasedTlsFactory factory = new FileBasedTlsFactory(Map.of(TlsPurpose.CLIENT_DEFAULT, policy),
                FileBasedTlsFactorySettings.builder().engineProvider(engine).build());
        factory.initialize(initContext(scheduler, directExecutor)).join();
        return factory;
    }

    private static SSLEngine clientEngine(FileBasedTlsFactory factory) {
        SslContext ctx = (SslContext) factory.createInstance(TlsPurpose.CLIENT_DEFAULT, SslContext.class)
                .join().orElseThrow().get();
        SSLEngine engine = ctx.newEngine(ByteBufAllocator.DEFAULT);
        engine.setUseClientMode(true);
        return engine;
    }

    /** A native TLS 1.3 server that accepts only the given key-exchange group. */
    private static SSLEngine serverEngine(String group) throws SSLException {
        SslContext ctx = SslContextBuilder.forServer(new File(BROKER_CERT), new File(BROKER_KEY))
                .sslProvider(SslProvider.OPENSSL)
                .protocols("TLSv1.3")
                .clientAuth(ClientAuth.NONE)
                .option(OpenSslContextOption.GROUPS, new String[] {group})
                .build();
        SSLEngine engine = ctx.newEngine(ByteBufAllocator.DEFAULT);
        engine.setUseClientMode(false);
        return engine;
    }

    private static void assumeNativeOpenSsl() {
        if (!OpenSsl.isAvailable()) {
            throw new SkipException("Native OpenSSL (netty-tcnative) not available in this environment");
        }
    }

    /** {@code SSLParameters#getNamedGroups} exists from JDK 20 and the test is compiled for an older release. */
    private static boolean jdkSupportsNamedGroup(String group) throws Exception {
        Method getNamedGroups;
        try {
            getNamedGroups = SSLParameters.class.getMethod("getNamedGroups");
        } catch (NoSuchMethodException e) {
            return false;
        }
        String[] groups = (String[]) getNamedGroups.invoke(SSLContext.getDefault().getSupportedSSLParameters());
        return groups != null && Arrays.asList(groups).contains(group);
    }
}
