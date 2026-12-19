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
package org.apache.pulsar.proxy.server;

import static org.apache.pulsar.proxy.server.ProxyServiceStarterTest.getArgs;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.google.common.base.Throwables;
import io.netty.handler.ssl.OpenSsl;
import java.net.URI;
import java.security.Provider;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import lombok.Cleanup;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.util.tls.JcaProviders;
import org.apache.pulsar.common.util.tls.JdkSslContexts;
import org.apache.pulsar.common.util.tls.PemReader;
import org.apache.pulsar.common.util.tls.TlsNamedGroups;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Post-quantum key exchange end to end: every TLS listener of the broker (binary and HTTPS) and of the proxy
 * (binary and HTTPS) accepts only the hybrid {@code X25519MLKEM768} group, so each connection below completes
 * only when its client side offers the hybrid group. The Pulsar client, the admin client and the proxy's
 * connections to the broker keep their default groups, which shows they negotiate post-quantum key exchange
 * by default.
 *
 * <p>The listeners can only start on TLS engines that implement the hybrid group, so the class is skipped
 * before anything starts when the engine of the binary listeners (Netty's OpenSSL engine, else the JDK
 * provider) or of the HTTPS listeners (Conscrypt, else the JDK provider) does not: a Java 21 JVM without
 * netty-tcnative or without Conscrypt. With both engines present the class runs on Java 21 too, and only the
 * tests whose client side is the JDK provider are skipped there.
 */
public class ProxyPostQuantumTlsTest extends MockedPulsarServiceBaseTest {

    private static final String HYBRID = "X25519MLKEM768";

    private ProxyServiceStarter serviceStarter;
    private String proxyServiceUrlTls;
    private String proxyWebServiceUrlTls;

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setWebServicePortTls(Optional.of(0));
        conf.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        // Both broker listeners: the web one falls back to tlsNamedGroups.
        conf.setTlsNamedGroups(List.of(HYBRID));
    }

    @Override
    @BeforeClass
    protected void setup() throws Exception {
        // Before anything starts: a hybrid-only listener fails to start on an engine without the hybrid group.
        if (!defaultEngineSupportsHybrid()) {
            throw new SkipException("The TLS engine of the binary listeners and of the clients ("
                    + (OpenSsl.isAvailable() ? "Netty's OpenSSL engine"
                    : "the JDK provider, as Netty's OpenSSL engine is not available")
                    + ") has no " + HYBRID + " support (Java " + Runtime.version() + ")");
        }
        if (!webEngineSupportsHybrid()) {
            throw new SkipException("The TLS provider of the HTTPS listeners ("
                    + (JcaProviders.CONSCRYPT_PROVIDER != null ? "Conscrypt"
                    : "the JDK provider, as Conscrypt is not usable")
                    + ") has no " + HYBRID + " support (Java " + Runtime.version() + ")");
        }
        internalSetup();
        setupDefaultTenantAndNamespace();
        // brokerClientTlsNamedGroups stays empty, so the proxy's connections to the hybrid-only broker use the
        // default groups.
        serviceStarter = startProxy(List.of());
        proxyServiceUrlTls = serviceUrlTls(serviceStarter);
        proxyWebServiceUrlTls = webServiceUrlTls(serviceStarter);
    }

    private ProxyServiceStarter startProxy(List<String> brokerClientTlsNamedGroups) throws Exception {
        ProxyServiceStarter starter = new ProxyServiceStarter(getArgs(), null, true);
        ProxyConfiguration config = starter.getConfig();
        config.setBrokerServiceURLTLS(pulsar.getBrokerServiceUrlTls());
        config.setBrokerWebServiceURLTLS(pulsar.getWebServiceAddressTls());
        config.setTlsEnabledWithBroker(true);
        config.setBrokerClientTrustCertsFilePath(CA_CERT_FILE_PATH);
        config.setServicePort(Optional.empty());
        config.setServicePortTls(Optional.of(0));
        config.setWebServicePort(Optional.empty());
        config.setWebServicePortTls(Optional.of(0));
        config.setTlsCertificateFilePath(PROXY_CERT_FILE_PATH);
        config.setTlsKeyFilePath(PROXY_KEY_FILE_PATH);
        config.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
        // Both proxy listeners: the web one falls back to tlsNamedGroups.
        config.setTlsNamedGroups(List.of(HYBRID));
        config.setBrokerClientTlsNamedGroups(brokerClientTlsNamedGroups);
        config.setBrokerProxyAllowedTargetPorts("*");
        config.setClusterName(configClusterName);
        // The proxy certificate is issued for localhost.
        config.setAdvertisedAddress("localhost");
        starter.start();
        return starter;
    }

    private static String serviceUrlTls(ProxyServiceStarter starter) {
        return starter.getProxyService().getServiceUrlTls();
    }

    private static String webServiceUrlTls(ProxyServiceStarter starter) {
        return "https://localhost:" + starter.getServer().getListenPortHTTPS().get();
    }

    @Override
    @AfterClass(alwaysRun = true)
    protected void cleanup() throws Exception {
        internalCleanup();
        if (serviceStarter != null) {
            serviceStarter.close();
        }
    }

    // ---- which TLS engines of this JVM implement the hybrid group ----

    /**
     * The engine of the binary listeners and of the Pulsar and admin clients when no provider is configured:
     * Netty's OpenSSL engine when netty-tcnative is available, else the JDK provider.
     */
    private static boolean defaultEngineSupportsHybrid() throws Exception {
        if (!OpenSsl.isAvailable()) {
            return jsseSupportsHybrid(null);
        }
        try {
            TlsNamedGroups.filterSupportedByOpenSsl(List.of(HYBRID));
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /** The provider of the HTTPS listeners when none is configured: Conscrypt when usable, else the JDK's. */
    private static boolean webEngineSupportsHybrid() throws Exception {
        return jsseSupportsHybrid(JcaProviders.CONSCRYPT_PROVIDER);
    }

    /** The JDK provider: the proxy's HTTP client to the broker, and the clients below that select it. */
    private static boolean jdkSupportsHybrid() throws Exception {
        return jsseSupportsHybrid(null);
    }

    /**
     * @param provider the JSSE provider, or {@code null} for the JDK's default
     */
    private static boolean jsseSupportsHybrid(Provider provider) throws Exception {
        if (!TlsNamedGroups.isSslParametersNamedGroupsSupported()) {
            return false;
        }
        SSLContext context;
        if (provider == null) {
            context = SSLContext.getDefault();
        } else {
            context = SSLContext.getInstance("TLS", provider);
            context.init(null, null, null);
        }
        try {
            TlsNamedGroups.filterSupported(context, List.of(HYBRID));
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static void requireJdkHybridSupport() throws Exception {
        if (!jdkSupportsHybrid()) {
            throw new SkipException("The JDK TLS provider has no " + HYBRID + " support (Java "
                    + Runtime.version() + ")");
        }
    }

    private void produceAndConsume(PulsarClient client, String topic) throws Exception {
        @Cleanup
        Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscribe();
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.STRING).topic(topic).create();
        producer.send("hello");
        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).isNotNull();
        assertThat(message.getValue()).isEqualTo("hello");
    }

    private static final List<String> DEFAULT_GROUPS = List.of();
    private static final List<String> CLASSICAL_ONLY = List.of("x25519", "secp256r1");

    private static ClientBuilder clientBuilder(String serviceUrl, List<String> namedGroups) {
        return PulsarClient.builder()
                .serviceUrl(serviceUrl)
                .tlsTrustCertsFilePath(CA_CERT_FILE_PATH)
                .operationTimeout(5, TimeUnit.SECONDS)
                .tlsNamedGroups(namedGroups);
    }

    private static PulsarClient client(String serviceUrl, List<String> namedGroups) throws Exception {
        return clientBuilder(serviceUrl, namedGroups).build();
    }

    private static PulsarAdmin admin(String serviceHttpUrl, List<String> namedGroups) throws Exception {
        return PulsarAdmin.builder()
                .serviceHttpUrl(serviceHttpUrl)
                .tlsTrustCertsFilePath(CA_CERT_FILE_PATH)
                .connectionTimeout(5, TimeUnit.SECONDS)
                .requestTimeout(10, TimeUnit.SECONDS)
                .tlsNamedGroups(namedGroups)
                .build();
    }

    @Test
    public void defaultClientUsesHybridKeyExchangeWithBrokerAndProxy() throws Exception {
        @Cleanup
        PulsarClient direct = client(pulsar.getBrokerServiceUrlTls(), DEFAULT_GROUPS);
        produceAndConsume(direct, "persistent://public/default/pqc-direct");

        // The proxy also connects to the hybrid-only broker with its default groups.
        @Cleanup
        PulsarClient proxied = client(proxyServiceUrlTls, DEFAULT_GROUPS);
        produceAndConsume(proxied, "persistent://public/default/pqc-proxied");
    }

    @Test
    public void defaultAdminClientUsesHybridKeyExchangeWithBroker() throws Exception {
        @Cleanup
        PulsarAdmin admin = admin(pulsar.getWebServiceAddressTls(), DEFAULT_GROUPS);
        assertThat(admin.clusters().getClusters()).contains(configClusterName);
    }

    @Test
    public void defaultAdminClientUsesHybridKeyExchangeThroughProxy() throws Exception {
        // The proxy forwards admin requests with Jetty's HTTP client on the platform JSSE provider.
        requireJdkHybridSupport();
        @Cleanup
        PulsarAdmin admin = admin(proxyWebServiceUrlTls, DEFAULT_GROUPS);
        assertThat(admin.clusters().getClusters()).contains(configClusterName);
    }

    @Test
    public void jdkEngineClientUsesHybridKeyExchange() throws Exception {
        requireJdkHybridSupport();
        @Cleanup
        PulsarClient direct = clientBuilder(pulsar.getBrokerServiceUrlTls(), DEFAULT_GROUPS).sslProvider("JDK").build();
        produceAndConsume(direct, "persistent://public/default/pqc-jdk-direct");
        @Cleanup
        PulsarClient proxied = clientBuilder(proxyServiceUrlTls, DEFAULT_GROUPS).sslProvider("JDK").build();
        produceAndConsume(proxied, "persistent://public/default/pqc-jdk-proxied");
    }

    /**
     * A client limited to classical groups fails its TLS handshake with every listener. The same client with
     * the hybrid group added connects, so nothing else about the client or the listener causes the failure.
     */
    @Test
    public void classicalOnlyClientsAreRejected() throws Exception {
        List<String> classicalAndHybrid = List.of("x25519", "secp256r1", HYBRID);
        for (String serviceUrl : List.of(pulsar.getBrokerServiceUrlTls(), proxyServiceUrlTls)) {
            @Cleanup
            PulsarClient control = client(serviceUrl, classicalAndHybrid);
            control.newProducer().topic("persistent://public/default/pqc-rejected").create().close();
            @Cleanup
            PulsarClient client = client(serviceUrl, CLASSICAL_ONLY);
            assertThatThrownBy(() -> client.newProducer().topic("persistent://public/default/pqc-rejected")
                    .create())
                    .as("a classical-only client must not connect to %s", serviceUrl)
                    .isInstanceOf(PulsarClientException.class)
                    .satisfies(ProxyPostQuantumTlsTest::assertTlsHandshakeFailure);
        }
        for (String serviceHttpUrl : List.of(pulsar.getWebServiceAddressTls(), proxyWebServiceUrlTls)) {
            // The proxy forwards admin requests with Jetty's HTTP client on the JDK provider, so through
            // the proxy the control only works when the JDK provider has the hybrid group.
            if (!serviceHttpUrl.equals(proxyWebServiceUrlTls) || jdkSupportsHybrid()) {
                @Cleanup
                PulsarAdmin control = admin(serviceHttpUrl, classicalAndHybrid);
                assertThat(control.clusters().getClusters()).contains(configClusterName);
            }
            @Cleanup
            PulsarAdmin admin = admin(serviceHttpUrl, CLASSICAL_ONLY);
            assertThatThrownBy(() -> admin.clusters().getClusters())
                    .as("a classical-only admin client must not connect to %s", serviceHttpUrl)
                    .isInstanceOf(PulsarAdminException.class)
                    .satisfies(ProxyPostQuantumTlsTest::assertTlsHandshakeFailure);
        }
    }

    // The failure is the client's own TLS handshake, not a timeout, a refused connection or a server error.
    private static void assertTlsHandshakeFailure(Throwable failure) {
        assertThat(Throwables.getCausalChain(failure))
                .as("the causes of %s", failure)
                .hasAtLeastOneElementOfType(SSLException.class);
    }

    /**
     * The proxy's own connections to the broker: with {@code brokerClientTlsNamedGroups} limited to classical
     * groups the proxy cannot reach the hybrid-only broker, on the binary protocol or for the admin requests
     * it forwards, and with the hybrid group configured it can. The clients are the same in both cases and
     * always complete their handshake with the proxy, so the difference is the proxy's outbound handshake.
     */
    @Test
    public void proxyBrokerClientNamedGroupsApplyToConnectionsToTheBroker() throws Exception {
        // The proxy forwards admin requests with Jetty's HTTP client on the JDK provider. On a JDK without the
        // hybrid group that client cannot be limited to it, and the proxy would not start: it then gets a
        // classical group as well, which the binary connections on the OpenSSL engine rank below the hybrid.
        boolean jdkHybrid = jdkSupportsHybrid();
        ProxyServiceStarter classicalOnly = startProxy(CLASSICAL_ONLY);
        ProxyServiceStarter hybrid = startProxy(jdkHybrid ? List.of(HYBRID) : List.of(HYBRID, "x25519"));
        try {
            @Cleanup
            PulsarClient client = client(serviceUrlTls(hybrid), DEFAULT_GROUPS);
            produceAndConsume(client, "persistent://public/default/pqc-outbound");
            @Cleanup
            PulsarClient rejectedClient = client(serviceUrlTls(classicalOnly), DEFAULT_GROUPS);
            // The proxy reports why it could not reach the broker: the fatal TLS alert of the broker, which
            // is handshake_failure from the OpenSSL engine and unexpected_message from the JDK provider.
            assertThatThrownBy(() -> rejectedClient.newProducer().topic("persistent://public/default/pqc-outbound")
                    .create())
                    .isInstanceOf(PulsarClientException.LookupException.class)
                    .message().containsIgnoringCase("alert");

            if (jdkHybrid) {
                @Cleanup
                PulsarAdmin admin = admin(webServiceUrlTls(hybrid), DEFAULT_GROUPS);
                assertThat(admin.clusters().getClusters()).contains(configClusterName);
                @Cleanup
                PulsarAdmin rejectedAdmin = admin(webServiceUrlTls(classicalOnly), DEFAULT_GROUPS);
                assertThatThrownBy(() -> rejectedAdmin.clusters().getClusters())
                        .as("the proxy cannot forward the request to the broker")
                        .isInstanceOfSatisfying(PulsarAdminException.class,
                                e -> assertThat(e.getStatusCode()).isEqualTo(502));
            }
        } finally {
            classicalOnly.close();
            hybrid.close();
        }
    }

    /**
     * Probe each TLS listener directly: a handshake offering only the hybrid group succeeds and one offering
     * only classical groups fails. The HTTPS listeners run on Conscrypt when it is usable (their default).
     * The probing client is the JDK provider, or Conscrypt on a JDK without the hybrid group.
     */
    @Test
    public void everyTlsListenerRequiresHybridKeyExchange() throws Exception {
        SSLContext context = probingContext();
        List<URI> listeners = List.of(URI.create(pulsar.getBrokerServiceUrlTls()),
                URI.create(pulsar.getWebServiceAddressTls()), URI.create(proxyServiceUrlTls),
                URI.create(proxyWebServiceUrlTls));
        for (URI listener : listeners) {
            handshake(context, listener, HYBRID);
            assertThatThrownBy(() -> handshake(context, listener, "x25519", "secp256r1", "secp384r1"))
                    .as("a classical-only handshake with %s must fail", listener)
                    .isInstanceOf(SSLException.class);
        }
    }

    // A client context that can offer the hybrid group on its own: the JDK provider's, else Conscrypt's.
    private static SSLContext probingContext() throws Exception {
        X509Certificate[] trustCerts = PemReader.loadCertificatesFromPemFile(CA_CERT_FILE_PATH);
        if (jdkSupportsHybrid()) {
            return JdkSslContexts.createSslContext(false, trustCerts, null);
        }
        Provider conscrypt = JcaProviders.CONSCRYPT_PROVIDER;
        if (conscrypt != null && jsseSupportsHybrid(conscrypt)) {
            return JdkSslContexts.createSslContextWithProvider(false, trustCerts, (KeyManager[]) null, conscrypt);
        }
        throw new SkipException("Neither the JDK TLS provider nor Conscrypt can offer " + HYBRID
                + " for the probing handshake (Java " + Runtime.version() + ")");
    }

    private static void handshake(SSLContext context, URI listener, String... namedGroups) throws Exception {
        try (SSLSocket socket = (SSLSocket) context.getSocketFactory()
                .createSocket(listener.getHost(), listener.getPort())) {
            SSLParameters parameters = socket.getSSLParameters();
            parameters.setProtocols(new String[] {"TLSv1.3"});
            TlsNamedGroups.setNamedGroups(parameters, namedGroups);
            socket.setSSLParameters(parameters);
            socket.setSoTimeout(10_000);
            socket.startHandshake();
        }
    }
}
