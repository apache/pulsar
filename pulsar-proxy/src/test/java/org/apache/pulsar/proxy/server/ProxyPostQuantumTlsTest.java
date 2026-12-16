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
import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import lombok.Cleanup;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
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
        internalSetup();
        setupDefaultTenantAndNamespace();
        serviceStarter = new ProxyServiceStarter(getArgs(), null, true);
        ProxyConfiguration config = serviceStarter.getConfig();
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
        // Both proxy listeners: the web one falls back to tlsNamedGroups. brokerClientTlsNamedGroups stays
        // empty, so the proxy's connections to the hybrid-only broker use the default groups.
        config.setTlsNamedGroups(List.of(HYBRID));
        config.setBrokerProxyAllowedTargetPorts("*");
        config.setClusterName(configClusterName);
        // The proxy certificate is issued for localhost.
        config.setAdvertisedAddress("localhost");
        serviceStarter.start();
        proxyServiceUrlTls = serviceStarter.getProxyService().getServiceUrlTls();
        proxyWebServiceUrlTls = "https://localhost:" + serviceStarter.getServer().getListenPortHTTPS().get();
    }

    @Override
    @AfterClass(alwaysRun = true)
    protected void cleanup() throws Exception {
        internalCleanup();
        if (serviceStarter != null) {
            serviceStarter.close();
        }
    }

    private static boolean jdkSupportsHybrid() throws Exception {
        if (!TlsNamedGroups.isSslParametersNamedGroupsSupported()) {
            return false;
        }
        String[] groups = TlsNamedGroups.getNamedGroups(SSLContext.getDefault().getSupportedSSLParameters());
        return groups != null && List.of(groups).contains(HYBRID);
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

    @Test
    public void classicalOnlyClientsAreRejected() throws Exception {
        for (String serviceUrl : List.of(pulsar.getBrokerServiceUrlTls(), proxyServiceUrlTls)) {
            @Cleanup
            PulsarClient client = client(serviceUrl, CLASSICAL_ONLY);
            assertThatThrownBy(() -> client.newProducer().topic("persistent://public/default/pqc-rejected")
                    .create())
                    .as("a classical-only client must not connect to %s", serviceUrl)
                    .isInstanceOf(PulsarClientException.class);
        }
        for (String serviceHttpUrl : List.of(pulsar.getWebServiceAddressTls(), proxyWebServiceUrlTls)) {
            @Cleanup
            PulsarAdmin admin = admin(serviceHttpUrl, CLASSICAL_ONLY);
            assertThatThrownBy(() -> admin.clusters().getClusters())
                    .as("a classical-only admin client must not connect to %s", serviceHttpUrl)
                    .isInstanceOf(Exception.class);
        }
    }

    /**
     * Probe each TLS listener directly: a handshake offering only the hybrid group succeeds and one offering
     * only classical groups fails. The HTTPS listeners run on Conscrypt when it is usable (their default).
     */
    @Test
    public void everyTlsListenerRequiresHybridKeyExchange() throws Exception {
        requireJdkHybridSupport();
        List<URI> listeners = List.of(URI.create(pulsar.getBrokerServiceUrlTls()),
                URI.create(pulsar.getWebServiceAddressTls()), URI.create(proxyServiceUrlTls),
                URI.create(proxyWebServiceUrlTls));
        for (URI listener : listeners) {
            handshake(listener, HYBRID);
            assertThatThrownBy(() -> handshake(listener, "x25519", "secp256r1", "secp384r1"))
                    .as("a classical-only handshake with %s must fail", listener)
                    .isInstanceOf(IOException.class);
        }
    }

    private static void handshake(URI listener, String... namedGroups) throws Exception {
        SSLContext context = JdkSslContexts.createSslContext(false,
                PemReader.loadCertificatesFromPemFile(CA_CERT_FILE_PATH), null);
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
