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
package org.apache.pulsar.tests.integration.tls;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.google.common.base.Throwables;
import com.google.common.io.Resources;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import lombok.Cleanup;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.util.tls.JdkSslContexts;
import org.apache.pulsar.common.util.tls.TlsNamedGroups;
import org.apache.pulsar.tests.integration.suites.PulsarTestSuite;
import org.apache.pulsar.tests.integration.topologies.PulsarClusterSpec;
import org.testng.SkipException;
import org.testng.annotations.Test;

/**
 * Post-quantum key exchange in a containerized cluster: the broker and the proxy accept only the hybrid
 * {@code X25519MLKEM768} group on their TLS listeners (set through the {@code tlsNamedGroups} key of
 * broker.conf and proxy.conf). The proxy's connections to the broker and the clients below keep their default
 * groups, so they connect only by negotiating post-quantum key exchange.
 */
public class PostQuantumTlsTest extends PulsarTestSuite {
    private static final String HYBRID = "X25519MLKEM768";
    private static final String TRUST_CERTS = loadCertificateAuthorityFile("certs/ca.cert.pem");
    private static final String KEY = loadCertificateAuthorityFile("client-keys/admin.key-pk8.pem");
    private static final String CERTIFICATE = loadCertificateAuthorityFile("client-keys/admin.cert.pem");
    private static final List<String> DEFAULT_GROUPS = List.of();
    private static final List<String> CLASSICAL_ONLY = List.of("x25519", "secp256r1");

    private static String loadCertificateAuthorityFile(String name) {
        return Resources.getResource("certificate-authority/" + name).getPath();
    }

    @Override
    protected PulsarClusterSpec.PulsarClusterSpecBuilder beforeSetupCluster(
            String clusterName,
            PulsarClusterSpec.PulsarClusterSpecBuilder specBuilder) {
        return specBuilder.enableTls(true)
                .brokerEnvs(Map.of("tlsNamedGroups", HYBRID))
                .proxyEnvs(Map.of("tlsNamedGroups", HYBRID));
    }

    private static PulsarClient client(String serviceUrl, List<String> namedGroups) throws PulsarClientException {
        return PulsarClient.builder().serviceUrl(serviceUrl)
                .tlsTrustCertsFilePath(TRUST_CERTS)
                .tlsKeyFilePath(KEY)
                .tlsCertificateFilePath(CERTIFICATE)
                .operationTimeout(10, TimeUnit.SECONDS)
                .tlsNamedGroups(namedGroups)
                .build();
    }

    private static PulsarAdmin admin(String serviceHttpUrl, List<String> namedGroups) throws PulsarClientException {
        return PulsarAdmin.builder().serviceHttpUrl(serviceHttpUrl)
                .tlsTrustCertsFilePath(TRUST_CERTS)
                .tlsKeyFilePath(KEY)
                .tlsCertificateFilePath(CERTIFICATE)
                .connectionTimeout(10, TimeUnit.SECONDS)
                .requestTimeout(20, TimeUnit.SECONDS)
                .tlsNamedGroups(namedGroups)
                .build();
    }

    private List<String> adminUrls() {
        return List.of(getPulsarCluster().getAnyBrokersHttpsServiceUrl(),
                getPulsarCluster().getProxy().getHttpsServiceUrl());
    }

    @Test
    public void defaultClientUsesHybridKeyExchangeThroughTheProxy() throws Exception {
        @Cleanup
        PulsarClient client = client(getPulsarCluster().getProxy().getServiceUrlTls(), DEFAULT_GROUPS);
        String topic = "persistent://public/default/pqc-" + UUID.randomUUID();
        @Cleanup
        Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscribe();
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.STRING).topic(topic).create();
        producer.send("hello");
        Message<String> message = consumer.receive(30, TimeUnit.SECONDS);
        assertThat(message).isNotNull();
        assertThat(new String(message.getData(), StandardCharsets.UTF_8)).isEqualTo("hello");
    }

    @Test
    public void defaultAdminClientUsesHybridKeyExchange() throws Exception {
        for (String url : adminUrls()) {
            @Cleanup
            PulsarAdmin admin = admin(url, DEFAULT_GROUPS);
            assertThat(admin.tenants().getTenants()).as("tenants through %s", url).contains("public");
        }
    }

    @Test
    public void classicalOnlyClientsAreRejected() throws Exception {
        @Cleanup
        PulsarClient client = client(getPulsarCluster().getProxy().getServiceUrlTls(), CLASSICAL_ONLY);
        assertThatThrownBy(() -> client.newProducer().topic("persistent://public/default/pqc-rejected").create())
                .isInstanceOf(PulsarClientException.class)
                .satisfies(PostQuantumTlsTest::assertTlsHandshakeFailure);
        for (String url : adminUrls()) {
            @Cleanup
            PulsarAdmin admin = admin(url, CLASSICAL_ONLY);
            assertThatThrownBy(() -> admin.tenants().getTenants())
                    .as("a classical-only admin client must not connect to %s", url)
                    .isInstanceOf(PulsarAdminException.class)
                    .satisfies(PostQuantumTlsTest::assertTlsHandshakeFailure);
        }
    }

    // The failure is the client's own TLS handshake, not a timeout, a refused connection or a server error. The
    // tests above connect the same clients with their default groups.
    private static void assertTlsHandshakeFailure(Throwable failure) {
        assertThat(Throwables.getCausalChain(failure))
                .as("the causes of %s", failure)
                .hasAtLeastOneElementOfType(SSLException.class);
    }

    /**
     * Probe the broker and proxy TLS listeners directly: a handshake offering only the hybrid group succeeds and
     * one offering only classical groups fails.
     */
    @Test
    public void everyTlsListenerRequiresHybridKeyExchange() throws Exception {
        String[] supported = TlsNamedGroups.isSslParametersNamedGroupsSupported()
                ? TlsNamedGroups.getNamedGroups(SSLContext.getDefault().getSupportedSSLParameters()) : null;
        if (supported == null || !List.of(supported).contains(HYBRID)) {
            throw new SkipException("The test JVM's TLS provider has no " + HYBRID + " support (Java "
                    + Runtime.version() + ")");
        }
        List<URI> listeners = List.of(URI.create(getPulsarCluster().getAnyBrokersServiceUrlTls()),
                URI.create(getPulsarCluster().getAnyBrokersHttpsServiceUrl()),
                URI.create(getPulsarCluster().getProxy().getServiceUrlTls()),
                URI.create(getPulsarCluster().getProxy().getHttpsServiceUrl()));
        for (URI listener : listeners) {
            handshake(listener, HYBRID);
            assertThatThrownBy(() -> handshake(listener, "x25519", "secp256r1", "secp384r1"))
                    .as("a classical-only handshake with %s must fail", listener)
                    .isInstanceOf(SSLException.class);
        }
    }

    private static void handshake(URI listener, String... namedGroups) throws Exception {
        SSLContext context = JdkSslContexts.createSslContext(false, TRUST_CERTS, CERTIFICATE, KEY, null);
        try (SSLSocket socket = (SSLSocket) context.getSocketFactory()
                .createSocket(listener.getHost(), listener.getPort())) {
            SSLParameters parameters = socket.getSSLParameters();
            parameters.setProtocols(new String[] {"TLSv1.3"});
            TlsNamedGroups.setNamedGroups(parameters, namedGroups);
            socket.setSSLParameters(parameters);
            socket.setSoTimeout(20_000);
            socket.startHandshake();
        }
    }
}
