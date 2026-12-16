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
import java.security.Provider;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.util.tls.JcaProviders;
import org.apache.pulsar.common.util.tls.JdkSslContexts;
import org.apache.pulsar.common.util.tls.TlsNamedGroups;
import org.apache.pulsar.tests.integration.containers.PulsarContainer;
import org.apache.pulsar.tests.integration.suites.PulsarTestSuite;
import org.apache.pulsar.tests.integration.topologies.PulsarClusterSpec;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.MountableFile;
import org.testng.SkipException;
import org.testng.annotations.Test;

/**
 * Post-quantum key exchange in a containerized cluster: the broker and the proxy accept only the hybrid
 * {@code X25519MLKEM768} group on their TLS listeners (set through the {@code tlsNamedGroups} key of
 * broker.conf and proxy.conf). The proxy's connections to the broker and the clients below keep their default
 * groups, so they connect only by negotiating post-quantum key exchange.
 *
 * <p>The broker and the proxy run on the JDK of the Pulsar image, not on the JDK of this test: the image is
 * built with its own JDK version ({@code docker-jdk} of the version catalog, or {@code -PdockerJavaVersion}),
 * and its binary listeners use Netty's OpenSSL engine and its HTTPS listeners Conscrypt when the image has
 * them. A hybrid-only listener does not start on an engine without the hybrid group, so the image is asked
 * what it supports before the cluster is created (see {@link TlsNamedGroupSupport}), and the class is skipped
 * when it cannot serve such listeners. The clients run in the test JVM; the tests that need the hybrid group
 * there are skipped on a JVM whose engine does not have it.
 */
@CustomLog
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

    // What the Pulsar image supports; empty when the image could not be asked.
    private Map<String, String> imageSupport = Map.of();

    @Override
    protected PulsarClusterSpec.PulsarClusterSpecBuilder beforeSetupCluster(
            String clusterName,
            PulsarClusterSpec.PulsarClusterSpecBuilder specBuilder) {
        // Before the cluster is created: a broker or proxy whose TLS engine lacks the hybrid group does not
        // start with these settings.
        imageSupport = probeImage();
        requireImageSupport(TlsNamedGroupSupport.DEFAULT_ENGINE, "The TLS engine of the binary listeners",
                TlsNamedGroupSupport.DEFAULT_ENGINE_NAME);
        requireImageSupport(TlsNamedGroupSupport.WEB_PROVIDER, "The TLS provider of the HTTPS listeners",
                TlsNamedGroupSupport.WEB_PROVIDER_NAME);
        return specBuilder.enableTls(true)
                .brokerEnvs(Map.of("tlsNamedGroups", HYBRID))
                .proxyEnvs(Map.of("tlsNamedGroups", HYBRID));
    }

    /**
     * Ask a container of the Pulsar image which of its TLS engines implement the hybrid group. An image that
     * cannot be asked is taken to support it, as the images that CI builds do, so that a problem with the
     * question itself does not skip the tests.
     */
    private static Map<String, String> probeImage() {
        String className = TlsNamedGroupSupport.class.getName();
        String classFile = className.replace('.', '/') + ".class";
        Map<String, String> support = new HashMap<>();
        try (GenericContainer<?> container = new GenericContainer<>(PulsarContainer.DEFAULT_IMAGE_NAME)
                .withCopyFileToContainer(MountableFile.forClasspathResource(classFile), "/tmp/tls-probe/" + classFile)
                .withCommand("sleep", "600")) {
            container.start();
            Container.ExecResult result = container.execInContainer("java", "-cp", "/pulsar/lib/*:/tmp/tls-probe",
                    className, HYBRID);
            for (String line : result.getStdout().split("\\R")) {
                if (line.startsWith(TlsNamedGroupSupport.OUTPUT_PREFIX)) {
                    String[] keyValue = line.substring(TlsNamedGroupSupport.OUTPUT_PREFIX.length()).split("=", 2);
                    support.put(keyValue[0], keyValue[1]);
                }
            }
            if (support.isEmpty()) {
                log.warn().attr("image", PulsarContainer.DEFAULT_IMAGE_NAME).attr("exitCode", result.getExitCode())
                        .attr("stderr", result.getStderr())
                        .log("Could not determine the TLS named group support of the Pulsar image");
            } else {
                log.info().attr("image", PulsarContainer.DEFAULT_IMAGE_NAME).attr("support", support)
                        .log("TLS named group support of the Pulsar image");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        } catch (Exception e) {
            log.warn().attr("image", PulsarContainer.DEFAULT_IMAGE_NAME).exception(e)
                    .log("Could not determine the TLS named group support of the Pulsar image");
        }
        return support;
    }

    private boolean imageSupports(String key) {
        return Boolean.parseBoolean(imageSupport.getOrDefault(key, "true"));
    }

    private void requireImageSupport(String key, String what, String nameKey) {
        if (!imageSupports(key)) {
            throw new SkipException(what + " in the image " + PulsarContainer.DEFAULT_IMAGE_NAME + " ("
                    + imageSupport.get(nameKey) + ") has no " + HYBRID + " support (Java "
                    + imageSupport.get(TlsNamedGroupSupport.JAVA_VERSION) + " in the image)");
        }
    }

    // The Pulsar and admin clients of this test JVM offer the hybrid group only when their TLS engine has it.
    private static void requireClientHybridSupport() throws Exception {
        Map<String, String> support = TlsNamedGroupSupport.probe(HYBRID);
        if (!Boolean.parseBoolean(support.get(TlsNamedGroupSupport.DEFAULT_ENGINE))) {
            throw new SkipException("The TLS engine of the clients in the test JVM ("
                    + support.get(TlsNamedGroupSupport.DEFAULT_ENGINE_NAME) + ") has no " + HYBRID
                    + " support (Java " + Runtime.version() + ")");
        }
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
        requireClientHybridSupport();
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
        requireClientHybridSupport();
        // The proxy forwards admin requests to the broker with Jetty's HTTP client on the JDK provider of the
        // image, so a request through the proxy needs the hybrid group in that provider.
        List<String> urls = imageSupports(TlsNamedGroupSupport.JDK_PROVIDER) ? adminUrls()
                : List.of(getPulsarCluster().getAnyBrokersHttpsServiceUrl());
        for (String url : urls) {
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
     * one offering only classical groups fails. The probing client is the JDK provider of the test JVM, or
     * Conscrypt on a JDK without the hybrid group.
     */
    @Test
    public void everyTlsListenerRequiresHybridKeyExchange() throws Exception {
        SSLContext context = probingContext();
        List<URI> listeners = List.of(URI.create(getPulsarCluster().getAnyBrokersServiceUrlTls()),
                URI.create(getPulsarCluster().getAnyBrokersHttpsServiceUrl()),
                URI.create(getPulsarCluster().getProxy().getServiceUrlTls()),
                URI.create(getPulsarCluster().getProxy().getHttpsServiceUrl()));
        for (URI listener : listeners) {
            handshake(context, listener, HYBRID);
            assertThatThrownBy(() -> handshake(context, listener, "x25519", "secp256r1", "secp384r1"))
                    .as("a classical-only handshake with %s must fail", listener)
                    .isInstanceOf(SSLException.class);
        }
    }

    // A client context that can offer the hybrid group on its own: the JDK provider's, else Conscrypt's.
    private static SSLContext probingContext() throws Exception {
        if (TlsNamedGroupSupport.supportedByProvider(null, HYBRID)) {
            return JdkSslContexts.createSslContext(false, TRUST_CERTS, CERTIFICATE, KEY, null);
        }
        Provider conscrypt = JcaProviders.CONSCRYPT_PROVIDER;
        if (conscrypt != null && TlsNamedGroupSupport.supportedByProvider(conscrypt, HYBRID)) {
            return JdkSslContexts.createSslContext(false, TRUST_CERTS, CERTIFICATE, KEY, conscrypt.getName());
        }
        throw new SkipException("Neither the JDK TLS provider of the test JVM nor Conscrypt can offer " + HYBRID
                + " for the probing handshake (Java " + Runtime.version() + ")");
    }

    private static void handshake(SSLContext context, URI listener, String... namedGroups) throws Exception {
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
