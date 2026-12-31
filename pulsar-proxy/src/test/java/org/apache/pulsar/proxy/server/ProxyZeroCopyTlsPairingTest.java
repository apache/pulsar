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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doReturn;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationFactory;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.configuration.PulsarConfigurationLoader;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.testng.SkipException;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Data goes through the proxy whether or not the client's side and the brokers' side use TLS. With zero copy, which
 * takes the epoll transport, the proxy moves raw bytes between the two sockets, so it may do so only when neither
 * side uses TLS.
 */
public class ProxyZeroCopyTlsPairingTest extends MockedPulsarServiceBaseTest {

    private Authentication proxyClientAuthentication;
    private AuthenticationService authenticationService;
    /** A proxy that connects to the broker without TLS, and one that uses TLS. */
    private ProxyService plainBackendProxy;
    private ProxyService tlsBackendProxy;

    @Override
    @BeforeClass
    protected void setup() throws Exception {
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setWebServicePortTls(Optional.of(0));
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        internalSetup();
        setupDefaultTenantAndNamespace();
        plainBackendProxy = startProxy(false);
        // on by default, but only with the epoll transport: not without epoll, and not with io_uring
        if (!plainBackendProxy.proxyZeroCopyModeEnabled) {
            throw new SkipException("Zero copy takes the epoll transport");
        }
        tlsBackendProxy = startProxy(true);
    }

    private ProxyService startProxy(boolean tlsWithBroker) throws Exception {
        var proxyConfig = new ProxyConfiguration();
        proxyConfig.setServicePort(Optional.of(0));
        proxyConfig.setServicePortTls(Optional.of(0));
        proxyConfig.setWebServicePort(Optional.of(0));
        proxyConfig.setBrokerProxyAllowedTargetPorts("*");
        // the host name in the proxy's certificate
        proxyConfig.setAdvertisedAddress("localhost");
        proxyConfig.setTlsCertificateFilePath(PROXY_CERT_FILE_PATH);
        proxyConfig.setTlsKeyFilePath(PROXY_KEY_FILE_PATH);
        proxyConfig.setTlsEnabledWithBroker(tlsWithBroker);
        proxyConfig.setBrokerClientTrustCertsFilePath(CA_CERT_FILE_PATH);
        proxyConfig.setMetadataStoreUrl(DUMMY_VALUE);
        proxyConfig.setConfigurationMetadataStoreUrl(GLOBAL_DUMMY_VALUE);
        proxyConfig.setClusterName(configClusterName);
        if (proxyClientAuthentication == null) {
            proxyClientAuthentication = AuthenticationFactory.create(proxyConfig.getBrokerClientAuthenticationPlugin(),
                    proxyConfig.getBrokerClientAuthenticationParameters());
            proxyClientAuthentication.start();
            authenticationService = new AuthenticationService(PulsarConfigurationLoader.convertFrom(proxyConfig));
        }
        ProxyService proxy = BrokerTestUtil.spyWithoutRecordingInvocations(
                new ProxyService(proxyConfig, authenticationService, proxyClientAuthentication));
        doReturn(registerCloseable(new ZKMetadataStore(mockZooKeeper))).when(proxy).createLocalMetadataStore();
        doReturn(registerCloseable(new ZKMetadataStore(mockZooKeeperGlobal))).when(proxy)
                .createConfigurationMetadataStore();
        proxy.start();
        return proxy;
    }

    @Override
    @AfterClass(alwaysRun = true)
    protected void cleanup() throws Exception {
        if (plainBackendProxy != null) {
            plainBackendProxy.close();
        }
        if (tlsBackendProxy != null) {
            tlsBackendProxy.close();
        }
        if (authenticationService != null) {
            authenticationService.close();
        }
        if (proxyClientAuthentication != null) {
            proxyClientAuthentication.close();
        }
        internalCleanup();
    }

    @DataProvider
    public Object[][] tlsPairings() {
        // client to proxy, proxy to broker
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "tlsPairings", timeOut = 60_000)
    public void testProduceAndConsume(boolean clientTls, boolean brokerTls) throws Exception {
        ProxyService proxy = brokerTls ? tlsBackendProxy : plainBackendProxy;
        ClientBuilder builder = PulsarClient.builder()
                .serviceUrl(clientTls ? proxy.getServiceUrlTls() : proxy.getServiceUrl())
                .operationTimeout(10, TimeUnit.SECONDS);
        if (clientTls) {
            builder.tlsTrustCertsFilePath(CA_CERT_FILE_PATH);
        }
        @Cleanup
        PulsarClient client = builder.build();
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/pairing");
        @Cleanup
        Consumer<byte[]> consumer = client.newConsumer(Schema.BYTES).topic(topic).subscriptionName("sub").subscribe();
        @Cleanup
        Producer<byte[]> producer = client.newProducer(Schema.BYTES).topic(topic).enableBatching(false)
                .sendTimeout(10, TimeUnit.SECONDS).create();

        // Several commands on each connection, one of them larger than one read.
        Random random = new Random(1);
        List<byte[]> sent = new ArrayList<>();
        for (int size : new int[] {10, 100, 1024 * 1024, 10, 100}) {
            byte[] payload = new byte[size];
            random.nextBytes(payload);
            sent.add(payload);
            producer.send(payload);
        }

        for (byte[] payload : sent) {
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            assertThat(message.getData()).isEqualTo(payload);
            consumer.acknowledge(message);
        }

        // Zero copy is decided by what the proxy takes each side to be. That data arrives doesn't show it for certain:
        // bytes that the proxy had read before splice started still pass through its handlers.
        assertThat(proxy.getClientCnxs()).extracting(ProxyConnection::getDirectProxyHandler)
                .filteredOn(handler -> handler != null)
                .isNotEmpty()
                .allSatisfy(handler -> assertThat(handler.isTlsOutboundChannel).isEqualTo(brokerTls));
    }
}
