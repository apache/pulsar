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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doReturn;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.util.Optional;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.authentication.AuthenticationService;
import org.apache.pulsar.client.api.Authentication;
import org.apache.pulsar.client.api.AuthenticationFactory;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException.TooManyRequestsException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.LookupService;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.configuration.PulsarConfigurationLoader;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.metadata.impl.ZKMetadataStore;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ProxyLookupThrottlingTest extends MockedPulsarServiceBaseTest {

    private ProxyService proxyService;
    private ProxyConfiguration proxyConfig = new ProxyConfiguration();
    private Authentication proxyClientAuthentication;

    @Override
    @BeforeMethod(alwaysRun = true)
    protected void setup() throws Exception {
        internalSetup();
        setupDefaultTenantAndNamespace();

        proxyConfig.setServicePort(Optional.of(0));
        proxyConfig.setBrokerProxyAllowedTargetPorts("*");
        proxyConfig.setMetadataStoreUrl(DUMMY_VALUE);
        proxyConfig.setConfigurationMetadataStoreUrl(GLOBAL_DUMMY_VALUE);
        proxyConfig.setMaxConcurrentLookupRequests(1);
        proxyConfig.setClusterName(configClusterName);

        AuthenticationService authenticationService = new AuthenticationService(
                PulsarConfigurationLoader.convertFrom(proxyConfig));
        proxyClientAuthentication = AuthenticationFactory.create(proxyConfig.getBrokerClientAuthenticationPlugin(),
                proxyConfig.getBrokerClientAuthenticationParameters());
        proxyClientAuthentication.start();
        proxyService = Mockito.spy(new ProxyService(proxyConfig, authenticationService, proxyClientAuthentication));
        doReturn(registerCloseable(new ZKMetadataStore(mockZooKeeper))).when(proxyService).createLocalMetadataStore();
        doReturn(registerCloseable(new ZKMetadataStore(mockZooKeeperGlobal))).when(proxyService)
                .createConfigurationMetadataStore();

        proxyService.start();
    }

    @Override
    @AfterMethod(alwaysRun = true)
    protected void cleanup() throws Exception {
        internalCleanup();
        if (proxyService != null) {
            proxyService.close();
        }
        if (proxyClientAuthentication != null) {
            proxyClientAuthentication.close();
        }
    }

    @Test(groups = "quarantine")
    public void testLookup() throws Exception {
        @Cleanup
        PulsarClient client = PulsarClient.builder()
                .serviceUrl(proxyService.getServiceUrl())
                .connectionsPerBroker(5)
                .ioThreads(5)
                .lookupTimeout(1, TimeUnit.SECONDS)
                .build();
        String topic = "persistent://public/default/producer-topic";
        @Cleanup
        Producer<byte[]> firstProducer = client.newProducer(Schema.BYTES).topic(topic).create();
        Semaphore semaphore = proxyService.getLookupRequestSemaphore();
        assertTrue(semaphore.tryAcquire());
        double rejectedAfter;
        try {
            double rejectedBefore = LookupProxyHandler.REJECTED_PARTITIONS_METADATA_REQUESTS.get();
            assertThatThrownBy(() -> client.newProducer(Schema.BYTES).topic(topic).create())
                    .isInstanceOf(TooManyRequestsException.class);
            rejectedAfter = LookupProxyHandler.REJECTED_PARTITIONS_METADATA_REQUESTS.get();
            assertThat(rejectedAfter).isGreaterThan(rejectedBefore);
        } finally {
            semaphore.release();
        }
        @Cleanup
        Producer<byte[]> recoveredProducer = client.newProducer(Schema.BYTES).topic(topic).create();
        assertThat(LookupProxyHandler.REJECTED_PARTITIONS_METADATA_REQUESTS.get()).isEqualTo(rejectedAfter);
    }

    @Test
    public void testLookupThrottling() throws Exception {
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl(proxyService.getServiceUrl()).build();
        String tpName = BrokerTestUtil.newUniqueName("persistent://public/default/tp");
        LookupService lookupService = client.getLookup();
        assertTrue(lookupService.isBinaryProtoLookupService());
        ClientCnx lookupConnection = client.getCnxPool().getConnection(lookupService.resolveHost()).join();

        // Make no permits to lookup.
        Semaphore lookupSemaphore = proxyService.getLookupRequestSemaphore();
        int availablePermits = lookupSemaphore.availablePermits();
        lookupSemaphore.acquire(availablePermits);

        // Verify will receive too many request exception, and the socket will not be closed.
        try {
            lookupService.getBroker(TopicName.get(tpName)).get();
            fail("Expected too many request error.");
        } catch (Exception ex) {
            assertTrue(ex.getMessage().contains("Too many"));
        }
        assertTrue(lookupConnection.ctx().channel().isActive());

        // cleanup.
        lookupSemaphore.release(availablePermits);
        client.close();
    }

    @Test
    public void testBrokerLookupThrottlingKeepsProxyConnectionOpen() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/lookup");
        @Cleanup
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl(proxyService.getServiceUrl()).build();
        ClientCnx connection = client.getCnxPool().getConnection(client.getLookup().resolveHost())
                .get(10, TimeUnit.SECONDS);
        // Let the proxy forward the lookup so the rejection comes from the broker.
        Semaphore brokerPermits = pulsar.getBrokerService().getLookupRequestSemaphore();
        int permits = brokerPermits.drainPermits();
        try {
            long requestId = client.newRequestId();
            assertThatThrownBy(() -> connection.newLookup(Commands.newLookup(topic, false, requestId), requestId)
                    .get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(TooManyRequestsException.class);
        } finally {
            brokerPermits.release(permits);
        }

        long requestId = client.newRequestId();
        assertThat(connection.newLookup(Commands.newLookup(topic, false, requestId), requestId)
                .get(10, TimeUnit.SECONDS).brokerUrl)
                .as("Broker returned on the original proxy connection").isNotBlank();
    }

    @Test
    public void testPartitionMetadataThrottlingKeepsConnectionOpen() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://public/default/partitioned");
        admin.topics().createPartitionedTopic(topic, 2);
        @Cleanup
        PulsarClientImpl client = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl(proxyService.getServiceUrl()).build();
        ClientCnx connection = client.getCnxPool().getConnection(client.getLookup().resolveHost())
                .get(10, TimeUnit.SECONDS);
        Semaphore lookupSemaphore = proxyService.getLookupRequestSemaphore();
        int permits = lookupSemaphore.drainPermits();
        try {
            long requestId = client.newRequestId();
            assertThatThrownBy(() -> connection.newLookup(Commands.newPartitionMetadataRequest(topic, requestId, true),
                    requestId).get(10, TimeUnit.SECONDS)).hasCauseInstanceOf(TooManyRequestsException.class);
            assertThat(connection.ctx().channel().isActive()).as("Connection after partition metadata rejection")
                    .isTrue();
        } finally {
            lookupSemaphore.release(permits);
        }

        long requestId = client.newRequestId();
        assertThat(connection.newLookup(Commands.newPartitionMetadataRequest(topic, requestId, true), requestId)
                .get(10, TimeUnit.SECONDS).partitions)
                .as("Partitions returned on the original connection").isEqualTo(2);
    }
}
