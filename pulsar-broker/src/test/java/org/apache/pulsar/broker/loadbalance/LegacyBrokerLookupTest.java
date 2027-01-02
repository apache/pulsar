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
package org.apache.pulsar.broker.loadbalance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.doReturn;
import java.net.URI;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.MultiBrokerBaseTest;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.extensions.ExtensibleLoadManagerImpl;
import org.apache.pulsar.broker.loadbalance.impl.ModularLoadManagerImpl;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Factory;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class LegacyBrokerLookupTest extends MultiBrokerBaseTest {

    private final Class<?> loadManagerClass;
    private final boolean explicitBinding;
    private final boolean httpBindAddress;

    @DataProvider
    public static Object[][] configurations() {
        return new Object[][]{
                {ModularLoadManagerImpl.class, false, false}, {ModularLoadManagerImpl.class, true, false},
                {ModularLoadManagerImpl.class, false, true},
                {ExtensibleLoadManagerImpl.class, false, false}, {ExtensibleLoadManagerImpl.class, true, false},
                {ExtensibleLoadManagerImpl.class, false, true}
        };
    }

    @Factory(dataProvider = "configurations")
    public LegacyBrokerLookupTest(Class<?> loadManagerClass, boolean explicitBinding, boolean httpBindAddress) {
        this.loadManagerClass = loadManagerClass;
        this.explicitBinding = explicitBinding;
        this.httpBindAddress = httpBindAddress;
        this.isTcpLookup = true;
    }

    @Override
    protected int numberOfAdditionalBrokers() {
        return 1;
    }

    @Override
    protected void doInitConf() {
        conf.setLoadManagerClassName(loadManagerClass.getName());
        if (explicitBinding) {
            conf.setBrokerServicePort(Optional.empty());
            conf.setBindAddresses("internal:pulsar://127.0.0.1:0");
        } else if (httpBindAddress) {
            // An unrelated internal-named HTTP binding must not disable default lookups on the primary port.
            conf.setBindAddresses("internal:http://127.0.0.1:0");
        }
    }

    @Override
    protected ServiceConfiguration createConfForAdditionalBroker(int index) {
        var config = super.createConfForAdditionalBroker(index);
        config.setLoadManagerClassName(loadManagerClass.getName());
        return config;
    }

    @Override
    protected void customizeAdditionalPulsarTestContextBuilder(PulsarTestContext.Builder builder) {
        // A default 4.x broker publishes its service URLs without advertised listeners.
        builder.pulsarServiceCustomizer(broker -> doReturn(Map.of()).when(broker).getAdvertisedListeners());
    }

    @Test
    public void testLookupLegacyOwner() throws Exception {
        verifyLegacyLookup("lookup-legacy-owner");
    }

    @Test
    public void testLookupLegacyOwnerWithAdvertisedListeners() throws Exception {
        if (explicitBinding || httpBindAddress) {
            return;
        }
        String originalAdvertisedListeners = pulsar.getConfiguration().getAdvertisedListeners();
        pulsar.getConfiguration().setAdvertisedListeners("external:pulsar://localhost:6650");
        try {
            verifyLegacyLookup("lookup-legacy-owner-advertised-listeners");
        } finally {
            pulsar.getConfiguration().setAdvertisedListeners(originalAdvertisedListeners);
        }
    }

    private void verifyLegacyLookup(String topicName) throws Exception {
        var topic = TopicName.get(topicName);
        var owner = additionalBrokers.get(0);
        var bundle = owner.getNamespaceService().getBundle(topic);
        if (loadManagerClass == ExtensibleLoadManagerImpl.class) {
            ExtensibleLoadManagerImpl.get(owner).getServiceUnitStateChannel()
                    .publishAssignEventAsync(bundle.toString(), owner.getBrokerId()).get(10, TimeUnit.SECONDS);
        } else {
            owner.getNamespaceService().getOwnershipCache().tryAcquiringOwnership(bundle).get(10, TimeUnit.SECONDS);
        }
        var options = LookupOptions.builder().readOnly(true).build();
        await().untilAsserted(() -> assertThat(pulsar.getNamespaceService().getBrokerServiceUrlAsync(topic, options)
                .get(10, TimeUnit.SECONDS)).hasValueSatisfying(result ->
                        assertThat(result.getLookupData().getBrokerUrl()).isEqualTo(owner.getBrokerServiceUrl())));

        var lookup = ((PulsarClientImpl) pulsarClient).getLookup();
        if (explicitBinding) {
            assertThatThrownBy(() -> lookup.getBroker(topic).get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.LookupException.class)
                    .hasMessageContaining("internal");
        } else {
            assertThat(lookup.getBroker(topic).get(10, TimeUnit.SECONDS).getLogicalAddress().getPort())
                    .isEqualTo(URI.create(owner.getBrokerServiceUrl()).getPort());
        }

        try (var client = (PulsarClientImpl) PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl())
                .listenerName("internal").build()) {
            assertThatThrownBy(() -> client.getLookup().getBroker(topic).get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.LookupException.class)
                    .hasMessageContaining("internal");
        }
    }
}
