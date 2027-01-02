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
package org.apache.pulsar.client.impl.conf;

import static org.assertj.core.api.Assertions.assertThat;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.client.api.BatcherBuilder;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.testng.Assert;
import org.testng.annotations.Test;

/**
 * Unit test {@link ConfigurationDataUtils}.
 */
public class ConfigurationDataUtilsTest {

    // PIP-478: a stale, removed PIP-337 sslFactoryPlugin key in a loadConf map is rejected loudly with an
    // actionable migration message pointing to the tlsFactoryClassName successor.
    @Test
    public void testRemovedPip337SslFactoryPluginKeysRejectedLoudly() {
        for (String key : new String[] {"sslFactoryPlugin", "sslFactoryPluginParams"}) {
            Map<String, Object> config = new HashMap<>();
            config.put(key, "com.example.CustomSslFactory");
            try {
                ConfigurationDataUtils.rejectRemovedPip337TlsFactoryKeys(config);
                fail("expected IllegalArgumentException for removed key " + key);
            } catch (IllegalArgumentException e) {
                assertTrue(e.getMessage().contains(key), "message should name the removed key: " + e.getMessage());
                assertTrue(e.getMessage().contains("tlsFactoryClassName"),
                        "message should point to the successor: " + e.getMessage());
            }
        }
        // A blank value (the default) or an absent key is tolerated.
        Map<String, Object> tolerated = new HashMap<>();
        tolerated.put("sslFactoryPlugin", "");
        ConfigurationDataUtils.rejectRemovedPip337TlsFactoryKeys(tolerated);
        ConfigurationDataUtils.rejectRemovedPip337TlsFactoryKeys(new HashMap<>());
        ConfigurationDataUtils.rejectRemovedPip337TlsFactoryKeys(null);
    }

    // PIP-478 (FIX): the OLD DEFAULT factory FQCN on the *Plugin key is equivalent to "unset" (no custom
    // factory) and is tolerated; a custom value is still rejected, and the default FQCN is not a valid
    // *PluginParams value so a non-blank params value is still rejected.
    @Test
    public void testRemovedPip337DefaultSslFactoryFqcnTolerated() {
        String defaultFqcn = "org.apache.pulsar.common.util.DefaultPulsarSslFactory";
        Map<String, Object> defaulted = new HashMap<>();
        defaulted.put("sslFactoryPlugin", defaultFqcn);
        ConfigurationDataUtils.rejectRemovedPip337TlsFactoryKeys(defaulted); // tolerated -> no throw

        Map<String, Object> custom = new HashMap<>();
        custom.put("sslFactoryPlugin", "com.acme.CustomFactory");
        try {
            ConfigurationDataUtils.rejectRemovedPip337TlsFactoryKeys(custom);
            fail("expected IllegalArgumentException for a custom sslFactoryPlugin");
        } catch (IllegalArgumentException expected) {
            // ok
        }

        Map<String, Object> params = new HashMap<>();
        params.put("sslFactoryPluginParams", defaultFqcn);
        try {
            ConfigurationDataUtils.rejectRemovedPip337TlsFactoryKeys(params);
            fail("expected IllegalArgumentException for a non-blank sslFactoryPluginParams");
        } catch (IllegalArgumentException expected) {
            // ok
        }
    }

    @Test
    public void testLoadClientConfigurationData() {
        ClientConfigurationData confData = new ClientConfigurationData();
        confData.setServiceUrl("pulsar://unknown:6650");
        confData.setMaxLookupRequest(600);
        confData.setMaxLookupRedirects(10);
        confData.setNumIoThreads(33);
        Map<String, Object> config = new HashMap<>();
        Map<String, String> authParamMap = new HashMap<>();
        authParamMap.put("k1", "v1");
        authParamMap.put("k2", "v2");

        config.put("serviceUrl", "pulsar://localhost:6650");
        config.put("maxLookupRequest", 70000);
        config.put("maxLookupRedirects", 50);
        config.put("authParams", "testAuthParams");
        config.put("authParamMap", authParamMap);
        config.put("dnsLookupBindAddress", "0.0.0.0");
        config.put("dnsLookupBindPort", 0);
        List<InetSocketAddress> dnsServerAddresses = Arrays.asList(new InetSocketAddress[] {
                new InetSocketAddress("1.1.1.1", 53), new InetSocketAddress("2.2.2.2", 100)
        });
        config.put("dnsServerAddresses", dnsServerAddresses);
        confData = ConfigurationDataUtils.loadData(config, confData, ClientConfigurationData.class);
        assertEquals("pulsar://localhost:6650", confData.getServiceUrl());
        assertEquals(70000, confData.getMaxLookupRequest());
        assertEquals(50, confData.getMaxLookupRedirects());
        assertEquals(33, confData.getNumIoThreads());
        assertEquals("testAuthParams", confData.getAuthParams());
        assertEquals("v1", confData.getAuthParamMap().get("k1"));
        assertEquals("v2", confData.getAuthParamMap().get("k2"));
        assertEquals("0.0.0.0", confData.getDnsLookupBindAddress());
        assertEquals(0, confData.getDnsLookupBindPort());
        // jackson-databind 2.22+ defers DNS resolution when deserializing InetSocketAddress
        // (CVE-2026-54514 fix), which changes the resolved/unresolved representation. Compare host
        // and port — the values that must survive the config round-trip — instead of object equality.
        List<InetSocketAddress> loadedDnsServerAddresses = confData.getDnsServerAddresses();
        assertEquals(loadedDnsServerAddresses.size(), dnsServerAddresses.size());
        for (int i = 0; i < dnsServerAddresses.size(); i++) {
            assertEquals(loadedDnsServerAddresses.get(i).getHostString(), dnsServerAddresses.get(i).getHostString());
            assertEquals(loadedDnsServerAddresses.get(i).getPort(), dnsServerAddresses.get(i).getPort());
        }
    }

    /**
     * Configuration read from a properties file, such as client.conf, has only string values: a collection-typed
     * property takes the comma-separated elements of its string value.
     */
    @Test
    public void testCommaSeparatedStringsForCollectionProperties() {
        Map<String, Object> config = new HashMap<>();
        config.put("tlsNamedGroups", "X25519MLKEM768, x25519,,secp256r1 ");
        config.put("tlsProtocols", "TLSv1.3,TLSv1.2");
        config.put("tlsCiphers", "");
        config.put("serviceUrl", "pulsar://a,b:6650");

        ClientConfigurationData updated = ConfigurationDataUtils.updateData(config, new ClientConfigurationData());
        assertThat(updated.getTlsNamedGroups()).containsExactly("X25519MLKEM768", "x25519", "secp256r1");
        assertThat(updated.getTlsProtocols()).containsExactlyInAnyOrder("TLSv1.3", "TLSv1.2");
        assertThat(updated.getTlsCiphers()).isEmpty();
        assertThat(updated.getServiceUrl()).as("a string property is not split").isEqualTo("pulsar://a,b:6650");

        ClientConfigurationData loaded = ConfigurationDataUtils.loadData(config, new ClientConfigurationData(),
                ClientConfigurationData.class);
        assertThat(loaded.getTlsNamedGroups()).containsExactly("X25519MLKEM768", "x25519", "secp256r1");
        assertThat(loaded.getTlsProtocols()).containsExactlyInAnyOrder("TLSv1.3", "TLSv1.2");
    }

    @Test
    public void testLoadProducerConfigurationData() {
        ProducerConfigurationData confData = new ProducerConfigurationData();
        confData.setProducerName("unset");
        confData.setBatchingEnabled(true);
        confData.setBatchingMaxMessages(1234);
        confData.setAutoUpdatePartitionsIntervalSeconds(1, TimeUnit.MINUTES);
        Map<String, Object> config = new HashMap<>();
        config.put("producerName", "test-producer");
        config.put("batchingEnabled", false);
        confData.setBatcherBuilder(BatcherBuilder.DEFAULT);
        confData = ConfigurationDataUtils.loadData(config, confData, ProducerConfigurationData.class);
        assertEquals("test-producer", confData.getProducerName());
        assertFalse(confData.isBatchingEnabled());
        assertEquals(1234, confData.getBatchingMaxMessages());
        assertEquals(60, confData.getAutoUpdatePartitionsIntervalSeconds());
    }

    @Test
    public void testLoadConsumerConfigurationData() {
        ConsumerConfigurationData<?> confData = new ConsumerConfigurationData();
        confData.setSubscriptionName("unknown-subscription");
        confData.setPriorityLevel(10000);
        confData.setConsumerName("unknown-consumer");
        confData.setAutoUpdatePartitionsIntervalSeconds(1, TimeUnit.MINUTES);
        Map<String, Object> config = new HashMap<>();
        config.put("subscriptionName", "test-subscription");
        config.put("priorityLevel", 100);
        confData = ConfigurationDataUtils.loadData(config, confData, ConsumerConfigurationData.class);
        assertEquals("test-subscription", confData.getSubscriptionName());
        assertEquals(100, confData.getPriorityLevel());
        assertEquals("unknown-consumer", confData.getConsumerName());
        assertEquals(60, confData.getAutoUpdatePartitionsIntervalSeconds());
    }

    @Test
    public void testLoadReaderConfigurationData() {
        ReaderConfigurationData<?> confData = new ReaderConfigurationData();
        confData.setTopicName("unknown");
        confData.setReceiverQueueSize(1000000);
        confData.setReaderName("unknown-reader");
        Map<String, Object> config = new HashMap<>();
        config.put("topicNames", Set.of("test-topic"));
        config.put("receiverQueueSize", 100);
        confData = ConfigurationDataUtils.loadData(config, confData, ReaderConfigurationData.class);
        assertEquals("test-topic", confData.getTopicName());
        assertEquals(100, confData.getReceiverQueueSize());
        assertEquals("unknown-reader", confData.getReaderName());
    }

    @Test
    public void testLoadConfigurationDataWithUnknownFields() {
        ReaderConfigurationData<?> confData = new ReaderConfigurationData();
        confData.setTopicName("unknown");
        confData.setReceiverQueueSize(1000000);
        confData.setReaderName("unknown-reader");
        Map<String, Object> config = new HashMap<>();
        config.put("unknown", "test-topic");
        config.put("receiverQueueSize", 100);
        try {
            ConfigurationDataUtils.loadData(config, confData, ReaderConfigurationData.class);
            fail("Should fail loading configuration data with unknown fields");
        } catch (RuntimeException re) {
            assertTrue(re.getCause() instanceof IOException);
        }
    }

    @Test
    public void testUpdateDataKeepsPropertiesNotInMap() {
        ReaderConfigurationData<byte[]> confData = new ReaderConfigurationData<>();
        confData.setTopicName("test-topic");
        confData.setReaderName("unknown-reader");
        confData.setStartMessageId(MessageId.earliest);
        Map<String, Object> config = new HashMap<>();
        config.put("readerName", "test-reader");
        config.put("receiverQueueSize", 100);

        ReaderConfigurationData<byte[]> updated = ConfigurationDataUtils.updateData(config, confData.clone());
        assertEquals(updated.getReaderName(), "test-reader");
        assertEquals(updated.getReceiverQueueSize(), 100);
        assertEquals(updated.getTopicName(), "test-topic");
        // Not serialized, so it would be lost by a round-trip through JSON
        assertSame(updated.getStartMessageId(), MessageId.earliest);
        // The copy was updated, not the original
        assertEquals(confData.getReaderName(), "unknown-reader");
    }

    @Test
    public void testUpdateDataResetsNullPropertiesToDefaults() {
        ConsumerConfigurationData<byte[]> confData = new ConsumerConfigurationData<>();
        confData.setReceiverQueueSize(17);
        confData.setDeadLetterPolicy(DeadLetterPolicy.builder().maxRedeliverCount(3).build());
        confData.setConsumerName("test-consumer");
        Map<String, Object> config = new HashMap<>();
        config.put("receiverQueueSize", null);
        config.put("deadLetterPolicy", null);
        config.put("unknown", null);

        ConsumerConfigurationData<byte[]> updated = ConfigurationDataUtils.updateData(config, confData.clone());
        assertEquals(updated.getReceiverQueueSize(), new ConsumerConfigurationData<>().getReceiverQueueSize());
        assertNull(updated.getDeadLetterPolicy());
        assertEquals(updated.getConsumerName(), "test-consumer");

        ConsumerConfigurationData<byte[]> loaded =
                ConfigurationDataUtils.loadData(config, confData.clone(), ConsumerConfigurationData.class);
        assertEquals(updated.getReceiverQueueSize(), loaded.getReceiverQueueSize());
        assertNull(loaded.getDeadLetterPolicy());
    }

    @Test
    public void testUpdateDataResetsNullPropertyWithoutCallingSetter() {
        ProducerConfigurationData confData = new ProducerConfigurationData();
        confData.setProducerName("test-producer");
        Map<String, Object> config = new HashMap<>();
        // setProducerName rejects a blank name
        config.put("producerName", null);

        ProducerConfigurationData updated = ConfigurationDataUtils.updateData(config, confData.clone());
        assertNull(updated.getProducerName());
    }

    @Test
    public void testUpdateDataResetsNullPropertyWithDifferentFieldName() {
        // The fields are named isNonPartitionedTopicExpected and isReplProducer
        ProducerConfigurationData confData = new ProducerConfigurationData();
        confData.setNonPartitionedTopicExpected(true);
        confData.setReplProducer(true);
        Map<String, Object> config = new HashMap<>();
        config.put("nonPartitionedTopicExpected", null);
        config.put("replProducer", null);

        ProducerConfigurationData updated = ConfigurationDataUtils.updateData(config, confData.clone());
        assertFalse(updated.isNonPartitionedTopicExpected());
        assertFalse(updated.isReplProducer());
    }

    @Test
    public void testUpdateDataWithUnknownFields() {
        ReaderConfigurationData<byte[]> confData = new ReaderConfigurationData<>();
        Map<String, Object> config = new HashMap<>();
        config.put("unknown", "test-topic");
        try {
            ConfigurationDataUtils.updateData(config, confData);
            fail("Should fail loading configuration data with unknown fields");
        } catch (RuntimeException re) {
            assertTrue(re.getCause() instanceof IOException);
        }
    }

    @Test
    public void testConfigBuilder() throws PulsarClientException {
        ClientConfigurationData clientConfig = new ClientConfigurationData();
        clientConfig.setServiceUrl("pulsar://unknown:6650");
        clientConfig.setStatsIntervalSeconds(80);

        @Cleanup
        PulsarClientImpl pulsarClient = new PulsarClientImpl(clientConfig);
        assertNotNull(pulsarClient, "Pulsar client built using config should not be null");

        assertEquals(pulsarClient.getConfiguration().getServiceUrl(), "pulsar://unknown:6650");
        assertEquals(pulsarClient.getConfiguration().getNumListenerThreads(),
                Runtime.getRuntime().availableProcessors(), "builder default not set properly");
        assertEquals(pulsarClient.getConfiguration().getNumIoThreads(), Runtime.getRuntime().availableProcessors());
        assertEquals(pulsarClient.getConfiguration().getStatsIntervalSeconds(), 80,
                "builder default should override if set explicitly");
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLoadSecretParams() {
        ClientConfigurationData confData = new ClientConfigurationData();
        Map<String, String> authParamMap = new HashMap<>();
        authParamMap.put("k1", "v1");

        confData.setServiceUrl("pulsar://unknown:6650");
        confData.setAuthParams("");
        confData.setAuthParamMap(authParamMap);

        authParamMap.put("k2", "v2");
        Map<String, Object> config = new HashMap<>();
        config.put("serviceUrl", "pulsar://localhost:6650");
        config.put("authParams", "testAuthParams");
        config.put("authParamMap", authParamMap);

        confData = ConfigurationDataUtils.loadData(config, confData, ClientConfigurationData.class);
        assertEquals("pulsar://localhost:6650", confData.getServiceUrl());
        assertEquals("testAuthParams", confData.getAuthParams());
        assertEquals("v1", confData.getAuthParamMap().get("k1"));
        assertEquals("v2", confData.getAuthParamMap().get("k2"));

        final String secretStr = "*****";
        try {
            String confDataJson = new ObjectMapper().writeValueAsString(confData);
            Map<String, Object> confDataMap = new ObjectMapper().readValue(confDataJson, Map.class);
            assertEquals("pulsar://localhost:6650", confDataMap.get("serviceUrl"));
            assertEquals(secretStr, confDataMap.get("authParams"));
            assertEquals(secretStr, confDataMap.get("authParamMap"));
        } catch (Exception e) {
            Assert.fail();
        }
    }

    @Test
    public void testEquals() {
        ClientConfigurationData confData1 = new ClientConfigurationData();
        confData1.setServiceUrl("pulsar://unknown:6650");

        ClientConfigurationData confData2 = new ClientConfigurationData();
        confData2.setServiceUrl("pulsar://unknown:6650");

        assertEquals(confData1, confData2);
        assertEquals(confData1.hashCode(), confData2.hashCode());
    }

    @Test
    public void testSocks5() throws PulsarClientException {
        ClientConfigurationData clientConfig = new ClientConfigurationData();
        clientConfig.setServiceUrl("pulsar://unknown:6650");
        clientConfig.setSocks5ProxyAddress(new InetSocketAddress("localhost", 11080));
        clientConfig.setSocks5ProxyUsername("test");
        clientConfig.setSocks5ProxyPassword("test123");

        @Cleanup
        PulsarClientImpl pulsarClient = new PulsarClientImpl(clientConfig);
        assertEquals(pulsarClient.getConfiguration().getSocks5ProxyAddress(),
                new InetSocketAddress("localhost", 11080));
        assertEquals(pulsarClient.getConfiguration().getSocks5ProxyUsername(), "test");
        assertEquals(pulsarClient.getConfiguration().getSocks5ProxyPassword(), "test123");

        ClientConfigurationData clientConfig2 = new ClientConfigurationData();
        System.setProperty("socks5Proxy.address", "http://localhost:11080");
        System.setProperty("socks5Proxy.username", "pulsar");
        System.setProperty("socks5Proxy.password", "pulsar123");
        assertEquals(clientConfig2.getSocks5ProxyAddress(), new InetSocketAddress("localhost", 11080));
        assertEquals(clientConfig2.getSocks5ProxyUsername(), "pulsar");
        assertEquals(clientConfig2.getSocks5ProxyPassword(), "pulsar123");

        System.setProperty("socks5Proxy.address", "localhost:11080"); // invalid address, no scheme
        try {
            clientConfig2.getSocks5ProxyAddress();
            fail("No exception thrown.");
        } catch (Exception ex) {
            assertTrue(ex.getMessage().contains("Invalid config [socks5Proxy.address]"));
        }
        System.clearProperty("socks5Proxy.address");
    }
}
