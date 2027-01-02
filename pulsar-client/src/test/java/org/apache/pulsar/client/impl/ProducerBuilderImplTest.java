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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageRouter;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SizeUnit;
import org.apache.pulsar.client.api.TopicMetadata;
import org.apache.pulsar.client.api.interceptor.ProducerInterceptor;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.crypto.MessageCryptoBc;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit tests of {@link ProducerBuilderImpl}.
 */
public class ProducerBuilderImplTest {

    private static final String TOPIC_NAME = "testTopicName";
    private PulsarClientImpl client;
    private ProducerBuilderImpl<byte[]> producerBuilderImpl;

    @BeforeClass(alwaysRun = true)
    public void setup() {
        Producer<?> producer = mock(Producer.class);
        client = mock(PulsarClientImpl.class);
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(client.getCnxPool()).thenReturn(connectionPool);
        when(client.getConfiguration()).thenReturn(new ClientConfigurationData());
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        when(client.newProducer()).thenReturn(producerBuilderImpl);

        // The builder asks the client to fill in the pending-message defaults before creating the
        // producer; on a mock that would otherwise hand back a null configuration.
        when(client.applyNoMemoryLimitProducerDefaults(any(ProducerConfigurationData.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));

        doReturn(CompletableFuture.completedFuture(producer))
                .when(client).createProducerAsync(
                any(ProducerConfigurationData.class), any(), eq(null));
    }

    @Test
    public void testClonePreservesInterceptorsIndependently() {
        ProducerBuilderImpl<byte[]> template = new ProducerBuilderImpl<>(client, Schema.BYTES);
        ProducerInterceptor shared = mock(ProducerInterceptor.class);
        ProducerInterceptor additional = mock(ProducerInterceptor.class);
        template.intercept(shared);

        ProducerBuilderImpl<byte[]> copy = (ProducerBuilderImpl<byte[]>) template.clone();
        copy.intercept(additional);

        assertThat(copy.getInterceptorList()).containsExactly(shared, additional);
        assertThat(template.getInterceptorList()).containsExactly(shared);
    }

    @Test
    public void testProducerBuilderImpl() throws PulsarClientException {
        Map<String, String> properties = new HashMap<>();
        properties.put("Test-Key2", "Test-Value2");

        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        Producer<?> producer = producerBuilderImpl.topic(TOPIC_NAME)
                .producerName("Test-Producer")
                .maxPendingMessages(2)
                .addEncryptionKey("Test-EncryptionKey")
                .property("Test-Key", "Test-Value")
                .properties(properties)
                .create();

        assertNotNull(producer);
    }

    @Test
    public void testProducerBuilderImplWhenMessageCryptoSet() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME).messageCrypto(new MessageCryptoBc("ctx1", true));
        assertNotNull(producerBuilderImpl.create());
        assertNotNull(producerBuilderImpl.getConf().getMessageCrypto());
    }

    @Test
    public void testProducerBuilderImplWhenMessageRoutingModeAndMessageRouterAreNotSet() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        Producer producer = producerBuilderImpl.topic(TOPIC_NAME)
                .create();
        assertNotNull(producer);
    }

    @Test
    public void testProducerBuilderImplWhenMessageRoutingModeIsSinglePartition() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        Producer producer = producerBuilderImpl.topic(TOPIC_NAME)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();
        assertNotNull(producer);
    }

    @Test
    public void testProducerBuilderImplWhenMessageRoutingModeIsRoundRobinPartition() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        Producer producer = producerBuilderImpl.topic(TOPIC_NAME)
                .messageRoutingMode(MessageRoutingMode.RoundRobinPartition)
                .create();
        assertNotNull(producer);
    }

    /**
     * {@code setMaxPendingMessagesAcrossPartitions} used to reject a value below {@code maxPendingMessages}.
     * Pins that loading a positive limit does not trip that check on the across-partitions property, and
     * that only the loaded limit is recorded as configured.
     */
    @SuppressWarnings("deprecation")
    @Test
    public void testLoadConfWithAPositiveMaxPendingMessages() {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.loadConf(Map.of("maxPendingMessages", 5000));

        assertEquals(producerBuilderImpl.getConf().getMaxPendingMessages(), 5000);
        assertTrue(producerBuilderImpl.getConf().isMaxPendingMessagesConfigured());
        assertFalse(producerBuilderImpl.getConf().isMaxPendingMessagesAcrossPartitionsConfigured());
    }

    /**
     * A null limit in the map resets it to 0 and still counts as configured, so with memory limiting
     * disabled the producer keeps no limit instead of getting the defaults for unset limits.
     */
    @Test
    public void testLoadConfWithNullMaxPendingMessagesKeepsNoLimit() throws Exception {
        try (PulsarClientImpl realClient = (PulsarClientImpl) PulsarClient.builder()
                .serviceUrl("pulsar://localhost:6650")
                .memoryLimit(0, SizeUnit.BYTES)
                .build()) {
            Map<String, Object> config = new HashMap<>();
            config.put("maxPendingMessages", null);
            config.put("maxPendingMessagesAcrossPartitions", null);
            ProducerBuilderImpl<byte[]> builder = new ProducerBuilderImpl<>(realClient, Schema.BYTES);
            builder.loadConf(config);

            ProducerConfigurationData resolved = realClient.applyNoMemoryLimitProducerDefaults(builder.getConf());
            assertEquals(resolved.getMaxPendingMessages(), 0);
            assertEquals(resolved.getMaxPendingMessagesAcrossPartitions(), 0);
        }
    }

    @Test
    public void testProducerGetsItsOwnConfiguration() throws Exception {
        ProducerBuilderImpl<byte[]> builder = new ProducerBuilderImpl<>(client, Schema.BYTES);
        builder.topic(TOPIC_NAME).addEncryptionKey("key").property("name", "value");
        ProducerConfigurationData before = builder.getConf().clone();
        clearInvocations(client);

        builder.create();

        ArgumentCaptor<ProducerConfigurationData> created = ArgumentCaptor.forClass(ProducerConfigurationData.class);
        verify(client).createProducerAsync(created.capture(), any(), eq(null));
        assertEquals(created.getValue().getMessageRoutingMode(), MessageRoutingMode.RoundRobinPartition);
        assertEquals(builder.getConf(), before);

        builder.topic("other").addEncryptionKey("other").property("other", "value");
        assertEquals(created.getValue().getTopicName(), TOPIC_NAME);
        assertEquals(created.getValue().getEncryptionKeys(), Set.of("key"));
        assertEquals(created.getValue().getProperties(), Map.of("name", "value"));
    }

    @Test
    public void testCreateWithNullEncryptionKeyFromLoadConf() throws Exception {
        ProducerBuilderImpl<byte[]> builder = new ProducerBuilderImpl<>(client, Schema.BYTES);
        builder.topic(TOPIC_NAME).loadConf(Map.of("encryptionKeys", Collections.singletonList(null)));
        // With a mocked client, this covers only that copying the configuration doesn't throw
        assertThat(builder.createAsync()).isCompleted();
    }

    @Test
    public void testOrderOfEncryptionKeys() throws Exception {
        ProducerBuilderImpl<byte[]> builder = new ProducerBuilderImpl<>(client, Schema.BYTES);
        builder.topic(TOPIC_NAME).addEncryptionKey("z");
        ProducerBuilderImpl<byte[]> clone = (ProducerBuilderImpl<byte[]>) builder.clone();
        clone.addEncryptionKey("a");
        assertThat(clone.getConf().getEncryptionKeys()).as("a clone sorts keys added later").containsExactly("a", "z");

        builder.getConf().setEncryptionKeys(new LinkedHashSet<>(List.of("z", "a")));
        clearInvocations(client);
        builder.create();
        ArgumentCaptor<ProducerConfigurationData> created = ArgumentCaptor.forClass(ProducerConfigurationData.class);
        verify(client).createProducerAsync(created.capture(), any(), eq(null));
        assertThat(created.getValue().getEncryptionKeys()).as("the producer keeps the order").containsExactly("z", "a");
    }

    @Test
    public void testProducerBuilderImplWhenMessageRoutingIsSetImplicitly() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        Producer producer = producerBuilderImpl.topic(TOPIC_NAME)
                .messageRouter(new CustomMessageRouter())
                .create();
        assertNotNull(producer);
    }

    @Test
    public void testProducerBuilderImplWhenMessageRoutingIsCustomPartition() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        Producer producer = producerBuilderImpl.topic(TOPIC_NAME)
                .messageRoutingMode(MessageRoutingMode.CustomPartition)
                .messageRouter(new CustomMessageRouter())
                .create();
        assertNotNull(producer);
    }

    @Test(expectedExceptions = PulsarClientException.class,
        expectedExceptionsMessageRegExp =
            ".*When 'messageRoutingMode' is CustomPartition, 'messageRouter' should be set")
    public void testProducerBuilderImplWhenMessageRoutingIsCustomPartitionAndMessageRouterNotSet()
        throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
            .messageRoutingMode(MessageRoutingMode.CustomPartition)
            .create();
    }

    @Test(expectedExceptions = PulsarClientException.class)
    public void testProducerBuilderImplWhenMessageRoutingModeIsSinglePartitionAndMessageRouterIsSet()
            throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .messageRouter(new CustomMessageRouter())
                .create();
    }

    @Test(expectedExceptions = PulsarClientException.class)
    public void testProducerBuilderImplWhenMessageRoutingModeIsRoundRobinPartitionAndMessageRouterIsSet()
            throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .messageRoutingMode(MessageRoutingMode.RoundRobinPartition)
                .messageRouter(new CustomMessageRouter())
                .create();
    }

    @Test(expectedExceptions = PulsarClientException.class)
    public void testProducerBuilderImplWhenMessageRoutingModeIsCustomPartitionAndMessageRouterIsNotSet()
            throws PulsarClientException {
        ProducerBuilderImpl producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .messageRoutingMode(MessageRoutingMode.CustomPartition)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenTopicNameIsNull() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(null)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenTopicNameIsBlank() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic("   ")
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenProducerNameIsNull() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .producerName(null)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenProducerNameIsBlank() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .producerName("   ")
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenSendTimeoutIsNegative() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .producerName("Test-Producer")
                .sendTimeout(-1, TimeUnit.MILLISECONDS)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenMaxPendingMessagesIsNegative() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .producerName("Test-Producer")
                .maxPendingMessages(-1)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenDefaultCryptoKeyReaderIsNullString() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME).defaultCryptoKeyReader((String) null).create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenDefaultCryptoKeyReaderIsEmptyString() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME).defaultCryptoKeyReader("").create();
    }

    @Test(expectedExceptions = NullPointerException.class)
    public void testProducerBuilderImplWhenDefaultCryptoKeyReaderIsNullMap() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME).defaultCryptoKeyReader((Map<String, String>) null).create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenDefaultCryptoKeyReaderIsEmptyMap() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME).defaultCryptoKeyReader(new HashMap<String, String>()).create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenEncryptionKeyIsNull() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .addEncryptionKey(null)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenEncryptionKeyIsBlank() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .addEncryptionKey("   ")
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenPropertyKeyIsNull() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .property(null, "Test-Value")
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenPropertyKeyIsBlank() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .property("   ", "Test-Value")
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenPropertyValueIsNull() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .property("Test-Key", null)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenPropertyValueIsBlank() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .property("Test-Key", "   ")
                .create();
    }

    @Test(expectedExceptions = NullPointerException.class)
    public void testProducerBuilderImplWhenPropertiesIsNull() throws PulsarClientException {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .properties(null)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenPropertiesKeyIsNull() throws PulsarClientException {
        Map<String, String> properties = new HashMap<>();
        properties.put(null, "Test-Value");

        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .properties(properties)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenPropertiesKeyIsBlank() throws PulsarClientException {
        Map<String, String> properties = new HashMap<>();
        properties.put("   ", "Test-Value");

        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .properties(properties)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenPropertiesValueIsNull() throws PulsarClientException {
        Map<String, String> properties = new HashMap<>();
        properties.put("Test-Key", null);

        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .properties(properties)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenPropertiesValueIsBlank() throws PulsarClientException {
        Map<String, String> properties = new HashMap<>();
        properties.put("Test-Key", "   ");

        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .properties(properties)
                .create();
    }

    @Test
    public void testProducerBuilderImplWhenPropertiesIsEmpty() throws PulsarClientException {
        Map<String, String> properties = new HashMap<>();

        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.topic(TOPIC_NAME)
                .properties(properties)
                .create();
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenBatchingMaxPublishDelayPropertyIsNegative() {
        producerBuilderImpl.batchingMaxPublishDelay(-1, TimeUnit.MILLISECONDS);
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenSendTimeoutPropertyIsNegative() {
        producerBuilderImpl.sendTimeout(-1, TimeUnit.SECONDS);
    }

    @DataProvider
    public static Object[][] sendTimeoutValues() {
        return new Object[][] {
                {0, TimeUnit.MICROSECONDS, 0L},
                {1, TimeUnit.NANOSECONDS, 1L},
                {999, TimeUnit.MICROSECONDS, 1L},
                {1000, TimeUnit.MICROSECONDS, 1L},
                {1500, TimeUnit.MICROSECONDS, 1L},
                {2, TimeUnit.SECONDS, 2000L}
        };
    }

    @Test(dataProvider = "sendTimeoutValues")
    public void testSendTimeoutInMilliseconds(int timeout, TimeUnit unit, long expectedMs) {
        ProducerBuilderImpl<byte[]> builder = new ProducerBuilderImpl<>(client, Schema.BYTES);
        builder.sendTimeout(timeout, unit);
        assertThat(builder.getConf().getSendTimeoutMs()).isEqualTo(expectedMs);
    }

    @SuppressWarnings("deprecation")
    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testProducerBuilderImplWhenMaxPendingMessagesAcrossPartitionsPropertyIsInvalid() {
        producerBuilderImpl.maxPendingMessagesAcrossPartitions(-1);
    }

    @SuppressWarnings("deprecation")
    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp =
            "maxPendingMessagesAcrossPartitions needs to be >= 0")
    public void testProducerBuilderImplWhenMaxPendingMessagesAcrossPartitionsPropertyIsInvalidErrorMessages() {
        producerBuilderImpl.maxPendingMessagesAcrossPartitions(-1);
    }

    /**
     * The across-partitions budget is allowed to be below {@code maxPendingMessages}: it is a budget
     * shared by every partition, and the per-partition limit is lowered to its share where it is used.
     * Rejecting it here made the two setters order-dependent.
     */
    @SuppressWarnings("deprecation")
    @Test
    public void testAcrossPartitionsLimitBelowMaxPendingMessagesIsAccepted() {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        producerBuilderImpl.maxPendingMessages(1000).maxPendingMessagesAcrossPartitions(500);

        assertEquals(producerBuilderImpl.getConf().getMaxPendingMessagesAcrossPartitions(), 500);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testProducerBuilderImplWhenNumericPropertiesAreValid() {
        producerBuilderImpl.batchingMaxPublishDelay(1, TimeUnit.SECONDS);
        producerBuilderImpl.batchingMaxMessages(2);
        producerBuilderImpl.sendTimeout(1, TimeUnit.SECONDS);
        producerBuilderImpl.maxPendingMessagesAcrossPartitions(1000);
    }

    @Test
    public void testCreateAsyncFailsWhenBatchingAndChunkingEnabled() {
        producerBuilderImpl = new ProducerBuilderImpl<>(client, Schema.BYTES);
        ProducerInterceptor interceptor = mock();
        CompletableFuture<Producer<byte[]>> future = producerBuilderImpl.topic(TOPIC_NAME)
                .intercept(interceptor)
                .enableBatching(true)
                .enableChunking(true)
                .createAsync();

        assertTrue(future.isCompletedExceptionally());
        try {
            future.join();
            fail("Expected IllegalArgumentException");
        } catch (CompletionException e) {
            assertTrue(e.getCause() instanceof IllegalArgumentException);
        }
        verify(interceptor).close();
    }

    @Test
    public void testAutoUpdatePartitionsIntervalBelowOneSecondIsRejected() {
        ProducerBuilderImpl<byte[]> builder = new ProducerBuilderImpl<>(null, Schema.BYTES);
        assertThatThrownBy(() -> builder.autoUpdatePartitionsInterval(500, TimeUnit.MILLISECONDS))
                .isInstanceOf(IllegalArgumentException.class);

        builder.autoUpdatePartitionsInterval(1000, TimeUnit.MILLISECONDS);
        assertThat(builder.getConf().getAutoUpdatePartitionsIntervalSeconds()).isEqualTo(1);
    }

    private class CustomMessageRouter implements MessageRouter {
        @Override
        public int choosePartition(Message<?> msg, TopicMetadata metadata) {
            int partitionIndex = Integer.parseInt(msg.getKey()) % metadata.numPartitions();
            return partitionIndex;
        }
    }
}
