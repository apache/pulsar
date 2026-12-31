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
package org.apache.pulsar.functions.instance;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.impl.ConnectionPool;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.MultiTopicsConsumerImpl;
import org.apache.pulsar.client.impl.ProducerBase;
import org.apache.pulsar.client.impl.ProducerBuilderImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TypedMessageBuilderImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.common.io.SinkConfig;
import org.apache.pulsar.common.io.SourceConfig;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.instance.state.BKStateStoreImpl;
import org.apache.pulsar.functions.instance.state.InstanceStateManager;
import org.apache.pulsar.functions.instance.stats.ComponentStatsManager;
import org.apache.pulsar.functions.instance.stats.FunctionCollectorRegistry;
import org.apache.pulsar.functions.instance.v5.LazyPulsarClientV5;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.secretsprovider.ClearTextSecretsProvider;
import org.apache.pulsar.functions.secretsprovider.EnvironmentBasedSecretsProvider;
import org.apache.pulsar.functions.secretsprovider.SecretsProvider;
import org.apache.pulsar.functions.source.PulsarFunctionRecord;
import org.apache.pulsar.io.core.SinkContext;
import org.apache.pulsar.io.core.SourceContext;
import org.assertj.core.util.Lists;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Unit test {@link ContextImpl}.
 */
public class ContextImplTest {

    private InstanceConfig config;
    private Logger logger;
    private ClientBuilder clientBuilder;
    private PulsarClientImpl client;
    private PulsarAdmin pulsarAdmin;
    private ContextImpl context;
    @SuppressWarnings("rawtypes")
    private Producer producer;
    private ProducerCache producerCache;

    @BeforeMethod(alwaysRun = true)
    @SuppressWarnings("unchecked")
    public void setup() throws PulsarClientException {
        config = new InstanceConfig();
        config.setExposePulsarAdminClientEnabled(true);
        FunctionDetails functionDetails = new FunctionDetails()
            .setUserConfig("");
        config.setFunctionDetails(functionDetails);
        logger = mock(Logger.class);
        pulsarAdmin = mock(PulsarAdmin.class);

        producer = mock(Producer.class);
        client = mock(PulsarClientImpl.class);
        when(client.getConfiguration()).thenReturn(new ClientConfigurationData());
        ConnectionPool connectionPool = mock(ConnectionPool.class);
        when(client.getCnxPool()).thenReturn(connectionPool);
        when(client.newProducer()).thenAnswer(invocation -> new ProducerBuilderImpl<>(client, Schema.BYTES));
        when(client.newProducer(any())).thenAnswer(
                invocation -> new ProducerBuilderImpl<>(client, invocation.getArgument(0)));
        // The builder asks the client to fill in the pending-message defaults before creating the
        // producer; on a mock that would otherwise hand back a null configuration.
        when(client.applyNoMemoryLimitProducerDefaults(any(ProducerConfigurationData.class)))
                .thenAnswer(invocation -> invocation.getArgument(0));
        when(client.createProducerAsync(any(ProducerConfigurationData.class), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(producer));
        when(client.getSchema(anyString())).thenReturn(CompletableFuture.completedFuture(Optional.empty()));
        when(producer.sendAsync(anyString())).thenReturn(CompletableFuture.completedFuture(null));

        clientBuilder = mock(ClientBuilder.class);
        when(clientBuilder.build()).thenReturn(client);

        @SuppressWarnings("rawtypes")
        TypedMessageBuilder messageBuilder = spy(new TypedMessageBuilderImpl(mock(ProducerBase.class), Schema.STRING));
        doReturn(new CompletableFuture<>()).when(messageBuilder).sendAsync();
        when(producer.newMessage()).thenReturn(messageBuilder);
        doReturn(CompletableFuture.completedFuture(null)).when(producer).flushAsync();
        producerCache = new ProducerCache();
        context = createContext(new EnvironmentBasedSecretsProvider());
        context.setCurrentMessageContext((Record<String>) () -> null);
    }

    private ContextImpl createContext(SecretsProvider provider) {
        return new ContextImpl(config, logger, client, provider, FunctionCollectorRegistry.getDefaultImplementation(),
                new String[0], FunctionDetails.ComponentType.FUNCTION, null, new InstanceStateManager(),
                pulsarAdmin, clientBuilder, t -> {}, producerCache);
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() {
        producerCache.close();
        producerCache = null;
    }

    @Test
    public void testUserConfigPreservesIntegerPrecision() {
        config.getFunctionDetails().setUserConfig("""
                {"id":1234567890123456789, "values":[5, 1.25, 1e20, "005"],
                 "boundary":[9007199254740992, 9007199254740993, 9007199254740994, -9007199254740993],
                 "nested":{"min":-9223372036854775808, "max":9223372036854775807, "larger":9223372036854775809}}
                """);
        try (ContextImpl ctx = createContext(new ClearTextSecretsProvider())) {
            assertThat(ctx.getUserConfigValue("id")).contains(1234567890123456789L);
            assertThat(ctx.getUserConfigMap())
                    .containsEntry("values", List.of(5.0, 1.25, 1e20, "005"))
                    .containsEntry("boundary", List.of(9007199254740992d, 9007199254740993L,
                            9007199254740994d, -9007199254740993L))
                    .containsEntry("nested", Map.of("min", (double) Long.MIN_VALUE, "max", Long.MAX_VALUE,
                            "larger", new BigInteger("9223372036854775809")));
        }
    }

    @Test
    public void testClearTextSecretsPreserveNumberText() {
        config.getFunctionDetails().setSecretsMap("""
                {"pin":5, "code":12345678, "id":1234567890123456789, "decimal":1.2300, "text":"005", "empty":null}
                """);
        try (ContextImpl ctx = createContext(new ClearTextSecretsProvider())) {
            assertThat(ctx.getSecret("pin")).isEqualTo("5");
            assertThat(ctx.getSecret("code")).isEqualTo("12345678");
            assertThat(ctx.getSecret("id")).isEqualTo("1234567890123456789");
            assertThat(ctx.getSecret("decimal")).isEqualTo("1.2300");
            assertThat(ctx.getSecret("text")).isEqualTo("005");
            assertThat(ctx.getSecret("empty")).isNull();
            assertThat(ctx.getSecret("missing")).isNull();
        }
    }

    @Test
    public void testCustomSecretsProviderReceivesOriginalTypes() {
        config.getFunctionDetails().setSecretsMap("""
                {"key":{"path":"005","version":5}}
                """);
        SecretsProvider provider = new ClearTextSecretsProvider() {
            @Override
            public String provideSecret(String name, Object path) {
                assertThat(path).isEqualTo(Map.of("path", "005", "version", 5.0));
                return "resolved";
            }
        };
        try (ContextImpl ctx = createContext(provider)) {
            assertThat(ctx.getSecret("key")).isEqualTo("resolved");
        }
    }

    @Test(expectedExceptions = IllegalStateException.class)
    public void testIncrCounterStateDisabled() {
        context.incrCounter("test-key", 10);
    }

    @Test(expectedExceptions = IllegalStateException.class)
    public void testGetCounterStateDisabled() {
        context.getCounter("test-key");
    }

    @Test(expectedExceptions = IllegalStateException.class)
    public void testPutStateStateDisabled() {
        context.putState("test-key", ByteBuffer.wrap("test-value".getBytes(UTF_8)));
    }

    @Test(expectedExceptions = IllegalStateException.class)
    public void testDeleteStateStateDisabled() {
        context.deleteState("test-key");
    }

    @Test(expectedExceptions = IllegalStateException.class)
    public void testGetStateStateDisabled() {
        context.getState("test-key");
    }

    @Test
    public void testGetSinkConfig() {
        SinkContext sinkContext = context;
        SinkConfig sinkConfig = sinkContext.getSinkConfig();
        Assert.assertNotNull(sinkConfig);
    }

    @Test
    public void testGetSourceConfig() {
        SourceContext sourceContext = context;
        SourceConfig sinkConfig = sourceContext.getSourceConfig();
        Assert.assertNotNull(sinkConfig);
    }

    @Test
    public void testGetCurrentRecord() {
        Record<?> currentRecord = context.getCurrentRecord();
        assertTrue(currentRecord instanceof PulsarFunctionRecord<?>);
    }

    @Test
    public void testIncrCounterStateEnabled() throws Exception {
        context.defaultStateStore = mock(BKStateStoreImpl.class);
        context.incrCounterAsync("test-key", 10L);
        verify(context.defaultStateStore, times(1)).incrCounterAsync(eq("test-key"), eq(10L));
    }

    @Test
    public void testGetCounterStateEnabled() throws Exception {
        context.defaultStateStore = mock(BKStateStoreImpl.class);
        context.getCounterAsync("test-key");
        verify(context.defaultStateStore, times(1)).getCounterAsync(eq("test-key"));
    }

    @Test
    public void testGetSubscriptionType() {
        SinkContext ctx = context;
        // make sure SinkContext can get SubscriptionType.
        Assert.assertEquals(ctx.getSubscriptionType(), SubscriptionType.Shared);
    }


    @Test
    public void testPutStateStateEnabled() throws Exception {
        context.defaultStateStore = mock(BKStateStoreImpl.class);
        ByteBuffer buffer = ByteBuffer.wrap("test-value".getBytes(UTF_8));
        context.putStateAsync("test-key", buffer);
        verify(context.defaultStateStore, times(1)).putAsync(eq("test-key"), same(buffer));
    }

    @Test
    public void testDeleteStateStateEnabled() throws Exception {
        context.defaultStateStore = mock(BKStateStoreImpl.class);
        ByteBuffer buffer = ByteBuffer.wrap("test-value".getBytes(UTF_8));
        context.deleteStateAsync("test-key");
        verify(context.defaultStateStore, times(1)).deleteAsync(eq("test-key"));
    }

    @Test
    public void testGetStateStateEnabled() throws Exception {
        context.defaultStateStore = mock(BKStateStoreImpl.class);
        context.getStateAsync("test-key");
        verify(context.defaultStateStore, times(1)).getAsync(eq("test-key"));
    }

    @Test
    public void testPublishUsingDefaultSchema() throws Exception {
        context.newOutputMessage("sometopic", null).value("Somevalue").sendAsync();
    }

    @SuppressWarnings("unchecked")
    private ContextImpl contextWithClientV5(org.apache.pulsar.client.api.v5.PulsarClient clientV5,
                                            boolean publishWithClientV5) throws Exception {
        org.apache.pulsar.client.api.v5.PulsarClientBuilder builder =
                mock(org.apache.pulsar.client.api.v5.PulsarClientBuilder.class);
        when(builder.build()).thenReturn(clientV5);
        return new ContextImpl(config, logger, client, new LazyPulsarClientV5(() -> builder), publishWithClientV5,
                new EnvironmentBasedSecretsProvider(), FunctionCollectorRegistry.getDefaultImplementation(),
                new String[0], FunctionDetails.ComponentType.FUNCTION, null, new InstanceStateManager(),
                pulsarAdmin, clientBuilder, t -> {}, producerCache);
    }

    @SuppressWarnings("unchecked")
    private static org.apache.pulsar.client.api.v5.async.AsyncMessageBuilder<String> mockV5Producer(
            org.apache.pulsar.client.api.v5.PulsarClient clientV5) throws Exception {
        org.apache.pulsar.client.api.v5.ProducerBuilder<String> producerBuilder =
                mock(org.apache.pulsar.client.api.v5.ProducerBuilder.class, org.mockito.Answers.RETURNS_SELF);
        org.apache.pulsar.client.api.v5.Producer<String> v5Producer =
                mock(org.apache.pulsar.client.api.v5.Producer.class);
        org.apache.pulsar.client.api.v5.async.AsyncProducer<String> asyncProducer =
                mock(org.apache.pulsar.client.api.v5.async.AsyncProducer.class);
        org.apache.pulsar.client.api.v5.async.AsyncMessageBuilder<String> messageBuilder =
                mock(org.apache.pulsar.client.api.v5.async.AsyncMessageBuilder.class);
        when(clientV5.newProducer(any())).thenAnswer(invocation -> producerBuilder);
        doReturn(v5Producer).when(producerBuilder).create();
        when(v5Producer.async()).thenReturn(asyncProducer);
        when(asyncProducer.newMessage()).thenReturn(messageBuilder);
        when(asyncProducer.flush()).thenReturn(CompletableFuture.completedFuture(null));
        when(asyncProducer.close()).thenReturn(CompletableFuture.completedFuture(null));
        return messageBuilder;
    }

    @Test
    public void testClientV5IsCreatedOnFirstUse() throws Exception {
        org.apache.pulsar.client.api.v5.PulsarClient clientV5 =
                mock(org.apache.pulsar.client.api.v5.PulsarClient.class);
        ContextImpl contextV5 = contextWithClientV5(clientV5, false);
        assertThat(contextV5.getPulsarClientV5()).isSameAs(clientV5);
        assertThat(contextV5.getPulsarClientV5()).isSameAs(clientV5);
        // the v4-only context has no V5 client
        assertThatThrownBy(() -> context.getPulsarClientV5()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testV4ComponentPublishesToScalableTopicWithClientV5() throws Exception {
        org.apache.pulsar.client.api.v5.PulsarClient clientV5 =
                mock(org.apache.pulsar.client.api.v5.PulsarClient.class);
        mockV5Producer(clientV5);
        ContextImpl contextV4 = contextWithClientV5(clientV5, false);

        // a topic:// topic is published with the V5 client, whichever client the component's own topics use
        assertThat(contextV4.newOutputMessage("topic://public/default/out", Schema.STRING)).isNotNull();
        contextV4.newOutputMessage("topic://public/default/out", Schema.STRING);
        verify(clientV5, times(1)).newProducer(any());
        assertTrue(producerCache.containsKey(ProducerCache.CacheArea.CONTEXT_CACHE, "topic://public/default/out"));

        // other topics stay on the v4 client
        contextV4.newOutputMessage("persistent://public/default/out", Schema.STRING);
        verify(client, times(1)).newProducer(any());
        verify(clientV5, times(1)).newProducer(any());
    }

    @Test
    public void testV5ComponentPublishesWithClientV5() throws Exception {
        org.apache.pulsar.client.api.v5.PulsarClient clientV5 =
                mock(org.apache.pulsar.client.api.v5.PulsarClient.class);
        mockV5Producer(clientV5);
        ContextImpl contextV5 = contextWithClientV5(clientV5, true);

        TypedMessageBuilder<String> message = contextV5.newOutputMessage("topic://public/default/out", Schema.STRING);
        assertThat(message).isNotNull();
        verify(clientV5, times(1)).newProducer(any());
        // the input consumers of a V5 component are V5 consumers, which cannot seek, pause or resume
        assertThatThrownBy(() -> contextV5.pause("topic://public/default/in", 0))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testPublishToScalableTopicNeedsClientV5() {
        assertThatThrownBy(() -> context.newOutputMessage("topic://public/default/out", Schema.STRING))
                .isInstanceOf(PulsarClientException.class)
                .hasMessageContaining("the function runtime has no V5 client");
    }

    @Test
    public void testGetPulsarAdmin() throws Exception {
        assertEquals(context.getPulsarAdmin(), pulsarAdmin);
    }

    @Test(expectedExceptions = IllegalStateException.class)
    public void testGetPulsarAdminWithExposePulsarAdminDisabled() throws PulsarClientException {
        config.setExposePulsarAdminClientEnabled(false);
        context = new ContextImpl(
                config,
                logger,
                client,
                new EnvironmentBasedSecretsProvider(), FunctionCollectorRegistry.getDefaultImplementation(),
                new String[0],
                FunctionDetails.ComponentType.FUNCTION, null, new InstanceStateManager(),
                pulsarAdmin, clientBuilder, t -> {}, producerCache);
        context.getPulsarAdmin();
    }

    @Test
    public void testGetPulsarAdminFromSinkAndSourceContext() {
        SinkContext sinkContext = context;
        SourceContext sourceContext = context;
        assertEquals(sinkContext.getPulsarAdmin(), pulsarAdmin);
        assertEquals(sourceContext.getPulsarAdmin(), pulsarAdmin);
    }

    @Test
    public void testGetPulsarAdminFromSinkAndSourceContextWithExposePulsarAdminDisabled()
            throws PulsarClientException {
        config.setExposePulsarAdminClientEnabled(false);
        context = new ContextImpl(
                config,
                logger,
                client,
                new EnvironmentBasedSecretsProvider(), FunctionCollectorRegistry.getDefaultImplementation(),
                new String[0],
                FunctionDetails.ComponentType.SINK, null, new InstanceStateManager(),
                pulsarAdmin, clientBuilder, t -> {}, producerCache);
        SinkContext sinkContext = context;
        SourceContext sourceContext = context;
        assertThatThrownBy(sinkContext::getPulsarAdmin).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(sourceContext::getPulsarAdmin).isInstanceOf(IllegalStateException.class);
    }

    @Test
    public void testUnsupportedExtendedSinkContext() throws PulsarClientException {
        config.setExposePulsarAdminClientEnabled(false);
        context = new ContextImpl(
                config,
                logger,
                client,
                new EnvironmentBasedSecretsProvider(), FunctionCollectorRegistry.getDefaultImplementation(),
                new String[0],
                FunctionDetails.ComponentType.FUNCTION, null, new InstanceStateManager(),
                pulsarAdmin, clientBuilder, t -> {}, producerCache);
        try {
            context.seek("z", 0, Mockito.mock(MessageId.class));
            Assert.fail("Expected exception");
        } catch (PulsarClientException e) {
            // pass
        }
        try {
            context.pause("z", 0);
            Assert.fail("Expected exception");
        } catch (PulsarClientException e) {
            // pass
        }
        try {
            context.resume("z", 0);
            Assert.fail("Expected exception");
        } catch (PulsarClientException e) {
            // pass
        }
    }

    @Test
    public void testExtendedSinkContext() throws PulsarClientException {
        config.setExposePulsarAdminClientEnabled(false);
        context = new ContextImpl(
                config,
                logger,
                client,
                new EnvironmentBasedSecretsProvider(), FunctionCollectorRegistry.getDefaultImplementation(),
                new String[0],
                FunctionDetails.ComponentType.FUNCTION, null, new InstanceStateManager(),
                pulsarAdmin, clientBuilder, t -> {}, producerCache);
        Consumer<?> mockConsumer = Mockito.mock(Consumer.class);
        when(mockConsumer.getTopic()).thenReturn(TopicName.get("z").toString());
        context.setInputConsumers(Lists.newArrayList(mockConsumer));

        context.seek("z", 0, Mockito.mock(MessageId.class));
        Mockito.verify(mockConsumer, Mockito.times(1)).seek(any(MessageId.class));

        context.pause("z", 0);
        Mockito.verify(mockConsumer, Mockito.times(1)).pause();

        context.resume("z", 0);
        Mockito.verify(mockConsumer, Mockito.times(1)).resume();

        try {
            context.resume("unknown", 0);
            Assert.fail("Expected exception");
        } catch (PulsarClientException e) {
            // pass
        }
    }

    @Test
    public void testGetConsumer() throws PulsarClientException {
        config.setExposePulsarAdminClientEnabled(false);
        context = new ContextImpl(
                config,
                logger,
                client,
                new EnvironmentBasedSecretsProvider(), FunctionCollectorRegistry.getDefaultImplementation(),
                new String[0],
                FunctionDetails.ComponentType.FUNCTION, null, new InstanceStateManager(),
                pulsarAdmin, clientBuilder, t -> {}, producerCache);
        Consumer<?> mockConsumer = Mockito.mock(Consumer.class);
        when(mockConsumer.getTopic()).thenReturn(TopicName.get("z").toString());
        context.setInputConsumers(Lists.newArrayList(mockConsumer));

        Assert.assertNotNull(context.getConsumer("z", 0));
        try {
            context.getConsumer("z", 1);
            Assert.fail("Expected exception");
        } catch (PulsarClientException e) {
            // pass
        }
    }

    @Test
    public void testGetConsumerMultiTopic() throws PulsarClientException {
        config.setExposePulsarAdminClientEnabled(false);
        context = new ContextImpl(
                config,
                logger,
                client,
                new EnvironmentBasedSecretsProvider(), FunctionCollectorRegistry.getDefaultImplementation(),
                new String[0],
                FunctionDetails.ComponentType.FUNCTION, null, new InstanceStateManager(),
                pulsarAdmin, clientBuilder, t -> {}, producerCache);
        ConsumerImpl<?> consumer1 = Mockito.mock(ConsumerImpl.class);
        when(consumer1.getTopic()).thenReturn(TopicName.get("first").toString());
        ConsumerImpl<?> consumer2 = Mockito.mock(ConsumerImpl.class);
        when(consumer2.getTopic()).thenReturn(TopicName.get("second").toString());
        List<Consumer<?>> consumersList = Lists.newArrayList(consumer1, consumer2);

        @SuppressWarnings("rawtypes")
        MultiTopicsConsumerImpl mtc = Mockito.mock(MultiTopicsConsumerImpl.class);
        when(mtc.getConsumers()).thenReturn(consumersList);

        context.setInputConsumers(Lists.newArrayList(mtc));

        Assert.assertNotNull(context.getConsumer("first", 0));
        Assert.assertNotNull(context.getConsumer("second", 0));

        try {
            // nknown topic
            context.getConsumer("third", 0);
            Assert.fail("Expected exception");
        } catch (PulsarClientException e) {
            // pass
        }

        // consumers updated
        ConsumerImpl<?> consumer3 = Mockito.mock(ConsumerImpl.class);
        when(consumer3.getTopic()).thenReturn(TopicName.get("third").toString());
        consumersList.add(consumer3);

        Assert.assertNotNull(context.getConsumer("third", 0));

        try {
            // unknown partition
            context.getConsumer("third", 1);
            Assert.fail("Expected exception");
        } catch (PulsarClientException e) {
            // pass
        }

    }

    @Test
    public void testNewOutputRecordBuilder() {
        Map<String, String> properties = new HashMap<>();
        properties.put("prop-key", "prop-value");
        long now = System.currentTimeMillis();
        context.setCurrentMessageContext(new Record<String>() {
            @Override
            public Optional<String> getTopicName() {
                return Optional.of("input-topic");
            }

            @Override
            public Optional<String> getKey() {
                return Optional.of("input-key");
            }

            @Override
            public Schema<String> getSchema() {
                return Schema.STRING;
            }

            @Override
            public String getValue() {
                return "input-value";
            }

            @Override
            public Optional<Long> getEventTime() {
                return Optional.of(now);
            }

            @Override
            public Optional<String> getPartitionId() {
                return Optional.of("input-partition-id");
            }

            @Override
            public Optional<Integer> getPartitionIndex() {
                return Optional.of(42);
            }

            @Override
            public Optional<Long> getRecordSequence() {
                return Optional.of(43L);
            }

            @Override
            public Map<String, String> getProperties() {
                return properties;
            }
        });
        Record<Integer> record = context.newOutputRecordBuilder(Schema.INT32).build();
        assertEquals(record.getSchema(), Schema.INT32);
        assertEquals(record.getTopicName().get(), "input-topic");
        assertEquals(record.getKey().get(), "input-key");
        assertEquals(record.getEventTime(), Optional.of(now));
        assertEquals(record.getPartitionId().get(), "input-partition-id");
        assertEquals(record.getPartitionIndex(), Optional.of(42));
        assertEquals(record.getRecordSequence(), Optional.of(43L));
        assertTrue(record.getProperties().containsKey("prop-key"));
        assertEquals(record.getProperties().get("prop-key"), "prop-value");
        assertNull(record.getValue());
    }

    @Test
    public void testFatal() {
        Throwable fatalException = new Exception("test-fatal-exception");
        AtomicBoolean fatalInvoked = new AtomicBoolean(false);
        context = new ContextImpl(
                config,
                logger,
                client,
                new EnvironmentBasedSecretsProvider(), FunctionCollectorRegistry.getDefaultImplementation(),
                new String[0],
                FunctionDetails.ComponentType.FUNCTION, null, new InstanceStateManager(),
                pulsarAdmin, clientBuilder, t -> {
                    assertEquals(t, fatalException);
                    fatalInvoked.set(true);
        }, producerCache);
        context.fatal(fatalException);
        assertTrue(fatalInvoked.get());
    }

    /**
     * The admin API exposes user metrics as {@code user_metric_<name>_{sum,count,0.5,0.9,0.99,0.999}}; the key
     * format is a compatibility contract. The registry is shared by every instance of a LocalRunner, so each
     * instance must only report its own label set.
     */
    @Test
    public void testGetMetricsKeys() throws Exception {
        FunctionCollectorRegistry registry = FunctionCollectorRegistry.getDefaultImplementation();
        context = new ContextImpl(config, logger, client, new EnvironmentBasedSecretsProvider(), registry,
                new String[]{"public", "public/default", "fn", "0", "standalone", "public/default/fn"},
                FunctionDetails.ComponentType.FUNCTION, null, new InstanceStateManager(),
                pulsarAdmin, clientBuilder, t -> {}, producerCache);
        ContextImpl otherInstance = new ContextImpl(config, logger, client, new EnvironmentBasedSecretsProvider(),
                registry, new String[]{"public", "public/default", "fn", "1", "standalone", "public/default/fn"},
                FunctionDetails.ComponentType.FUNCTION, null, new InstanceStateManager(),
                pulsarAdmin, clientBuilder, t -> {}, producerCache);

        context.recordMetric("latency", 2.0);
        context.recordMetric("latency", 4.0);
        otherInstance.recordMetric("latency", 10.0);

        Map<String, Double> metrics = context.getMetrics();
        assertThat(metrics).containsOnlyKeys("user_metric_latency_sum", "user_metric_latency_count",
                "user_metric_latency_0.5", "user_metric_latency_0.9", "user_metric_latency_0.99",
                "user_metric_latency_0.999");
        assertThat(metrics).containsEntry("user_metric_latency_sum", 6.0)
                .containsEntry("user_metric_latency_count", 2.0);
        assertThat(metrics.get("user_metric_latency_0.5")).isBetween(2.0, 4.0);
        assertThat(metrics.get("user_metric_latency_0.999")).isEqualTo(4.0);
        assertThat(otherInstance.getMetrics()).containsEntry("user_metric_latency_sum", 10.0)
                .containsEntry("user_metric_latency_count", 1.0);

        // the thread runtime serves the registry through the stats manager's writer, which must not print
        // the 0.x-incompatible _created samples
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        try {
            ComponentStatsManager stats = ComponentStatsManager.getStatsManager(registry,
                    new String[]{"public", "public/default", "fn", "0", "standalone", "public/default/fn"},
                    executor, FunctionDetails.ComponentType.FUNCTION);
            String exposition = stats.getStatsAsString();
            stats.close();
            assertThat(exposition).containsOnlyOnce("# TYPE pulsar_function_user_metric_ summary\n")
                    .contains("pulsar_function_user_metric_{cluster=\"standalone\",fqfn=\"public/default/fn\","
                            + "instance_id=\"0\",metric=\"latency\",name=\"fn\",namespace=\"public/default\","
                            + "tenant=\"public\",quantile=\"0.5\"} ")
                    .contains("pulsar_function_user_metric__count{cluster=\"standalone\",fqfn=\"public/default/fn\","
                            + "instance_id=\"0\",metric=\"latency\",name=\"fn\",namespace=\"public/default\","
                            + "tenant=\"public\"} 2\n")
                    .contains("pulsar_function_user_metric__sum{cluster=\"standalone\",fqfn=\"public/default/fn\","
                            + "instance_id=\"1\",metric=\"latency\",name=\"fn\",namespace=\"public/default\","
                            + "tenant=\"public\"} 10.0\n")
                    .doesNotContain("_created");
        } finally {
            executor.shutdownNow();
        }

        // after a reset the metric is still reported, with zero counts, until it is observed again
        context.resetMetrics();
        metrics = context.getMetrics();
        assertThat(metrics).containsEntry("user_metric_latency_count", 0.0)
                .containsEntry("user_metric_latency_sum", 0.0);
        assertThat(metrics.get("user_metric_latency_0.5")).isNaN();
    }
}
