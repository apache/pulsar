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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.gson.Gson;
import com.google.protobuf.Any;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import lombok.CustomLog;
import lombok.Getter;
import lombok.Setter;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SchemaSerializationException;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.functions.WindowConfig;
import org.apache.pulsar.common.io.ConnectorDefinition;
import org.apache.pulsar.common.nar.NarClassLoader;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.functions.api.Context;
import org.apache.pulsar.functions.api.Function;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.api.SerDe;
import org.apache.pulsar.functions.instance.stats.ComponentStatsManager;
import org.apache.pulsar.functions.instance.stats.FunctionStatsManager;
import org.apache.pulsar.functions.proto.ConsumerSpec;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.FunctionStatus;
import org.apache.pulsar.functions.proto.MetricsData;
import org.apache.pulsar.functions.proto.ProcessingGuarantees;
import org.apache.pulsar.functions.proto.SinkSpec;
import org.apache.pulsar.functions.proto.SourceSpec;
import org.apache.pulsar.functions.secretsprovider.EnvironmentBasedSecretsProvider;
import org.apache.pulsar.functions.source.PulsarRecord;
import org.apache.pulsar.functions.windowing.WindowFunctionExecutor;
import org.apache.pulsar.io.core.Sink;
import org.apache.pulsar.io.core.SinkContext;
import org.apache.pulsar.io.core.Source;
import org.apache.pulsar.io.core.SourceContext;
import org.awaitility.Awaitility;
import org.jspecify.annotations.NonNull;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class JavaInstanceRunnableTest {
    private final List<AutoCloseable> closeables = new ArrayList<>();

    static class IntegerSerDe implements SerDe<Integer> {
        @Override
        public Integer deserialize(byte[] input) {
            return null;
        }

        @Override
        public byte[] serialize(Integer input) {
            return new byte[0];
        }
    }

    private static InstanceConfig createInstanceConfig(FunctionDetails functionDetails) {
        InstanceConfig instanceConfig = new InstanceConfig();
        instanceConfig.setFunctionDetails(functionDetails);
        instanceConfig.setMaxBufferedTuples(1024);
        return instanceConfig;
    }

    private JavaInstanceRunnable createRunnable(String outputSerde) throws Exception {
        FunctionDetails functionDetails = new FunctionDetails();
        if (outputSerde != null) {
            functionDetails.setSink().setSerDeClassName(outputSerde);
        }
        return createRunnable(functionDetails);
    }

    private JavaInstanceRunnable createRunnable(FunctionDetails functionDetails) throws Exception {
        ClientBuilder clientBuilder = mock(ClientBuilder.class);
        when(clientBuilder.build()).thenReturn(null);
        InstanceConfig config = createInstanceConfig(functionDetails);
        JavaInstanceRunnable javaInstanceRunnable = new JavaInstanceRunnable(
                config, clientBuilder, null, null, null, null, null, null, null, null);
        return javaInstanceRunnable;
    }

    private JavaInstanceRunnable createRunnable(SourceSpec sourceSpec,
                                                String functionClassName, SinkSpec sinkSpec)
            throws PulsarClientException {
        ClientBuilder clientBuilder = mock(ClientBuilder.class);
        when(clientBuilder.build()).thenReturn(null);
        FunctionDetails functionDetails = new FunctionDetails()
                .setClassName(functionClassName);
        functionDetails.setSource().copyFrom(sourceSpec);
        functionDetails.setSink().copyFrom(sinkSpec);
        InstanceConfig config = createInstanceConfig(functionDetails);
        config.setClusterName("test-cluster");
        PulsarClient pulsarClient = PulsarClient.builder().serviceUrl("pulsar://test-cluster:6650").build();
        registerCloseable(pulsarClient);
        return new JavaInstanceRunnable(config, clientBuilder,
                pulsarClient, null, null, null, null, null,
                Thread.currentThread().getContextClassLoader(), null);
    }

    private Method makeAccessible(JavaInstanceRunnable javaInstanceRunnable) throws Exception {
        Method method =
                javaInstanceRunnable.getClass().getDeclaredMethod("setupSerDe", Class[].class, ClassLoader.class);
        method.setAccessible(true);
        return method;
    }

    @Getter
    @Setter
    private class ComplexUserDefinedType {
        private String name;
        private Integer age;
    }

    private class ComplexTypeHandler implements Function<String, ComplexUserDefinedType> {
        @Override
        public ComplexUserDefinedType process(String input, Context context) throws Exception {
            return new ComplexUserDefinedType();
        }
    }

    private class ComplexSerDe implements SerDe<ComplexUserDefinedType> {
        @Override
        public ComplexUserDefinedType deserialize(byte[] input) {
            return null;
        }

        @Override
        public byte[] serialize(ComplexUserDefinedType input) {
            return new byte[0];
        }
    }

    private class VoidInputHandler implements Function<Void, String> {
        @Override
        public String process(Void input, Context context) throws Exception {
            return new String("Interesting");
        }
    }

    private class VoidOutputHandler implements Function<String, Void> {
        @Override
        public Void process(String input, Context context) throws Exception {
            return null;
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testFunctionAsyncTime() throws Exception {
        FunctionDetails functionDetails = new FunctionDetails()
                .setAutoAck(true)
                .setProcessingGuarantees(ProcessingGuarantees.MANUAL);
        JavaInstanceRunnable javaInstanceRunnable = createRunnable(functionDetails);
        FunctionStatsManager manager = mock(FunctionStatsManager.class);
        javaInstanceRunnable.setStats(manager);
        JavaExecutionResult javaExecutionResult = new JavaExecutionResult();
        Thread.sleep(500);
        Record<?> record = mock(Record.class);
        javaInstanceRunnable.handleResult(record, javaExecutionResult);
        ArgumentCaptor<Long> timeCaptor = ArgumentCaptor.forClass(Long.class);
        verify(manager).processTimeEnd(timeCaptor.capture());
        Assert.assertEquals(timeCaptor.getValue(), javaExecutionResult.getStartTime());
    }

    @Test
    public void testFilteredResultRetainsPermitUntilEarlierResultCompletes() throws Exception {
        var runnable = getJavaInstanceRunnable(true, ProcessingGuarantees.EFFECTIVELY_ONCE);
        Semaphore pending = new Semaphore(1);
        CompletableFuture<Void> earlier = new CompletableFuture<>();
        CompletableFuture<Void> completion = new CompletableFuture<>();
        var record = PulsarRecord.builder().previousRecord(earlier).completion(completion)
                .ackFunction(() -> completion.complete(null)).build();
        JavaInstanceRunnable.acquirePendingPermit(record, pending);
        runnable.handleResult(record, new JavaExecutionResult());
        Assert.assertEquals(pending.availablePermits(), 0);
        earlier.complete(null);
        Assert.assertTrue(pending.tryAcquire(5, TimeUnit.SECONDS));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testFunctionResultNull() throws Exception {
        JavaExecutionResult javaExecutionResult = new JavaExecutionResult();

        // ProcessingGuarantees == MANUAL, not need ack.
        Record<?> record = mock(Record.class);
        getJavaInstanceRunnable(true, ProcessingGuarantees.MANUAL)
                .handleResult(record, javaExecutionResult);
        verify(record, times(0)).ack();

        // ProcessingGuarantees == ATMOST_ONCE and autoAck == true, not need ack
        clearInvocations(record);
        getJavaInstanceRunnable(true, ProcessingGuarantees.ATMOST_ONCE)
                .handleResult(record, javaExecutionResult);
        verify(record, times(0)).ack();

        // other case, need ack
        clearInvocations(record);
        getJavaInstanceRunnable(true, ProcessingGuarantees.ATLEAST_ONCE)
                .handleResult(record, javaExecutionResult);
        verify(record, times(1)).ack();
        clearInvocations(record);
        getJavaInstanceRunnable(true, ProcessingGuarantees.EFFECTIVELY_ONCE)
                .handleResult(record, javaExecutionResult);
        verify(record, times(1)).ack();
    }

    @SuppressWarnings("deprecation")
    @NonNull
    private JavaInstanceRunnable getJavaInstanceRunnable(boolean autoAck,
               ProcessingGuarantees processingGuarantees) throws Exception {
        FunctionDetails functionDetails = new FunctionDetails()
                .setAutoAck(autoAck)
                .setProcessingGuarantees(processingGuarantees);
        JavaInstanceRunnable javaInstanceRunnable = createRunnable(functionDetails);

        Field stats = JavaInstanceRunnable.class.getDeclaredField("stats");
        stats.setAccessible(true);
        stats.set(javaInstanceRunnable, mock(ComponentStatsManager.class));
        stats.setAccessible(false);
        return javaInstanceRunnable;
    }

    @Test
    public void testStatsManagerNull() throws Exception {
        JavaInstanceRunnable javaInstanceRunnable = createRunnable((String) null);

        Assert.assertEquals(javaInstanceRunnable.getFunctionStatus().toByteArray(),
                new FunctionStatus().toByteArray());

        Assert.assertEquals(javaInstanceRunnable.getMetrics().toByteArray(),
                new MetricsData().toByteArray());
    }

    @Test
    public void testDefaultSchemaTypeInfersProtobufForMessageBaseClass() throws Exception {
        Method method = JavaInstanceRunnable.class.getDeclaredMethod("getDefaultSchemaType", Class.class);
        method.setAccessible(true);
        SchemaType schemaType = (SchemaType) method.invoke(null, Any.class);
        Assert.assertEquals(schemaType, SchemaType.PROTOBUF);
    }

    @Test
    public void testSinkConfigParsingPreservesOriginalType() throws Exception {
        final Map<String, Object> parsedConfig = JavaInstanceRunnable.augmentAndFilterConnectorConfig(
                "{\"ttl\": 9223372036854775807}",
                new InstanceConfig(),
                new EnvironmentBasedSecretsProvider(),
                null,
                FunctionDetails.ComponentType.SINK
        );
        Assert.assertEquals(parsedConfig.get("ttl").getClass(), Long.class);
        Assert.assertEquals(parsedConfig.get("ttl"), Long.MAX_VALUE);
    }

    @Test
    public void testSourceConfigParsingPreservesOriginalType() throws Exception {
        final Map<String, Object> parsedConfig = JavaInstanceRunnable.augmentAndFilterConnectorConfig(
                "{\"ttl\": 9223372036854775807}",
                new InstanceConfig(),
                new EnvironmentBasedSecretsProvider(),
                null,
                FunctionDetails.ComponentType.SOURCE
        );
        Assert.assertEquals(parsedConfig.get("ttl").getClass(), Long.class);
        Assert.assertEquals(parsedConfig.get("ttl"), Long.MAX_VALUE);
    }

    @DataProvider(name = "component")
    public Object[][] component() {
        return new Object[][]{
                // Schema: component type, whether to map in secrets
                { FunctionDetails.ComponentType.SINK },
                { FunctionDetails.ComponentType.SOURCE },
                { FunctionDetails.ComponentType.FUNCTION },
                { FunctionDetails.ComponentType.UNKNOWN },
        };
    }

    @Test(dataProvider = "component")
    public void testEmptyStringInput(FunctionDetails.ComponentType componentType) throws Exception {
        final Map<String, Object> parsedConfig = JavaInstanceRunnable.augmentAndFilterConnectorConfig(
                "",
                new InstanceConfig(),
                new EnvironmentBasedSecretsProvider(),
                null,
                componentType
        );
        Assert.assertEquals(parsedConfig.size(), 0);
    }

    // Environment variables are set in the pom.xml file
    @Test(dataProvider = "component")
    public void testInterpolatingEnvironmentVariables(FunctionDetails.ComponentType componentType) throws Exception {
        final Map<String, Object> parsedConfig = JavaInstanceRunnable.augmentAndFilterConnectorConfig(
                """
                        {
                            "key": {
                                "key1": "${TEST_JAVA_INSTANCE_PARSE_ENV_VAR}",
                                "key2": "${unset-env-var}"
                            },
                            "key3": "${TEST_JAVA_INSTANCE_PARSE_ENV_VAR}"
                        }
                        """,
                new InstanceConfig(),
                new EnvironmentBasedSecretsProvider(),
                null,
                componentType
        );
        if ((componentType == FunctionDetails.ComponentType.SOURCE
                || componentType == FunctionDetails.ComponentType.SINK)) {
            Assert.assertEquals(((Map) parsedConfig.get("key")).get("key1"), "some-configuration");
            Assert.assertEquals(((Map) parsedConfig.get("key")).get("key2"), "${unset-env-var}");
            Assert.assertEquals(parsedConfig.get("key3"), "some-configuration");
        } else {
            Assert.assertEquals(((Map) parsedConfig.get("key")).get("key1"), "${TEST_JAVA_INSTANCE_PARSE_ENV_VAR}");
            Assert.assertEquals(((Map) parsedConfig.get("key")).get("key2"), "${unset-env-var}");
            Assert.assertEquals(parsedConfig.get("key3"), "${TEST_JAVA_INSTANCE_PARSE_ENV_VAR}");
        }
    }

    public static class ConnectorTestConfig1 {
        public String field1;
    }

    @DataProvider(name = "configIgnoreUnknownFields")
    public static Object[][] configIgnoreUnknownFields() {
        return new Object[][]{
                {false, FunctionDetails.ComponentType.SINK},
                {true, FunctionDetails.ComponentType.SINK},
                {false, FunctionDetails.ComponentType.SOURCE},
                {true, FunctionDetails.ComponentType.SOURCE}
        };
    }

    @Test(dataProvider = "configIgnoreUnknownFields")
    public void testSinkConfigIgnoreUnknownFields(boolean ignoreUnknownConfigFields,
                                                  FunctionDetails.ComponentType type) throws Exception {
        NarClassLoader narClassLoader = mock(NarClassLoader.class);
        final ConnectorDefinition connectorDefinition = new ConnectorDefinition();
        if (type == FunctionDetails.ComponentType.SINK) {
            connectorDefinition.setSinkConfigClass(ConnectorTestConfig1.class.getName());
        } else {
            connectorDefinition.setSourceConfigClass(ConnectorTestConfig1.class.getName());
        }
        when(narClassLoader.getServiceDefinition(any())).thenReturn(ObjectMapperFactory
                .getMapper().writer().writeValueAsString(connectorDefinition));
        final InstanceConfig instanceConfig = new InstanceConfig();
        instanceConfig.setIgnoreUnknownConfigFields(ignoreUnknownConfigFields);

        final Map<String, Object> parsedConfig = JavaInstanceRunnable.augmentAndFilterConnectorConfig(
                "{\"field1\": \"value\", \"field2\": \"value2\"}",
                instanceConfig,
                new EnvironmentBasedSecretsProvider(),
                narClassLoader,
                type
        );
        if (ignoreUnknownConfigFields) {
            Assert.assertEquals(parsedConfig.size(), 1);
            Assert.assertEquals(parsedConfig.get("field1"), "value");
        } else {
            Assert.assertEquals(parsedConfig.size(), 2);
            Assert.assertEquals(parsedConfig.get("field1"), "value");
            Assert.assertEquals(parsedConfig.get("field2"), "value2");
        }
    }

    public static class ConnectorTestConfig2 {
        public static int constantField = 1;
        public String field1;
        private long withGetter;
        @JsonIgnore
        private ConnectorTestConfig1 ignore;

        public long getWithGetter() {
            return withGetter;
        }
    }

    @Test
    public void testBeanPropertiesReader() throws Exception {
        final List<String> beanProperties = JavaInstanceRunnable.BeanPropertiesReader
                .getBeanProperties(ConnectorTestConfig2.class);
        Assert.assertEquals(new TreeSet<>(beanProperties), new TreeSet<>(Arrays.asList("field1", "withGetter")));
    }

    public static class TestSourceConnector implements Source<String> {

        private LinkedBlockingQueue<Record<String>> queue;
        private SourceContext context;

        public void pushRecord(Record<String> record) throws Exception {
            queue.put(record);
        }

        @Override
        public void open(Map<String, Object> config, SourceContext sourceContext) throws Exception {
            context = sourceContext;
            queue = new LinkedBlockingQueue<>();
        }

        @Override
        public Record<String> read() throws Exception {
            return queue.take();
        }

        @Override
        public void close() throws Exception {

        }

        public void fatalConnector() {
            context.fatal(new Exception(FailComponentType.FAIL_SOURCE.toString()));
        }
    }

    public static class TestFunction implements Function<String, CompletableFuture<String>> {
        @Override
        public CompletableFuture<String> process(String input, Context context) throws Exception {
            CompletableFuture<String> future = new CompletableFuture<>();
            new Thread(() -> {
                if (FailComponentType.FAIL_FUNC.toString().equals(input)) {
                    context.fatal(new Exception(FailComponentType.FAIL_FUNC.toString()));
                } else {
                    future.complete(input);
                }
            }).start();
            return future;
        }
    }

    public static class TestSinkConnector implements Sink<String> {
        SinkContext context;

        @Override
        public void open(Map<String, Object> config, SinkContext sinkContext) throws Exception {
            this.context = sinkContext;
        }

        @Override
        public void write(Record<String> record) throws Exception {
            new Thread(() -> {
                if (FailComponentType.FAIL_SINK.toString().equals(record.getValue())) {
                    context.fatal(new Exception(FailComponentType.FAIL_SINK.toString()));
                }
            }).start();
        }

        @Override
        public void close() throws Exception {

        }
    }

    private Object getPrivateField(JavaInstanceRunnable javaInstanceRunnable, String fieldName)
            throws NoSuchFieldException, IllegalAccessException {
        Field field = JavaInstanceRunnable.class.getDeclaredField(fieldName);
        field.setAccessible(true);
        return field.get(javaInstanceRunnable);
    }

    public enum FailComponentType {
        FAIL_SOURCE,
        FAIL_FUNC,
        FAIL_SINK
    }

    @DataProvider(name = "failComponentType")
    public Object[][] failType() {
        return new Object[][]{{FailComponentType.FAIL_SOURCE}, {FailComponentType.FAIL_FUNC},
                {FailComponentType.FAIL_SINK}};
    }

    @Test(dataProvider = "failComponentType")
    public void testFatalTheInstance(FailComponentType failComponentType) throws Exception {
        SourceSpec sourceSpec = new SourceSpec()
                .setClassName(TestSourceConnector.class.getName());
        SinkSpec sinkSpec = new SinkSpec()
                .setClassName(TestSinkConnector.class.getName());
        JavaInstanceRunnable javaInstanceRunnable = createRunnable(
                sourceSpec,
                TestFunction.class.getName(),
                sinkSpec
        );

        Thread fnThread = new Thread(javaInstanceRunnable);
        fnThread.start();

        // Wait for the setup to complete
        AtomicReference<TestSourceConnector> source = new AtomicReference<>();
        Awaitility.await()
                .pollInterval(Duration.ofMillis(200))
                .atMost(Duration.ofSeconds(10))
                .ignoreExceptions().untilAsserted(() -> {
                    TestSourceConnector sourceConnector = (TestSourceConnector) getPrivateField(javaInstanceRunnable,
                            "source");
                    Assert.assertNotNull(sourceConnector);
                    source.set(sourceConnector);
                });

        // Fail the connector or function
        if (failComponentType == FailComponentType.FAIL_SOURCE) {
            source.get().fatalConnector();
        } else {
            source.get().pushRecord(failComponentType::toString);
        }

        // Assert that the instance is terminated with the fatal exception
        Awaitility.await()
                .pollInterval(Duration.ofMillis(200))
                .atMost(Duration.ofSeconds(10))
                .ignoreExceptions().untilAsserted(() -> {
                    Assert.assertNotNull(javaInstanceRunnable.getDeathException());
                    Assert.assertEquals(javaInstanceRunnable.getDeathException().getMessage(),
                            failComponentType.toString());

                    // Assert the java instance is closed
                    Assert.assertFalse(fnThread.isAlive());
                    Assert.assertFalse((boolean) getPrivateField(javaInstanceRunnable, "isInitialized"));
                });
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    public void testReadInputLogsAndRethrowsOnValueDecodeFailure() throws Exception {
        SchemaSerializationException decodeError = new SchemaSerializationException("boom");

        // Case 1: full message coordinates present -> the original decode exception is rethrown unchanged.
        Record<?> record = mock(Record.class);
        when(record.getValue()).thenThrow(decodeError);
        when(record.getTopicName()).thenReturn(Optional.of("persistent://t/n/topic-partition-0"));
        when(record.getKey()).thenReturn(Optional.of("eyJpZCI6NjU2MzY0Nn0="));
        Message<?> message = mock(Message.class);
        when(message.getMessageId()).thenReturn(new MessageIdImpl(232155494L, 7641L, 0));
        when(message.getSchemaVersion()).thenReturn(new byte[]{0, 0, 0, 0, 0, 0, 0, 1});
        when(record.getMessage()).thenReturn((Optional) Optional.of(message));

        JavaInstanceRunnable runnable = createRunnable((String) null);
        setPrivateSource(runnable, record);
        InvocationTargetException ite =
                Assert.expectThrows(InvocationTargetException.class, () -> invokeReadInput(runnable));
        Assert.assertSame(ite.getCause(), decodeError);

        // Case 2: missing coordinates (empty message, no topic/key) must not NPE and still rethrows.
        Record<?> record2 = mock(Record.class);
        when(record2.getValue()).thenThrow(decodeError);
        when(record2.getTopicName()).thenReturn(Optional.empty());
        when(record2.getKey()).thenReturn(Optional.empty());
        when(record2.getMessage()).thenReturn(Optional.empty());

        JavaInstanceRunnable runnable2 = createRunnable((String) null);
        setPrivateSource(runnable2, record2);
        InvocationTargetException ite2 =
                Assert.expectThrows(InvocationTargetException.class, () -> invokeReadInput(runnable2));
        Assert.assertSame(ite2.getCause(), decodeError);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void setPrivateSource(JavaInstanceRunnable runnable, Record<?> record) throws Exception {
        Source<?> source = mock(Source.class);
        when(source.read()).thenReturn((Record) record);
        Field field = JavaInstanceRunnable.class.getDeclaredField("source");
        field.setAccessible(true);
        field.set(runnable, source);
        field.setAccessible(false);
    }

    private void invokeReadInput(JavaInstanceRunnable runnable) throws Exception {
        Method method = JavaInstanceRunnable.class.getDeclaredMethod("readInput");
        method.setAccessible(true);
        // readInput()'s finally block resets the context classloader; preserve and restore the
        // test thread's classloader so it is not left null for subsequent tests.
        ClassLoader original = Thread.currentThread().getContextClassLoader();
        try {
            method.invoke(runnable);
        } finally {
            Thread.currentThread().setContextClassLoader(original);
        }
    }

    private static final String WINDOW_INPUT_TOPIC = "persistent://public/default/window-input";

    private static FunctionDetails createWindowFunctionDetails(WindowConfig windowConfig,
                                                                Map<String, String> consumerProperties) {
        FunctionDetails functionDetails = new FunctionDetails()
                .setTenant("public")
                .setNamespace("default")
                .setName("window-function")
                .setClassName(WindowFunctionExecutor.class.getName())
                .setProcessingGuarantees(ProcessingGuarantees.MANUAL)
                .setUserConfig(new Gson().toJson(Map.of(WindowConfig.WINDOW_CONFIG_KEY, windowConfig)));
        ConsumerSpec inputSpec = functionDetails.getSource()
                .putInputSpecs(WINDOW_INPUT_TOPIC)
                .setSchemaType("STRING")
                .setPoolMessages(true);
        consumerProperties.forEach(inputSpec::putConsumerProperties);
        functionDetails.getSource()
                .setTypeClassName(String.class.getName())
                .setSubscriptionName("window-subscription");
        return functionDetails;
    }

    @SuppressWarnings("unchecked")
    private ConsumerBuilder<String> invokeSetupInput(FunctionDetails functionDetails)
            throws Exception {
        ConsumerBuilder<String> consumerBuilder = mock(ConsumerBuilder.class, Answers.RETURNS_SELF);
        Consumer<String> consumer = mock(Consumer.class);
        when(consumerBuilder.subscribeAsync()).thenReturn(CompletableFuture.completedFuture(consumer));
        PulsarClientImpl pulsarClient = mock(PulsarClientImpl.class);
        doReturn(consumerBuilder).when(pulsarClient).newConsumer(any());

        InstanceConfig config = createInstanceConfig(functionDetails);
        config.setClusterName("test-cluster");
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        JavaInstanceRunnable runnable = new JavaInstanceRunnable(config, mock(ClientBuilder.class), pulsarClient,
                null, null, null, null, null, classLoader, classLoader);

        ContextImpl context = mock(ContextImpl.class);
        when(context.getSubscriptionType()).thenReturn(SubscriptionType.Shared);
        Map<String, Object> userConfig = new Gson().fromJson(functionDetails.getUserConfig(), Map.class);
        when(context.getUserConfigValue(WindowConfig.WINDOW_CONFIG_KEY))
                .thenReturn(Optional.of(userConfig.get(WindowConfig.WINDOW_CONFIG_KEY)));

        Method method = JavaInstanceRunnable.class.getDeclaredMethod("setupInput", ContextImpl.class);
        method.setAccessible(true);
        method.invoke(runnable, context);
        return consumerBuilder;
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testPoolingDisabledForOverlappingCountWindow() throws Exception {
        Map<String, String> consumerProperties = new HashMap<>();
        consumerProperties.put("poolMessages", "true");
        consumerProperties.put("ackReceiptEnabled", "true");
        WindowConfig windowConfig = new WindowConfig()
                .setWindowLengthCount(2)
                .setSlidingIntervalCount(1)
                .setProcessingGuarantees(WindowConfig.ProcessingGuarantees.ATLEAST_ONCE);
        FunctionDetails functionDetails = createWindowFunctionDetails(windowConfig, consumerProperties);
        String storedUserConfig = functionDetails.getUserConfig();

        ConsumerBuilder<String> consumerBuilder = invokeSetupInput(functionDetails);

        verify(consumerBuilder, never()).poolMessages(anyBoolean());
        ArgumentCaptor<Map<String, Object>> confCaptor = ArgumentCaptor.forClass(Map.class);
        verify(consumerBuilder).loadConf(confCaptor.capture());
        Assert.assertFalse(confCaptor.getValue().containsKey("poolMessages"));
        Assert.assertEquals(confCaptor.getValue().get("ackReceiptEnabled"), "true");
        Assert.assertTrue(functionDetails.getSource().getInputSpecs(WINDOW_INPUT_TOPIC).isPoolMessages());
        Assert.assertEquals(functionDetails.getUserConfig(), storedUserConfig);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testPoolingKeptForTumblingCountWindow() throws Exception {
        WindowConfig windowConfig = new WindowConfig()
                .setWindowLengthCount(2)
                .setSlidingIntervalCount(2)
                .setProcessingGuarantees(WindowConfig.ProcessingGuarantees.ATLEAST_ONCE);
        FunctionDetails functionDetails = createWindowFunctionDetails(windowConfig, new HashMap<>());
        ConsumerBuilder<String> consumerBuilder = invokeSetupInput(functionDetails);

        verify(consumerBuilder).poolMessages(true);
        verify(consumerBuilder, never()).loadConf(any());
        Assert.assertTrue(functionDetails.getSource().getInputSpecs(WINDOW_INPUT_TOPIC).isPoolMessages());
    }

    @AfterClass
    public void cleanupInstanceCache() {
        InstanceCache.shutdown();
    }

    @AfterMethod(alwaysRun = true)
    public void cleanupCloseables() {
        callCloseables(closeables);
    }

    protected <T extends AutoCloseable> T registerCloseable(T closeable) {
        closeables.add(closeable);
        return closeable;
    }

    private static void callCloseables(List<AutoCloseable> closeables) {
        for (int i = closeables.size() - 1; i >= 0; i--) {
            try {
                closeables.get(i).close();
            } catch (Exception e) {
                log.error().exception(e).log("Failure in calling close method");
            }
        }
    }
}
