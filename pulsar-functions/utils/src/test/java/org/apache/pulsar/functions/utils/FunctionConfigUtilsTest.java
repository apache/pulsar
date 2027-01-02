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
package org.apache.pulsar.functions.utils;

import static org.apache.pulsar.common.functions.FunctionConfig.ProcessingGuarantees.EFFECTIVELY_ONCE;
import static org.apache.pulsar.common.functions.FunctionConfig.Runtime.GO;
import static org.apache.pulsar.common.functions.FunctionConfig.Runtime.PYTHON;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import com.google.common.primitives.Bytes;
import com.google.gson.Gson;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import lombok.CustomLog;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
import org.apache.pulsar.client.api.ProducerCryptoFailureAction;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.impl.schema.JSONSchema;
import org.apache.pulsar.common.functions.BatchingConfig;
import org.apache.pulsar.common.functions.ConsumerConfig;
import org.apache.pulsar.common.functions.CryptoConfig;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.FunctionDefinition;
import org.apache.pulsar.common.functions.MemoryLimit;
import org.apache.pulsar.common.functions.ProducerConfig;
import org.apache.pulsar.common.functions.Resources;
import org.apache.pulsar.common.functions.WindowConfig;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.common.util.Reflections;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.api.WindowContext;
import org.apache.pulsar.functions.api.WindowFunction;
import org.apache.pulsar.functions.api.utils.IdentityFunction;
import org.apache.pulsar.functions.proto.BatchingSpec;
import org.apache.pulsar.functions.proto.CryptoSpec;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.ProcessingGuarantees;
import org.apache.pulsar.functions.proto.ProducerSpec;
import org.apache.pulsar.functions.proto.RetryDetails;
import org.apache.pulsar.functions.proto.SinkSpec;
import org.apache.pulsar.functions.proto.SourceSpec;
import org.apache.pulsar.functions.proto.SubscriptionType;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit test of {@link Reflections}.
 */
@CustomLog
public class FunctionConfigUtilsTest {
    public static class WordCountWindowFunction implements WindowFunction<String, Void> {
        @Override
        public Void process(Collection<Record<String>> inputs, WindowContext context) throws Exception {
            for (Record<String> input : inputs) {
                Arrays.asList(input.getValue().split("\\.")).forEach(word -> context.incrCounter(word, 1));
            }
            return null;
        }
    }


    @SuppressWarnings("deprecation")
    @Test
    public void testAutoAckConvertFailed() {

        FunctionConfig functionConfig = new FunctionConfig();
        functionConfig.setAutoAck(false);
        functionConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.ATMOST_ONCE);

        assertThrows(IllegalArgumentException.class, () -> {
            FunctionConfigUtils.convert(functionConfig);
        });
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testConvertBackFidelity() {
        FunctionConfig functionConfig = new FunctionConfig();
        functionConfig.setTenant("test-tenant");
        functionConfig.setNamespace("test-namespace");
        functionConfig.setName("test-function");
        functionConfig.setParallelism(1);
        functionConfig.setClassName(IdentityFunction.class.getName());
        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder()
                .isRegexPattern(true)
                .serdeClassName("test-serde")
                .poolMessages(true).build());
        functionConfig.setInputSpecs(inputSpecs);
        functionConfig.setOutput("test-output");
        functionConfig.setOutputSerdeClassName("test-serde");
        functionConfig.setRuntime(FunctionConfig.Runtime.JAVA);
        functionConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.ATLEAST_ONCE);
        functionConfig.setRetainOrdering(false);
        functionConfig.setRetainKeyOrdering(false);
        functionConfig.setForwardSourceMessageProperty(true);
        functionConfig.setUserConfig(new HashMap<>());
        functionConfig.setAutoAck(true);
        functionConfig.setTimeoutMs(2000L);
        functionConfig.setRuntimeFlags("-DKerberos");
        ProducerConfig producerConfig = new ProducerConfig();
        producerConfig.setMaxPendingMessages(100);
        producerConfig.setMaxPendingMessagesAcrossPartitions(1000);
        producerConfig.setUseThreadLocalProducers(true);
        producerConfig.setBatchBuilder("DEFAULT");
        producerConfig.setCompressionType(CompressionType.ZLIB);
        functionConfig.setProducerConfig(producerConfig);
        FunctionDetails functionDetails = FunctionConfigUtils.convert(functionConfig);
        FunctionConfig convertedConfig = FunctionConfigUtils.convertFromDetails(functionDetails);

        // add default resources
        functionConfig.setResources(Resources.getDefaultResources());
        // set default cleanupSubscription config
        functionConfig.setCleanupSubscription(true);
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(convertedConfig)
        );
    }

    @Test
    public void testConvertTopicsPatternWithInputSpec() {
        String pattern = "persistent://public/default/in-.*";
        FunctionConfig config = FunctionConfig.builder().name("test-function").runtime(FunctionConfig.Runtime.JAVA)
                .className(IdentityFunction.class.getName()).topicsPattern(pattern)
                .inputSpecs(Map.of(pattern, ConsumerConfig.builder().receiverQueueSize(10).build())).build();
        FunctionConfigUtils.inferMissingArguments(config, false);
        var details = FunctionConfigUtils.validateJavaFunction(config,
                new LoadedFunctionPackage(getClass().getClassLoader(), FunctionDefinition.class));
        FunctionConfig stored = FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(config, details));

        config.setParallelism(2);
        assertThat(FunctionConfigUtils.validateUpdate(stored, config).getParallelism()).isEqualTo(2);
        assertThat(stored.getInputSpecs().get(pattern).isRegexPattern()).isTrue();
        assertThat(stored.getInputSpecs().get(pattern).getReceiverQueueSize()).isEqualTo(10);
    }

    @Test
    public void testUpdateTopicsPatternWithCustomSerdeAndInputSpec() {
        String pattern = "persistent://public/default/in-.*";
        String serde = "org.apache.pulsar.functions.api.utils.DefaultSerDe";
        FunctionConfig config = FunctionConfig.builder().name("test-function").runtime(FunctionConfig.Runtime.JAVA)
                .className(IdentityFunction.class.getName()).topicsPattern(pattern)
                .inputSpecs(Map.of(pattern, ConsumerConfig.builder().receiverQueueSize(10).build()))
                .customSerdeInputs(Map.of(pattern, serde)).build();
        FunctionConfigUtils.inferMissingArguments(config, false);
        var details = FunctionConfigUtils.validateJavaFunction(config,
                new LoadedFunctionPackage(getClass().getClassLoader(), FunctionDefinition.class));
        FunctionConfig stored = FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(config, details));
        config.setParallelism(2);
        assertThat(FunctionConfigUtils.validateUpdate(stored, config).getInputSpecs().get(pattern).isRegexPattern())
                .isTrue();
        assertThat(stored.getInputSpecs().get(pattern).getSerdeClassName()).isEqualTo(serde);
        config.setInputSpecs(null);
        var withoutSpecs = FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(config, details));
        assertThat(withoutSpecs.getInputSpecs().get(pattern).isRegexPattern()).isTrue();
        assertThat(FunctionConfigUtils.validateUpdate(stored, config).getInputSpecs().get(pattern).isRegexPattern())
                .isTrue();
    }

    @Test
    public void testUpdateTopicsPatternWithCustomSchemaAndInputSpec() {
        String pattern = "persistent://public/default/in-.*";
        FunctionConfig config = FunctionConfig.builder().name("test-function").runtime(FunctionConfig.Runtime.JAVA)
                .className(IdentityFunction.class.getName()).topicsPattern(pattern)
                .inputSpecs(Map.of(pattern, ConsumerConfig.builder().receiverQueueSize(10).build()))
                .customSchemaInputs(Map.of(pattern, "{\"schemaType\":\"STRING\"}")).build();
        FunctionConfigUtils.inferMissingArguments(config, false);
        var details = FunctionConfigUtils.validateJavaFunction(config,
                new LoadedFunctionPackage(getClass().getClassLoader(), FunctionDefinition.class));
        FunctionConfig stored = FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(config, details));
        config.setParallelism(2);
        assertThat(FunctionConfigUtils.validateUpdate(stored, config).getInputSpecs().get(pattern).isRegexPattern())
                .isTrue();
        assertThat(stored.getInputSpecs().get(pattern).getSchemaType()).isEqualTo("STRING");
        config.setInputSpecs(null);
        var withoutSpecs = FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(config, details));
        assertThat(withoutSpecs.getInputSpecs().get(pattern).isRegexPattern()).isTrue();
        assertThat(FunctionConfigUtils.validateUpdate(stored, config).getInputSpecs().get(pattern).isRegexPattern())
                .isTrue();
    }

    @DataProvider(name = "pulsarClientMemoryLimit")
    public Object[][] pulsarClientMemoryLimit() {
        return new Object[][] {
                {new MemoryLimit().setLimitInBytes(1024L)},
                {new MemoryLimit().setPercentOfMaxDirectMemory(25.0)},
                {new MemoryLimit().setLimitInBytes(1024L).setPercentOfMaxDirectMemory(25.0)},
        };
    }

    @Test(dataProvider = "pulsarClientMemoryLimit")
    public void testConvertPulsarClientMemoryLimit(MemoryLimit memoryLimit) {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setPulsarClientMemoryLimit(memoryLimit);

        FunctionDetails functionDetails = FunctionConfigUtils.convert(functionConfig);
        assertEquals(FunctionConfigUtils.convertFromDetails(functionDetails).getPulsarClientMemoryLimit(),
                memoryLimit);
    }

    @Test
    public void testConvertWithoutPulsarClientMemoryLimit() {
        FunctionDetails functionDetails = FunctionConfigUtils.convert(createFunctionConfig());
        assertFalse(functionDetails.hasPulsarClientMemoryLimit());
        assertNull(FunctionConfigUtils.convertFromDetails(functionDetails).getPulsarClientMemoryLimit());
    }

    @DataProvider(name = "invalidPulsarClientMemoryLimit")
    public Object[][] invalidPulsarClientMemoryLimit() {
        return new Object[][] {
                {new MemoryLimit().setLimitInBytes(0L)},
                {new MemoryLimit().setLimitInBytes(-1L)},
                {new MemoryLimit().setPercentOfMaxDirectMemory(0.0)},
                {new MemoryLimit().setPercentOfMaxDirectMemory(100.1)},
        };
    }

    @Test(dataProvider = "invalidPulsarClientMemoryLimit", expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Pulsar client memory limit .*")
    public void testValidateInvalidPulsarClientMemoryLimit(MemoryLimit memoryLimit) {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setPulsarClientMemoryLimit(memoryLimit);
        FunctionConfigUtils.doCommonChecks(functionConfig);
    }

    @Test
    public void testMergePulsarClientMemoryLimit() {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setPulsarClientMemoryLimit(new MemoryLimit().setLimitInBytes(1024L));

        // an update without a limit keeps the existing one
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, createFunctionConfig());
        assertEquals(mergedConfig.getPulsarClientMemoryLimit(), new MemoryLimit().setLimitInBytes(1024L));

        FunctionConfig newFunctionConfig = createFunctionConfig();
        newFunctionConfig.setPulsarClientMemoryLimit(new MemoryLimit().setPercentOfMaxDirectMemory(25.0));
        mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(mergedConfig.getPulsarClientMemoryLimit(), new MemoryLimit().setPercentOfMaxDirectMemory(25.0));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testConvertWindow() {
        FunctionConfig functionConfig = new FunctionConfig();
        functionConfig.setTenant("test-tenant");
        functionConfig.setNamespace("test-namespace");
        functionConfig.setName("test-function");
        functionConfig.setParallelism(1);
        functionConfig.setClassName(WordCountWindowFunction.class.getName());
        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder().isRegexPattern(true)
                .serdeClassName("test-serde").build());
        functionConfig.setInputSpecs(inputSpecs);
        functionConfig.setOutput("test-output");
        functionConfig.setOutputSerdeClassName("test-serde");
        functionConfig.setRuntime(FunctionConfig.Runtime.JAVA);
        functionConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.ATLEAST_ONCE);
        functionConfig.setRetainOrdering(false);
        functionConfig.setRetainKeyOrdering(false);
        functionConfig.setForwardSourceMessageProperty(true);
        functionConfig.setUserConfig(new HashMap<>());
        functionConfig.setAutoAck(true);
        functionConfig.setTimeoutMs(2000L);
        functionConfig.setWindowConfig(new WindowConfig().setWindowLengthCount(10));
        ProducerConfig producerConfig = new ProducerConfig();
        producerConfig.setMaxPendingMessages(100);
        producerConfig.setMaxPendingMessagesAcrossPartitions(1000);
        producerConfig.setUseThreadLocalProducers(true);
        producerConfig.setBatchBuilder("KEY_BASED");
        producerConfig.setCompressionType(CompressionType.SNAPPY);
        functionConfig.setProducerConfig(producerConfig);
        FunctionDetails functionDetails = FunctionConfigUtils.convert(functionConfig);
        FunctionConfig convertedConfig = FunctionConfigUtils.convertFromDetails(functionDetails);

        // WindowsFunction guarantees convert to FunctionGuarantees.
        assertEquals(convertedConfig.getWindowConfig().getProcessingGuarantees(),
                WindowConfig.ProcessingGuarantees.valueOf(functionConfig.getProcessingGuarantees().name()));

        // add default resources
        functionConfig.setResources(Resources.getDefaultResources());
        // set default cleanupSubscription config
        functionConfig.setCleanupSubscription(true);
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(convertedConfig)
        );
    }

    @Test
    public void testConvertBatchBuilder() {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setBatchBuilder("KEY_BASED");

        FunctionDetails functionDetails = FunctionConfigUtils.convert(functionConfig);
        assertEquals(functionDetails.getSink().getProducerSpec().getBatchBuilder(), "KEY_BASED");

        FunctionConfig convertedConfig = FunctionConfigUtils.convertFromDetails(functionDetails);
        assertEquals(convertedConfig.getProducerConfig().getBatchBuilder(), "KEY_BASED");
    }

    @Test
    public void testConvertSkipToLatest() {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setSkipToLatest(true);

        FunctionDetails functionDetails = FunctionConfigUtils.convert(functionConfig);
        assertThat(functionDetails.getSource().isSkipToLatest()).isTrue();
        assertThat(FunctionConfigUtils.convertFromDetails(functionDetails).getSkipToLatest()).isTrue();
    }

    @Test
    public void testMergeEqual() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createFunctionConfig();
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Function Names differ")
    public void testMergeDifferentName() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("name", "Different");
        FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "Tenants differ")
    public void testMergeDifferentTenant() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("tenant", "Different");
        FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "Namespaces differ")
    public void testMergeDifferentNamespace() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("namespace", "Different");
        FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test
    public void testMergeDifferentClassName() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("className", "Different");
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getClassName(),
                "Different"
        );
        mergedConfig.setClassName(functionConfig.getClassName());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Input Topics cannot be altered")
    public void testMergeDifferentInputs() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("topicsPattern", "Different");
        FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "isRegexPattern for input topic test-input cannot be altered")
    public void testMergeDifferentInputSpecWithRegexChange() {
        FunctionConfig functionConfig = createFunctionConfig();
        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder().isRegexPattern(false)
                .serdeClassName("my-serde").build());
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("inputSpecs", inputSpecs);
        FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "isRegexPattern for input topic test-input cannot be altered")
    public void testMergeRejectsChangingTopicToPatternWithMatchingInputSpec() {
        FunctionConfig existing = createFunctionConfig();
        existing.getInputSpecs().get("test-input").setRegexPattern(false);
        FunctionConfig update = createFunctionConfig();
        update.setTopicsPattern("test-input");
        update.setInputSpecs(Map.of("test-input", ConsumerConfig.builder().receiverQueueSize(20).build()));

        FunctionConfigUtils.validateUpdate(existing, update);
    }

    @Test
    public void testMergeDifferentInputSpec() {
        FunctionConfig existingConfig = createFunctionConfig();
        ConsumerConfig previous = existingConfig.getInputSpecs().get("test-input");
        previous.setReceiverQueueSize(10);
        previous.setConsumerProperties(Map.of("a", "1"));
        FunctionConfig newConfig = createFunctionConfig();
        newConfig.getInputSpecs().get("test-input").setReceiverQueueSize(20);
        newConfig.getInputSpecs().get("test-input").setConsumerProperties(Map.of("b", "2"));

        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(existingConfig, newConfig);

        assertThat(existingConfig.getInputSpecs().get("test-input").getReceiverQueueSize()).isEqualTo(10);
        assertThat(previous.getConsumerProperties()).containsOnlyKeys("a");
        ConsumerConfig merged = mergedConfig.getInputSpecs().get("test-input");
        assertThat(merged.getReceiverQueueSize()).isEqualTo(20);
        assertThat(merged.getConsumerProperties()).containsExactlyInAnyOrderEntriesOf(Map.of("a", "1", "b", "2"));
        assertThat(mergedConfig).isNotEqualTo(existingConfig);
    }

    @Test
    public void testMergeUnchangedInputSpecWithUnmodifiableMap() {
        FunctionConfig existingConfig = createFunctionConfig();
        existingConfig.getInputSpecs().get("test-input").setReceiverQueueSize(10);
        existingConfig.getInputSpecs().get("test-input").setPoolMessages(true);
        existingConfig.setInputSpecs(Map.copyOf(existingConfig.getInputSpecs()));
        FunctionConfig update = createFunctionConfig();
        update.setInputSpecs(Map.of("test-input", ConsumerConfig.builder()
                .isRegexPattern(true).receiverQueueSize(10).build()));

        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(existingConfig, update);

        assertThat(mergedConfig).isEqualTo(existingConfig);
    }

    @DataProvider
    public Object[][] customSchemaInputs() {
        ConsumerConfig string = ConsumerConfig.builder().schemaType("STRING").receiverQueueSize(5).build();
        return new Object[][] {
                {"{\"schemaType\":\"AVRO\",\"schemaProperties\":{\"a\":\"1\"},\"consumerProperties\":{\"b\":\"2\"}}",
                        ConsumerConfig.builder().schemaType("AVRO").schemaProperties(Map.of("a", "1"))
                                .consumerProperties(Map.of("b", "2")).receiverQueueSize(5).build()},
                // registration ignores the other consumer settings
                {" {\"schemaType\":\"STRING\",\"serdeClassName\":\"test-serde\",\"receiverQueueSize\":10}", string},
                {"\"STRING\"", string},
                // registration accepts an empty schema type, an update then keeps the existing one
                {"{\"schemaType\":\"\"}", ConsumerConfig.builder().schemaType("JSON").receiverQueueSize(5).build()},
                {"STRING", string},
                {"org.example.TestSchema",
                        ConsumerConfig.builder().schemaType("org.example.TestSchema").receiverQueueSize(5).build()},
        };
    }

    @Test(dataProvider = "customSchemaInputs")
    public void testMergeCustomSchemaInputs(String customSchemaInput, ConsumerConfig expected) {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.getInputSpecs().put("test-input",
                ConsumerConfig.builder().schemaType("JSON").receiverQueueSize(5).build());
        FunctionConfig newFunctionConfig = createFunctionConfig();
        newFunctionConfig.setInputSpecs(null);
        newFunctionConfig.setCustomSchemaInputs(Map.of("test-input", customSchemaInput));

        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);

        assertThat(mergedConfig.getInputSpecs()).containsExactlyEntriesOf(Map.of("test-input", expected));
    }

    @DataProvider
    public Object[][] malformedCustomSchemaInputs() {
        return new Object[][] {
                {"{\"schemaType\":\"STRING\""},
                {"{}"},
                {"{\"schemaType\":null}"},
                {"{\"serdeClassName\":\"test-serde\"}"},
        };
    }

    @Test(dataProvider = "malformedCustomSchemaInputs", expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Topic test-input has an incorrect schema Info.*")
    public void testMergeRejectsMalformedCustomSchemaInput(String customSchemaInput) {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createFunctionConfig();
        newFunctionConfig.setCustomSchemaInputs(Map.of("test-input", customSchemaInput));

        FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test
    public void testMergeDifferentLogTopic() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("logTopic", "Different");
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getLogTopic(),
                "Different"
        );
        mergedConfig.setLogTopic(functionConfig.getLogTopic());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeCleanupSubscription() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("cleanupSubscription", true);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertTrue(mergedConfig.getCleanupSubscription());

        newFunctionConfig = createUpdatedFunctionConfig("cleanupSubscription", false);
        mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertFalse(mergedConfig.getCleanupSubscription());

        newFunctionConfig = createUpdatedFunctionConfig("cleanupSubscription", true);
        mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertTrue(mergedConfig.getCleanupSubscription());
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Processing Guarantees cannot be altered")
    public void testMergeDifferentProcessingGuarantees() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("processingGuarantees", EFFECTIVELY_ONCE);
        FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Retain Ordering cannot be altered")
    public void testMergeDifferentRetainOrdering() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("retainOrdering", true);
        FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Retain Key Ordering cannot be altered")
    public void testMergeDifferentRetainKeyOrdering() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("retainKeyOrdering", true);
        FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test
    public void testMergeDifferentUserConfig() {
        FunctionConfig functionConfig = createFunctionConfig();
        Map<String, String> myConfig = new HashMap<>();
        myConfig.put("MyKey", "MyValue");
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("userConfig", myConfig);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getUserConfig(),
                myConfig
        );
        mergedConfig.setUserConfig(functionConfig.getUserConfig());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentSecrets() {
        FunctionConfig functionConfig = createFunctionConfig();
        Map<String, String> mySecrets = new HashMap<>();
        mySecrets.put("MyKey", "MyValue");
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("secrets", mySecrets);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getSecrets(),
                mySecrets
        );
        mergedConfig.setSecrets(functionConfig.getSecrets());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Runtime cannot be altered")
    public void testMergeDifferentRuntime() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("runtime", PYTHON);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "AutoAck cannot be altered")
    public void testMergeDifferentAutoAck() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("autoAck", false);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testMergeAutoAckForWindowFunction() {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setClassName(WordCountWindowFunction.class.getName());
        functionConfig.setWindowConfig(new WindowConfig().setWindowLengthCount(10));
        functionConfig.setAutoAck(true);
        // the worker infers the missing arguments before it stores the function
        FunctionConfigUtils.inferMissingArguments(functionConfig, false);
        FunctionConfig existingConfig =
                FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(functionConfig));

        // the registered value, the stored value, and an update that omits the field
        for (Boolean testcase : Arrays.asList(true, false, null)) {
            FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("autoAck", testcase);
            newFunctionConfig.setClassName(WordCountWindowFunction.class.getName());
            newFunctionConfig.setWindowConfig(new WindowConfig().setWindowLengthCount(10));
            newFunctionConfig.setParallelism(2);
            FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(existingConfig, newFunctionConfig);
            assertEquals(mergedConfig.getParallelism(), Integer.valueOf(2));
            // the value must not show up as a change
            assertEquals(mergedConfig.getAutoAck(), existingConfig.getAutoAck());
            FunctionConfigUtils.inferMissingArguments(mergedConfig, false);
            assertFalse(FunctionConfigUtils.convert(mergedConfig).isAutoAck());
        }
    }

    @Test
    public void testMergeDifferentMaxMessageRetries() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("maxMessageRetries", 10);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getMaxMessageRetries(),
                Integer.valueOf(10)
        );
        mergedConfig.setMaxMessageRetries(functionConfig.getMaxMessageRetries());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentDeadLetterTopic() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("deadLetterTopic", "Different");
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getDeadLetterTopic(),
                "Different"
        );
        mergedConfig.setDeadLetterTopic(functionConfig.getDeadLetterTopic());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Subscription Name cannot be altered")
    public void testMergeDifferentSubname() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("subName", "Different");
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test
    public void testMergeDifferentParallelism() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("parallelism", 101);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getParallelism(),
                Integer.valueOf(101)
        );
        mergedConfig.setParallelism(functionConfig.getParallelism());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentResources() {
        FunctionConfig functionConfig = createFunctionConfig();
        Resources resources = new Resources();
        resources.setCpu(0.3);
        resources.setRam(1232L);
        resources.setDisk(123456L);
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("resources", resources);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getResources(),
                resources
        );
        mergedConfig.setResources(functionConfig.getResources());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergePartialResourcesKeepsOmittedValues() throws Exception {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setResources(new Resources(1.0, 2048L, 4096L));
        FunctionConfig newFunctionConfig = ObjectMapperFactory.getMapper().reader().readValue(
                "{\"tenant\":\"test-tenant\",\"namespace\":\"test-namespace\",\"name\":\"test-function\","
                        + "\"resources\":{\"cpu\":2}}", FunctionConfig.class);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(mergedConfig.getResources(), new Resources(2.0, 2048L, 4096L));
    }

    @Test
    public void testMergeDifferentWindowConfig() {
        FunctionConfig functionConfig = createFunctionConfig();
        WindowConfig windowConfig = new WindowConfig();
        windowConfig.setSlidingIntervalCount(123);
        windowConfig.setSlidingIntervalDurationMs(123L);
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("windowConfig", windowConfig);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getWindowConfig(),
                windowConfig
        );
        mergedConfig.setWindowConfig(functionConfig.getWindowConfig());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    private static WindowConfig createSlidingCountWindowConfig() {
        return new WindowConfig()
                .setWindowLengthCount(10)
                .setSlidingIntervalCount(5)
                .setLateDataTopic("late")
                .setMaxLagMs(1234L)
                .setWatermarkEmitIntervalMs(777L)
                .setTimestampExtractorClassName("x.Extractor");
    }

    private static WindowConfig createCountWindowConfig(Integer length, Integer slidingInterval) {
        return new WindowConfig().setWindowLengthCount(length).setSlidingIntervalCount(slidingInterval);
    }

    private static WindowConfig createDurationWindowConfig(Long length, Long slidingInterval) {
        return new WindowConfig().setWindowLengthDurationMs(length).setSlidingIntervalDurationMs(slidingInterval);
    }

    // registered window config, update, expected window config
    @DataProvider
    public Object[][] windowConfigUpdates() {
        return new Object[][] {
                // settings that are not in the update are kept
                {createSlidingCountWindowConfig(), new WindowConfig().setWindowLengthCount(20),
                        createSlidingCountWindowConfig().setWindowLengthCount(20)},
                {createSlidingCountWindowConfig(), new WindowConfig().setSlidingIntervalCount(2),
                        createSlidingCountWindowConfig().setSlidingIntervalCount(2)},
                {createSlidingCountWindowConfig(), new WindowConfig().setLateDataTopic("new-late"),
                        createSlidingCountWindowConfig().setLateDataTopic("new-late")},
                {createSlidingCountWindowConfig(), new WindowConfig().setMaxLagMs(0L),
                        createSlidingCountWindowConfig().setMaxLagMs(0L)},
                {createSlidingCountWindowConfig(), new WindowConfig().setWatermarkEmitIntervalMs(1L),
                        createSlidingCountWindowConfig().setWatermarkEmitIntervalMs(1L)},
                {createSlidingCountWindowConfig(), new WindowConfig().setTimestampExtractorClassName("y.Extractor"),
                        createSlidingCountWindowConfig().setTimestampExtractorClassName("y.Extractor")},
                {createDurationWindowConfig(1000L, 500L), createDurationWindowConfig(2000L, null),
                        createDurationWindowConfig(2000L, 500L)},
                {createDurationWindowConfig(1000L, 500L), createDurationWindowConfig(null, 200L),
                        createDurationWindowConfig(1000L, 200L)},
                // a new sliding interval replaces the one of the other type
                {createDurationWindowConfig(1000L, null).setSlidingIntervalCount(5),
                        createDurationWindowConfig(null, 200L), createDurationWindowConfig(1000L, 200L)},
                // a sliding interval larger than the length is kept when it was already larger, or not in use
                {createCountWindowConfig(3, 5), createCountWindowConfig(4, null), createCountWindowConfig(4, 5)},
                {createDurationWindowConfig(1000L, 500L).setSlidingIntervalCount(5),
                        createDurationWindowConfig(300L, null),
                        createDurationWindowConfig(300L, 500L).setSlidingIntervalCount(5)},
                // and it can be set explicitly
                {createCountWindowConfig(10, 5), createCountWindowConfig(3, 5), createCountWindowConfig(3, 5)},
                // a tumbling window stays a tumbling window
                {createCountWindowConfig(10, null), createCountWindowConfig(20, null),
                        createCountWindowConfig(20, 20)},
                {createDurationWindowConfig(1000L, null), createDurationWindowConfig(2000L, null),
                        createDurationWindowConfig(2000L, 2000L)},
                {createCountWindowConfig(10, null), createCountWindowConfig(20, 5), createCountWindowConfig(20, 5)},
                // the other window type drops the old length and sliding interval
                {createSlidingCountWindowConfig(), createDurationWindowConfig(1000L, null),
                        createSlidingCountWindowConfig().setWindowLengthCount(null).setSlidingIntervalCount(null)
                                .setWindowLengthDurationMs(1000L).setSlidingIntervalDurationMs(1000L)},
                {createDurationWindowConfig(1000L, 500L), createCountWindowConfig(10, 5),
                        createCountWindowConfig(10, 5)}
        };
    }

    @Test(dataProvider = "windowConfigUpdates")
    public void testMergeWindowConfig(WindowConfig registered, WindowConfig update, WindowConfig expected) {
        FunctionConfig existingConfig = registerWindowFunction(registered);
        FunctionConfig mergedConfig =
                FunctionConfigUtils.validateUpdate(existingConfig, createWindowConfigUpdate(update));
        assertThat(mergedConfig).isNotEqualTo(existingConfig);

        FunctionConfigUtils.inferMissingArguments(mergedConfig, false);
        assertThat(mergedConfig.getWindowConfig()).usingRecursiveComparison()
                .ignoringFields("actualWindowFunctionClassName", "processingGuarantees").isEqualTo(expected);
        WindowConfigUtils.validate(mergedConfig.getWindowConfig());
    }

    @Test
    public void testMergeUnchangedWindowConfig() {
        // the worker rejects an update when the merged config equals the existing one
        FunctionConfig existingConfig = registerWindowFunction(createSlidingCountWindowConfig());
        assertThat(FunctionConfigUtils.validateUpdate(existingConfig,
                createWindowConfigUpdate(createSlidingCountWindowConfig()))).isEqualTo(existingConfig);

        FunctionConfig existingTumblingConfig = registerWindowFunction(createCountWindowConfig(10, null));
        assertThat(FunctionConfigUtils.validateUpdate(existingTumblingConfig,
                createWindowConfigUpdate(createCountWindowConfig(10, null)))).isEqualTo(existingTumblingConfig);
    }

    @Test
    public void testMergeWindowConfigWithBothLengths() {
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(
                registerWindowFunction(createSlidingCountWindowConfig()),
                createWindowConfigUpdate(createCountWindowConfig(20, null).setWindowLengthDurationMs(1000L)));
        assertThatThrownBy(() -> WindowConfigUtils.validate(mergedConfig.getWindowConfig()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Window length for time and count are set");
    }

    // registered window config, update
    @DataProvider
    public Object[][] windowLengthsBelowSlidingInterval() {
        return new Object[][] {
                {createCountWindowConfig(10, 5), createCountWindowConfig(3, null)},
                {createDurationWindowConfig(1000L, 500L), createDurationWindowConfig(300L, null)}
        };
    }

    @Test(dataProvider = "windowLengthsBelowSlidingInterval")
    public void testMergeWindowLengthBelowSlidingInterval(WindowConfig registered, WindowConfig update) {
        FunctionConfig existingConfig = registerWindowFunction(registered);
        assertThatThrownBy(() -> FunctionConfigUtils.validateUpdate(existingConfig, createWindowConfigUpdate(update)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Please set the sliding interval too");
    }

    @Test
    public void testMergeSlidingIntervalDurationIntoCountWindow() {
        FunctionConfig existingConfig = registerWindowFunction(createCountWindowConfig(10, 5));
        assertThatThrownBy(() -> FunctionConfigUtils.validateUpdate(existingConfig,
                createWindowConfigUpdate(createDurationWindowConfig(null, 1000L))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Please set the sliding interval count");
    }

    /**
     * Returns the config that the worker rebuilds from the details it stores when the function is registered.
     */
    private FunctionConfig registerWindowFunction(WindowConfig windowConfig) {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setClassName(WordCountWindowFunction.class.getName());
        functionConfig.setWindowConfig(windowConfig);
        FunctionConfigUtils.inferMissingArguments(functionConfig, false);
        return FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(functionConfig));
    }

    private FunctionConfig createWindowConfigUpdate(WindowConfig windowConfig) {
        FunctionConfig functionConfig = new FunctionConfig();
        functionConfig.setTenant("test-tenant");
        functionConfig.setNamespace("test-namespace");
        functionConfig.setName("test-function");
        functionConfig.setWindowConfig(windowConfig);
        return functionConfig;
    }

    @Test
    public void testMergeDifferentProducerConfig() {
        FunctionConfig functionConfig = createFunctionConfig();

        ProducerConfig producerConfig = new ProducerConfig();
        producerConfig.setMaxPendingMessages(100);
        producerConfig.setMaxPendingMessagesAcrossPartitions(1000);
        producerConfig.setUseThreadLocalProducers(true);
        producerConfig.setBatchBuilder("DEFAULT");
        producerConfig.setCompressionType(CompressionType.ZLIB);
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("producerConfig", producerConfig);

        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getProducerConfig(),
                producerConfig
        );
        mergedConfig.setProducerConfig(functionConfig.getProducerConfig());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentTimeout() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("timeoutMs", 102L);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getTimeoutMs(),
                Long.valueOf(102L)
        );
        mergedConfig.setTimeoutMs(functionConfig.getTimeoutMs());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeRuntimeFlags() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("runtimeFlags", "-Dfoo=bar2");
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getRuntimeFlags(), "-Dfoo=bar2"
        );
        mergedConfig.setRuntimeFlags(functionConfig.getRuntimeFlags());
        assertEquals(
                new Gson().toJson(functionConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testPythonFunctionAcceptsMessageRetriesAndDeadLetterTopic() {
        FunctionConfig functionConfig = createPythonFunctionConfig();
        functionConfig.setMaxMessageRetries(3);
        functionConfig.setDeadLetterTopic("test-dlq");
        FunctionConfigUtils.validateNonJavaFunction(functionConfig);
    }

    @Test
    public void testPythonFunctionAcceptsMessageRetriesWithoutADeadLetterTopic() {
        // The client defaults the topic to "<topic>-<subscription>-DLQ" when it is left empty.
        FunctionConfig functionConfig = createPythonFunctionConfig();
        functionConfig.setMaxMessageRetries(1);
        FunctionConfigUtils.validateNonJavaFunction(functionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "maxMessageRetries must be at least 1 in python.*")
    public void testPythonFunctionRejectsZeroMessageRetries() {
        // Zero asks for no redelivery before the dead letter topic, which the Python client cannot
        // express, so the dead letter topic would never receive anything.
        FunctionConfig functionConfig = createPythonFunctionConfig();
        functionConfig.setMaxMessageRetries(0);
        functionConfig.setDeadLetterTopic("test-dlq");
        FunctionConfigUtils.validateNonJavaFunction(functionConfig);
    }

    @Test
    public void testPythonFunctionTreatsNegativeMessageRetriesAsUnset() {
        // doPythonChecks refuses exactly 0; a negative count means "unset", as it does on the Java path,
        // and convert() emits retryDetails only for a count >= 0. Pinned so tightening that guard to <= 0
        // cannot pass silently.
        FunctionConfig functionConfig = createPythonFunctionConfig();
        functionConfig.setMaxMessageRetries(-1);

        FunctionConfigUtils.validateNonJavaFunction(functionConfig);

        assertFalse(FunctionConfigUtils.convert(functionConfig).hasRetryDetails());
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Dead Letter Topic specified, however max retries is set to infinity")
    public void testPythonFunctionRejectsDeadLetterTopicWithoutMessageRetries() {
        // doCommonChecks refuses a dead letter topic nothing can route to: with maxMessageRetries unset the
        // redelivery count is infinite, so the topic would never receive anything. Same shape as the zero
        // case above, reached from the other side.
        FunctionConfig functionConfig = createPythonFunctionConfig();
        functionConfig.setDeadLetterTopic("test-dlq");

        FunctionConfigUtils.validateNonJavaFunction(functionConfig);
    }

    private FunctionConfig createPythonFunctionConfig() {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setRuntime(FunctionConfig.Runtime.PYTHON);
        return functionConfig;
    }

    @SuppressWarnings("deprecation")
    private FunctionConfig createFunctionConfig() {
        FunctionConfig functionConfig = new FunctionConfig();
        functionConfig.setTenant("test-tenant");
        functionConfig.setNamespace("test-namespace");
        functionConfig.setName("test-function");
        functionConfig.setParallelism(1);
        functionConfig.setClassName(IdentityFunction.class.getName());
        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder().isRegexPattern(true)
                .serdeClassName("test-serde").build());
        functionConfig.setInputSpecs(inputSpecs);
        functionConfig.setOutput("test-output");
        functionConfig.setOutputSerdeClassName("test-serde");
        functionConfig.setOutputSchemaType("json");
        functionConfig.setRuntime(FunctionConfig.Runtime.JAVA);
        functionConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.ATLEAST_ONCE);
        functionConfig.setRetainOrdering(false);
        functionConfig.setRetainKeyOrdering(false);
        functionConfig.setSubscriptionPosition(SubscriptionInitialPosition.Earliest);
        functionConfig.setBatchBuilder("DEFAULT");
        functionConfig.setForwardSourceMessageProperty(false);
        functionConfig.setUserConfig(new HashMap<>());
        functionConfig.setAutoAck(true);
        functionConfig.setTimeoutMs(2000L);
        functionConfig.setCleanupSubscription(true);
        functionConfig.setRuntimeFlags("-Dfoo=bar");
        return functionConfig;
    }

    private FunctionConfig createUpdatedFunctionConfig(String fieldName, Object fieldValue) {
        FunctionConfig functionConfig = createFunctionConfig();
        Class<?> fClass = FunctionConfig.class;
        try {
            Field chap = fClass.getDeclaredField(fieldName);
            chap.setAccessible(true);
            chap.set(functionConfig, fieldValue);
        } catch (Exception e) {
            throw new RuntimeException("Something wrong with the test", e);
        }
        return functionConfig;
    }

    @Test
    public void testDisableForwardSourceMessageProperty() {
        FunctionConfig config = new FunctionConfig();
        config.setTenant("test-tenant");
        config.setNamespace("test-namespace");
        config.setName("test-function");
        config.setParallelism(1);
        config.setClassName(IdentityFunction.class.getName());
        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder().isRegexPattern(true)
                .serdeClassName("test-serde").build());
        config.setInputSpecs(inputSpecs);
        config.setOutput("test-output");
        config.setForwardSourceMessageProperty(true);
        FunctionConfigUtils.inferMissingArguments(config, false);
        assertNull(config.getForwardSourceMessageProperty());
        FunctionDetails details = FunctionConfigUtils.convert(config);
        assertFalse(details.getSink().isForwardSourceMessageProperty());
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testFunctionConfigConvertFromDetails() {
        String name = "test1";
        String namespace = "ns1";
        String tenant = "tenant1";
        String classname = getClass().getName();
        int parallelism = 3;
        Map<String, String> userConfig = new HashMap<>();
        userConfig.put("key1", "val1");
        ProcessingGuarantees processingGuarantees = ProcessingGuarantees.EFFECTIVELY_ONCE;
        FunctionDetails.Runtime runtime = FunctionDetails.Runtime.JAVA;
        SinkSpec sinkSpec = new SinkSpec().setTopic("sinkTopic1");
        SourceSpec sourceSpec = new SourceSpec()
                .setSubscriptionType(SubscriptionType.FAILOVER)
                .setCleanupSubscription(true);
        sourceSpec.putInputSpecs("sourceTopic1")
                .setSchemaType(JSONSchema.class.getName());
        boolean autoAck = true;
        String logTopic = "log-topic1";
        org.apache.pulsar.functions.proto.Resources resources =
                new org.apache.pulsar.functions.proto.Resources().setCpu(1.5).setDisk(1024 * 20).setRam(1024 * 10);
        String packageUrl = "http://package.url";
        Map<String, String> secretsMap = new HashMap<>();
        secretsMap.put("secretConfigKey1", "secretConfigVal1");
        RetryDetails retryDetails =
                new RetryDetails().setDeadLetterTopic("dead-letter-1");

        FunctionDetails functionDetails = new FunctionDetails()
                .setNamespace(namespace)
                .setTenant(tenant)
                .setName(name)
                .setClassName(classname)
                .setParallelism(parallelism)
                .setUserConfig(new Gson().toJson(userConfig))
                .setProcessingGuarantees(processingGuarantees)
                .setRuntime(runtime)
                .setAutoAck(autoAck)
                .setLogTopic(logTopic)
                .setPackageUrl(packageUrl)
                .setSecretsMap(new Gson().toJson(secretsMap));
        functionDetails.setSink().copyFrom(sinkSpec);
        functionDetails.setSource().copyFrom(sourceSpec);
        functionDetails.setResources().copyFrom(resources);
        functionDetails.setRetryDetails().copyFrom(retryDetails);

        FunctionConfig functionConfig = FunctionConfigUtils.convertFromDetails(functionDetails);

        assertEquals(functionConfig.getTenant(), tenant);
        assertEquals(functionConfig.getNamespace(), namespace);
        assertEquals(functionConfig.getName(), name);
        assertEquals(functionConfig.getClassName(), classname);
        assertEquals(functionConfig.getLogTopic(), logTopic);
        assertEquals((Object) functionConfig.getResources().getCpu(), resources.getCpu());
        assertEquals(functionConfig.getResources().getDisk().longValue(), resources.getDisk());
        assertEquals(functionConfig.getResources().getRam().longValue(), resources.getRam());
        assertEquals(functionConfig.getOutput(), sinkSpec.getTopic());
        // Collect sourceSpec input keys for comparison
        AtomicReference<String> sourceSpecKey = new AtomicReference<>();
        sourceSpec.forEachInputSpecs((key, value) -> sourceSpecKey.set(key));
        assertTrue(functionConfig.getInputSpecs().containsKey(sourceSpecKey.get()));
        assertEquals(functionConfig.getCleanupSubscription().booleanValue(), sourceSpec.isCleanupSubscription());
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Output Serde mismatch")
    public void testMergeDifferentSerde() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig =
                createUpdatedFunctionConfig("outputSerdeClassName", "test-updated-serde");
        FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Output Schema mismatch")
    public void testMergeDifferentOutputSchemaTypes() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig newFunctionConfig = createUpdatedFunctionConfig("outputSchemaType", "avro");
        FunctionConfigUtils.validateUpdate(functionConfig, newFunctionConfig);
    }

    @Test
    public void testPoolMessages() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionDetails functionDetails = FunctionConfigUtils.convert(functionConfig);
        assertFalse(functionDetails.getSource().getInputSpecs("test-input").isPoolMessages());
        FunctionConfig convertedConfig = FunctionConfigUtils.convertFromDetails(functionDetails);
        assertFalse(convertedConfig.getInputSpecs().get("test-input").isPoolMessages());

        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder()
                .poolMessages(true).build());
        functionConfig.setInputSpecs(inputSpecs);

        functionDetails = FunctionConfigUtils.convert(functionConfig);
        assertTrue(functionDetails.getSource().getInputSpecs("test-input").isPoolMessages());

        convertedConfig = FunctionConfigUtils.convertFromDetails(functionDetails);
        assertTrue(convertedConfig.getInputSpecs().get("test-input").isPoolMessages());
    }

    @Test
    public void testConsumerProperties() {
        FunctionConfig functionConfig = createFunctionConfig();

        Map<String, String> consumerProperties = new HashMap<>();
        consumerProperties.put("consumerName", "window-consumer");
        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder()
                .consumerProperties(consumerProperties)
                .build());
        functionConfig.setInputSpecs(inputSpecs);

        FunctionDetails functionDetails = FunctionConfigUtils.convert(functionConfig);
        Map<String, String> detailsConsumerProperties = new HashMap<>();
        functionDetails.getSource().getInputSpecs("test-input")
                .forEachConsumerProperties(detailsConsumerProperties::put);
        assertEquals(detailsConsumerProperties, consumerProperties);

        FunctionConfig convertedConfig = FunctionConfigUtils.convertFromDetails(functionDetails);
        assertEquals(convertedConfig.getInputSpecs().get("test-input").getConsumerProperties(),
                consumerProperties);
    }

    @Test
    public void testConvertProducerSpecToProducerConfigAndBackToProducerSpec() {
        // given
        ProducerSpec producerSpec = new ProducerSpec()
                .setBatchBuilder("KEY_BASED")
                .setCompressionType(org.apache.pulsar.functions.proto.CompressionType.ZSTD);
        CryptoSpec cryptoSpec = producerSpec.setCryptoSpec();
        cryptoSpec.addProducerEncryptionKeyName("key1");
        cryptoSpec.addProducerEncryptionKeyName("key2");
        cryptoSpec.setConsumerCryptoFailureAction(CryptoSpec.FailureAction.DISCARD);
        cryptoSpec.setProducerCryptoFailureAction(CryptoSpec.FailureAction.SEND);
        cryptoSpec.setCryptoKeyReaderClassName("ReaderClassName");
        cryptoSpec.setCryptoKeyReaderConfig("{\"key\":\"value\"}");
        // when
        ProducerConfig producerConfig = FunctionConfigUtils.convertProducerSpecToProducerConfig(producerSpec);
        // then
        assertEquals(producerConfig.getBatchBuilder(), "KEY_BASED");
        assertEquals(producerConfig.getCompressionType(), CompressionType.ZSTD);
        CryptoConfig cryptoConfig = producerConfig.getCryptoConfig();
        assertEquals(cryptoConfig.getProducerCryptoFailureAction(), ProducerCryptoFailureAction.SEND);
        assertEquals(cryptoConfig.getConsumerCryptoFailureAction(), ConsumerCryptoFailureAction.DISCARD);
        assertEquals(cryptoConfig.getEncryptionKeys(), new String[]{"key1", "key2"});
        assertEquals(cryptoConfig.getCryptoKeyReaderClassName(), "ReaderClassName");
        // and when
        // converted back to producer spec
        ProducerSpec producerSpec2 = FunctionConfigUtils.convertProducerConfigToProducerSpec(producerConfig);
        // then
        assertEquals(producerSpec2.getBatchBuilder(), producerSpec.getBatchBuilder());
        assertEquals(producerSpec2.getCompressionType(), producerSpec.getCompressionType());
        assertEquals(producerSpec2.getCryptoSpec().getCryptoKeyReaderClassName(),
                producerSpec.getCryptoSpec().getCryptoKeyReaderClassName());
        assertEquals(producerSpec2.getCryptoSpec().getCryptoKeyReaderConfig(),
                producerSpec.getCryptoSpec().getCryptoKeyReaderConfig());
        assertEquals(producerSpec2.getCryptoSpec().getProducerCryptoFailureAction(),
                producerSpec.getCryptoSpec().getProducerCryptoFailureAction());
        assertEquals(producerSpec2.getCryptoSpec().getConsumerCryptoFailureAction(),
                producerSpec.getCryptoSpec().getConsumerCryptoFailureAction());
        assertEquals(producerSpec2.getCryptoSpec().getProducerEncryptionKeyNamesCount(),
                producerSpec.getCryptoSpec().getProducerEncryptionKeyNamesCount());
        for (int i = 0; i < producerSpec.getCryptoSpec().getProducerEncryptionKeyNamesCount(); i++) {
            assertEquals(producerSpec2.getCryptoSpec().getProducerEncryptionKeyNameAt(i),
                    producerSpec.getCryptoSpec().getProducerEncryptionKeyNameAt(i));
        }
    }

    private static FunctionConfig minimalGoFunctionConfig() {
        FunctionConfig functionConfig = new FunctionConfig();
        functionConfig.setTenant("test-tenant");
        functionConfig.setNamespace("test-namespace");
        functionConfig.setName("test-function");
        functionConfig.setInputs(Collections.singletonList("persistent://public/default/input"));
        functionConfig.setRuntime(GO);
        functionConfig.setGo("/path/to/function");
        return functionConfig;
    }

    @Test
    public void testGoFunctionAcceptsRetainKeyOrdering() {
        FunctionConfig functionConfig = minimalGoFunctionConfig();
        functionConfig.setRetainKeyOrdering(true);

        FunctionConfigUtils.validateNonJavaFunction(functionConfig);

        // The KeyShared subscription the Go runtime selects has to survive conversion, otherwise the
        // instance never sees it.
        assertEquals(FunctionConfigUtils.convert(functionConfig).getSource().getSubscriptionType(),
                SubscriptionType.KEY_SHARED);
    }

    @Test
    public void testGoFunctionAcceptsRetainOrdering() {
        FunctionConfig functionConfig = minimalGoFunctionConfig();
        functionConfig.setRetainOrdering(true);

        FunctionConfigUtils.validateNonJavaFunction(functionConfig);

        assertEquals(FunctionConfigUtils.convert(functionConfig).getSource().getSubscriptionType(),
                SubscriptionType.FAILOVER);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Only one of retain ordering or retain key ordering can be set")
    public void testGoFunctionRejectsBothOrderingModes() {
        FunctionConfig functionConfig = minimalGoFunctionConfig();
        functionConfig.setRetainOrdering(true);
        functionConfig.setRetainKeyOrdering(true);

        FunctionConfigUtils.validateNonJavaFunction(functionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp =
                    "When effectively once processing guarantee is specified, retain Key ordering cannot be set")
    public void testGoFunctionRejectsRetainKeyOrderingWithEffectivelyOnce() {
        FunctionConfig functionConfig = minimalGoFunctionConfig();
        functionConfig.setRetainKeyOrdering(true);
        functionConfig.setProcessingGuarantees(EFFECTIVELY_ONCE);

        FunctionConfigUtils.validateNonJavaFunction(functionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Message retries not yet supported in Go function")
    public void testGoFunctionStillRejectsMessageRetries() {
        // The Go runtime does not honour retryDetails yet, so its guard stays until it does.
        FunctionConfig functionConfig = minimalGoFunctionConfig();
        functionConfig.setMaxMessageRetries(3);

        FunctionConfigUtils.validateNonJavaFunction(functionConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Message retries not yet supported in Go function")
    public void testGoFunctionRejectsZeroMessageRetries() {
        // doGolangChecks refuses every count >= 0, not only a positive one -- unlike Python, which refuses
        // only 0. Pinned so the two guards cannot be quietly aligned.
        FunctionConfig functionConfig = minimalGoFunctionConfig();
        functionConfig.setMaxMessageRetries(0);

        FunctionConfigUtils.validateNonJavaFunction(functionConfig);
    }

    @Test
    public void testConvertClientApi() {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setInputSpecs(new HashMap<>());
        functionConfig.setInputs(Collections.singletonList("topic://public/default/in"));
        functionConfig.setOutput("topic://public/default/out");
        FunctionDetails functionDetails = FunctionConfigUtils.convert(functionConfig);
        assertThat(functionDetails.getClientApi()).isEqualTo(FunctionDetails.ClientApi.AUTO);
        assertThat(FunctionConfigUtils.convertFromDetails(functionDetails).getClientApi()).isNull();

        functionConfig.setClientApi(FunctionConfig.ClientApi.V5);
        functionDetails = FunctionConfigUtils.convert(functionConfig);
        assertThat(functionDetails.getClientApi()).isEqualTo(FunctionDetails.ClientApi.V5);
        assertThat(FunctionConfigUtils.convertFromDetails(functionDetails).getClientApi())
                .isEqualTo(FunctionConfig.ClientApi.V5);

        functionConfig.setClientApi(FunctionConfig.ClientApi.V4);
        assertThatThrownBy(() -> FunctionConfigUtils.convert(functionConfig))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("clientApi V4 cannot be used with topic 'topic://public/default/in'");
    }

    @Test
    public void testConvertFromDetailsWithUnknownClientApi() {
        byte[] details = FunctionConfigUtils.convert(createFunctionConfig()).toByteArray();
        // clientApi (field 24, varint) set to 9, a number that no ClientApi value has
        byte[] unknownClientApi = {(byte) 0xC0, 0x01, 0x09};
        FunctionDetails functionDetails = new FunctionDetails();
        functionDetails.parseFrom(Bytes.concat(details, unknownClientApi));

        assertThat(functionDetails.getClientApi()).isEqualTo(FunctionDetails.ClientApi.UNRECOGNIZED);
        assertThat(FunctionConfigUtils.convertFromDetails(functionDetails).getClientApi()).isNull();
    }

    @DataProvider(name = "nonJavaRuntimes")
    public Object[][] nonJavaRuntimes() {
        return new Object[][] {{PYTHON}, {GO}};
    }

    @Test(dataProvider = "nonJavaRuntimes")
    public void testMergeTypeClassNames(FunctionConfig.Runtime runtime) {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setRuntime(runtime);
        functionConfig.setInputTypeClassName("old.Input");
        functionConfig.setOutputTypeClassName("old.Output");
        // An update starts from the config read back from the metadata.
        FunctionConfig existingConfig =
                FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(functionConfig));
        assertThat(existingConfig.getInputTypeClassName()).isEqualTo("old.Input");
        assertThat(existingConfig.getOutputTypeClassName()).isEqualTo("old.Output");

        FunctionConfig update = createFunctionConfig();
        update.setRuntime(runtime);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(existingConfig, update);
        assertThat(mergedConfig.getInputTypeClassName()).isEqualTo("old.Input");
        assertThat(mergedConfig.getOutputTypeClassName()).isEqualTo("old.Output");

        update.setInputTypeClassName("new.Input");
        mergedConfig = FunctionConfigUtils.validateUpdate(existingConfig, update);
        assertThat(mergedConfig.getInputTypeClassName()).isEqualTo("new.Input");
        assertThat(mergedConfig.getOutputTypeClassName()).isEqualTo("old.Output");

        update.setOutputTypeClassName("new.Output");
        FunctionDetails functionDetails =
                FunctionConfigUtils.convert(FunctionConfigUtils.validateUpdate(existingConfig, update));
        assertThat(functionDetails.getSource().getTypeClassName()).isEqualTo("new.Input");
        assertThat(functionDetails.getSink().getTypeClassName()).isEqualTo("new.Output");
    }

    @Test
    public void testUpdateProducerConfigWithoutBatchingConfig() {
        FunctionConfig existing = createFunctionConfig();
        BatchingConfig batching = BatchingConfig.builder().enabled(false).batchingMaxPublishDelayMs(50).build();
        existing.setProducerConfig(ProducerConfig.builder().batchingConfig(batching).build());
        FunctionConfig update = new FunctionConfig();
        update.setTenant(existing.getTenant());
        update.setNamespace(existing.getNamespace());
        update.setName(existing.getName());
        update.setProducerConfig(ProducerConfig.builder().maxPendingMessages(200).build());

        ProducerConfig merged = FunctionConfigUtils.validateUpdate(existing, update).getProducerConfig();
        assertThat(merged.getMaxPendingMessages()).isEqualTo(200);
        assertThat(merged.getBatchingConfig()).isEqualTo(batching);
    }

    @Test
    public void testUpdateBatchingConfigMergesSuppliedFields() throws Exception {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setBatchBuilder(null);
        functionConfig.setProducerConfig(ProducerConfig.builder()
                .maxPendingMessages(100)
                .batchBuilder("KEY_BASED")
                .compressionType(CompressionType.ZLIB)
                .batchingConfig(BatchingConfig.builder()
                        .enabled(false)
                        .batchingMaxPublishDelayMs(50)
                        .roundRobinRouterBatchingPartitionSwitchFrequency(7)
                        .batchingMaxMessages(40)
                        .batchingMaxBytes(1024)
                        .batchBuilder("DEFAULT")
                        .build())
                .build());
        FunctionConfig existingConfig =
                FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(functionConfig));

        FunctionConfig update = ObjectMapperFactory.getMapper().reader().readValue(
                "{\"tenant\":\"test-tenant\",\"namespace\":\"test-namespace\",\"name\":\"test-function\","
                        + "\"producerConfig\":{\"batchingConfig\":{\"batchingMaxMessages\":500}}}",
                FunctionConfig.class);
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(existingConfig, update);

        ProducerSpec producerSpec = FunctionConfigUtils.convert(mergedConfig).getSink().getProducerSpec();
        assertThat(producerSpec.getBatchingSpec().isEnabled()).isFalse();
        assertThat(producerSpec.getBatchingSpec().getBatchingMaxPublishDelayMs()).isEqualTo(50);
        assertThat(producerSpec.getBatchingSpec().getBatchingMaxMessages()).isEqualTo(500);
        assertThat(producerSpec.getBatchingSpec().getBatchingMaxBytes()).isEqualTo(1024);
        assertThat(producerSpec.getBatchingSpec().getRoundRobinRouterBatchingPartitionSwitchFrequency())
                .isEqualTo(7);
        assertThat(producerSpec.getBatchingSpec().getBatchBuilder()).isEqualTo("DEFAULT");
        assertThat(producerSpec.getMaxPendingMessages()).isEqualTo(100);
        assertThat(producerSpec.getBatchBuilder()).isEqualTo("KEY_BASED");
        assertThat(FunctionConfigUtils.convertProducerSpecToProducerConfig(producerSpec).getCompressionType())
                .isEqualTo(CompressionType.ZLIB);
    }

    @Test
    public void testUpdateBatchingConfigOverridesSuppliedFields() {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setProducerConfig(ProducerConfig.builder()
                .batchingConfig(BatchingConfig.builder()
                        .enabled(false)
                        .batchingMaxPublishDelayMs(50)
                        .batchingMaxMessages(40)
                        .build())
                .build());
        FunctionConfig existingConfig =
                FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(functionConfig));

        FunctionConfig update = new FunctionConfig();
        update.setTenant(existingConfig.getTenant());
        update.setNamespace(existingConfig.getNamespace());
        update.setName(existingConfig.getName());
        update.setProducerConfig(ProducerConfig.builder()
                .batchingConfig(BatchingConfig.builder()
                        .enabled(true)
                        .batchingMaxPublishDelayMs(20)
                        .build())
                .build());
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(existingConfig, update);

        BatchingSpec batchingSpec =
                FunctionConfigUtils.convert(mergedConfig).getSink().getProducerSpec().getBatchingSpec();
        assertThat(batchingSpec.isEnabled()).isTrue();
        assertThat(batchingSpec.getBatchingMaxPublishDelayMs()).isEqualTo(20);
        assertThat(batchingSpec.getBatchingMaxMessages()).isEqualTo(40);
    }

    @Test
    public void testRegisterBatchingConfigDefaults() {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setProducerConfig(ProducerConfig.builder()
                .batchingConfig(BatchingConfig.builder().batchingMaxMessages(500).build())
                .build());

        BatchingSpec batchingSpec =
                FunctionConfigUtils.convert(functionConfig).getSink().getProducerSpec().getBatchingSpec();
        assertThat(batchingSpec.isEnabled()).isTrue();
        assertThat(batchingSpec.getBatchingMaxPublishDelayMs()).isEqualTo(10);
        assertThat(batchingSpec.getBatchingMaxMessages()).isEqualTo(500);
    }

    @Test
    public void testMergeClientApi() {
        FunctionConfig functionConfig = createFunctionConfig();
        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig,
                createUpdatedFunctionConfig("clientApi", FunctionConfig.ClientApi.V5));
        assertThat(mergedConfig.getClientApi()).isEqualTo(FunctionConfig.ClientApi.V5);

        functionConfig.setClientApi(FunctionConfig.ClientApi.V5);
        mergedConfig = FunctionConfigUtils.validateUpdate(functionConfig, createFunctionConfig());
        assertThat(mergedConfig.getClientApi()).isEqualTo(FunctionConfig.ClientApi.V5);
    }

    @Test
    public void testMergeBatchBuilder() {
        FunctionConfig functionConfig = createFunctionConfig();
        functionConfig.setProducerConfig(ProducerConfig.builder().maxPendingMessages(100).build());
        // An update starts from the config read back from the metadata.
        FunctionConfig existingConfig =
                FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(functionConfig));

        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(existingConfig,
                createUpdatedFunctionConfig("batchBuilder", "KEY_BASED"));
        assertThat(mergedConfig).isNotEqualTo(existingConfig);
        ProducerSpec producerSpec = FunctionConfigUtils.convert(mergedConfig).getSink().getProducerSpec();
        assertThat(producerSpec.getBatchBuilder()).isEqualTo("KEY_BASED");
        assertThat(producerSpec.getMaxPendingMessages()).isEqualTo(100);

        mergedConfig = FunctionConfigUtils.validateUpdate(existingConfig,
                createUpdatedFunctionConfig("batchBuilder", "DEFAULT"));
        assertThat(mergedConfig).isEqualTo(existingConfig);
    }

    @Test
    public void testMergeBatchBuilderTakesPrecedenceOverProducerConfig() {
        FunctionConfig existingConfig =
                FunctionConfigUtils.convertFromDetails(FunctionConfigUtils.convert(createFunctionConfig()));
        FunctionConfig newConfig = createUpdatedFunctionConfig("batchBuilder", "KEY_BASED");
        newConfig.setProducerConfig(ProducerConfig.builder().batchBuilder("DEFAULT").build());

        FunctionConfig mergedConfig = FunctionConfigUtils.validateUpdate(existingConfig, newConfig);
        assertThat(FunctionConfigUtils.convert(mergedConfig).getSink().getProducerSpec().getBatchBuilder())
                .isEqualTo("KEY_BASED");
    }
}
