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

import static org.apache.pulsar.common.functions.FunctionConfig.ProcessingGuarantees.ATLEAST_ONCE;
import static org.apache.pulsar.common.functions.FunctionConfig.ProcessingGuarantees.ATMOST_ONCE;
import static org.apache.pulsar.common.functions.FunctionConfig.ProcessingGuarantees.EFFECTIVELY_ONCE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import com.google.common.collect.Lists;
import com.google.gson.Gson;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.experimental.Accessors;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.common.functions.ConsumerConfig;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.Resources;
import org.apache.pulsar.common.functions.Utils;
import org.apache.pulsar.common.io.ConnectorDefinition;
import org.apache.pulsar.common.io.SinkConfig;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.config.validation.ConfigValidationAnnotations;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.proto.ConsumerSpec;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.SubscriptionType;
import org.apache.pulsar.io.core.Sink;
import org.apache.pulsar.io.core.SinkContext;
import org.json.JSONException;
import org.skyscreamer.jsonassert.JSONAssert;
import org.skyscreamer.jsonassert.JSONCompareMode;
import org.testng.annotations.Test;

/**
 * Unit test of {@link SinkConfigUtilsTest}.
 */
public class SinkConfigUtilsTest {

    @Data
    @Accessors(chain = true)
    @NoArgsConstructor
    public static class TestSinkConfig {
        @ConfigValidationAnnotations.NotNull
        private String configParameter;
    }


    @SuppressWarnings("try")
    public static class NopSink implements Sink<Object> {

        @Override
        public void open(Map<String, Object> config, SinkContext sinkContext) throws Exception {

        }

        @Override
        public void write(Record<Object> record) throws Exception {

        }

        @Override
        public void close() throws Exception {

        }
    }



    @SuppressWarnings("deprecation")
    @Test
    public void testAutoAckConvertFailed() throws IOException {

        SinkConfig sinkConfig = new SinkConfig();
        sinkConfig.setAutoAck(false);
        sinkConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.ATMOST_ONCE);

        assertThrows(IllegalArgumentException.class, () -> {
            SinkConfigUtils.convert(sinkConfig,
                    new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
        });
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testConvertBackFidelity() throws IOException, JSONException  {
        SinkConfig sinkConfig = new SinkConfig();
        sinkConfig.setTenant("test-tenant");
        sinkConfig.setNamespace("test-namespace");
        sinkConfig.setName("test-source");
        sinkConfig.setParallelism(1);
        sinkConfig.setArchive("builtin://jdbc");
        sinkConfig.setSourceSubscriptionName("test-subscription");
        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder()
                .isRegexPattern(true)
                .receiverQueueSize(532)
                .serdeClassName("test-serde")
                .poolMessages(true).build());
        sinkConfig.setInputs(Collections.singleton("test-input"));
        sinkConfig.setInputSpecs(inputSpecs);
        sinkConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.ATLEAST_ONCE);

        Map<String, String> producerConfigs = new HashMap<>();
        producerConfigs.put("security.protocal", "SASL_PLAINTEXT");
        Map<String, Object> configs = new HashMap<>();
        configs.put("topic", "kafka");
        configs.put("bootstrapServers", "server-1,server-2");
        configs.put("producerConfigProperties", producerConfigs);

        sinkConfig.setConfigs(configs);
        sinkConfig.setRetainOrdering(false);
        sinkConfig.setRetainKeyOrdering(false);
        sinkConfig.setAutoAck(true);
        sinkConfig.setCleanupSubscription(false);
        sinkConfig.setTimeoutMs(2000L);
        sinkConfig.setRuntimeFlags("-DKerberos");
        sinkConfig.setCleanupSubscription(true);

        sinkConfig.setResources(Resources.getDefaultResources());

        sinkConfig.setTransformFunction("builtin://transform");
        sinkConfig.setTransformFunctionConfig("{\"key\": \"value\"}");
        sinkConfig.setLogTopic("log-topic");

        FunctionDetails functionDetails = SinkConfigUtils.convert(sinkConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
        assertEquals(SubscriptionType.SHARED, functionDetails.getSource().getSubscriptionType());
        SinkConfig convertedConfig = SinkConfigUtils.convertFromDetails(functionDetails);
        // Registration resolves an omitted subscription position to Latest.
        sinkConfig.setSourceSubscriptionPosition(SubscriptionInitialPosition.Latest);
        JSONAssert.assertEquals(
                new Gson().toJson(convertedConfig),
                new Gson().toJson(sinkConfig),
                JSONCompareMode.STRICT
        );

        sinkConfig.setRetainOrdering(true);
        sinkConfig.setRetainKeyOrdering(false);

        functionDetails = SinkConfigUtils.convert(sinkConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
        assertEquals(SubscriptionType.FAILOVER, functionDetails.getSource().getSubscriptionType());
        convertedConfig = SinkConfigUtils.convertFromDetails(functionDetails);
        JSONAssert.assertEquals(
                new Gson().toJson(convertedConfig),
                new Gson().toJson(sinkConfig),
                JSONCompareMode.STRICT
        );

        sinkConfig.setRetainOrdering(false);
        sinkConfig.setRetainKeyOrdering(true);

        functionDetails = SinkConfigUtils.convert(sinkConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
        assertEquals(SubscriptionType.KEY_SHARED, functionDetails.getSource().getSubscriptionType());
        convertedConfig = SinkConfigUtils.convertFromDetails(functionDetails);
        JSONAssert.assertEquals(
                new Gson().toJson(convertedConfig),
                new Gson().toJson(sinkConfig),
                JSONCompareMode.STRICT
        );
    }

    @Test
    public void testConvertTopicsPatternWithInputSpec() throws IOException {
        String pattern = "persistent://public/default/in-.*";
        SinkConfig config = SinkConfig.builder().name("test-sink").className(NopSink.class.getName())
                .topicsPattern(pattern)
                .inputSpecs(Map.of(pattern, ConsumerConfig.builder().receiverQueueSize(10).build())).build();
        Utils.inferMissingArguments(config);
        var details = SinkConfigUtils.validateAndExtractDetails(config,
                new LoadedFunctionPackage(getClass().getClassLoader(), ConnectorDefinition.class), null, true);
        SinkConfig stored = SinkConfigUtils.convertFromDetails(SinkConfigUtils.convert(config, details));

        config.setParallelism(2);
        assertThat(SinkConfigUtils.validateUpdate(stored, config).getParallelism()).isEqualTo(2);
        assertThat(stored.getInputSpecs().get(pattern).isRegexPattern()).isTrue();
        assertThat(stored.getInputSpecs().get(pattern).getReceiverQueueSize()).isEqualTo(10);
    }

    @Test
    public void testUpdatePatternInputSpecsWithCustomEncodings() throws IOException {
        String serdePattern = "persistent://public/default/serde-.*";
        String schemaPattern = "persistent://public/default/schema-.*";
        ConsumerConfig spec = ConsumerConfig.builder().isRegexPattern(true).receiverQueueSize(10).build();
        SinkConfig config = SinkConfig.builder().name("test-sink").className(NopSink.class.getName())
                .inputSpecs(Map.of(serdePattern, spec, schemaPattern, spec))
                .topicToSerdeClassName(Map.of(serdePattern, "org.apache.pulsar.functions.api.utils.DefaultSerDe"))
                .topicToSchemaType(Map.of(schemaPattern, "STRING")).build();
        Utils.inferMissingArguments(config);
        var details = SinkConfigUtils.validateAndExtractDetails(config,
                new LoadedFunctionPackage(getClass().getClassLoader(), ConnectorDefinition.class), null, true);
        SinkConfig stored = SinkConfigUtils.convertFromDetails(SinkConfigUtils.convert(config, details));

        assertThat(stored.getInputSpecs().get(serdePattern).isRegexPattern()).isTrue();
        assertThat(stored.getInputSpecs().get(schemaPattern).isRegexPattern()).isTrue();
        assertThat(SinkConfigUtils.validateUpdate(stored, config.toBuilder().build()).getInputSpecs())
                .isEqualTo(stored.getInputSpecs());
        SinkConfig scaled = SinkConfigUtils.validateUpdate(stored, config.toBuilder().parallelism(2).build());
        assertThat(scaled.getParallelism()).isEqualTo(2);
        assertThat(scaled.getInputSpecs()).isEqualTo(stored.getInputSpecs());

        SinkConfig update = config.toBuilder()
                .topicToSerdeClassName(Map.of(serdePattern, "new-serde"))
                .topicToSchemaType(Map.of(schemaPattern, "JSON")).build();
        var inputs = SinkConfigUtils.validateUpdate(stored, update).getInputSpecs();
        assertThat(inputs.get(serdePattern).getSerdeClassName()).isEqualTo("new-serde");
        assertThat(inputs.get(schemaPattern).getSchemaType()).isEqualTo("JSON");
        assertThat(inputs.values()).allMatch(ConsumerConfig::isRegexPattern);
    }

    @Test
    public void testUpdateTopicsPatternWithCustomSerdeAndInputSpec() throws IOException {
        String pattern = "persistent://public/default/in-.*";
        String serde = "org.apache.pulsar.functions.api.utils.DefaultSerDe";
        SinkConfig config = SinkConfig.builder().name("test-sink").className(NopSink.class.getName())
                .topicsPattern(pattern)
                .inputSpecs(Map.of(pattern, ConsumerConfig.builder().receiverQueueSize(10).build()))
                .topicToSerdeClassName(Map.of(pattern, serde)).build();
        Utils.inferMissingArguments(config);
        var details = SinkConfigUtils.validateAndExtractDetails(config,
                new LoadedFunctionPackage(getClass().getClassLoader(), ConnectorDefinition.class), null, true);
        SinkConfig stored = SinkConfigUtils.convertFromDetails(SinkConfigUtils.convert(config, details));
        config.setParallelism(2);
        assertThat(SinkConfigUtils.validateUpdate(stored, config).getInputSpecs().get(pattern).isRegexPattern())
                .isTrue();
        assertThat(stored.getInputSpecs().get(pattern).getSerdeClassName()).isEqualTo(serde);
        config.setInputSpecs(null);
        var withoutSpecs = SinkConfigUtils.convertFromDetails(SinkConfigUtils.convert(config, details));
        assertThat(withoutSpecs.getInputSpecs().get(pattern).isRegexPattern()).isTrue();
        assertThat(SinkConfigUtils.validateUpdate(stored, config).getInputSpecs().get(pattern).isRegexPattern())
                .isTrue();
    }

    @Test
    public void testUpdateTopicsPatternWithCustomSchemaAndInputSpec() throws IOException {
        String pattern = "persistent://public/default/in-.*";
        SinkConfig config = SinkConfig.builder().name("test-sink").className(NopSink.class.getName())
                .topicsPattern(pattern)
                .inputSpecs(Map.of(pattern, ConsumerConfig.builder().receiverQueueSize(10).build()))
                .topicToSchemaType(Map.of(pattern, "STRING")).build();
        Utils.inferMissingArguments(config);
        var details = SinkConfigUtils.validateAndExtractDetails(config,
                new LoadedFunctionPackage(getClass().getClassLoader(), ConnectorDefinition.class), null, true);
        SinkConfig stored = SinkConfigUtils.convertFromDetails(SinkConfigUtils.convert(config, details));
        config.setParallelism(2);
        assertThat(SinkConfigUtils.validateUpdate(stored, config).getInputSpecs().get(pattern).isRegexPattern())
                .isTrue();
        assertThat(stored.getInputSpecs().get(pattern).getSchemaType()).isEqualTo("STRING");
        config.setInputSpecs(null);
        var withoutSpecs = SinkConfigUtils.convertFromDetails(SinkConfigUtils.convert(config, details));
        assertThat(withoutSpecs.getInputSpecs().get(pattern).isRegexPattern()).isTrue();
        assertThat(SinkConfigUtils.validateUpdate(stored, config).getInputSpecs().get(pattern).isRegexPattern())
                .isTrue();
    }

    @Test
    public void testConvertSchemaPropertiesRoundTrip() throws IOException {
        SinkConfig sinkConfig = new SinkConfig();
        sinkConfig.setTenant("test-tenant");
        sinkConfig.setNamespace("test-namespace");
        sinkConfig.setName("test-sink");
        sinkConfig.setParallelism(1);
        sinkConfig.setArchive("builtin://jdbc");
        sinkConfig.setSourceSubscriptionName("test-subscription");
        Map<String, String> schemaProperties = new HashMap<>();
        schemaProperties.put("__alwaysAllowNull", "true");
        Map<String, String> consumerProperties = new HashMap<>();
        consumerProperties.put("application", "billing");
        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder()
                .isRegexPattern(false)
                .schemaType("avro")
                .schemaProperties(schemaProperties)
                .consumerProperties(consumerProperties)
                .build());
        sinkConfig.setInputs(Collections.singleton("test-input"));
        sinkConfig.setInputSpecs(inputSpecs);
        sinkConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.ATLEAST_ONCE);

        FunctionDetails functionDetails = SinkConfigUtils.convert(sinkConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
        ConsumerSpec inputSpec = functionDetails.getSource().getInputSpecs("test-input");
        assertEquals(1, inputSpec.getSchemaPropertiesCount());
        assertEquals("true", inputSpec.getSchemaProperties("__alwaysAllowNull"));
        assertEquals(1, inputSpec.getConsumerPropertiesCount());
        assertEquals("billing", inputSpec.getConsumerProperties("application"));

        SinkConfig convertedConfig = SinkConfigUtils.convertFromDetails(functionDetails);
        ConsumerConfig convertedSpec = convertedConfig.getInputSpecs().get("test-input");
        assertEquals(schemaProperties, convertedSpec.getSchemaProperties());
        assertEquals(consumerProperties, convertedSpec.getConsumerProperties());
    }

    @Test
    public void testParseRetainOrderingField() throws IOException {
        List<Boolean> testcases = Lists.newArrayList(true, false, null);
        for (Boolean testcase : testcases) {
            SinkConfig sinkConfig = createSinkConfig();
            sinkConfig.setRetainOrdering(testcase);
            FunctionDetails functionDetails = SinkConfigUtils.convert(sinkConfig,
                    new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
            assertEquals(functionDetails.isRetainOrdering(), testcase != null ? testcase : Boolean.valueOf(false));
            SinkConfig result = SinkConfigUtils.convertFromDetails(functionDetails);
            assertEquals(result.getRetainOrdering(), testcase != null ? testcase : Boolean.valueOf(false));
        }
    }

    @Test
    public void testParseKeyRetainOrderingField() throws IOException {
        List<Boolean> testcases = Lists.newArrayList(true, false, null);
        for (Boolean testcase : testcases) {
            SinkConfig sinkConfig = createSinkConfig();
            sinkConfig.setRetainKeyOrdering(testcase);
            FunctionDetails functionDetails = SinkConfigUtils.convert(sinkConfig,
                    new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
            assertEquals(functionDetails.isRetainKeyOrdering(), testcase != null ? testcase : Boolean.valueOf(false));
            SinkConfig result = SinkConfigUtils.convertFromDetails(functionDetails);
            assertEquals(result.getRetainKeyOrdering(), testcase != null ? testcase : Boolean.valueOf(false));
        }
    }

    @Test
    public void testParseProcessingGuaranteesField() throws IOException {
        List<FunctionConfig.ProcessingGuarantees> testcases = Lists.newArrayList(
                EFFECTIVELY_ONCE,
                ATMOST_ONCE,
                ATLEAST_ONCE,
                null
        );

        for (FunctionConfig.ProcessingGuarantees testcase : testcases) {
            SinkConfig sinkConfig = createSinkConfig();
            sinkConfig.setProcessingGuarantees(testcase);
            FunctionDetails functionDetails = SinkConfigUtils.convert(sinkConfig,
                    new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
            SinkConfig result = SinkConfigUtils.convertFromDetails(functionDetails);
            assertEquals(result.getProcessingGuarantees(), testcase == null ? ATLEAST_ONCE : testcase);
        }
    }

    @Test
    public void testCleanSubscriptionField() throws IOException {
        List<Boolean> testcases = Lists.newArrayList(true, false, null);

        for (Boolean testcase : testcases) {
            SinkConfig sinkConfig = createSinkConfig();
            sinkConfig.setCleanupSubscription(testcase);
            FunctionDetails functionDetails = SinkConfigUtils.convert(sinkConfig,
                    new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
            SinkConfig result = SinkConfigUtils.convertFromDetails(functionDetails);
            assertEquals(result.getCleanupSubscription(), testcase == null ? Boolean.valueOf(true) : testcase);
        }
    }

    @Test
    public void testUpdateSubscriptionPosition() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createSinkConfig();
        newSinkConfig.setSourceSubscriptionPosition(SubscriptionInitialPosition.Earliest);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                new Gson().toJson(newSinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeEqual() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createSinkConfig();
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "Sink Names differ")
    public void testMergeDifferentName() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("name", "Different");
        SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "Tenants differ")
    public void testMergeDifferentTenant() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("tenant", "Different");
        SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "Namespaces differ")
    public void testMergeDifferentNamespace() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("namespace", "Different");
        SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
    }

    @Test
    public void testMergeDifferentClassName() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("className", "Different");
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getClassName(),
                "Different"
        );
        mergedConfig.setClassName(sinkConfig.getClassName());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Input Topics cannot be altered")
    public void testMergeDifferentInputs() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("topicsPattern", "Different");
        SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "isRegexPattern for input topic test-input cannot be altered")
    public void testMergeDifferentInputSpecWithRegexChange() {
        SinkConfig sinkConfig = createSinkConfig();
        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder().isRegexPattern(false)
                .serdeClassName("my-serde").build());
        SinkConfig newSinkConfig = createUpdatedSinkConfig("inputSpecs", inputSpecs);
        SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
    }

    @Test
    public void testTopicsPatternSuppliesRegexFlagForExplicitInputSpec() {
        SinkConfig existing = createSinkConfig();
        SinkConfig update = createSinkConfig();
        update.setTopicsPattern("test-input");
        ConsumerConfig spec = ConsumerConfig.builder().receiverQueueSize(20).poolMessages(true).build();
        update.getInputSpecs().put("test-input", spec);

        ConsumerConfig merged = SinkConfigUtils.validateUpdate(existing, update).getInputSpecs().get("test-input");
        assertThat(merged.isRegexPattern()).isTrue();
        assertThat(merged.getReceiverQueueSize()).isEqualTo(20);
        assertThat(merged.isPoolMessages()).isTrue();
        assertThat(spec.isRegexPattern()).isFalse();
    }

    @Test
    public void testTopicsPatternCannotTurnLiteralInputIntoRegex() {
        SinkConfig existing = createSinkConfig();
        existing.getInputSpecs().get("test-input").setRegexPattern(false);
        SinkConfig update = createSinkConfig();
        update.setTopicsPattern("test-input");
        update.getInputSpecs().put("test-input", new ConsumerConfig());

        assertThatThrownBy(() -> SinkConfigUtils.validateUpdate(existing, update))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("isRegexPattern for input topic test-input cannot be altered");
    }

    @Test
    public void testTopicsPatternWithoutInputSpecKeepsExistingSettings() {
        SinkConfig existing = createSinkConfig();
        ConsumerConfig original = existing.getInputSpecs().get("test-input");
        original.setReceiverQueueSize(20);
        SinkConfig update = createSinkConfig();
        update.setInputSpecs(null);
        update.setTopicsPattern("test-input");

        ConsumerConfig merged = SinkConfigUtils.validateUpdate(existing, update).getInputSpecs().get("test-input");
        assertThat(merged).isEqualTo(original).isNotSameAs(original);
    }

    @Test
    public void testMergeDifferentInputSpec() {
        SinkConfig sinkConfig = createSinkConfig();
        sinkConfig.getInputSpecs().put("test-input", ConsumerConfig.builder().isRegexPattern(true)
                .receiverQueueSize(1000).build());

        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder().isRegexPattern(true)
                .serdeClassName("test-serde").receiverQueueSize(58).build());
        SinkConfig newSinkConfig = createUpdatedSinkConfig("inputSpecs", inputSpecs);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(mergedConfig.getInputSpecs().get("test-input"), newSinkConfig.getInputSpecs().get("test-input"));

        // make sure original sinkConfig was not modified
        assertEquals(sinkConfig.getInputSpecs().get("test-input").getReceiverQueueSize().intValue(), 1000);
    }

    @Test
    public void testMergeDifferentInputSpecWithInputsSet() {
        SinkConfig sinkConfig = createSinkConfig();
        sinkConfig.getInputSpecs().put("test-input", ConsumerConfig.builder().isRegexPattern(false)
                .receiverQueueSize(1000).build());

        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        ConsumerConfig newConsumerConfig = ConsumerConfig.builder().isRegexPattern(false)
                .serdeClassName("test-serde").receiverQueueSize(58).build();
        inputSpecs.put("test-input", newConsumerConfig);
        SinkConfig newSinkConfig = createUpdatedSinkConfig("inputSpecs", inputSpecs);
        newSinkConfig.setInputs(new ArrayList<>());
        newSinkConfig.getInputs().add("test-input");
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(mergedConfig.getInputSpecs().get("test-input"), newConsumerConfig);

        // make sure original sinkConfig was not modified
        assertEquals(sinkConfig.getInputSpecs().get("test-input").getReceiverQueueSize().intValue(), 1000);
    }

    @Test
    public void testTopicEncodingsPreserveSharedInputSpec() {
        SinkConfig existing = createSinkConfig();
        existing.setInputSpecs(Map.of("first", new ConsumerConfig(), "second", new ConsumerConfig()));
        SinkConfig update = createSinkConfig();
        ConsumerConfig shared = ConsumerConfig.builder().receiverQueueSize(20).poolMessages(true).build();
        update.setInputSpecs(new HashMap<>(Map.of("first", shared, "second", shared)));
        update.setTopicToSerdeClassName(Map.of("first", "test-serde"));
        update.setTopicToSchemaType(Map.of("second", "STRING"));

        Map<String, ConsumerConfig> merged = SinkConfigUtils.validateUpdate(existing, update).getInputSpecs();
        assertThat(merged.get("first")).isEqualTo(ConsumerConfig.builder()
                .serdeClassName("test-serde").receiverQueueSize(20).poolMessages(true).build());
        assertThat(merged.get("second")).isEqualTo(ConsumerConfig.builder()
                .schemaType("STRING").receiverQueueSize(20).poolMessages(true).build());
        assertThat(shared.getSerdeClassName()).isNull();
        assertThat(shared.getSchemaType()).isNull();
    }

    @Test
    public void testSchemaTypeTakesPrecedenceWhenTopicIsInBothEncodingMaps() {
        ConsumerConfig settings = ConsumerConfig.builder().receiverQueueSize(20).poolMessages(true).build();
        SinkConfig existing = createSinkConfig();
        existing.setInputSpecs(Map.of("explicit", new ConsumerConfig(), "stored", settings));
        SinkConfig update = createSinkConfig();
        update.setInputSpecs(new HashMap<>(Map.of("explicit", settings)));
        update.setTopicToSerdeClassName(Map.of("explicit", "test-serde", "stored", "test-serde"));
        update.setTopicToSchemaType(Map.of("explicit", "STRING", "stored", "STRING"));

        ConsumerConfig expected = ConsumerConfig.builder()
                .schemaType("STRING").receiverQueueSize(20).poolMessages(true).build();
        assertThat(SinkConfigUtils.validateUpdate(existing, update).getInputSpecs())
                .isEqualTo(Map.of("explicit", expected, "stored", expected));
    }

    @Test
    public void testPartialUpdateSubscriptionPosition() throws IOException {
        SinkConfig existing = createSinkConfig();
        existing.setSourceSubscriptionPosition(SubscriptionInitialPosition.Earliest);
        SinkConfig update = ObjectMapperFactory.getMapper().reader().readValue("""
                {"tenant":"test-tenant","namespace":"test-namespace","name":"test-sink","parallelism":2}
                """, SinkConfig.class);

        assertThat(SinkConfigUtils.validateUpdate(existing, update).getSourceSubscriptionPosition())
                .isEqualTo(SubscriptionInitialPosition.Earliest);
        update.setSourceSubscriptionPosition(SubscriptionInitialPosition.Latest);
        assertThat(SinkConfigUtils.validateUpdate(existing, update).getSourceSubscriptionPosition())
                .isEqualTo(SubscriptionInitialPosition.Latest);
    }

    @Test
    public void testRepeatedInputPreservesSettings() {
        SinkConfig existing = createSinkConfig();
        var update = SinkConfig.builder().tenant(existing.getTenant()).namespace(existing.getNamespace())
                .name(existing.getName()).inputs(List.of("test-input"));
        assertThatThrownBy(() -> SinkConfigUtils.validateUpdate(existing, update.build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("isRegexPattern for input topic test-input cannot be altered");

        existing.setInputSpecs(Map.of("test-input", ConsumerConfig.builder()
                .serdeClassName("test-serde").receiverQueueSize(5).poolMessages(true).build()));
        assertThat(SinkConfigUtils.validateUpdate(existing, update.build()).getInputSpecs())
                .isEqualTo(existing.getInputSpecs());
    }

    @Test
    public void testTopicEncodingCannotTurnRegexIntoLiteralInput() {
        SinkConfig existing = createSinkConfig();
        SinkConfig update = createSinkConfig();
        update.setInputSpecs(null);
        update.setTopicToSerdeClassName(Map.of("test-input", "test-serde"));

        assertThatThrownBy(() -> SinkConfigUtils.validateUpdate(existing, update))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("isRegexPattern for input topic test-input cannot be altered");
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Processing Guarantees cannot be altered")
    public void testMergeDifferentProcessingGuarantees() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("processingGuarantees", EFFECTIVELY_ONCE);
        SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Retain Ordering cannot be altered")
    public void testMergeDifferentRetainOrdering() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("retainOrdering", true);
        SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
    }

    @Test
    public void testMergeRetainOrderingForEffectivelyOnceSink() throws IOException {
        SinkConfig sinkConfig = createUpdatedSinkConfig("processingGuarantees", EFFECTIVELY_ONCE);
        sinkConfig.setRetainOrdering(false);
        SinkConfig existingConfig = SinkConfigUtils.convertFromDetails(SinkConfigUtils.convert(sinkConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null)));

        // the registered value, the value that is read back, and an update that omits the field
        List<Boolean> testcases = Lists.newArrayList(false, true, null);
        for (Boolean testcase : testcases) {
            SinkConfig newSinkConfig = createUpdatedSinkConfig("processingGuarantees", EFFECTIVELY_ONCE);
            newSinkConfig.setRetainOrdering(testcase);
            newSinkConfig.setParallelism(2);
            SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(existingConfig, newSinkConfig);
            assertEquals(mergedConfig.getParallelism(), Integer.valueOf(2));
            // the value must not show up as a change
            assertEquals(mergedConfig.getRetainOrdering(), existingConfig.getRetainOrdering());
            FunctionDetails functionDetails = SinkConfigUtils.convert(mergedConfig,
                    new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
            assertEquals(functionDetails.getSource().getSubscriptionType(), SubscriptionType.FAILOVER);
        }
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Retain Key Ordering cannot be altered")
    public void testMergeDifferentRetainKeyOrdering() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("retainKeyOrdering", true);
        SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
    }

    @Test
    public void testMergeDifferentUserConfig() {
        SinkConfig sinkConfig = createSinkConfig();
        Map<String, String> myConfig = new HashMap<>();
        myConfig.put("MyKey", "MyValue");
        SinkConfig newSinkConfig = createUpdatedSinkConfig("configs", myConfig);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getConfigs(),
                myConfig
        );
        mergedConfig.setConfigs(sinkConfig.getConfigs());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentSecrets() {
        SinkConfig sinkConfig = createSinkConfig();
        Map<String, String> mySecrets = new HashMap<>();
        mySecrets.put("MyKey", "MyValue");
        SinkConfig newSinkConfig = createUpdatedSinkConfig("secrets", mySecrets);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getSecrets(),
                mySecrets
        );
        mergedConfig.setSecrets(sinkConfig.getSecrets());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "AutoAck cannot be altered")
    public void testMergeDifferentAutoAck() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("autoAck", false);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Subscription Name cannot be altered")
    public void testMergeDifferentSubname() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("sourceSubscriptionName", "Different");
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
    }

    @Test
    public void testMergeDifferentParallelism() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("parallelism", 101);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getParallelism(),
                Integer.valueOf(101)
        );
        mergedConfig.setParallelism(sinkConfig.getParallelism());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentResources() {
        SinkConfig sinkConfig = createSinkConfig();
        Resources resources = new Resources();
        resources.setCpu(0.3);
        resources.setRam(1232L);
        resources.setDisk(123456L);
        SinkConfig newSinkConfig = createUpdatedSinkConfig("resources", resources);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getResources(),
                resources
        );
        mergedConfig.setResources(sinkConfig.getResources());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergePartialResourcesKeepsOmittedValues() throws Exception {
        SinkConfig sinkConfig = createSinkConfig();
        sinkConfig.setResources(new Resources(1.0, 2048L, 4096L));
        SinkConfig newSinkConfig = ObjectMapperFactory.getMapper().reader().readValue(
                "{\"tenant\":\"test-tenant\",\"namespace\":\"test-namespace\",\"name\":\"test-sink\","
                        + "\"resources\":{\"ram\":8192}}", SinkConfig.class);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(mergedConfig.getResources(), new Resources(1.0, 8192L, 4096L));
    }

    @Test
    public void testMergeDifferentTimeout() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("timeoutMs", 102L);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getTimeoutMs(),
                Long.valueOf(102L)
        );
        mergedConfig.setTimeoutMs(sinkConfig.getTimeoutMs());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentCleanupSubscription() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("cleanupSubscription", false);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertFalse(mergedConfig.getCleanupSubscription());
        mergedConfig.setCleanupSubscription(sinkConfig.getCleanupSubscription());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeRuntimeFlags() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newFunctionConfig = createUpdatedSinkConfig("runtimeFlags", "-Dfoo=bar2");
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getRuntimeFlags(), "-Dfoo=bar2"
        );
        mergedConfig.setRuntimeFlags(sinkConfig.getRuntimeFlags());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentTransformFunction() {
        SinkConfig sinkConfig = createSinkConfig();
        String newFunction = "builtin://new";
        SinkConfig newSinkConfig = createUpdatedSinkConfig("transformFunction", newFunction);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getTransformFunction(),
                newFunction
        );
        mergedConfig.setTransformFunction(sinkConfig.getTransformFunction());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentTransformFunctionClassName() {
        SinkConfig sinkConfig = createSinkConfig();
        String newFunctionClassName = "NewTransformFunction";
        SinkConfig newSinkConfig = createUpdatedSinkConfig("transformFunctionClassName", newFunctionClassName);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getTransformFunctionClassName(),
                newFunctionClassName
        );
        mergedConfig.setTransformFunctionClassName(sinkConfig.getTransformFunctionClassName());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentTransformFunctionConfig() {
        SinkConfig sinkConfig = createSinkConfig();
        String newFunctionConfig = "{\"new-key\": \"new-value\"}";
        SinkConfig newSinkConfig = createUpdatedSinkConfig("transformFunctionConfig", newFunctionConfig);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getTransformFunctionConfig(),
                newFunctionConfig
        );
        mergedConfig.setTransformFunctionConfig(sinkConfig.getTransformFunctionConfig());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentLogTopic() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("logTopic", "Different");
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getLogTopic(),
                "Different"
        );
        mergedConfig.setLogTopic(sinkConfig.getLogTopic());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentMaxMessageRetries() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("maxMessageRetries", 10);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getMaxMessageRetries(),
                Integer.valueOf(10)
        );
        mergedConfig.setMaxMessageRetries(sinkConfig.getMaxMessageRetries());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentDeadLetterTopic() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("deadLetterTopic", "Different");
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getDeadLetterTopic(),
                "Different"
        );
        mergedConfig.setDeadLetterTopic(sinkConfig.getDeadLetterTopic());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentNegativeAckRedeliveryDelayMs() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig newSinkConfig = createUpdatedSinkConfig("negativeAckRedeliveryDelayMs", 5000L);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(
                mergedConfig.getNegativeAckRedeliveryDelayMs(),
                Long.valueOf(5000L)
        );
        mergedConfig.setNegativeAckRedeliveryDelayMs(sinkConfig.getNegativeAckRedeliveryDelayMs());
        assertEquals(
                new Gson().toJson(sinkConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testUpdateRetryAndDeadLetterSettingsAfterRoundTrip() throws IOException {
        SinkConfig sinkConfig = createSinkConfig();
        sinkConfig.setMaxMessageRetries(2);
        sinkConfig.setDeadLetterTopic("old-dlq");
        sinkConfig.setNegativeAckRedeliveryDelayMs(1000L);
        // The functions worker rebuilds the existing config from the stored function details
        SinkConfig existingConfig = SinkConfigUtils.convertFromDetails(SinkConfigUtils.convert(sinkConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null)));

        SinkConfig newSinkConfig = new SinkConfig();
        newSinkConfig.setTenant(sinkConfig.getTenant());
        newSinkConfig.setNamespace(sinkConfig.getNamespace());
        newSinkConfig.setName(sinkConfig.getName());
        newSinkConfig.setMaxMessageRetries(5);
        newSinkConfig.setDeadLetterTopic("new-dlq");
        newSinkConfig.setNegativeAckRedeliveryDelayMs(3000L);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(existingConfig, newSinkConfig);

        // An update that only changes these settings must not be treated as "no change"
        assertThat(mergedConfig).isNotEqualTo(existingConfig);
        FunctionDetails functionDetails = SinkConfigUtils.convert(mergedConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
        assertEquals(functionDetails.getRetryDetails().getMaxMessageRetries(), 5);
        assertEquals(functionDetails.getRetryDetails().getDeadLetterTopic(), "new-dlq");
        assertEquals(functionDetails.getSource().getNegativeAckRedeliveryDelayMs(), 3000L);
    }

    @Test
    public void testMergeKeepsRetryAndDeadLetterSettingsWhenNotSet() {
        SinkConfig sinkConfig = createSinkConfig();
        sinkConfig.setMaxMessageRetries(2);
        sinkConfig.setDeadLetterTopic("old-dlq");
        sinkConfig.setNegativeAckRedeliveryDelayMs(1000L);
        SinkConfig newSinkConfig = createSinkConfig();
        newSinkConfig.setDeadLetterTopic("");
        newSinkConfig.setNegativeAckRedeliveryDelayMs(0L);
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig, newSinkConfig);
        assertEquals(mergedConfig.getMaxMessageRetries(), Integer.valueOf(2));
        assertEquals(mergedConfig.getDeadLetterTopic(), "old-dlq");
        assertEquals(mergedConfig.getNegativeAckRedeliveryDelayMs(), Long.valueOf(1000L));
    }

    @Test
    public void testValidateConfig() {
        SinkConfig sinkConfig = createSinkConfig();

        // Good config
        sinkConfig.getConfigs().put("configParameter", "Test");
        SinkConfigUtils.validateSinkConfig(sinkConfig, TestSinkConfig.class);

        // Bad config
        sinkConfig.getConfigs().put("configParameter", null);
        Exception e = expectThrows(IllegalArgumentException.class,
                () -> SinkConfigUtils.validateSinkConfig(sinkConfig, TestSinkConfig.class));
        assertTrue(e.getMessage()
                .contains("Could not validate sink config: Field 'configParameter' cannot be null!"));
    }

    @SuppressWarnings("deprecation")
    private SinkConfig createSinkConfig() {
        SinkConfig sinkConfig = new SinkConfig();
        sinkConfig.setTenant("test-tenant");
        sinkConfig.setNamespace("test-namespace");
        sinkConfig.setName("test-sink");
        sinkConfig.setParallelism(1);
        sinkConfig.setClassName(NopSink.class.getName());
        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder().isRegexPattern(true)
                .serdeClassName("test-serde").build());
        sinkConfig.setInputSpecs(inputSpecs);
        sinkConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.ATLEAST_ONCE);
        sinkConfig.setSourceSubscriptionPosition(SubscriptionInitialPosition.Latest);
        sinkConfig.setRetainOrdering(false);
        sinkConfig.setRetainKeyOrdering(false);
        sinkConfig.setConfigs(new HashMap<>());
        sinkConfig.setAutoAck(true);
        sinkConfig.setTimeoutMs(2000L);
        sinkConfig.setCleanupSubscription(true);
        sinkConfig.setArchive("DummyArchive.nar");
        sinkConfig.setCleanupSubscription(true);
        sinkConfig.setTransformFunction("builtin://transform");
        sinkConfig.setTransformFunctionClassName("Transform");
        sinkConfig.setTransformFunctionConfig("{\"key\": \"value\"}");
        sinkConfig.setLogTopic("log-topic");
        return sinkConfig;
    }

    private SinkConfig createUpdatedSinkConfig(String fieldName, Object fieldValue) {
        SinkConfig sinkConfig = createSinkConfig();
        Class<?> fClass = SinkConfig.class;
        try {
            Field chap = fClass.getDeclaredField(fieldName);
            chap.setAccessible(true);
            chap.set(sinkConfig, fieldValue);
        } catch (Exception e) {
            throw new RuntimeException("Something wrong with the test", e);
        }
        return sinkConfig;
    }

    @Test
    public void testPoolMessages() throws IOException {
        SinkConfig sinkConfig = createSinkConfig();
        FunctionDetails functionDetails = SinkConfigUtils.convert(sinkConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
        assertFalse(functionDetails.getSource().getInputSpecs("test-input").isPoolMessages());
        SinkConfig convertedConfig = SinkConfigUtils.convertFromDetails(functionDetails);
        assertFalse(convertedConfig.getInputSpecs().get("test-input").isPoolMessages());

        Map<String, ConsumerConfig> inputSpecs = new HashMap<>();
        inputSpecs.put("test-input", ConsumerConfig.builder()
                .poolMessages(true).build());
        sinkConfig.setInputSpecs(inputSpecs);

        functionDetails = SinkConfigUtils.convert(sinkConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
        assertTrue(functionDetails.getSource().getInputSpecs("test-input").isPoolMessages());
        convertedConfig = SinkConfigUtils.convertFromDetails(functionDetails);
        assertTrue(convertedConfig.getInputSpecs().get("test-input").isPoolMessages());
    }

    @Test
    public void testAllowDisableSinkTimeout() {
        SinkConfig sinkConfig = createSinkConfig();
        sinkConfig.setInputSpecs(null);
        sinkConfig.setTopicsPattern("my-topic-*");
        LoadedFunctionPackage validatableFunction =
                new LoadedFunctionPackage(this.getClass().getClassLoader(), ConnectorDefinition.class);

        SinkConfigUtils.validateAndExtractDetails(sinkConfig, validatableFunction, null,
                true);
        sinkConfig.setTimeoutMs(null);
        SinkConfigUtils.validateAndExtractDetails(sinkConfig, validatableFunction, null,
                true);
        sinkConfig.setTimeoutMs(0L);
        SinkConfigUtils.validateAndExtractDetails(sinkConfig, validatableFunction, null,
                true);
    }

    @Test
    public void testConvertClientApi() throws IOException {
        SinkConfig sinkConfig = createSinkConfig();
        sinkConfig.setInputSpecs(new HashMap<>());
        sinkConfig.setInputs(Collections.singletonList("topic://public/default/in"));
        sinkConfig.setLogTopic(null);
        FunctionDetails functionDetails = SinkConfigUtils.convert(sinkConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
        assertThat(functionDetails.getClientApi()).isEqualTo(FunctionDetails.ClientApi.AUTO);
        assertThat(SinkConfigUtils.convertFromDetails(functionDetails).getClientApi()).isNull();

        sinkConfig.setClientApi(FunctionConfig.ClientApi.V5);
        sinkConfig.setRetainKeyOrdering(true);
        // a stream subscription cannot honor a processing timeout
        sinkConfig.setTimeoutMs(null);
        functionDetails = SinkConfigUtils.convert(sinkConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
        assertThat(functionDetails.getClientApi()).isEqualTo(FunctionDetails.ClientApi.V5);
        assertThat(SinkConfigUtils.convertFromDetails(functionDetails).getClientApi())
                .isEqualTo(FunctionConfig.ClientApi.V5);

        // ordered consumption of persistent:// inputs is not available with the V5 client
        sinkConfig.setInputs(Collections.singletonList("persistent://public/default/in"));
        assertThatThrownBy(() -> SinkConfigUtils.convert(sinkConfig,
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("needs topic:// (scalable) input topics");
    }

    @Test
    public void testMergeClientApi() {
        SinkConfig sinkConfig = createSinkConfig();
        SinkConfig mergedConfig = SinkConfigUtils.validateUpdate(sinkConfig,
                createUpdatedSinkConfig("clientApi", FunctionConfig.ClientApi.V5));
        assertThat(mergedConfig.getClientApi()).isEqualTo(FunctionConfig.ClientApi.V5);
    }
}
