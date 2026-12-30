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
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import com.google.gson.Gson;
import java.lang.reflect.Field;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.experimental.Accessors;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.common.functions.BatchingConfig;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.ProducerConfig;
import org.apache.pulsar.common.functions.Resources;
import org.apache.pulsar.common.io.BatchSourceConfig;
import org.apache.pulsar.common.io.ConnectorDefinition;
import org.apache.pulsar.common.io.SourceConfig;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.config.validation.ConfigValidationAnnotations;
import org.apache.pulsar.functions.api.Record;
import org.apache.pulsar.functions.proto.BatchingSpec;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.ProducerSpec;
import org.apache.pulsar.io.core.BatchSource;
import org.apache.pulsar.io.core.BatchSourceTriggerer;
import org.apache.pulsar.io.core.Source;
import org.apache.pulsar.io.core.SourceContext;
import org.json.JSONException;
import org.skyscreamer.jsonassert.JSONAssert;
import org.skyscreamer.jsonassert.JSONCompareMode;
import org.testng.annotations.Test;

/**
 * Unit test of {@link SourceConfigUtilsTest}.
 */
public class SourceConfigUtilsTest {

    @Data
    @Accessors(chain = true)
    @NoArgsConstructor
    public static class TestSourceConfig {
        @ConfigValidationAnnotations.NotNull
        private String configParameter;
    }

    class TestTriggerer implements BatchSourceTriggerer {

        @Override
        public void init(Map<String, Object> config, SourceContext sourceContext) throws Exception {

        }

        @Override
        public void start(Consumer<String> trigger) {

        }

        @Override
        public void stop() {

        }
    }

    static class TestSource implements Source<String> {

        @Override
        public void open(Map<String, Object> config, SourceContext sourceContext) {

        }

        @Override
        public Record<String> read() {
            return null;
        }

        @Override
        public void close() {

        }
    }

    static class TestBatchSource implements BatchSource<String> {

        @Override
        public void open(Map<String, Object> config, SourceContext context) {

        }

        @Override
        public void discover(Consumer<byte[]> taskEater) {

        }

        @Override
        public void prepare(byte[] task) {

        }

        @Override
        public Record<String> readNext() {
            return null;
        }

        @Override
        public void close() {

        }
    }

    @Test
    public void testConvertBackFidelity() {
        SourceConfig sourceConfig = createSourceConfig();
        FunctionDetails functionDetails = SourceConfigUtils.convert(sourceConfig,
                new SourceConfigUtils.ExtractedSourceDetails(null, null));
        SourceConfig convertedConfig = SourceConfigUtils.convertFromDetails(functionDetails);

        // add default resources
        sourceConfig.setResources(Resources.getDefaultResources());
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(convertedConfig)
        );
    }

    @Test
    public void testConvertBackFidelityWithBatch() {
        SourceConfig sourceConfig = createSourceConfigWithBatch();
        FunctionDetails functionDetails = SourceConfigUtils.convert(sourceConfig,
                new SourceConfigUtils.ExtractedSourceDetails(null, null));
        SourceConfig convertedConfig = SourceConfigUtils.convertFromDetails(functionDetails);

        // add default resources
        sourceConfig.setResources(Resources.getDefaultResources());
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(convertedConfig)
        );
    }

    @Test
    public void testMergeEqual() {
        SourceConfig sourceConfig = createSourceConfig();
        SourceConfig newSourceConfig = createSourceConfig();
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testBatchConfigMergeEqual() throws JSONException {
        SourceConfig sourceConfig = createSourceConfigWithBatch();
        SourceConfig newSourceConfig = createSourceConfigWithBatch();
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        JSONAssert.assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig),
                JSONCompareMode.STRICT
        );
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Function Names differ")
    public void testMergeDifferentName() {
        SourceConfig sourceConfig = createSourceConfig();
        SourceConfig newSourceConfig = createUpdatedSourceConfig("name", "Different");
        SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "Tenants differ")
    public void testMergeDifferentTenant() {
        SourceConfig sourceConfig = createSourceConfig();
        SourceConfig newSourceConfig = createUpdatedSourceConfig("tenant", "Different");
        SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
    }

    @Test(expectedExceptions = IllegalArgumentException.class, expectedExceptionsMessageRegExp = "Namespaces differ")
    public void testMergeDifferentNamespace() {
        SourceConfig sourceConfig = createSourceConfig();
        SourceConfig newSourceConfig = createUpdatedSourceConfig("namespace", "Different");
        SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
    }

    @Test
    public void testMergeDifferentClassName() {
        SourceConfig sourceConfig = createSourceConfig();
        SourceConfig newSourceConfig = createUpdatedSourceConfig("className", "Different");
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertEquals(
                mergedConfig.getClassName(),
                "Different"
        );
        mergedConfig.setClassName(sourceConfig.getClassName());
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Processing Guarantees cannot be altered")
    public void testMergeDifferentProcessingGuarantees() {
        SourceConfig sourceConfig = createSourceConfig();
        SourceConfig newSourceConfig = createUpdatedSourceConfig("processingGuarantees", EFFECTIVELY_ONCE);
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
    }

    @Test
    public void testMergeDifferentUserConfig() {
        SourceConfig sourceConfig = createSourceConfig();
        Map<String, String> myConfig = new HashMap<>();
        myConfig.put("MyKey", "MyValue");
        SourceConfig newSourceConfig = createUpdatedSourceConfig("configs", myConfig);
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertEquals(
                mergedConfig.getConfigs(),
                myConfig
        );
        mergedConfig.setConfigs(sourceConfig.getConfigs());
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentSecrets() {
        SourceConfig sourceConfig = createSourceConfig();
        Map<String, String> mySecrets = new HashMap<>();
        mySecrets.put("MyKey", "MyValue");
        SourceConfig newSourceConfig = createUpdatedSourceConfig("secrets", mySecrets);
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertEquals(
                mergedConfig.getSecrets(),
                mySecrets
        );
        mergedConfig.setSecrets(sourceConfig.getSecrets());
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentParallelism() {
        SourceConfig sourceConfig = createSourceConfig();
        SourceConfig newSourceConfig = createUpdatedSourceConfig("parallelism", 101);
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertEquals(
                mergedConfig.getParallelism(),
                Integer.valueOf(101)
        );
        mergedConfig.setParallelism(sourceConfig.getParallelism());
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentResources() {
        SourceConfig sourceConfig = createSourceConfig();
        Resources resources = new Resources();
        resources.setCpu(0.3);
        resources.setRam(1232L);
        resources.setDisk(123456L);
        SourceConfig newSourceConfig = createUpdatedSourceConfig("resources", resources);
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertEquals(
                mergedConfig.getResources(),
                resources
        );
        mergedConfig.setResources(sourceConfig.getResources());
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergePartialResourcesKeepsOmittedValues() throws Exception {
        SourceConfig sourceConfig = createSourceConfig();
        sourceConfig.setResources(new Resources(1.0, 2048L, 4096L));
        SourceConfig newSourceConfig = ObjectMapperFactory.getMapper().reader().readValue(
                "{\"tenant\":\"test-tenant\",\"namespace\":\"test-namespace\",\"name\":\"test-source\","
                        + "\"resources\":{\"disk\":8192}}", SourceConfig.class);
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertEquals(mergedConfig.getResources(), new Resources(1.0, 2048L, 8192L));
    }

    @Test
    public void testMergeRuntimeFlags() {
        SourceConfig sourceConfig = createSourceConfig();
        SourceConfig newFunctionConfig = createUpdatedSourceConfig("runtimeFlags", "-Dfoo=bar2");
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newFunctionConfig);
        assertEquals(
                mergedConfig.getRuntimeFlags(), "-Dfoo=bar2"
        );
        mergedConfig.setRuntimeFlags(sourceConfig.getRuntimeFlags());
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "DiscoverTriggerer class cannot be updated for batchsources")
    public void testMergeDifferentBatchTriggerer() {
        SourceConfig sourceConfig = createSourceConfigWithBatch();
        BatchSourceConfig batchSourceConfig = createBatchSourceConfig();
        batchSourceConfig.setDiscoveryTriggererClassName("SomeOtherClassName");
        SourceConfig newSourceConfig = createUpdatedSourceConfig("batchSourceConfig", batchSourceConfig);
        SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
    }

    @Test
    public void testMergeDifferentBatchSourceConfig() {
        SourceConfig sourceConfig = createSourceConfigWithBatch();
        BatchSourceConfig batchSourceConfig = createBatchSourceConfig();
        Map<String, Object> newConfig = new HashMap<>();
        newConfig.put("something", "different");
        batchSourceConfig.setDiscoveryTriggererConfig(newConfig);
        SourceConfig newSourceConfig = createUpdatedSourceConfig("batchSourceConfig", batchSourceConfig);
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertEquals(
                mergedConfig.getBatchSourceConfig().getDiscoveryTriggererConfig().get("something"),
                "different"
        );
        mergedConfig.getBatchSourceConfig().setDiscoveryTriggererConfig(
                sourceConfig.getBatchSourceConfig().getDiscoveryTriggererConfig());
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeWithoutBatchSourceConfig() throws JSONException {
        SourceConfig sourceConfig = createSourceConfigWithBatch();
        SourceConfig newSourceConfig = createUpdatedSourceConfig("parallelism", 101);
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertEquals(mergedConfig.getParallelism(), Integer.valueOf(101));
        assertEquals(mergedConfig.getBatchSourceConfig(), sourceConfig.getBatchSourceConfig());

        mergedConfig.setParallelism(sourceConfig.getParallelism());
        JSONAssert.assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig),
                JSONCompareMode.STRICT
        );
    }

    @Test(expectedExceptions = IllegalArgumentException.class,
            expectedExceptionsMessageRegExp = "Sources cannot be update between regular sources and batchsource")
    public void testMergeBatchSourceConfigIntoRegularSource() {
        SourceConfigUtils.validateUpdate(createSourceConfig(), createSourceConfigWithBatch());
    }

    @Test
    public void testMergeRegularSourceClassIntoBatchSource() {
        SourceConfig sourceConfig = createSourceConfigWithBatch();
        sourceConfig.setClassName(TestBatchSource.class.getName());
        sourceConfig.setSerdeClassName(null);
        LoadedFunctionPackage sourcePackage =
                new LoadedFunctionPackage(getClass().getClassLoader(), ConnectorDefinition.class);
        assertEquals(SourceConfigUtils.validateAndExtractDetails(sourceConfig, sourcePackage, false)
                .getSourceClassName(), TestBatchSource.class.getName());

        SourceConfig newSourceConfig = createUpdatedSourceConfig("className", TestSource.class.getName());
        newSourceConfig.setSerdeClassName(null);
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertThatThrownBy(() -> SourceConfigUtils.validateAndExtractDetails(mergedConfig, sourcePackage, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("batch source config is specified");
    }

    @Test
    public void testMergeDifferentProducerConfig() {
        SourceConfig sourceConfig = createSourceConfig();

        ProducerConfig producerConfig = new ProducerConfig();
        producerConfig.setMaxPendingMessages(100);
        producerConfig.setMaxPendingMessagesAcrossPartitions(1000);
        producerConfig.setUseThreadLocalProducers(true);
        producerConfig.setBatchBuilder("DEFAULT");
        producerConfig.setCompressionType(CompressionType.ZLIB);
        SourceConfig newSourceConfig = createUpdatedSourceConfig("producerConfig", producerConfig);

        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertEquals(
                mergedConfig.getProducerConfig(),
                producerConfig
        );
        mergedConfig.setProducerConfig(sourceConfig.getProducerConfig());
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testMergeDifferentLogTopic() {
        SourceConfig sourceConfig = createSourceConfig();
        SourceConfig newSourceConfig = createUpdatedSourceConfig("logTopic", "Different");
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig, newSourceConfig);
        assertEquals(
                mergedConfig.getLogTopic(),
                "Different"
        );
        mergedConfig.setLogTopic(sourceConfig.getLogTopic());
        assertEquals(
                new Gson().toJson(sourceConfig),
                new Gson().toJson(mergedConfig)
        );
    }

    @Test
    public void testValidateConfig() {
        SourceConfig sourceConfig = createSourceConfig();

        // Good config
        sourceConfig.getConfigs().put("configParameter", "Test");
        SourceConfigUtils.validateSourceConfig(sourceConfig, SourceConfigUtilsTest.TestSourceConfig.class);

        // Bad config
        sourceConfig.getConfigs().put("configParameter", null);
        Exception e = expectThrows(IllegalArgumentException.class,
                () -> SourceConfigUtils.validateSourceConfig(sourceConfig,
                        SourceConfigUtilsTest.TestSourceConfig.class));
        assertTrue(e.getMessage()
                .contains("Could not validate source config: Field 'configParameter' cannot be null!"));
    }

    @Test
    public void testSupportsBatchBuilderWhenProducerConfigIsNull() {
        SourceConfig sourceConfig = createSourceConfig();
        sourceConfig.setProducerConfig(null);
        sourceConfig.setBatchBuilder("KEY_BASED");
        FunctionDetails functionDetails =
                SourceConfigUtils.convert(sourceConfig,
                        new SourceConfigUtils.ExtractedSourceDetails(null, null));
        assertEquals(functionDetails.getSink().getProducerSpec().getBatchBuilder(), "KEY_BASED");
    }

    @Test
    public void testSupportsBatchBuilderWhenProducerConfigExists() {
        SourceConfig sourceConfig = createSourceConfig();
        sourceConfig.setBatchBuilder("KEY_BASED");
        sourceConfig.getProducerConfig().setMaxPendingMessages(123456);
        FunctionDetails functionDetails =
                SourceConfigUtils.convert(sourceConfig,
                        new SourceConfigUtils.ExtractedSourceDetails(null, null));
        assertEquals(functionDetails.getSink().getProducerSpec().getBatchBuilder(), "KEY_BASED");
        assertEquals(functionDetails.getSink().getProducerSpec().getMaxPendingMessages(), 123456);
    }

    @Test
    public void testSupportsBatchBuilderDefinedInProducerConfigWhenTopLevelBatchBuilderIsUndefined() {
        SourceConfig sourceConfig = createSourceConfig();
        sourceConfig.setBatchBuilder(null);
        sourceConfig.getProducerConfig().setBatchBuilder("KEY_BASED");
        FunctionDetails functionDetails =
                SourceConfigUtils.convert(sourceConfig,
                        new SourceConfigUtils.ExtractedSourceDetails(null, null));
        assertEquals(functionDetails.getSink().getProducerSpec().getBatchBuilder(), "KEY_BASED");
    }

    private SourceConfig createSourceConfigWithBatch() {
        SourceConfig sourceConfig = createSourceConfig();
        BatchSourceConfig batchSourceConfig = createBatchSourceConfig();
        sourceConfig.setBatchSourceConfig(batchSourceConfig);
        return sourceConfig;
    }

    private BatchSourceConfig createBatchSourceConfig() {
        BatchSourceConfig batchSourceConfig = new BatchSourceConfig();
        batchSourceConfig.setDiscoveryTriggererClassName(TestTriggerer.class.getName());
        Map<String, Object> batchConfig = new HashMap<>();
        batchConfig.put("foo", "bar");
        batchSourceConfig.setDiscoveryTriggererConfig(batchConfig);
        return batchSourceConfig;
    }

    private SourceConfig createSourceConfig() {
        SourceConfig sourceConfig = new SourceConfig();
        sourceConfig.setTenant("test-tenant");
        sourceConfig.setNamespace("test-namespace");
        sourceConfig.setName("test-source");
        sourceConfig.setArchive("builtin://jdbc");
        sourceConfig.setTopicName("test-output");
        sourceConfig.setSerdeClassName("test-serde");
        sourceConfig.setParallelism(1);
        sourceConfig.setRuntimeFlags("-DKerberos");
        sourceConfig.setProcessingGuarantees(FunctionConfig.ProcessingGuarantees.ATLEAST_ONCE);

        Map<String, String> consumerConfigs = new HashMap<>();
        consumerConfigs.put("security.protocal", "SASL_PLAINTEXT");
        Map<String, Object> configs = new HashMap<>();
        configs.put("topic", "kafka");
        configs.put("bootstrapServers", "server-1,server-2");
        configs.put("consumerConfigProperties", consumerConfigs);

        ProducerConfig producerConfig = new ProducerConfig();
        producerConfig.setMaxPendingMessages(100);
        producerConfig.setMaxPendingMessagesAcrossPartitions(1000);
        producerConfig.setUseThreadLocalProducers(true);
        producerConfig.setBatchBuilder("DEFAULT");
        producerConfig.setCompressionType(CompressionType.ZSTD);
        sourceConfig.setProducerConfig(producerConfig);

        sourceConfig.setConfigs(configs);
        sourceConfig.setLogTopic("log-topic");
        return sourceConfig;
    }

    private SourceConfig createUpdatedSourceConfig(String fieldName, Object fieldValue) {
        SourceConfig sourceConfig = createSourceConfig();
        Class<?> fClass = SourceConfig.class;
        try {
            Field chap = fClass.getDeclaredField(fieldName);
            chap.setAccessible(true);
            chap.set(sourceConfig, fieldValue);
        } catch (Exception e) {
            throw new RuntimeException("Something wrong with the test", e);
        }
        return sourceConfig;
    }

    @Test
    public void testConvertClientApi() {
        SourceConfig sourceConfig = createSourceConfig();
        sourceConfig.setTopicName("topic://public/default/out");
        sourceConfig.setLogTopic(null);
        FunctionDetails functionDetails = SourceConfigUtils.convert(sourceConfig,
                new SourceConfigUtils.ExtractedSourceDetails(null, null));
        assertThat(functionDetails.getClientApi()).isEqualTo(FunctionDetails.ClientApi.AUTO);
        assertThat(SourceConfigUtils.convertFromDetails(functionDetails).getClientApi()).isNull();

        sourceConfig.setTopicName("persistent://public/default/out");
        sourceConfig.setClientApi(FunctionConfig.ClientApi.V5);
        functionDetails = SourceConfigUtils.convert(sourceConfig,
                new SourceConfigUtils.ExtractedSourceDetails(null, null));
        assertThat(functionDetails.getClientApi()).isEqualTo(FunctionDetails.ClientApi.V5);
        assertThat(SourceConfigUtils.convertFromDetails(functionDetails).getClientApi())
                .isEqualTo(FunctionConfig.ClientApi.V5);

        sourceConfig.setProcessingGuarantees(EFFECTIVELY_ONCE);
        assertThatThrownBy(() -> SourceConfigUtils.convert(sourceConfig,
                new SourceConfigUtils.ExtractedSourceDetails(null, null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("EFFECTIVELY_ONCE");
    }

    @Test
    public void testUpdateProducerConfigWithoutBatchingConfig() {
        SourceConfig existing = createSourceConfig();
        BatchingConfig batching = BatchingConfig.builder().enabled(false).batchingMaxPublishDelayMs(50).build();
        existing.setProducerConfig(ProducerConfig.builder().batchingConfig(batching).build());
        SourceConfig update = new SourceConfig();
        update.setTenant(existing.getTenant());
        update.setNamespace(existing.getNamespace());
        update.setName(existing.getName());
        update.setProducerConfig(ProducerConfig.builder().maxPendingMessages(200).build());

        ProducerConfig merged = SourceConfigUtils.validateUpdate(existing, update).getProducerConfig();
        assertThat(merged.getMaxPendingMessages()).isEqualTo(200);
        assertThat(merged.getBatchingConfig()).isEqualTo(batching);
    }

    @Test
    public void testUpdateBatchingConfigMergesSuppliedFields() throws Exception {
        SourceConfig sourceConfig = createSourceConfig();
        sourceConfig.getProducerConfig().setBatchingConfig(BatchingConfig.builder()
                .enabled(false)
                .batchingMaxPublishDelayMs(50)
                .roundRobinRouterBatchingPartitionSwitchFrequency(7)
                .batchingMaxMessages(40)
                .batchingMaxBytes(1024)
                .batchBuilder("DEFAULT")
                .build());
        SourceConfigUtils.ExtractedSourceDetails sourceDetails =
                new SourceConfigUtils.ExtractedSourceDetails(null, null);
        SourceConfig existingConfig =
                SourceConfigUtils.convertFromDetails(SourceConfigUtils.convert(sourceConfig, sourceDetails));

        SourceConfig update = ObjectMapperFactory.getMapper().reader().readValue(
                "{\"tenant\":\"test-tenant\",\"namespace\":\"test-namespace\",\"name\":\"test-source\","
                        + "\"producerConfig\":{\"batchingConfig\":{\"batchingMaxMessages\":500}}}",
                SourceConfig.class);
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(existingConfig, update);

        ProducerSpec producerSpec =
                SourceConfigUtils.convert(mergedConfig, sourceDetails).getSink().getProducerSpec();
        assertThat(producerSpec.getBatchingSpec().isEnabled()).isFalse();
        assertThat(producerSpec.getBatchingSpec().getBatchingMaxPublishDelayMs()).isEqualTo(50);
        assertThat(producerSpec.getBatchingSpec().getBatchingMaxMessages()).isEqualTo(500);
        assertThat(producerSpec.getBatchingSpec().getBatchingMaxBytes()).isEqualTo(1024);
        assertThat(producerSpec.getBatchingSpec().getRoundRobinRouterBatchingPartitionSwitchFrequency())
                .isEqualTo(7);
        assertThat(producerSpec.getBatchingSpec().getBatchBuilder()).isEqualTo("DEFAULT");
        assertThat(producerSpec.getMaxPendingMessages()).isEqualTo(100);
        assertThat(producerSpec.getBatchBuilder()).isEqualTo("DEFAULT");
        assertThat(FunctionConfigUtils.convertProducerSpecToProducerConfig(producerSpec).getCompressionType())
                .isEqualTo(CompressionType.ZSTD);
    }

    @Test
    public void testUpdateBatchingConfigOverridesSuppliedFields() {
        SourceConfig sourceConfig = createSourceConfig();
        sourceConfig.getProducerConfig().setBatchingConfig(BatchingConfig.builder()
                .enabled(false)
                .batchingMaxPublishDelayMs(50)
                .batchingMaxMessages(40)
                .build());
        SourceConfigUtils.ExtractedSourceDetails sourceDetails =
                new SourceConfigUtils.ExtractedSourceDetails(null, null);
        SourceConfig existingConfig =
                SourceConfigUtils.convertFromDetails(SourceConfigUtils.convert(sourceConfig, sourceDetails));

        SourceConfig update = new SourceConfig();
        update.setTenant(existingConfig.getTenant());
        update.setNamespace(existingConfig.getNamespace());
        update.setName(existingConfig.getName());
        update.setProducerConfig(ProducerConfig.builder()
                .batchingConfig(BatchingConfig.builder()
                        .enabled(true)
                        .batchingMaxPublishDelayMs(20)
                        .build())
                .build());
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(existingConfig, update);

        BatchingSpec batchingSpec = SourceConfigUtils.convert(mergedConfig, sourceDetails)
                .getSink().getProducerSpec().getBatchingSpec();
        assertThat(batchingSpec.isEnabled()).isTrue();
        assertThat(batchingSpec.getBatchingMaxPublishDelayMs()).isEqualTo(20);
        assertThat(batchingSpec.getBatchingMaxMessages()).isEqualTo(40);
    }

    @Test
    public void testRegisterBatchingConfigDefaults() {
        SourceConfig sourceConfig = createSourceConfig();
        sourceConfig.getProducerConfig().setBatchingConfig(
                BatchingConfig.builder().batchingMaxMessages(500).build());

        BatchingSpec batchingSpec = SourceConfigUtils.convert(sourceConfig,
                        new SourceConfigUtils.ExtractedSourceDetails(null, null))
                .getSink().getProducerSpec().getBatchingSpec();
        assertThat(batchingSpec.isEnabled()).isTrue();
        assertThat(batchingSpec.getBatchingMaxPublishDelayMs()).isEqualTo(10);
        assertThat(batchingSpec.getBatchingMaxMessages()).isEqualTo(500);
    }

    @Test
    public void testMergeClientApi() {
        SourceConfig sourceConfig = createSourceConfig();
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(sourceConfig,
                createUpdatedSourceConfig("clientApi", FunctionConfig.ClientApi.V5));
        assertThat(mergedConfig.getClientApi()).isEqualTo(FunctionConfig.ClientApi.V5);
    }

    @Test
    public void testMergeBatchBuilder() {
        SourceConfigUtils.ExtractedSourceDetails sourceDetails =
                new SourceConfigUtils.ExtractedSourceDetails(null, null);
        // An update starts from the config read back from the metadata.
        SourceConfig existingConfig = SourceConfigUtils.convertFromDetails(
                SourceConfigUtils.convert(createSourceConfig(), sourceDetails));
        SourceConfig newConfig = new SourceConfig();
        newConfig.setTenant(existingConfig.getTenant());
        newConfig.setNamespace(existingConfig.getNamespace());
        newConfig.setName(existingConfig.getName());

        newConfig.setBatchBuilder("KEY_BASED");
        SourceConfig mergedConfig = SourceConfigUtils.validateUpdate(existingConfig, newConfig);
        assertThat(mergedConfig).isNotEqualTo(existingConfig);
        ProducerSpec producerSpec =
                SourceConfigUtils.convert(mergedConfig, sourceDetails).getSink().getProducerSpec();
        assertThat(producerSpec.getBatchBuilder()).isEqualTo("KEY_BASED");
        assertThat(producerSpec.getMaxPendingMessages()).isEqualTo(100);

        newConfig.setBatchBuilder("DEFAULT");
        assertThat(SourceConfigUtils.validateUpdate(existingConfig, newConfig)).isEqualTo(existingConfig);
    }
}
