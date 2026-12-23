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
package org.apache.pulsar.functions.worker.rest.api.v3;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import javax.ws.rs.core.Response;
import javax.ws.rs.core.StreamingOutput;
import org.apache.distributedlog.api.namespace.Namespace;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.pulsar.broker.authentication.AuthenticationParameters;
import org.apache.pulsar.common.functions.ConsumerConfig;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.UpdateOptionsImpl;
import org.apache.pulsar.common.util.RestException;
import org.apache.pulsar.functions.proto.Function;
import org.apache.pulsar.functions.source.TopicSchema;
import org.apache.pulsar.functions.utils.FunctionConfigUtils;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.functions.worker.WorkerUtils;
import org.apache.pulsar.functions.worker.rest.api.FunctionsImpl;
import org.glassfish.jersey.media.multipart.FormDataContentDisposition;
import org.mockito.ArgumentCaptor;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class FunctionApiV3ResourceTest extends AbstractFunctionApiResourceTest {
    private FunctionsImpl resource;
    @Override
    protected void doSetup() {
        super.doSetup();
        this.resource = spy(new FunctionsImpl(() -> mockedWorkerService));
    }

    protected void registerFunction(String tenant, String namespace, String function, InputStream inputStream,
                      FormDataContentDisposition details, String functionPkgUrl, FunctionConfig functionConfig) {
        resource.registerFunction(
                tenant,
                namespace,
                function,
                inputStream,
                details,
                functionPkgUrl,
                functionConfig,
                null);
    }
    protected void updateFunction(String tenant,
                                  String namespace,
                                  String functionName,
                                  InputStream uploadedInputStream,
                                  FormDataContentDisposition fileDetail,
                                  String functionPkgUrl,
                                  FunctionConfig functionConfig,
                                  AuthenticationParameters authParams,
                                  UpdateOptionsImpl updateOptions) {
        resource.updateFunction(tenant, namespace, functionName, uploadedInputStream, fileDetail, functionPkgUrl,
                functionConfig, authParams, updateOptions);
    }

    protected StreamingOutput downloadFunction(String tenant, String namespace, String componentName,
                                               AuthenticationParameters authParams, boolean transformFunction) {
        return resource.downloadFunction(tenant, namespace, componentName, authParams, transformFunction);
    }

    protected File downloadFunction(final String path, final AuthenticationParameters authParams) throws IOException {
        StreamingOutput streamingOutput = resource.downloadFunction(path, authParams);
        File pkgFile = File.createTempFile("testpkg", "nar");
        try (OutputStream output = new FileOutputStream(pkgFile)) {
            streamingOutput.write(output);
        }
        return pkgFile;
    }

    protected void testDeregisterFunctionMissingArguments(
            String tenant,
            String namespace,
            String function
    ) {
        resource.deregisterFunction(
                tenant,
                namespace,
                function,
                null);
    }

    protected void deregisterDefaultFunction() {
        resource.deregisterFunction(
                TENANT,
                NAMESPACE,
                FUNCTION,
                null);
    }

    protected void testGetFunctionMissingArguments(
            String tenant,
            String namespace,
            String function
    ) {
        resource.getFunctionInfo(
                tenant,
                namespace,
                function, null
        );

    }

    protected FunctionConfig getDefaultFunctionInfo() {
        return resource.getFunctionInfo(
                TENANT,
                NAMESPACE,
                FUNCTION,
                null
        );
    }

    protected void testListFunctionsMissingArguments(
            String tenant,
            String namespace
    ) {
        resource.listFunctions(
                tenant,
                namespace, null
        );

    }

    protected List<String> listDefaultFunctions() {
        return resource.listFunctions(
                TENANT,
                NAMESPACE, null
        );
    }

    @Test
    public void testRegisterFunctionRequiresConsumePermissionOnInputs() throws Exception {
        mockWorkerUtils();
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(false);
        ComponentRegistration registration = (inputTopics, topicsPattern, subscriptionName, authParams) -> {
            FunctionConfig functionConfig = createDefaultFunctionConfig();
            Map<String, String> customSerdeInputs = null;
            if (inputTopics != null) {
                customSerdeInputs = new LinkedHashMap<>();
                for (String inputTopic : inputTopics) {
                    customSerdeInputs.put(inputTopic, TopicSchema.DEFAULT_SERDE);
                }
            }
            functionConfig.setCustomSerdeInputs(customSerdeInputs);
            functionConfig.setTopicsPattern(topicsPattern);
            functionConfig.setSubName(subscriptionName);
            resource.registerFunction(TENANT, NAMESPACE, FUNCTION, mockedInputStream, mockedFormData, null,
                    functionConfig, authParams);
        };
        verifyRegistrationRequiresConsumePermissionOnInputs(FUNCTION, registration);
    }

    @Test
    public void testDownloadFunctionBuiltinConnectorByName() throws Exception {
        File file = getPulsarApiExamplesNar();
        WorkerConfig config = new WorkerConfig()
                .setUploadBuiltinSinksSources(false);
        when(mockedWorkerService.getWorkerConfig()).thenReturn(config);

        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(true);

        Function.FunctionMetaData metaData = Function.FunctionMetaData.newBuilder()
                .setPackageLocation(Function.PackageLocationMetaData.newBuilder().setPackagePath("builtin://cassandra"))
                .setTransformFunctionPackageLocation(
                        Function.PackageLocationMetaData.newBuilder().setPackagePath("http://invalid"))
                .setFunctionDetails(Function.FunctionDetails.newBuilder()
                        .setComponentType(Function.FunctionDetails.ComponentType.SINK)).build();
        when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(metaData);

        registerBuiltinConnector("cassandra", file);

        StreamingOutput streamOutput = downloadFunction(TENANT, NAMESPACE, FUNCTION,
                AuthenticationParameters.builder().build(), false);
        File pkgFile = File.createTempFile("testpkg", "nar");
        OutputStream output = new FileOutputStream(pkgFile);
        streamOutput.write(output);
        Assert.assertTrue(pkgFile.exists());
        Assert.assertEquals(file.length(), pkgFile.length());
        pkgFile.delete();
    }

    @Test
    public void testDownloadFunctionBuiltinFunctionByName() throws Exception {
        File file = getPulsarApiExamplesNar();
        WorkerConfig config = new WorkerConfig()
                .setUploadBuiltinSinksSources(false);
        when(mockedWorkerService.getWorkerConfig()).thenReturn(config);

        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(true);

        Function.FunctionMetaData metaData = Function.FunctionMetaData.newBuilder()
                .setPackageLocation(Function.PackageLocationMetaData.newBuilder()
                        .setPackagePath("builtin://exclamation"))
                .setTransformFunctionPackageLocation(
                        Function.PackageLocationMetaData.newBuilder().setPackagePath("http://invalid"))
                .setFunctionDetails(
                        Function.FunctionDetails.newBuilder()
                                .setComponentType(Function.FunctionDetails.ComponentType.FUNCTION))
                .build();
        when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(metaData);

        registerBuiltinFunction("exclamation", file);

        StreamingOutput streamOutput = downloadFunction(TENANT, NAMESPACE, FUNCTION,
                AuthenticationParameters.builder().build(), false);
        File pkgFile = File.createTempFile("testpkg", "nar");
        OutputStream output = new FileOutputStream(pkgFile);
        streamOutput.write(output);
        Assert.assertTrue(pkgFile.exists());
        Assert.assertEquals(file.length(), pkgFile.length());
        pkgFile.delete();
    }

    @Test
    public void testDownloadTransformFunctionByName() throws Exception {
        File file = getPulsarApiExamplesNar();

        WorkerConfig workerConfig = new WorkerConfig()
                .setUploadBuiltinSinksSources(false);
        when(mockedWorkerService.getWorkerConfig()).thenReturn(workerConfig);

        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(true);

        Function.FunctionMetaData metaData = Function.FunctionMetaData.newBuilder()
                .setPackageLocation(Function.PackageLocationMetaData.newBuilder().setPackagePath("http://invalid"))
                .setTransformFunctionPackageLocation(Function.PackageLocationMetaData.newBuilder()
                        .setPackagePath("builtin://exclamation"))
                .build();
        when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(metaData);

        registerBuiltinFunction("exclamation", file);

        StreamingOutput streamOutput = downloadFunction(TENANT, NAMESPACE, FUNCTION,
                AuthenticationParameters.builder().build(), true);
        File pkgFile = File.createTempFile("testpkg", "nar");
        OutputStream output = new FileOutputStream(pkgFile);
        streamOutput.write(output);
        Assert.assertTrue(pkgFile.exists());
        Assert.assertEquals(file.length(), pkgFile.length());
        pkgFile.delete();
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Function test-function doesn't"
            + " exist")
    public void testGetNotExistedFunction() throws IOException {
        try {
            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(false);
            getDefaultFunctionInfo();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.NOT_FOUND);
            throw re;
        }
    }

    @Test
    public void testGetFunctionSuccess() throws IOException {
        mockInstanceUtils();
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(true);

        Function.SinkSpec sinkSpec = Function.SinkSpec.newBuilder()
                .setTopic(OUTPUT_TOPIC)
                .setSerDeClassName(OUTPUT_SERDE_CLASS_NAME).build();
        Function.FunctionDetails functionDetails = Function.FunctionDetails.newBuilder()
                .setClassName(CLASS_NAME)
                .setSink(sinkSpec)
                .setAutoAck(true)
                .setName(FUNCTION)
                .setNamespace(NAMESPACE)
                .setProcessingGuarantees(Function.ProcessingGuarantees.ATMOST_ONCE)
                .setTenant(TENANT)
                .setParallelism(PARALLELISM)
                .setSource(Function.SourceSpec.newBuilder().setSubscriptionType(subscriptionType)
                        .putAllTopicsToSerDeClassName(TOPICS_TO_SER_DE_CLASS_NAME)).build();
        Function.FunctionMetaData metaData = Function.FunctionMetaData.newBuilder()
                .setCreateTime(System.currentTimeMillis())
                .setFunctionDetails(functionDetails)
                .setPackageLocation(Function.PackageLocationMetaData.newBuilder().setPackagePath("/path/to/package"))
                .setVersion(1234)
                .build();
        when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(metaData);

        FunctionConfig functionConfig = getDefaultFunctionInfo();
        assertEquals(
                FunctionConfigUtils.convertFromDetails(functionDetails),
                functionConfig);
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Function language runtime is "
            + "either not set or cannot be determined")
    public void testCreateFunctionWithoutSettingRuntime() throws Exception {
        Configurator.setRootLevel(Level.DEBUG);

        File file = getPulsarApiExamplesNar();
        String filePackageUrl = file.toURI().toString();
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(false);

        FunctionConfig functionConfig = new FunctionConfig();
        functionConfig.setTenant(TENANT);
        functionConfig.setNamespace(NAMESPACE);
        functionConfig.setName(FUNCTION);
        functionConfig.setClassName(CLASS_NAME);
        functionConfig.setParallelism(PARALLELISM);
        functionConfig.setCustomSerdeInputs(TOPICS_TO_SER_DE_CLASS_NAME);
        functionConfig.setOutput(OUTPUT_TOPIC);
        functionConfig.setOutputSerdeClassName(OUTPUT_SERDE_CLASS_NAME);
        registerFunction(TENANT, NAMESPACE, FUNCTION, null, null, filePackageUrl, functionConfig);

    }

    @DataProvider
    public Object[][] receiverQueueSizes() {
        return new Object[][] {{20}, {0}};
    }

    @Test(dataProvider = "receiverQueueSizes")
    public void testUpdateFunctionWithOnlyReceiverQueueSizeChange(int queueSize) {
        String topic = "test_src";
        String otherTopic = "persistent://public/default/test_src";
        updateExistingInputSpec(topic, spec -> spec.setPoolMessages(true).getReceiverQueueSizeBuilder().setValue(10));
        updateExistingInputSpec(otherTopic, spec -> spec.getReceiverQueueSizeBuilder().setValue(30));
        Function.SourceSpec existing = mockedFunctionMetadata.getFunctionDetails().getSource();

        FunctionConfig update = new FunctionConfig();
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().receiverQueueSize(queueSize).build()));

        Function.SourceSpec source = updateAndGetSource(update);
        assertThat(source.getInputSpecsOrThrow(topic).hasReceiverQueueSize()).isTrue();
        assertThat(source.getInputSpecsOrThrow(topic).getReceiverQueueSize().getValue()).isEqualTo(queueSize);
        assertThat(source.getInputSpecsOrThrow(topic).getPoolMessages()).isTrue();
        assertThat(source.getInputSpecsOrThrow(topic).getSerdeClassName()).isEqualTo(TopicSchema.DEFAULT_SERDE);
        assertThat(source.getInputSpecsOrThrow(otherTopic)).isEqualTo(existing.getInputSpecsOrThrow(otherTopic));
    }

    @Test
    public void testUpdateFunctionEnablesMessagePooling() {
        String topic = "test_src";
        FunctionConfig update = new FunctionConfig();
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().poolMessages(true).build()));

        assertThat(updateAndGetSource(update).getInputSpecsOrThrow(topic).getPoolMessages()).isTrue();
    }

    @Test
    public void testUpdateFunctionSwitchesFromSerdeToSchema() {
        String topic = "test_src";
        FunctionConfig update = new FunctionConfig();
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().schemaType("STRING").build()));

        Function.ConsumerSpec spec = updateAndGetSource(update).getInputSpecsOrThrow(topic);
        assertThat(spec.getSchemaType()).isEqualTo("STRING");
        assertThat(spec.getSerdeClassName()).isEmpty();
    }

    @DataProvider
    public Object[][] switchFromSchema() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "switchFromSchema")
    public void testUpdateFunctionPreservesInputSpecWithCustomSerde(boolean switchFromSchema) {
        String topic = "test_src";
        updateExistingInputSpec(topic, existing -> {
            if (switchFromSchema) {
                existing.clearSerdeClassName().setSchemaType("STRING");
            }
            existing.getReceiverQueueSizeBuilder().setValue(10);
        });
        FunctionConfig update = new FunctionConfig();
        update.setCustomSerdeInputs(Map.of(topic, TopicSchema.DEFAULT_SERDE));
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().receiverQueueSize(20).build()));
        update.setParallelism(PARALLELISM + 1);

        Function.ConsumerSpec result = updateAndGetSource(update).getInputSpecsOrThrow(topic);
        assertThat(result.getReceiverQueueSize().getValue()).isEqualTo(20);
        assertThat(result.getSerdeClassName()).isEqualTo(TopicSchema.DEFAULT_SERDE);
        assertThat(result.getSchemaType()).isEmpty();
    }

    @Test
    public void testUpdateFunctionPreservesInputSpecWithCustomSchema() {
        String topic = "test_src";
        updateExistingInputSpec(topic, existing -> existing.getReceiverQueueSizeBuilder().setValue(10));
        FunctionConfig update = new FunctionConfig();
        update.setCustomSchemaInputs(Map.of(topic, "STRING"));
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().receiverQueueSize(20).build()));

        Function.ConsumerSpec result = updateAndGetSource(update).getInputSpecsOrThrow(topic);
        assertThat(result.getReceiverQueueSize().getValue()).isEqualTo(20);
        assertThat(result.getSchemaType()).isEqualTo("STRING");
        assertThat(result.getSerdeClassName()).isEmpty();
    }

    @Test
    public void testUpdateFunctionPreservesInputSpecWhenRepeatingInput() {
        String topic = "test_src";
        updateExistingInputSpec(topic, existing -> existing.getReceiverQueueSizeBuilder().setValue(10));
        FunctionConfig update = new FunctionConfig();
        update.setInputs(List.of(topic));
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().receiverQueueSize(20).build()));

        Function.ConsumerSpec result = updateAndGetSource(update).getInputSpecsOrThrow(topic);
        assertThat(result.getReceiverQueueSize().getValue()).isEqualTo(20);
    }

    @DataProvider
    public Object[][] repeatedTopicsPatternSpecs() {
        return new Object[][] {
                {ConsumerConfig.builder().isRegexPattern(true).receiverQueueSize(20).build(), 20},
                {ConsumerConfig.builder().receiverQueueSize(20).build(), 20},
                {new ConsumerConfig(), 10}
        };
    }

    @Test(dataProvider = "repeatedTopicsPatternSpecs")
    public void testUpdateFunctionPreservesInputSpecWhenRepeatingTopicsPattern(ConsumerConfig spec, int expectedSize) {
        String pattern = "test_src";
        updateExistingInputSpec(pattern, existing -> existing.setIsRegexPattern(true).setPoolMessages(true)
                .getReceiverQueueSizeBuilder().setValue(10));
        FunctionConfig update = new FunctionConfig();
        update.setTopicsPattern(pattern);
        update.setInputSpecs(Map.of(pattern, spec));
        update.setParallelism(PARALLELISM + 1);

        Function.ConsumerSpec result = updateAndGetSource(update).getInputSpecsOrThrow(pattern);
        assertThat(result.getIsRegexPattern()).isTrue();
        assertThat(result.getPoolMessages()).isTrue();
        assertThat(result.getReceiverQueueSize().getValue()).isEqualTo(expectedSize);
    }

    @Test
    public void testUpdateFunctionKeepsTopicsPatternWhenAlsoListedInInputs() {
        String pattern = "test_src";
        updateExistingInputSpec(pattern, existing -> existing.setIsRegexPattern(true));
        FunctionConfig update = new FunctionConfig();
        update.setInputs(List.of(pattern));
        update.setTopicsPattern(pattern);
        update.setParallelism(PARALLELISM + 1);

        assertThat(updateAndGetSource(update).getInputSpecsOrThrow(pattern).getIsRegexPattern()).isTrue();
    }

    private void updateExistingInputSpec(String topic, Consumer<Function.ConsumerSpec.Builder> change) {
        Function.FunctionDetails.Builder details = mockedFunctionMetadata.getFunctionDetails().toBuilder();
        Function.ConsumerSpec.Builder spec = details.getSource().getInputSpecsOrThrow(topic).toBuilder();
        change.accept(spec);
        details.getSourceBuilder().putInputSpecs(topic, spec.build());
        setExistingMetadata(mockedFunctionMetadata.toBuilder().setFunctionDetails(details).build());
    }

    private Function.SourceSpec updateAndGetSource(FunctionConfig update) {
        return updateAndGetDetails(update).getSource();
    }

    @Test
    public void testUpdateBuiltinFunctionParallelism() {
        FunctionConfig update = new FunctionConfig();
        update.setParallelism(PARALLELISM + 1);
        Function.FunctionMetaData updated = updateBuiltinFunction(update, null, null);

        assertThat(updated.getFunctionDetails().getParallelism()).isEqualTo(PARALLELISM + 1);
        assertThat(updated.getFunctionDetails().getBuiltin()).isEqualTo("exclamation");
        assertThat(updated.getPackageLocation().getPackagePath()).isEqualTo("builtin://exclamation");
    }

    @Test
    public void testUpdateBuiltinFunctionWithUpload() throws IOException {
        mockWorkerUtils();
        try (InputStream upload = new FileInputStream(getPulsarApiExamplesNar())) {
            Function.FunctionMetaData updated = updateBuiltinFunction(new FunctionConfig(), upload, null);
            assertThat(updated.getFunctionDetails().getBuiltin()).isNullOrEmpty();
            assertThat(updated.getPackageLocation().getPackagePath()).startsWith(TENANT + "/" + NAMESPACE + "/");
            assertThat(updated.getPackageLocation().getOriginalFileName()).isEqualTo(mockedFormData.getFileName());
        }
    }

    @Test
    public void testUpdateBuiltinFunctionWithPackageUrl() {
        String url = getPulsarApiExamplesNar().toURI().toString();
        Function.FunctionMetaData updated = updateBuiltinFunction(new FunctionConfig(), null, url);

        assertThat(updated.getFunctionDetails().getBuiltin()).isNullOrEmpty();
        assertThat(updated.getPackageLocation().getPackagePath()).isEqualTo(url);
    }

    private Function.FunctionMetaData updateBuiltinFunction(FunctionConfig update, InputStream upload,
                                                            String packageUrl) {
        registerBuiltinFunction("exclamation", getPulsarApiExamplesNar());
        FunctionConfig registration = createDefaultFunctionConfig();
        registration.setJar("builtin://exclamation");
        registerFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, registration);
        ArgumentCaptor<Function.FunctionMetaData> metadata = ArgumentCaptor.forClass(Function.FunctionMetaData.class);
        verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);
        when(mockedManager.getFunctionMetaData(TENANT, NAMESPACE, FUNCTION)).thenReturn(metadata.getValue());

        updateFunction(TENANT, NAMESPACE, FUNCTION, upload, upload == null ? null : mockedFormData,
                packageUrl, update, null, null);
        verify(mockedManager, times(2)).updateFunctionOnLeader(metadata.capture(), eq(false));
        return metadata.getValue();
    }

    @Test
    public void testUpdateFunctionWithOnlyBatchBuilderChange() {
        Function.FunctionDetails.Builder details = mockedFunctionMetadata.getFunctionDetails().toBuilder();
        details.getSinkBuilder().getProducerSpecBuilder().setBatchBuilder("DEFAULT").setMaxPendingMessages(100);
        setExistingMetadata(mockedFunctionMetadata.toBuilder().setFunctionDetails(details).build());
        FunctionConfig update = new FunctionConfig();
        update.setBatchBuilder("KEY_BASED");

        Function.ProducerSpec producerSpec = updateAndGetDetails(update).getSink().getProducerSpec();
        assertThat(producerSpec.getBatchBuilder()).isEqualTo("KEY_BASED");
        assertThat(producerSpec.getMaxPendingMessages()).isEqualTo(100);
    }

    private void setExistingSkipToLatest(boolean skipToLatest) {
        Function.FunctionDetails.Builder details = mockedFunctionMetadata.getFunctionDetails().toBuilder();
        details.getSourceBuilder().setSkipToLatest(skipToLatest);
        setExistingMetadata(mockedFunctionMetadata.toBuilder().setFunctionDetails(details).build());
    }

    @DataProvider
    public Object[][] changedSkipToLatest() {
        return new Object[][] {
                // stored value, updated value, whether another field changes too
                {false, true, false},
                {false, true, true},
                {true, false, false},
                {true, false, true}
        };
    }

    @Test(dataProvider = "changedSkipToLatest")
    public void testUpdateFunctionStoresChangedSkipToLatest(boolean stored, boolean updated,
                                                            boolean changeParallelism) {
        setExistingSkipToLatest(stored);
        FunctionConfig update = new FunctionConfig();
        update.setSkipToLatest(updated);
        if (changeParallelism) {
            update.setParallelism(PARALLELISM + 1);
        }

        assertThat(updateAndGetDetails(update).getSource().getSkipToLatest()).isEqualTo(updated);
    }

    @Test
    public void testUpdateFunctionKeepsSkipToLatestWhenOmitted() {
        setExistingSkipToLatest(true);
        FunctionConfig update = new FunctionConfig();
        update.setParallelism(PARALLELISM + 1);

        assertThat(updateAndGetDetails(update).getSource().getSkipToLatest()).isTrue();
    }

    @DataProvider
    public Object[][] skipToLatestValues() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "skipToLatestValues", expectedExceptions = RestException.class,
            expectedExceptionsMessageRegExp = "Update contains no change")
    public void testUpdateFunctionWithStoredSkipToLatestIsNoChange(boolean stored) {
        setExistingSkipToLatest(stored);
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);
        FunctionConfig update = new FunctionConfig();
        update.setSkipToLatest(stored);

        updateFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, update, null, null);
    }

    @DataProvider
    public Object[][] updatedParallelism() {
        return new Object[][] {{null}, {PARALLELISM + 1}};
    }

    @Test(dataProvider = "updatedParallelism")
    public void testUpdatePythonFunctionStoresChangedTypeClassNames(Integer parallelism) {
        setExistingTypeClassNames(Function.FunctionDetails.Runtime.PYTHON, "old.Input", "old.Output");
        FunctionConfig update = new FunctionConfig();
        update.setInputTypeClassName("new.Input");
        update.setOutputTypeClassName("new.Output");
        update.setParallelism(parallelism);

        Function.FunctionDetails updated = updateAndGetDetails(update);
        assertThat(updated.getSource().getTypeClassName()).isEqualTo("new.Input");
        assertThat(updated.getSink().getTypeClassName()).isEqualTo("new.Output");
    }

    @Test
    public void testUpdateJavaFunctionKeepsTypeClassNamesOfPackage() {
        setExistingTypeClassNames(Function.FunctionDetails.Runtime.JAVA, String.class.getName(),
                String.class.getName());
        FunctionConfig update = new FunctionConfig();
        update.setInputTypeClassName("new.Input");
        update.setOutputTypeClassName("new.Output");
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);
        assertThatThrownBy(() -> updateFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, update, null, null))
                .isInstanceOf(RestException.class)
                .hasMessage("Update contains no change");

        update.setParallelism(PARALLELISM + 1);
        Function.FunctionDetails updated = updateAndGetDetails(update);
        assertThat(updated.getSource().getTypeClassName()).isEqualTo(String.class.getName());
        assertThat(updated.getSink().getTypeClassName()).isEqualTo(String.class.getName());
    }

    private void setExistingTypeClassNames(Function.FunctionDetails.Runtime runtime, String input, String output) {
        Function.FunctionDetails.Builder details = mockedFunctionMetadata.getFunctionDetails().toBuilder();
        details.setRuntime(runtime);
        details.getSourceBuilder().setTypeClassName(input);
        details.getSinkBuilder().setTypeClassName(output);
        setExistingMetadata(mockedFunctionMetadata.toBuilder().setFunctionDetails(details).build());
    }

    private void setExistingMetadata(Function.FunctionMetaData metadata) {
        mockedFunctionMetadata = metadata;
        when(mockedManager.getFunctionMetaData(any(), any(), any())).thenReturn(metadata);
    }

    private Function.FunctionDetails updateAndGetDetails(FunctionConfig update) {
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);
        setExistingMetadata(mockedFunctionMetadata.toBuilder()
                .setPackageLocation(Function.PackageLocationMetaData.newBuilder()
                        .setPackagePath(getPulsarApiExamplesNar().toURI().toString()))
                .build());
        updateFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, update, null, null);
        ArgumentCaptor<Function.FunctionMetaData> metadata = ArgumentCaptor.forClass(Function.FunctionMetaData.class);
        verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        return metadata.getValue().getFunctionDetails();
    }

    @Test
    public void testUpdateSourceWithNoChange() throws IOException {
        mockWorkerUtils();

        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(true);
        FunctionConfig funcConfig = createDefaultFunctionConfig();

        // config has not changes and don't update auth, should fail
        try {
            updateFunction(
                    funcConfig.getTenant(),
                    funcConfig.getNamespace(),
                    funcConfig.getName(),
                    null,
                    mockedFormData,
                    null,
                    funcConfig,
                    null,
                    null);
            fail("Update without changes should fail");
        } catch (RestException e) {
            assertThat(e.getMessage()).contains("Update contains no change");
        }

        try {
            UpdateOptionsImpl updateOptions = new UpdateOptionsImpl();
            updateOptions.setUpdateAuthData(false);
            updateFunction(
                    funcConfig.getTenant(),
                    funcConfig.getNamespace(),
                    funcConfig.getName(),
                    null,
                    mockedFormData,
                    null,
                    funcConfig,
                    null,
                    updateOptions);
            fail("Update without changes should fail");
        } catch (RestException e) {
            assertTrue(e.getMessage().contains("Update contains no change"));
        }

        // no changes but set the auth-update flag to true, should not fail
        UpdateOptionsImpl updateOptions = new UpdateOptionsImpl();
        updateOptions.setUpdateAuthData(true);
        updateFunction(
                funcConfig.getTenant(),
                funcConfig.getNamespace(),
                funcConfig.getName(),
                null,
                mockedFormData,
                null,
                funcConfig,
                null,
                updateOptions);
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Function config is not provided")
    public void testMissingFunctionConfig() throws IOException {
        registerFunction(TENANT, NAMESPACE, FUNCTION, mockedInputStream, mockedFormData, null, null);
    }

    /*
        Externally managed runtime,
        uploadBuiltinSinksSources == false
        Make sure uploadFileToBookkeeper is not called
        */
    @Test
    public void testRegisterFunctionSuccessK8sNoUpload() throws Exception {
        mockedWorkerService.getWorkerConfig().setUploadBuiltinSinksSources(false);

        mockStatic(WorkerUtils.class, ctx -> {
            ctx.when(() -> WorkerUtils.uploadFileToBookkeeper(
                            anyString(),
                            any(File.class),
                            any(Namespace.class)))
                    .thenThrow(new RuntimeException("uploadFileToBookkeeper triggered"));

        });

        registerBuiltinFunction("exclamation", getPulsarApiExamplesNar());
        when(mockedRuntimeFactory.externallyManaged()).thenReturn(true);
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(false);

        FunctionConfig functionConfig = createDefaultFunctionConfig();
        functionConfig.setJar("builtin://exclamation");

        registerFunction(TENANT, NAMESPACE, FUNCTION, null, mockedFormData, null, functionConfig);
    }

    /*
        Externally managed runtime,
        uploadBuiltinSinksSources == true
        Make sure uploadFileToBookkeeper is called
        */
    @Test
    public void testRegisterFunctionSuccessK8sWithUpload() throws Exception {
        final String injectedErrMsg = "uploadFileToBookkeeper triggered";
        mockedWorkerService.getWorkerConfig().setUploadBuiltinSinksSources(true);

        mockStatic(WorkerUtils.class, ctx -> {
            ctx.when(() -> WorkerUtils.uploadFileToBookkeeper(
                            anyString(),
                            any(File.class),
                            any(Namespace.class)))
                    .thenThrow(new RuntimeException(injectedErrMsg));

        });

        registerBuiltinFunction("exclamation", getPulsarApiExamplesNar());
        when(mockedRuntimeFactory.externallyManaged()).thenReturn(true);
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(false);

        FunctionConfig functionConfig = createDefaultFunctionConfig();
        functionConfig.setJar("builtin://exclamation");

        try {
            registerFunction(TENANT, NAMESPACE, FUNCTION, null, mockedFormData, null, functionConfig);
            Assert.fail();
        } catch (RuntimeException e) {
            Assert.assertEquals(e.getMessage(), injectedErrMsg);
        }
    }

}
