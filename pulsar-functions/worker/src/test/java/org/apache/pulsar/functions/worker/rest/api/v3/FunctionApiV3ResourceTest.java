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
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.StreamingOutput;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.distributedlog.api.namespace.Namespace;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.pulsar.broker.authentication.AuthenticationParameters;
import org.apache.pulsar.common.functions.BatchingConfig;
import org.apache.pulsar.common.functions.ConsumerConfig;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.MemoryLimit;
import org.apache.pulsar.common.functions.ProducerConfig;
import org.apache.pulsar.common.functions.UpdateOptionsImpl;
import org.apache.pulsar.common.util.RestException;
import org.apache.pulsar.functions.proto.ConsumerSpec;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.FunctionMetaData;
import org.apache.pulsar.functions.proto.ProcessingGuarantees;
import org.apache.pulsar.functions.proto.ProducerSpec;
import org.apache.pulsar.functions.proto.SourceSpec;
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
    private static final String PACKAGE_NAME = "function://" + TENANT + "/" + NAMESPACE + "/" + FUNCTION;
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

        FunctionMetaData metaData = new FunctionMetaData();
        metaData.setPackageLocation().setPackagePath("builtin://data-generator");
        metaData.setTransformFunctionPackageLocation().setPackagePath("http://invalid");
        metaData.setFunctionDetails().setComponentType(FunctionDetails.ComponentType.SINK);
        when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(metaData);

        registerBuiltinConnector("data-generator", file);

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

        FunctionMetaData metaData = new FunctionMetaData();
        metaData.setPackageLocation().setPackagePath("builtin://exclamation");
        metaData.setTransformFunctionPackageLocation().setPackagePath("http://invalid");
        metaData.setFunctionDetails().setComponentType(FunctionDetails.ComponentType.FUNCTION);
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

        FunctionMetaData metaData = new FunctionMetaData();
        metaData.setPackageLocation().setPackagePath("http://invalid");
        metaData.setTransformFunctionPackageLocation().setPackagePath("builtin://exclamation");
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

    @SuppressWarnings("deprecation")
    @Test
    public void testGetFunctionSuccess() throws IOException {
        mockInstanceUtils();
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(FUNCTION))).thenReturn(true);

        FunctionDetails functionDetails = new FunctionDetails();
        functionDetails.setClassName(CLASS_NAME);
        functionDetails.setSink().setTopic(OUTPUT_TOPIC).setSerDeClassName(OUTPUT_SERDE_CLASS_NAME);
        functionDetails.setAutoAck(true);
        functionDetails.setName(FUNCTION);
        functionDetails.setNamespace(NAMESPACE);
        functionDetails.setProcessingGuarantees(ProcessingGuarantees.ATMOST_ONCE);
        functionDetails.setTenant(TENANT);
        functionDetails.setParallelism(PARALLELISM);
        SourceSpec sourceSpec = functionDetails.setSource();
        sourceSpec.setSubscriptionType(subscriptionType);
        for (Map.Entry<String, String> entry : TOPICS_TO_SER_DE_CLASS_NAME.entrySet()) {
            sourceSpec.putTopicsToSerDeClassName(entry.getKey(), entry.getValue());
        }
        FunctionMetaData metaData = new FunctionMetaData();
        metaData.setCreateTime(System.currentTimeMillis());
        metaData.setFunctionDetails().copyFrom(functionDetails);
        metaData.setPackageLocation().setPackagePath("/path/to/package");
        metaData.setVersion(1234);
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

    private FunctionMetaData updatePythonFunction(String existingPackage, InputStream input, String url,
                                                  FunctionConfig update) throws Exception {
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);
        mockedFunctionMetadata.setVersion(1);
        mockedFunctionMetadata.getFunctionDetails().setRuntime(FunctionDetails.Runtime.PYTHON);
        mockedFunctionMetadata.setPackageLocation().setPackagePath(existingPackage).setOriginalFileName("old.py");
        doAnswer(invocation -> {
            Files.writeString(Path.of(invocation.getArgument(1, String.class)), "print('old')");
            return null;
        }).when(mockedPackages).download(eq(existingPackage), anyString());

        updateFunction(TENANT, NAMESPACE, FUNCTION, input, input == null ? null : mockedFormData, url,
                update, null, null);
        ArgumentCaptor<FunctionMetaData> metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        return metadata.getValue();
    }

    @DataProvider
    public Object[][] existingPackages() {
        return new Object[][] {
                {PACKAGE_NAME + "@1", false},
                {"file:///missing/old.py", false},
                {"https://example.invalid/old.py", true}
        };
    }

    @Test(dataProvider = "existingPackages")
    public void testUpdateManagedFunctionWithReplacement(String packagePath, boolean externallyManaged)
            throws Exception {
        when(mockedRuntimeFactory.externallyManaged()).thenReturn(externallyManaged);
        when(mockedFormData.getFileName()).thenReturn("new.py");
        byte[] replacement = "print('new')".getBytes(StandardCharsets.UTF_8);
        doAnswer(invocation -> {
            // The worker deletes the temporary file when the update returns.
            assertThat(Files.readAllBytes(Path.of(invocation.getArgument(2, String.class)))).isEqualTo(replacement);
            return null;
        }).when(mockedPackages).upload(any(), anyString(), anyString());

        try (InputStream input = new ByteArrayInputStream(replacement)) {
            FunctionMetaData updated = updatePythonFunction(packagePath, input, null, new FunctionConfig());
            assertThat(updated.getVersion()).isEqualTo(2);
            assertThat(updated.getPackageLocation().getPackagePath()).isEqualTo(PACKAGE_NAME + "@2");
            assertThat(updated.getPackageLocation().getOriginalFileName()).isEqualTo("new.py");
        }
        verify(mockedPackages).upload(any(), eq(PACKAGE_NAME + "@2"), anyString());
        verify(mockedPackages, never()).download(anyString(), anyString());
    }

    @Test
    public void testUpdateManagedFunctionPrefersExplicitUrl() throws Exception {
        String url = PACKAGE_NAME + "@7";
        try (InputStream input = new ByteArrayInputStream("print('ignored')".getBytes(StandardCharsets.UTF_8))) {
            FunctionMetaData updated = updatePythonFunction(PACKAGE_NAME + "@1", input, url, new FunctionConfig());
            assertThat(updated.getPackageLocation().getPackagePath()).isEqualTo(url);
        }
        verify(mockedPackages).download(eq(url), anyString());
        verify(mockedPackages, never()).upload(any(), anyString(), anyString());
    }

    @Test
    public void testUpdateManagedFunctionConfigOnly() throws Exception {
        FunctionConfig update = new FunctionConfig();
        update.setParallelism(PARALLELISM + 1);

        FunctionMetaData updated = updatePythonFunction(PACKAGE_NAME + "@1", null, null, update);
        assertThat(updated.getVersion()).isEqualTo(2);
        assertThat(updated.getFunctionDetails().getParallelism()).isEqualTo(PARALLELISM + 1);
        assertThat(updated.getPackageLocation().getPackagePath()).isEqualTo(PACKAGE_NAME + "@1");
        assertThat(updated.getPackageLocation().getOriginalFileName()).isEqualTo("old.py");
        verify(mockedPackages, never()).upload(any(), anyString(), anyString());
    }

    @Test
    public void testUpdateBuiltinFunctionParallelism() {
        FunctionConfig update = new FunctionConfig();
        update.setParallelism(PARALLELISM + 1);
        FunctionMetaData updated = updateBuiltinFunction(update, null, null);

        assertThat(updated.getFunctionDetails().getParallelism()).isEqualTo(PARALLELISM + 1);
        assertThat(updated.getFunctionDetails().getBuiltin()).isEqualTo("exclamation");
        assertThat(updated.getPackageLocation().getPackagePath()).isEqualTo("builtin://exclamation");
    }

    @Test
    public void testUpdateBuiltinFunctionWithUpload() throws IOException {
        mockWorkerUtils();
        try (InputStream upload = new FileInputStream(getPulsarApiExamplesJar())) {
            FunctionMetaData updated = updateBuiltinFunction(new FunctionConfig(), upload, null);
            assertThat(updated.getFunctionDetails().getBuiltin()).isNullOrEmpty();
            assertThat(updated.getPackageLocation().getPackagePath()).startsWith(TENANT + "/" + NAMESPACE + "/");
            assertThat(updated.getPackageLocation().getOriginalFileName()).isEqualTo(mockedFormData.getFileName());
        }
    }

    @Test
    public void testUpdateBuiltinFunctionWithPackageUrl() {
        String url = getPulsarApiExamplesJar().toURI().toString();
        FunctionMetaData updated = updateBuiltinFunction(new FunctionConfig(), null, url);

        assertThat(updated.getFunctionDetails().getBuiltin()).isNullOrEmpty();
        assertThat(updated.getPackageLocation().getPackagePath()).isEqualTo(url);
    }

    private FunctionMetaData updateBuiltinFunction(FunctionConfig update, InputStream upload, String packageUrl) {
        registerBuiltinFunction("exclamation", getPulsarApiExamplesNar());
        FunctionConfig registration = createDefaultFunctionConfig();
        registration.setJar("builtin://exclamation");
        registerFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, registration);
        ArgumentCaptor<FunctionMetaData> metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);
        when(mockedManager.getFunctionMetaData(TENANT, NAMESPACE, FUNCTION)).thenReturn(metadata.getValue());

        updateFunction(TENANT, NAMESPACE, FUNCTION, upload, upload == null ? null : mockedFormData,
                packageUrl, update, null, null);
        verify(mockedManager, times(2)).updateFunctionOnLeader(metadata.capture(), eq(false));
        return metadata.getValue();
    }

    @DataProvider
    public Object[][] updatedSchemaProperties() {
        return new Object[][] {{"registered"}, {"updated"}};
    }

    @Test(dataProvider = "updatedSchemaProperties")
    public void testUpdateFunctionWithCustomSchemaInputsJson(String updatedProperty) {
        String topic = "test_src";
        String customSchemaInput = "{\"schemaType\":\"STRING\",\"schemaProperties\":{\"key\":\"%s\"}}";
        FunctionConfig registration = createDefaultFunctionConfig();
        registration.setCustomSerdeInputs(null);
        registration.setCustomSchemaInputs(Map.of(topic, String.format(customSchemaInput, "registered")));
        registerFunction(TENANT, NAMESPACE, FUNCTION, null, null, getPulsarApiExamplesNar().toURI().toString(),
                registration);
        ArgumentCaptor<FunctionMetaData> registered = ArgumentCaptor.forClass(FunctionMetaData.class);
        verify(mockedManager).updateFunctionOnLeader(registered.capture(), eq(false));

        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);
        when(mockedManager.getFunctionMetaData(TENANT, NAMESPACE, FUNCTION)).thenReturn(registered.getValue());
        FunctionConfig update = new FunctionConfig();
        update.setParallelism(PARALLELISM + 1);
        update.setCustomSchemaInputs(Map.of(topic, String.format(customSchemaInput, updatedProperty)));
        updateFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, update, null, null);

        ArgumentCaptor<FunctionMetaData> updated = ArgumentCaptor.forClass(FunctionMetaData.class);
        verify(mockedManager, times(2)).updateFunctionOnLeader(updated.capture(), eq(false));
        FunctionDetails details = updated.getValue().getFunctionDetails();
        assertThat(details.getParallelism()).isEqualTo(PARALLELISM + 1);
        ConsumerSpec inputSpec = details.getSource().getInputSpecs(topic);
        assertThat(inputSpec.getSchemaType()).isEqualTo("STRING");
        assertThat(inputSpec.getSchemaProperties("key")).isEqualTo(updatedProperty);
    }

    @DataProvider
    public Object[][] receiverQueueSizes() {
        return new Object[][] {{20}, {0}};
    }

    @Test(dataProvider = "receiverQueueSizes")
    public void testUpdateFunctionWithOnlyReceiverQueueSizeChange(int queueSize) {
        String topic = "test_src";
        String otherTopic = "persistent://public/default/test_src";
        SourceSpec existing = mockedFunctionMetadata.getFunctionDetails().getSource();
        existing.getInputSpecs(topic).setPoolMessages(true).setReceiverQueueSize().setValue(10);
        existing.getInputSpecs(otherTopic).setReceiverQueueSize().setValue(30);

        FunctionConfig update = new FunctionConfig();
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().receiverQueueSize(queueSize).build()));

        SourceSpec source = updateAndGetSource(update);
        assertThat(source.getInputSpecs(topic).hasReceiverQueueSize()).isTrue();
        assertThat(source.getInputSpecs(topic).getReceiverQueueSize().getValue()).isEqualTo(queueSize);
        assertThat(source.getInputSpecs(topic).isPoolMessages()).isTrue();
        assertThat(source.getInputSpecs(topic).getSerdeClassName()).isEqualTo(TopicSchema.DEFAULT_SERDE);
        assertThat(source.getInputSpecs(otherTopic)).isEqualTo(existing.getInputSpecs(otherTopic));
    }

    @Test
    public void testUpdateFunctionEnablesMessagePooling() {
        String topic = "test_src";
        FunctionConfig update = new FunctionConfig();
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().poolMessages(true).build()));

        assertThat(updateAndGetSource(update).getInputSpecs(topic).isPoolMessages()).isTrue();
    }

    @Test
    public void testUpdateFunctionSwitchesFromSerdeToSchema() {
        String topic = "test_src";
        FunctionConfig update = new FunctionConfig();
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().schemaType("STRING").build()));

        ConsumerSpec spec = updateAndGetSource(update).getInputSpecs(topic);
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
        ConsumerSpec existing = mockedFunctionMetadata.getFunctionDetails().getSource().getInputSpecs(topic);
        if (switchFromSchema) {
            existing.clearSerdeClassName().setSchemaType("STRING");
        }
        existing.setReceiverQueueSize().setValue(10);
        FunctionConfig update = new FunctionConfig();
        update.setCustomSerdeInputs(Map.of(topic, TopicSchema.DEFAULT_SERDE));
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().receiverQueueSize(20).build()));
        update.setParallelism(PARALLELISM + 1);

        ConsumerSpec result = updateAndGetSource(update).getInputSpecs(topic);
        assertThat(result.getReceiverQueueSize().getValue()).isEqualTo(20);
        assertThat(result.getSerdeClassName()).isEqualTo(TopicSchema.DEFAULT_SERDE);
        assertThat(result.getSchemaType()).isEmpty();
    }

    @Test
    public void testUpdateFunctionPreservesInputSpecWithCustomSchema() {
        String topic = "test_src";
        mockedFunctionMetadata.getFunctionDetails().getSource().getInputSpecs(topic)
                .setReceiverQueueSize().setValue(10);
        FunctionConfig update = new FunctionConfig();
        update.setCustomSchemaInputs(Map.of(topic, "STRING"));
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().receiverQueueSize(20).build()));

        ConsumerSpec result = updateAndGetSource(update).getInputSpecs(topic);
        assertThat(result.getReceiverQueueSize().getValue()).isEqualTo(20);
        assertThat(result.getSchemaType()).isEqualTo("STRING");
        assertThat(result.getSerdeClassName()).isEmpty();
    }

    @Test
    public void testUpdateFunctionPreservesInputSpecWhenRepeatingInput() {
        String topic = "test_src";
        mockedFunctionMetadata.getFunctionDetails().getSource().getInputSpecs(topic)
                .setReceiverQueueSize().setValue(10);
        FunctionConfig update = new FunctionConfig();
        update.setInputs(List.of(topic));
        update.setInputSpecs(Map.of(topic, ConsumerConfig.builder().receiverQueueSize(20).build()));

        ConsumerSpec result = updateAndGetSource(update).getInputSpecs(topic);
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
        ConsumerSpec existing = mockedFunctionMetadata.getFunctionDetails().getSource().getInputSpecs(pattern);
        existing.setIsRegexPattern(true).setPoolMessages(true).setReceiverQueueSize().setValue(10);
        FunctionConfig update = new FunctionConfig();
        update.setTopicsPattern(pattern);
        update.setInputSpecs(Map.of(pattern, spec));
        update.setParallelism(PARALLELISM + 1);

        ConsumerSpec result = updateAndGetSource(update).getInputSpecs(pattern);
        assertThat(result.isIsRegexPattern()).isTrue();
        assertThat(result.isPoolMessages()).isTrue();
        assertThat(result.getReceiverQueueSize().getValue()).isEqualTo(expectedSize);
    }

    @Test
    public void testUpdateFunctionResetsDefaults() {
        var details = mockedFunctionMetadata.getFunctionDetails();
        details.getSource().setCleanupSubscription(true);
        details.setUserConfig("{\"a\":\"b\"}");
        details.setRetryDetails().setMaxMessageRetries(5);
        details.setPulsarClientMemoryLimit().setLimitInBytes(1000000L);
        details.getSink().putSchemaProperties("key", "value");
        details.getSink().setProducerSpec().setUseThreadLocalProducers(true)
                .setBatchingSpec().setEnabled(true).setBatchingMaxMessages(50);
        FunctionConfig update = new FunctionConfig();
        update.setCleanupSubscription(false);
        update.setUserConfig(Map.of());
        update.setMaxMessageRetries(0);
        update.setPulsarClientMemoryLimit(new MemoryLimit().setPercentOfMaxDirectMemory(50.0));
        update.setProducerConfig(ProducerConfig.builder().useThreadLocalProducers(false)
                .batchingConfig(BatchingConfig.builder().enabled(false).build()).build());

        var result = updateAndGetDetails(update);
        assertThat(result.getSource().isCleanupSubscription()).isFalse();
        assertThat(result.getUserConfig()).isIn("", "{}");
        assertThat(result.getRetryDetails().getMaxMessageRetries()).isZero();
        assertThat(result.getPulsarClientMemoryLimit().getLimitInBytes()).isZero();
        assertThat(result.getPulsarClientMemoryLimit().getPercentOfMaxDirectMemory()).isEqualTo(50.0);
        assertThat(result.getSink().getSchemaProperties("key")).isEqualTo("value");
        var producer = result.getSink().getProducerSpec();
        assertThat(producer.isUseThreadLocalProducers()).isFalse();
        assertThat(producer.getBatchingSpec().isEnabled()).isFalse();
        assertThat(producer.getBatchingSpec().getBatchingMaxMessages()).isEqualTo(50);
    }

    @Test
    public void testUpdateFunctionKeepsTopicsPatternWhenAlsoListedInInputs() {
        String pattern = "test_src";
        mockedFunctionMetadata.getFunctionDetails().getSource().getInputSpecs(pattern).setIsRegexPattern(true);
        FunctionConfig update = new FunctionConfig();
        update.setInputs(List.of(pattern));
        update.setTopicsPattern(pattern);
        update.setParallelism(PARALLELISM + 1);

        assertThat(updateAndGetSource(update).getInputSpecs(pattern).isIsRegexPattern()).isTrue();
    }

    @Test
    public void testUpdateFunctionWithOnlyBatchBuilderChange() {
        mockedFunctionMetadata.getFunctionDetails().getSink().setProducerSpec()
                .setBatchBuilder("DEFAULT").setMaxPendingMessages(100);
        FunctionConfig update = new FunctionConfig();
        update.setBatchBuilder("KEY_BASED");

        ProducerSpec producerSpec = updateAndGetDetails(update).getSink().getProducerSpec();
        assertThat(producerSpec.getBatchBuilder()).isEqualTo("KEY_BASED");
        assertThat(producerSpec.getMaxPendingMessages()).isEqualTo(100);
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
        mockedFunctionMetadata.getFunctionDetails().getSource().setSkipToLatest(stored);
        FunctionConfig update = new FunctionConfig();
        update.setSkipToLatest(updated);
        if (changeParallelism) {
            update.setParallelism(PARALLELISM + 1);
        }

        assertThat(updateAndGetSource(update).isSkipToLatest()).isEqualTo(updated);
        assertThat(mockedFunctionMetadata.getFunctionDetails().getSource().isSkipToLatest())
                .as("existing metadata must not be modified").isEqualTo(stored);
    }

    @Test
    public void testUpdateFunctionKeepsSkipToLatestWhenOmitted() {
        mockedFunctionMetadata.getFunctionDetails().getSource().setSkipToLatest(true);
        FunctionConfig update = new FunctionConfig();
        update.setParallelism(PARALLELISM + 1);

        assertThat(updateAndGetSource(update).isSkipToLatest()).isTrue();
    }

    @DataProvider
    public Object[][] skipToLatestValues() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "skipToLatestValues", expectedExceptions = RestException.class,
            expectedExceptionsMessageRegExp = "Update contains no change")
    public void testUpdateFunctionWithStoredSkipToLatestIsNoChange(boolean stored) {
        mockedFunctionMetadata.getFunctionDetails().getSource().setSkipToLatest(stored);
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
        FunctionDetails existing = mockedFunctionMetadata.getFunctionDetails();
        existing.setRuntime(FunctionDetails.Runtime.PYTHON);
        existing.getSource().setTypeClassName("old.Input");
        existing.getSink().setTypeClassName("old.Output");
        FunctionConfig update = new FunctionConfig();
        update.setInputTypeClassName("new.Input");
        update.setOutputTypeClassName("new.Output");
        update.setParallelism(parallelism);

        FunctionDetails updated = updateAndGetDetails(update);
        assertThat(updated.getSource().getTypeClassName()).isEqualTo("new.Input");
        assertThat(updated.getSink().getTypeClassName()).isEqualTo("new.Output");
    }

    @Test
    public void testUpdateJavaFunctionKeepsTypeClassNamesOfPackage() {
        FunctionDetails existing = mockedFunctionMetadata.getFunctionDetails();
        existing.getSource().setTypeClassName(String.class.getName());
        existing.getSink().setTypeClassName(String.class.getName());
        FunctionConfig update = new FunctionConfig();
        update.setInputTypeClassName("new.Input");
        update.setOutputTypeClassName("new.Output");
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);
        assertThatThrownBy(() -> updateFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, update, null, null))
                .isInstanceOf(RestException.class)
                .hasMessage("Update contains no change");

        update.setParallelism(PARALLELISM + 1);
        FunctionDetails updated = updateAndGetDetails(update);
        assertThat(updated.getSource().getTypeClassName()).isEqualTo(String.class.getName());
        assertThat(updated.getSink().getTypeClassName()).isEqualTo(String.class.getName());
    }

    private SourceSpec updateAndGetSource(FunctionConfig update) {
        return updateAndGetDetails(update).getSource();
    }

    private FunctionDetails updateAndGetDetails(FunctionConfig update) {
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);
        mockedFunctionMetadata.setPackageLocation().setPackagePath(getPulsarApiExamplesNar().toURI().toString());
        updateFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, update, null, null);
        ArgumentCaptor<FunctionMetaData> metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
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
