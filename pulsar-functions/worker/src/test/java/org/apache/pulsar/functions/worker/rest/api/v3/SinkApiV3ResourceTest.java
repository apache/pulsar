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

import static org.apache.pulsar.functions.proto.ProcessingGuarantees.ATLEAST_ONCE;
import static org.apache.pulsar.functions.source.TopicSchema.DEFAULT_SERDE;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.eq;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Lists;
import jakarta.ws.rs.core.Response;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import org.apache.distributedlog.api.namespace.Namespace;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.pulsar.broker.authentication.AuthenticationParameters;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.common.functions.ConsumerConfig;
import org.apache.pulsar.common.functions.UpdateOptionsImpl;
import org.apache.pulsar.common.functions.Utils;
import org.apache.pulsar.common.io.SinkConfig;
import org.apache.pulsar.common.util.RestException;
import org.apache.pulsar.functions.api.SerDe;
import org.apache.pulsar.functions.api.examples.RecordFunction;
import org.apache.pulsar.functions.api.utils.IdentityFunction;
import org.apache.pulsar.functions.instance.InstanceUtils;
import org.apache.pulsar.functions.proto.ConsumerSpec;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.FunctionMetaData;
import org.apache.pulsar.functions.proto.SourceSpec;
import org.apache.pulsar.functions.proto.SubscriptionPosition;
import org.apache.pulsar.functions.proto.SubscriptionType;
import org.apache.pulsar.functions.utils.SinkConfigUtils;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.functions.worker.WorkerUtils;
import org.apache.pulsar.functions.worker.rest.api.SinksImpl;
import org.glassfish.jersey.media.multipart.FormDataContentDisposition;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Unit test of {@link SinksApiV3Resource}.
 */
public class SinkApiV3ResourceTest extends AbstractFunctionsResourceTest {

    private static final String sink = "test-sink";

    private SinksImpl resource;

    @Override
    protected void doSetup() {
        this.resource = spy(new SinksImpl(() -> mockedWorkerService));
    }

    @Override
    protected void customizeWorkerConfig(WorkerConfig workerConfig, Method method) {
        if (method.getName().contains("Upload") || method.getName().contains("BKPackage")) {
            workerConfig.setFunctionsWorkerEnablePackageManagement(false);
        }
    }
    @Override
    protected FunctionDetails.ComponentType getComponentType() {
        return FunctionDetails.ComponentType.SINK;
    }

    @Override
    protected File getDefaultNarFile() {
        return getPulsarIODataGenNar();
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Tenant is not provided")
    public void testRegisterSinkMissingTenant() {
        try {
            testRegisterSinkMissingArguments(
                    null,
                    NAMESPACE,
                    sink,
                    mockedInputStream,
                    mockedFormData,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    DATA_GENERATOR_PRINT_SINK,
                    PARALLELISM,
                    null
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Namespace is not provided")
    public void testRegisterSinkMissingNamespace() {
        try {
            testRegisterSinkMissingArguments(
                    TENANT,
                    null,
                    sink,
                    mockedInputStream,
                    mockedFormData,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    DATA_GENERATOR_PRINT_SINK,
                    PARALLELISM,
                    null
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink name is not provided")
    public void testRegisterSinkMissingSinkName() {
        try {
            testRegisterSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    null,
                    mockedInputStream,
                    mockedFormData,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    DATA_GENERATOR_PRINT_SINK,
                    PARALLELISM,
                    null);
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink package is not provided")
    public void testRegisterSinkMissingPackage() {
        try {
            testRegisterSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    sink,
                    null,
                    mockedFormData,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    null,
                    PARALLELISM,
                    null
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink class UnknownClass not "
            + "found")
    public void testRegisterSinkWrongClassName() {
        mockInstanceUtils();
        try {
            testRegisterSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    sink,
                    mockedInputStream,
                    mockedFormData,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    "UnknownClass",
                    PARALLELISM,
                    null
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink package doesn't contain "
            + "the META-INF/services/pulsar-io.yaml file.")
    public void testRegisterSinkMissingPackageDetails() {
        mockInstanceUtils();
        try {
            testRegisterSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    sink,
                    mockedInputStream,
                    null,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    null,
                    PARALLELISM,
                    null
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Failed to extract sink class "
            + "from archive")
    public void testRegisterSinkInvalidJarNoSink() throws IOException {
        mockInstanceUtils();
        try {
            try (FileInputStream inputStream = new FileInputStream(getPulsarApiExamplesNar())) {
                testRegisterSinkMissingArguments(
                        TENANT,
                        NAMESPACE,
                        sink,
                        inputStream,
                        mockedFormData,
                        TOPICS_TO_SER_DE_CLASS_NAME,
                        null,
                        PARALLELISM,
                        null
                );
            }
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Must specify at least one "
            + "topic of input via topicToSerdeClassName, topicsPattern, topicToSchemaType or inputSpecs")
    public void testRegisterSinkNoInput() throws IOException {
        mockInstanceUtils();
        try {
            try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
                testRegisterSinkMissingArguments(
                        TENANT,
                        NAMESPACE,
                        sink,
                        inputStream,
                        mockedFormData,
                        null,
                        DATA_GENERATOR_PRINT_SINK,
                        PARALLELISM,
                        null
                );
            }
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink parallelism must be a "
            + "positive number")
    public void testRegisterSinkNegativeParallelism() throws IOException {
        mockInstanceUtils();
        try {
            try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
                testRegisterSinkMissingArguments(
                        TENANT,
                        NAMESPACE,
                        sink,
                        inputStream,
                        mockedFormData,
                        TOPICS_TO_SER_DE_CLASS_NAME,
                        DATA_GENERATOR_PRINT_SINK,
                        -2,
                        null
                );
            }
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink parallelism must be a "
            + "positive number")
    public void testRegisterSinkZeroParallelism() throws IOException {
        mockInstanceUtils();
        try {
            try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
                testRegisterSinkMissingArguments(
                        TENANT,
                        NAMESPACE,
                        sink,
                        inputStream,
                        mockedFormData,
                        TOPICS_TO_SER_DE_CLASS_NAME,
                        DATA_GENERATOR_PRINT_SINK,
                        0,
                        null
                );
            }
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Encountered error .*. when "
            + "getting Sink package from .*")
    public void testRegisterSinkHttpUrl() {
        try {
            testRegisterSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    sink,
                    null,
                    null,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    DATA_GENERATOR_PRINT_SINK,
                    PARALLELISM,
                    "http://localhost:1234/test"
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    private void testRegisterSinkMissingArguments(
            String tenant,
            String namespace,
            String sink,
            InputStream inputStream,
            FormDataContentDisposition details,
            Map<String, String> inputTopicMap,
            String className,
            Integer parallelism,
            String pkgUrl) {
        SinkConfig sinkConfig = new SinkConfig();
        if (tenant != null) {
            sinkConfig.setTenant(tenant);
        }
        if (namespace != null) {
            sinkConfig.setNamespace(namespace);
        }
        if (sink != null) {
            sinkConfig.setName(sink);
        }
        if (inputTopicMap != null) {
            sinkConfig.setTopicToSerdeClassName(inputTopicMap);
        }
        if (className != null) {
            sinkConfig.setClassName(className);
        }
        if (parallelism != null) {
            sinkConfig.setParallelism(parallelism);
        }

        resource.registerSink(
                tenant,
                namespace,
                sink,
                inputStream,
                details,
                pkgUrl,
                sinkConfig,
                null);

    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink config is not provided")
    public void testMissingSinkConfig() {
        resource.registerSink(
                TENANT,
                NAMESPACE,
                sink,
                mockedInputStream,
                mockedFormData,
                null,
                null,
                null);
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink config is not provided")
    public void testUpdateMissingSinkConfig() {
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);
        resource.updateSink(
                TENANT,
                NAMESPACE,
                sink,
                mockedInputStream,
                mockedFormData,
                null,
                null,
                null, null);
    }

    private void registerDefaultSink() throws IOException {
        registerDefaultSinkWithPackageUrl(null);
    }

    private void registerDefaultSinkWithPackageUrl(String packageUrl) throws IOException {
        SinkConfig sinkConfig = createDefaultSinkConfig();
        try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
            resource.registerSink(
                    TENANT,
                    NAMESPACE,
                    sink,
                    inputStream,
                    mockedFormData,
                    packageUrl,
                    sinkConfig,
                    null);
        }
    }

    @Test
    public void testRegisterSinkRequiresConsumePermissionOnInputs() throws Exception {
        mockInstanceUtils();
        mockWorkerUtils();
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);
        ComponentRegistration registration = (inputTopics, topicsPattern, subscriptionName, authParams) -> {
            SinkConfig sinkConfig = createDefaultSinkConfig();
            sinkConfig.setTopicToSerdeClassName(null);
            sinkConfig.setInputs(inputTopics);
            sinkConfig.setTopicsPattern(topicsPattern);
            sinkConfig.setSourceSubscriptionName(subscriptionName);
            try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
                resource.registerSink(TENANT, NAMESPACE, sink, inputStream, mockedFormData, null, sinkConfig,
                        authParams);
            }
        };
        verifyRegistrationRequiresConsumePermissionOnInputs(sink, registration);
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink test-sink already exists")
    public void testRegisterExistedSink() throws IOException {
        try {
            Configurator.setRootLevel(Level.DEBUG);

            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

            registerDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "upload failure")
    public void testRegisterSinkUploadFailure() throws Exception {
        mockInstanceUtils();
        try {
            mockWorkerUtils(ctx -> {
                    ctx.when(() -> WorkerUtils.uploadFileToBookkeeper(
                            anyString(),
                            any(File.class),
                            any(Namespace.class)))
                            .thenThrow(new IOException("upload failure"));
            });

            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);

            registerDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.INTERNAL_SERVER_ERROR);
            throw re;
        }
    }

    @Test
    public void testRegisterSinkSuccess() throws Exception {
        mockInstanceUtils();
        mockWorkerUtils();

        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);

        registerDefaultSink();
    }

    @Test
    public void testRegisterSinkConflictingFields() throws Exception {
        mockInstanceUtils();
        mockWorkerUtils();

        String actualTenant = "DIFFERENT_TENANT";
        String actualNamespace = "DIFFERENT_NAMESPACE";
        String actualName = "DIFFERENT_NAME";
        this.namespaceList.add(actualTenant + "/" + actualNamespace);

        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);
        when(mockedManager.containsFunction(eq(actualTenant), eq(actualNamespace), eq(actualName))).thenReturn(false);

        SinkConfig sinkConfig = createDefaultSinkConfig();
        try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
            resource.registerSink(
                    actualTenant,
                    actualNamespace,
                    actualName,
                    inputStream,
                    mockedFormData,
                    null,
                    sinkConfig,
                    null);
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "sink failed to register")
    public void testRegisterSinkFailure() throws Exception {
        mockInstanceUtils();
        try {
            mockWorkerUtils();

            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);

            doThrow(new IllegalArgumentException("sink failed to register"))
                    .when(mockedManager).updateFunctionOnLeader(any(FunctionMetaData.class), Mockito.anyBoolean());

            registerDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Function registration "
            + "interrupted")
    public void testRegisterSinkInterrupted() throws Exception {
        mockInstanceUtils();
        try {
            mockWorkerUtils();

            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);

            doThrow(new IllegalStateException("Function registration interrupted"))
                    .when(mockedManager).updateFunctionOnLeader(any(FunctionMetaData.class), Mockito.anyBoolean());

            registerDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.INTERNAL_SERVER_ERROR);
            throw re;
        }
    }

    @Test(timeOut = 20000)
    public void testRegisterSinkSuccessWithPackageName() throws IOException {
        mockInstanceUtils();
        registerDefaultSinkWithPackageUrl("sink://public/default/test@v1");
    }

    @Test(timeOut = 20000)
    public void testRegisterSinkFailedWithWrongPackageName() throws PulsarAdminException, IOException {
        try {
            doThrow(new PulsarAdminException("package name is invalid"))
                    .when(mockedPackages).download(anyString(), anyString());
            registerDefaultSinkWithPackageUrl("function://");
        } catch (RestException e) {
            // expected exception
            assertEquals(e.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
        }
    }

    @Test
    public void testRegisterSinkSuccessWithTransformFunction() throws Exception {
        mockInstanceUtils();
        mockWorkerUtils();

        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);

        registerBuiltinConnector("recordfunction", RecordFunction.class.getName());
        registerBuiltinFunction("transform", RecordFunction.class.getName());

        SinkConfig sinkConfig = createDefaultSinkConfig();
        sinkConfig.setSinkType("builtin://recordfunction");
        sinkConfig.setTransformFunction("builtin://transform");
        sinkConfig.setTransformFunctionConfig("{\"dummy\": \"dummy\"}");

        try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
            resource.registerSink(
                    TENANT,
                    NAMESPACE,
                    sink,
                    inputStream,
                    mockedFormData,
                    null,
                    sinkConfig,
                    null);
        }
    }

    @Test(expectedExceptions = RestException.class,
            expectedExceptionsMessageRegExp = "Sink transform function output must be of type Record")
    public void testRegisterSinkFailureWithInvalidTransformFunction() throws Exception {
        mockInstanceUtils();
        mockWorkerUtils();

        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);

        registerBuiltinFunction("transform", getPulsarApiExamplesNar());

        SinkConfig sinkConfig = createDefaultSinkConfig();
        sinkConfig.setTransformFunction("builtin://transform");
        sinkConfig.setTransformFunctionConfig("{\"dummy\": \"dummy\"}");

        try {
            try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
                resource.registerSink(
                        TENANT,
                        NAMESPACE,
                        sink,
                        inputStream,
                        mockedFormData,
                        null,
                        sinkConfig,
                        null);
            }
        } catch (RestException e) {
            // expected exception
            assertEquals(e.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw e;
        }
    }

    //
    // Update Functions
    //

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Tenant is not provided")
    public void testUpdateSinkMissingTenant() throws Exception {
        try {
            testUpdateSinkMissingArguments(
                    null,
                    NAMESPACE,
                    sink,
                    mockedInputStream,
                    mockedFormData,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    DATA_GENERATOR_PRINT_SINK,
                    PARALLELISM,
                    "Tenant is not provided");
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Namespace is not provided")
    public void testUpdateSinkMissingNamespace() throws Exception {
        try {
            testUpdateSinkMissingArguments(
                    TENANT,
                    null,
                    sink,
                    mockedInputStream,
                    mockedFormData,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    DATA_GENERATOR_PRINT_SINK,
                    PARALLELISM,
                    "Namespace is not provided");
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink name is not provided")
    public void testUpdateSinkMissingFunctionName() throws Exception {
        try {
            testUpdateSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    null,
                    mockedInputStream,
                    mockedFormData,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    DATA_GENERATOR_PRINT_SINK,
                    PARALLELISM,
                    "Sink name is not provided");
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Update contains no change")
    public void testUpdateSinkMissingPackage() throws Exception {
        try {
            mockWorkerUtils();

            testUpdateSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    sink,
                    null,
                    mockedFormData,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    null,
                    PARALLELISM,
                    "Update contains no change");
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Update contains no change")
    public void testUpdateSinkMissingInputs() throws Exception {
        try {
            mockWorkerUtils();

            testUpdateSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    sink,
                    null,
                    mockedFormData,
                    null,
                    null,
                    PARALLELISM,
                    "Update contains no change");
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Input Topics cannot be altered")
    public void testUpdateSinkDifferentInputs() throws Exception {
        try {
            mockWorkerUtils();

            Map<String, String> inputTopics = new HashMap<>();
            inputTopics.put("DifferentTopic", DEFAULT_SERDE);
            testUpdateSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    sink,
                    null,
                    mockedFormData,
                    inputTopics,
                    DATA_GENERATOR_PRINT_SINK,
                    PARALLELISM,
                    "Input Topics cannot be altered");
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test
    public void testUpdateSinkDifferentParallelism() throws Exception {
        mockWorkerUtils();

        try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
            testUpdateSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    sink,
                    inputStream,
                    mockedFormData,
                    TOPICS_TO_SER_DE_CLASS_NAME,
                    DATA_GENERATOR_PRINT_SINK,
                    PARALLELISM + 1,
                    null);
        }
    }

    private void testUpdateSinkMissingArguments(
            String tenant,
            String namespace,
            String sink,
            InputStream inputStream,
            FormDataContentDisposition details,
            Map<String, String> inputTopicsMap,
            String className,
            Integer parallelism,
            String expectedError) throws Exception {
        mockFunctionCommon(tenant, namespace, sink);

        SinkConfig sinkConfig = new SinkConfig();
        if (tenant != null) {
            sinkConfig.setTenant(tenant);
        }
        if (namespace != null) {
            sinkConfig.setNamespace(namespace);
        }
        if (sink != null) {
            sinkConfig.setName(sink);
        }
        if (inputTopicsMap != null) {
            sinkConfig.setTopicToSerdeClassName(inputTopicsMap);
        }
        if (className != null) {
            sinkConfig.setClassName(className);
        }
        if (parallelism != null) {
            sinkConfig.setParallelism(parallelism);
        }

        if (expectedError != null) {
            doThrow(new IllegalArgumentException(expectedError))
                    .when(mockedManager).updateFunctionOnLeader(any(FunctionMetaData.class), Mockito.anyBoolean());
        }

        resource.updateSink(
                tenant,
                namespace,
                sink,
                inputStream,
                details,
                null,
                sinkConfig,
                null, null);

    }

    private void updateDefaultSink() throws Exception {
        updateDefaultSinkWithPackageUrl(null);
    }

    private void updateDefaultSinkWithPackageUrl(String packageUrl) throws Exception {
        SinkConfig sinkConfig = createDefaultSinkConfig();

        this.mockedFunctionMetaData =
                createFunctionMetaDataFromDetails();
        when(mockedManager.getFunctionMetaData(any(), any(), any())).thenReturn(mockedFunctionMetaData);

        try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
            resource.updateSink(
                    TENANT,
                    NAMESPACE,
                    sink,
                    inputStream,
                    mockedFormData,
                    packageUrl,
                    sinkConfig,
                    null, null);
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink test-sink doesn't exist")
    public void testUpdateNotExistedSink() throws Exception {
        try {
            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);
            updateDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "upload failure")
    public void testUpdateSinkUploadFailure() throws Exception {
        try {
            mockWorkerUtils(ctx -> {
                ctx.when(() -> WorkerUtils.uploadFileToBookkeeper(
                                anyString(),
                                any(File.class),
                                any(Namespace.class)))
                        .thenThrow(new IOException("upload failure"));
            });

            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

            updateDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.INTERNAL_SERVER_ERROR);
            throw re;
        }
    }

    @Test
    public void testUpdateSinkSuccess() throws Exception {
        mockWorkerUtils();

        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

        updateDefaultSink();
    }

    @DataProvider
    public Object[][] topicEncodings() {
        return new Object[][] {{DEFAULT_SERDE}, {"STRING"}};
    }

    @Test(dataProvider = "topicEncodings")
    public void testUpdateSinkPreservesReceiverQueueSizeWithTopicEncoding(String encoding) throws Exception {
        mockWorkerUtils();
        mockFunctionCommon(TENANT, NAMESPACE, sink);
        var existing = mockedFunctionMetaData.getFunctionDetails().getSource().getInputSpecs("test_src");
        existing.setReceiverQueueSize().setValue(10);

        SinkConfig update = new SinkConfig();
        update.setParallelism(PARALLELISM + 1);
        update.setInputSpecs(new HashMap<>(Map.of("test_src",
                ConsumerConfig.builder().receiverQueueSize(20).build())));
        if (DEFAULT_SERDE.equals(encoding)) {
            update.setTopicToSerdeClassName(Map.of("test_src", encoding));
        } else {
            existing.clearSerdeClassName();
            existing.setSchemaType(encoding);
            update.setTopicToSchemaType(Map.of("test_src", encoding));
        }
        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, update, null, null);

        var metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        Mockito.verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        var reloaded = new FunctionMetaData();
        reloaded.parseFrom(metadata.getValue().toByteArray());
        assertEquals(reloaded.getFunctionDetails().getParallelism(), PARALLELISM + 1);
        var input = reloaded.getFunctionDetails().getSource().getInputSpecs("test_src");
        assertEquals(input.getSerdeClassName(), existing.getSerdeClassName());
        assertEquals(input.getSchemaType(), existing.getSchemaType());
        assertTrue(input.hasReceiverQueueSize());
        assertEquals(input.getReceiverQueueSize().getValue(), 20, encoding);
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Update contains no change")
    public void testUpdateSinkWithOnlyAnExistingTopicEncoding() throws Exception {
        mockWorkerUtils();
        mockFunctionCommon(TENANT, NAMESPACE, sink);
        mockedFunctionMetaData.getFunctionDetails().getSource().getInputSpecs("test_src")
                .setReceiverQueueSize().setValue(10);

        SinkConfig update = new SinkConfig();
        update.setTopicToSerdeClassName(Map.of("test_src", DEFAULT_SERDE));
        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, update, null, null);
    }

    @Test
    public void testUpdateSinkPreservesOmittedSubscriptionPosition() throws Exception {
        mockWorkerUtils();
        mockFunctionCommon(TENANT, NAMESPACE, sink);
        mockedFunctionMetaData.getFunctionDetails().getSource().setSubscriptionPosition(SubscriptionPosition.EARLIEST);

        SinkConfig update = new SinkConfig();
        update.setParallelism(PARALLELISM + 1);
        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, update, null, null);

        var metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        Mockito.verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        assertEquals(metadata.getValue().getFunctionDetails().getParallelism(), PARALLELISM + 1);
        assertEquals(metadata.getValue().getFunctionDetails().getSource().getSubscriptionPosition(),
                SubscriptionPosition.EARLIEST);
    }

    @Test
    public void testUpdateSinkReplacesBuiltinWithUpload() throws Exception {
        mockWorkerUtils();
        mockFunctionCommon(TENANT, NAMESPACE, sink);
        mockedFunctionMetaData.getFunctionDetails().getSink().setBuiltin("jdbc");
        mockedFunctionMetaData.setPackageLocation().setPackagePath("builtin://jdbc");
        SinkConfig update = new SinkConfig();
        update.setArchive(getPulsarIODataGenNar().getAbsolutePath());
        try (var input = new FileInputStream(getPulsarIODataGenNar())) {
            resource.updateSink(TENANT, NAMESPACE, sink, input, mockedFormData, null, update, null, null);
        }

        var metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        Mockito.verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        assertTrue(metadata.getValue().getFunctionDetails().getSink().getBuiltin().isEmpty());
        assertFalse(metadata.getValue().getPackageLocation().getPackagePath().startsWith("builtin://"));
    }

    @Test
    public void testUpdateSinkParallelismWithBlankTransformFunctionPreservesBuiltinTransform() throws Exception {
        mockWorkerUtils();
        registerBuiltinConnector("data-generator", getPulsarIODataGenNar());
        registerBuiltinFunction("transform", RecordFunction.class.getName());
        mockFunctionCommon(TENANT, NAMESPACE, sink);
        var details = mockedFunctionMetaData.getFunctionDetails();
        details.setBuiltin("transform");
        details.getSink().setBuiltin("data-generator");
        mockedFunctionMetaData.setPackageLocation().setPackagePath("builtin://data-generator");
        mockedFunctionMetaData.setTransformFunctionPackageLocation().setPackagePath("builtin://transform");
        SinkConfig update = new SinkConfig();
        update.setParallelism(PARALLELISM + 1);
        update.setTransformFunction("");
        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, update, null, null);

        var metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        Mockito.verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        assertEquals(metadata.getValue().getFunctionDetails().getBuiltin(), "transform");
        assertEquals(metadata.getValue().getTransformFunctionPackageLocation().getPackagePath(),
                "builtin://transform");
    }

    @Test
    public void testUpdateSinkResetsDefaults() throws Exception {
        mockWorkerUtils();
        mockFunctionCommon(TENANT, NAMESPACE, sink);
        var details = mockedFunctionMetaData.getFunctionDetails();
        details.getSource().setTimeoutMs(5000).setCleanupSubscription(true)
                .setSubscriptionPosition(SubscriptionPosition.EARLIEST);
        details.setRetryDetails().setMaxMessageRetries(5);
        SinkConfig update = new SinkConfig();
        update.setTimeoutMs(0L);
        update.setSourceSubscriptionPosition(SubscriptionInitialPosition.Latest);
        update.setMaxMessageRetries(0);
        update.setCleanupSubscription(false);
        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, update, null, null);

        var metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        Mockito.verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        var result = metadata.getValue().getFunctionDetails().getSource();
        assertEquals(result.getTimeoutMs(), 0L);
        assertFalse(result.isCleanupSubscription());
        assertEquals(result.getSubscriptionPosition(), SubscriptionPosition.LATEST);
        assertFalse(metadata.getValue().getFunctionDetails().hasRetryDetails());
    }

    @Test
    public void testUpdateSinkSetsReceiverQueueSizeToZero() throws Exception {
        mockWorkerUtils();
        mockFunctionCommon(TENANT, NAMESPACE, sink);
        mockedFunctionMetaData.getFunctionDetails().getSource().getInputSpecs("test_src")
                .setReceiverQueueSize().setValue(10);

        SinkConfig update = new SinkConfig();
        update.setInputSpecs(Map.of("test_src", ConsumerConfig.builder().receiverQueueSize(0).build()));
        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, update, null, null);

        var metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        Mockito.verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        var input = metadata.getValue().getFunctionDetails().getSource().getInputSpecs("test_src");
        assertTrue(input.hasReceiverQueueSize());
        assertEquals(input.getReceiverQueueSize().getValue(), 0);
    }

    @Test
    public void testUpdateSinkAppliesReceiverQueueSizeWhenTopicsPatternIsRepeated() throws Exception {
        mockWorkerUtils();
        mockFunctionCommon(TENANT, NAMESPACE, sink);
        var existing = mockedFunctionMetaData.getFunctionDetails().getSource().getInputSpecs("test_src");
        existing.setIsRegexPattern(true);
        existing.setReceiverQueueSize().setValue(10);

        SinkConfig update = new SinkConfig();
        update.setTopicsPattern("test_src");
        update.setInputSpecs(new HashMap<>(Map.of("test_src",
                ConsumerConfig.builder().isRegexPattern(true).receiverQueueSize(20).build())));
        update.setParallelism(PARALLELISM + 1);
        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, update, null, null);

        var metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        Mockito.verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        var input = metadata.getValue().getFunctionDetails().getSource().getInputSpecs("test_src");
        assertTrue(input.isIsRegexPattern());
        assertTrue(input.hasReceiverQueueSize());
        assertEquals(input.getReceiverQueueSize().getValue(), 20);
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Update contains no change")
    public void testUpdateSinkWithOnlyAnExistingTopicsPattern() throws Exception {
        mockWorkerUtils();
        mockFunctionCommon(TENANT, NAMESPACE, sink);
        var existing = mockedFunctionMetaData.getFunctionDetails().getSource().getInputSpecs("test_src");
        existing.setIsRegexPattern(true);
        existing.setReceiverQueueSize().setValue(20);

        SinkConfig update = new SinkConfig();
        update.setTopicsPattern("test_src");
        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, update, null, null);
    }

    @Test
    public void testUpdateSinkWithUrl() throws Exception {
        Configurator.setRootLevel(Level.DEBUG);

        String filePackageUrl = getPulsarIODataGenNar().toURI().toString();

        SinkConfig sinkConfig = createDefaultSinkConfig();

        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

        this.mockedFunctionMetaData =
                createFunctionMetaDataFromDetails();
        when(mockedManager.getFunctionMetaData(any(), any(), any())).thenReturn(mockedFunctionMetaData);

        resource.updateSink(
                TENANT,
                NAMESPACE,
                sink,
                null,
                null,
                filePackageUrl,
                sinkConfig,
                null, null);
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "sink failed to register")
    public void testUpdateSinkFailure() throws Exception {
        try {
            mockWorkerUtils();
            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

            doThrow(new IllegalArgumentException("sink failed to register"))
                    .when(mockedManager).updateFunctionOnLeader(any(FunctionMetaData.class), Mockito.anyBoolean());

            updateDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(timeOut = 20000)
    public void testUpdateSinkSuccessWithPackageName() throws Exception {
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);
        updateDefaultSinkWithPackageUrl("function://public/default/test@v1");
    }

    @Test(timeOut = 20000)
    public void testUpdateSinkFailedWithWrongPackageName() throws Exception {
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);
        try {
            doThrow(new PulsarAdminException("package name is invalid"))
                    .when(mockedPackages).download(anyString(), anyString());
            updateDefaultSinkWithPackageUrl("function://");
        } catch (RestException e) {
            // expected exception
            assertEquals(e.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Function registration "
            + "interrupted")
    public void testUpdateSinkInterrupted() throws Exception {
        try {
            mockWorkerUtils();

            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

            doThrow(new IllegalStateException("Function registration interrupted"))
                    .when(mockedManager).updateFunctionOnLeader(any(FunctionMetaData.class), Mockito.anyBoolean());

            updateDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.INTERNAL_SERVER_ERROR);
            throw re;
        }
    }

    public abstract static class StringSerDe implements SerDe<String> {
    }

    @DataProvider
    public Object[][] transformSerdes() {
        return new Object[][] {{DEFAULT_SERDE}, {StringSerDe.class.getName()}};
    }

    @Test(dataProvider = "transformSerdes")
    public void testUpdateSinkWithExternalTransform(String serde) throws Exception {
        mockWorkerUtils();
        SinkConfig config = createDefaultSinkConfig();
        config.setTopicToSerdeClassName(Map.of("test_src", serde));
        String transform = getPulsarApiExamplesJar().toURI().toString();
        config.setTransformFunction(transform);
        config.setTransformFunctionClassName(RecordFunction.class.getName());
        resource.registerSink(TENANT, NAMESPACE, sink, null, null, getPulsarIODataGenNar().toURI().toString(),
                config, null);

        var metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        Mockito.verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        var existing = metadata.getValue();
        assertEquals(existing.getFunctionDetails().getSource().getTypeClassName(), String.class.getName());
        when(mockedManager.containsFunction(TENANT, NAMESPACE, sink)).thenReturn(true);
        when(mockedManager.getFunctionMetaData(TENANT, NAMESPACE, sink)).thenReturn(existing);

        SinkConfig update = new SinkConfig();
        update.setParallelism(PARALLELISM + 1);
        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, update, null, null);

        Mockito.verify(mockedManager, times(2)).updateFunctionOnLeader(metadata.capture(), eq(false));
        var updated = metadata.getValue();
        assertEquals(updated.getTransformFunctionPackageLocation().getPackagePath(), transform);
        assertEquals(updated.getFunctionDetails().getSource().getTypeClassName(), String.class.getName());
        assertEquals(updated.getFunctionDetails().getSink().getTypeClassName(), String.class.getName());
    }

    @Test
    public void testUpdateSinkDifferentTransformFunction() throws Exception {
        mockWorkerUtils();

        SinkConfig sinkConfig = createDefaultSinkConfig();
        sinkConfig.setTransformFunction("builtin://transform");
        sinkConfig.setTransformFunctionConfig("{\"dummy\": \"dummy\"}");

        registerBuiltinFunction("transform", RecordFunction.class.getName());

        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

        this.mockedFunctionMetaData =
                createFunctionMetaDataFromDetails();
        when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(mockedFunctionMetaData);
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

        try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
            resource.updateSink(
                    TENANT,
                    NAMESPACE,
                    sink,
                    inputStream,
                    mockedFormData,
                    null,
                    sinkConfig,
                    null, null);
        }
    }

    //
    // deregister sink
    //

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Tenant is not provided")
    public void testDeregisterSinkMissingTenant() {
        try {
            testDeregisterSinkMissingArguments(
                    null,
                    NAMESPACE,
                    sink
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Namespace is not provided")
    public void testDeregisterSinkMissingNamespace() {
        try {
            testDeregisterSinkMissingArguments(
                    TENANT,
                    null,
                    sink
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink name is not provided")
    public void testDeregisterSinkMissingFunctionName() {
        try {
            testDeregisterSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    null
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    private void testDeregisterSinkMissingArguments(
            String tenant,
            String namespace,
            String sink
    ) {
        resource.deregisterFunction(
                tenant,
                namespace,
                sink,
                null);

    }

    private void deregisterDefaultSink() {
        resource.deregisterFunction(
                TENANT,
                NAMESPACE,
                sink,
                null);
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink test-sink doesn't exist")
    public void testDeregisterNotExistedSink() {
        try {
            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);
            deregisterDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.NOT_FOUND);
            throw re;
        }
    }

    @Test
    public void testDeregisterSinkSuccess() throws Exception {
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "sink failed to deregister")
    public void testDeregisterSinkFailure() throws Exception {
        mockInstanceUtils();
        try {
            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

            when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(sink)))
                    .thenReturn(new FunctionMetaData());

            doThrow(new IllegalArgumentException("sink failed to deregister"))
                    .when(mockedManager).updateFunctionOnLeader(any(FunctionMetaData.class), Mockito.anyBoolean());

            deregisterDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Function deregistration "
            + "interrupted")
    public void testDeregisterSinkInterrupted() throws Exception {
        mockInstanceUtils();
        try {
            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

            when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(sink)))
                    .thenReturn(new FunctionMetaData());

            doThrow(new IllegalStateException("Function deregistration interrupted"))
                    .when(mockedManager).updateFunctionOnLeader(any(FunctionMetaData.class), Mockito.anyBoolean());

            deregisterDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.INTERNAL_SERVER_ERROR);
            throw re;
        }
    }

    @Test
    public void testDeregisterSinkBKPackageCleanup() {
        mockInstanceUtils();
        try (final MockedStatic<WorkerUtils> ctx = Mockito.mockStatic(WorkerUtils.class)) {

            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

            String packagePath =
                    "public/default/test/591541f0-c7c5-40c0-983b-610c722f90b0-pulsar-io-batch-data-generator-2.7.0.nar";
            String transformFunctionPackagePath =
                    "public/default/test/591541f0-c7c5-40c0-983b-610c722f90b0-test-function.nar";
            FunctionMetaData functionMetaData = new FunctionMetaData();
            functionMetaData.setPackageLocation().setPackagePath(packagePath);
            functionMetaData.setTransformFunctionPackageLocation().setPackagePath(transformFunctionPackagePath);
            when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(sink)))
                    .thenReturn(functionMetaData);

            deregisterDefaultSink();

            ctx.verify(() -> WorkerUtils.deleteFromBookkeeper(any(), eq(packagePath)), times(1));
            ctx.verify(() -> WorkerUtils.deleteFromBookkeeper(any(), eq(transformFunctionPackagePath)), times(1));
        }
    }

    @Test
    public void testDeregisterBuiltinSinkBKPackageCleanup() {
        mockInstanceUtils();

        try (final MockedStatic<WorkerUtils> ctx = Mockito.mockStatic(WorkerUtils.class)) {
            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

            String packagePath = String.format("%s://data-generator", Utils.BUILTIN);
            String transformFunctionPackagePath = String.format("%s://exclamation", Utils.BUILTIN);
            FunctionMetaData functionMetaData = new FunctionMetaData();
            functionMetaData.setPackageLocation().setPackagePath(packagePath);
            functionMetaData.setTransformFunctionPackageLocation().setPackagePath(transformFunctionPackagePath);
            when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(sink)))
                    .thenReturn(functionMetaData);

            deregisterDefaultSink();

            // if the sink is a builtin sink we shouldn't try to clean it up
            ctx.verify(() -> WorkerUtils.deleteFromBookkeeper(any(), anyString()), times(0));
        }
    }

    @Test
    public void testDeregisterHTTPSinkBKPackageCleanup() {
        mockInstanceUtils();

        try (final MockedStatic<WorkerUtils> ctx = Mockito.mockStatic(WorkerUtils.class)) {

            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

            String packagePath = "http://foo.com/connector.jar";
            String transformFunctionPackagePath = "http://foo.com/function.jar";
            FunctionMetaData functionMetaData = new FunctionMetaData();
            functionMetaData.setPackageLocation().setPackagePath(packagePath);
            functionMetaData.setTransformFunctionPackageLocation().setPackagePath(transformFunctionPackagePath);

            when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(sink)))
                    .thenReturn(functionMetaData);

            deregisterDefaultSink();

            // if the sink is a is download from a http url, we shouldn't try to clean it up
            ctx.verify(() -> WorkerUtils.deleteFromBookkeeper(any(), anyString()), times(0));
        }
    }

    @Test
    public void testDeregisterFileSinkBKPackageCleanup() {
        mockInstanceUtils();

        try (final MockedStatic<WorkerUtils> ctx = Mockito.mockStatic(WorkerUtils.class)) {

            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

            String packagePath = "file://foo/connector.jar";
            String transformFunctionPackagePath = "file://foo/function.jar";
            FunctionMetaData functionMetaData = new FunctionMetaData();
            functionMetaData.setPackageLocation().setPackagePath(packagePath);
            functionMetaData.setTransformFunctionPackageLocation().setPackagePath(transformFunctionPackagePath);

            when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(sink)))
                    .thenReturn(functionMetaData);

            deregisterDefaultSink();

            // if the sink package has a file url, we shouldn't try to clean it up
            ctx.verify(() -> WorkerUtils.deleteFromBookkeeper(any(), eq(packagePath)), times(0));
        }
    }

    //
    // Get Sink Info
    //

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Tenant is not provided")
    public void testGetSinkMissingTenant() {
        try {
            testGetSinkMissingArguments(
                    null,
                    NAMESPACE,
                    sink
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Namespace is not provided")
    public void testGetSinkMissingNamespace() {
        try {
            testGetSinkMissingArguments(
                    TENANT,
                    null,
                    sink
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink name is not provided")
    public void testGetSinkMissingFunctionName() {
        try {

            testGetSinkMissingArguments(
                    TENANT,
                    NAMESPACE,
                    null
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    private void testGetSinkMissingArguments(
            String tenant,
            String namespace,
            String sink
    ) {
        resource.getFunctionInfo(
                tenant,
                namespace,
                sink,
                AuthenticationParameters.builder().build()
        );

    }

    private SinkConfig getDefaultSinkInfo() {
        return resource.getSinkInfo(
                TENANT,
                NAMESPACE,
                sink,
                AuthenticationParameters.builder().build()
        );
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Sink test-sink doesn't exist")
    public void testGetNotExistedSink() {
        try {
            when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);
            getDefaultSinkInfo();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.NOT_FOUND);
            throw re;
        }
    }

    @Test
    public void testGetSinkSuccess() {
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(true);

        FunctionDetails functionDetails = new FunctionDetails();
        functionDetails.setClassName(IdentityFunction.class.getName());
        functionDetails.setSink().setBuiltin("jdbc");
        functionDetails.setName(sink);
        functionDetails.setNamespace(NAMESPACE);
        functionDetails.setProcessingGuarantees(ATLEAST_ONCE);
        functionDetails.setTenant(TENANT);
        functionDetails.setParallelism(PARALLELISM);
        functionDetails.setRuntime(FunctionDetails.Runtime.JAVA);
        SourceSpec sourceSpec = functionDetails.setSource();
        sourceSpec.setSubscriptionType(SubscriptionType.SHARED);
        sourceSpec.setSubscriptionName(SUBSCRIPTION_NAME);
        sourceSpec.putInputSpecs("input")
                .setSerdeClassName(DEFAULT_SERDE)
                .setIsRegexPattern(false);
        FunctionMetaData metaData = new FunctionMetaData();
        metaData.setCreateTime(System.currentTimeMillis());
        metaData.setFunctionDetails().copyFrom(functionDetails);
        metaData.setPackageLocation().setPackagePath("/path/to/package");
        metaData.setVersion(1234);
        when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(metaData);

        getDefaultSinkInfo();

        assertNotNull(getDefaultSinkInfo().getInputs());
        assertEquals(getDefaultSinkInfo().getInputs(), Collections.singleton("input"));

        assertEquals(
                SinkConfigUtils.convertFromDetails(functionDetails),
                getDefaultSinkInfo());
    }

    //
    // List Sinks
    //

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Tenant is not provided")
    public void testListSinksMissingTenant() {
        try {
            testListSinksMissingArguments(
                    null,
                    NAMESPACE
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Namespace is not provided")
    public void testListFunctionsMissingNamespace() {
        try {
            testListSinksMissingArguments(
                    TENANT,
                    null
            );
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    private void testListSinksMissingArguments(
            String tenant,
            String namespace
    ) {
        resource.listFunctions(
                tenant,
                namespace,
                AuthenticationParameters.builder().build()
        );

    }

    private List<String> listDefaultSinks() {
        return resource.listFunctions(
                TENANT,
                NAMESPACE,
                AuthenticationParameters.builder().build()
        );
    }

    @Test
    public void testListSinksSuccess() {
        mockInstanceUtils();
        final List<String> functions = Lists.newArrayList("test-1", "test-2");
        final List<FunctionMetaData> functionMetaDataList = new LinkedList<>();
        FunctionMetaData fmd1 = new FunctionMetaData();
        fmd1.setFunctionDetails().setName("test-1");
        functionMetaDataList.add(fmd1);
        FunctionMetaData fmd2 = new FunctionMetaData();
        fmd2.setFunctionDetails().setName("test-2");
        functionMetaDataList.add(fmd2);
        when(mockedManager.listFunctions(eq(TENANT), eq(NAMESPACE))).thenReturn(functionMetaDataList);

        List<String> sinkList = listDefaultSinks();
        assertEquals(functions, sinkList);
    }

    @Test
    public void testOnlyGetSinks() {
        final List<String> functions = Lists.newArrayList("test-3");
        final List<FunctionMetaData> functionMetaDataList = new LinkedList<>();
        FunctionMetaData f1 = new FunctionMetaData();
        f1.setFunctionDetails().setName("test-1");
        functionMetaDataList.add(f1);
        FunctionMetaData f2 = new FunctionMetaData();
        f2.setFunctionDetails().setName("test-2");
        functionMetaDataList.add(f2);
        FunctionMetaData f3 = new FunctionMetaData();
        f3.setFunctionDetails().setName("test-3");
        functionMetaDataList.add(f3);
        when(mockedManager.listFunctions(eq(TENANT), eq(NAMESPACE))).thenReturn(functionMetaDataList);

        mockStatic(InstanceUtils.class, ctx -> {
            ctx.when(() -> InstanceUtils.calculateSubjectType(eq(f1.getFunctionDetails())))
                    .thenReturn(FunctionDetails.ComponentType.SOURCE);
            ctx.when(() -> InstanceUtils.calculateSubjectType(eq(f2.getFunctionDetails())))
                    .thenReturn(FunctionDetails.ComponentType.FUNCTION);
            ctx.when(() -> InstanceUtils.calculateSubjectType(eq(f3.getFunctionDetails())))
                    .thenReturn(FunctionDetails.ComponentType.SINK);

        });

        List<String> sinkList = listDefaultSinks();
        assertEquals(functions, sinkList);
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Namespace does not exist")
    public void testregisterSinkNonExistingNamespace() throws Exception {
        try {
            this.namespaceList.clear();
            registerDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp = "Tenant does not exist")
    public void testregisterSinkNonExistingTenant() throws Exception {
        try {
            when(mockedTenants.getTenantInfo(any())).thenThrow(PulsarAdminException.NotFoundException.class);
            registerDefaultSink();
        } catch (RestException re) {
            assertEquals(re.getResponse().getStatusInfo(), Response.Status.BAD_REQUEST);
            throw re;
        }
    }

    private SinkConfig createDefaultSinkConfig() {
        SinkConfig sinkConfig = new SinkConfig();
        sinkConfig.setTenant(TENANT);
        sinkConfig.setNamespace(NAMESPACE);
        sinkConfig.setName(sink);
        sinkConfig.setClassName(DATA_GENERATOR_PRINT_SINK);
        sinkConfig.setParallelism(PARALLELISM);
        sinkConfig.setTopicToSerdeClassName(TOPICS_TO_SER_DE_CLASS_NAME);
        return sinkConfig;
    }

    private void mockFunctionCommon(String tenant, String namespace, String sink) throws IOException {
        this.mockedFunctionMetaData =
                createFunctionMetaDataFromDetails();
        when(mockedManager.getFunctionMetaData(eq(tenant), eq(namespace), eq(sink))).thenReturn(mockedFunctionMetaData);

        when(mockedManager.containsFunction(eq(tenant), eq(namespace), eq(sink))).thenReturn(true);
    }

    private FunctionDetails createDefaultFunctionDetails() throws IOException {
        return SinkConfigUtils.convert(createDefaultSinkConfig(),
                new SinkConfigUtils.ExtractedSinkDetails(null, null, null));
    }

    private FunctionMetaData createFunctionMetaDataFromDetails() throws IOException {
        FunctionMetaData fmd = new FunctionMetaData();
        fmd.setFunctionDetails().copyFrom(createDefaultFunctionDetails());
        return fmd;
    }

    /*
    Externally managed runtime,
    uploadBuiltinSinksSources == false
    Make sure uploadFileToBookkeeper is not called
    */
    @Test
    public void testRegisterSinkSuccessK8sNoUpload() throws Exception {
        mockedWorkerService.getWorkerConfig().setUploadBuiltinSinksSources(false);

        mockStatic(WorkerUtils.class, ctx -> {
            ctx.when(() -> WorkerUtils.uploadFileToBookkeeper(
                    anyString(),
                    any(File.class),
                    any(Namespace.class)))
                    .thenThrow(new RuntimeException("uploadFileToBookkeeper triggered"));

        });

        registerBuiltinConnector("data-generator", getPulsarIODataGenNar());

        when(mockedRuntimeFactory.externallyManaged()).thenReturn(true);
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);

        SinkConfig sinkConfig = createDefaultSinkConfig();
        sinkConfig.setArchive("builtin://data-generator");

        resource.registerSink(
                TENANT,
                NAMESPACE,
                sink,
                null,
                mockedFormData,
                null,
                sinkConfig,
                null);
    }

    /*
    Externally managed runtime,
    uploadBuiltinSinksSources == true
    Make sure uploadFileToBookkeeper is called
    */
    @Test
    public void testRegisterSinkSuccessK8sWithUpload() throws Exception {
        final String injectedErrMsg = "uploadFileToBookkeeper triggered";
        mockedWorkerService.getWorkerConfig().setUploadBuiltinSinksSources(true);

        mockStatic(WorkerUtils.class, ctx -> {
            ctx.when(() -> WorkerUtils.uploadFileToBookkeeper(
                            anyString(),
                            any(File.class),
                            any(Namespace.class)))
                    .thenThrow(new RuntimeException(injectedErrMsg));

        });

        registerBuiltinConnector("data-generator", getPulsarIODataGenNar());

        when(mockedRuntimeFactory.externallyManaged()).thenReturn(true);
        when(mockedManager.containsFunction(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(false);

        SinkConfig sinkConfig = createDefaultSinkConfig();
        sinkConfig.setArchive("builtin://data-generator");

        try {
            resource.registerSink(
                    TENANT,
                    NAMESPACE,
                    sink,
                    null,
                    mockedFormData,
                    null,
                    sinkConfig,
                    null);
            Assert.fail();
        } catch (RuntimeException e) {
            Assert.assertEquals(e.getMessage(), injectedErrMsg);
        }
    }

    @DataProvider
    public Object[][] sinkEncodingSwitchCases() {
        return new Object[][] {
                {false, false, null, "STRING"},
                {true, false, DEFAULT_SERDE, null},
                {false, true, null, "STRING"},
                {true, true, DEFAULT_SERDE, null}
        };
    }

    @Test(dataProvider = "sinkEncodingSwitchCases")
    public void testUpdateSinkSwitchBetweenSerdeAndSchema(boolean startWithSchema, boolean useTopicMap,
                                                          String expectedSerde, String expectedSchema)
            throws Exception {
        String topic = "test_src";
        mockFunctionCommon(TENANT, NAMESPACE, sink);
        mockedFunctionMetaData.setPackageLocation().setPackagePath(getPulsarIODataGenNar().toURI().toString());
        ConsumerSpec existingInput = mockedFunctionMetaData.getFunctionDetails().getSource().getInputSpecs(topic);
        if (startWithSchema) {
            existingInput.clearSerdeClassName().setSchemaType("STRING");
        }
        existingInput.setPoolMessages(true);
        existingInput.putConsumerProperties("marker", "old");
        byte[] originalMetadata = mockedFunctionMetaData.toByteArray();

        SinkConfig switchRequest = new SinkConfig();
        if (useTopicMap) {
            if (expectedSchema != null) {
                switchRequest.setTopicToSchemaType(Map.of(topic, expectedSchema));
            } else {
                switchRequest.setTopicToSerdeClassName(Map.of(topic, expectedSerde));
            }
        } else {
            ConsumerConfig consumerConfig = expectedSchema != null
                    ? ConsumerConfig.builder().schemaType(expectedSchema).build()
                    : ConsumerConfig.builder().serdeClassName(expectedSerde).build();
            switchRequest.setInputSpecs(Map.of(topic, consumerConfig));
        }

        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, switchRequest, null, null);

        ArgumentCaptor<FunctionMetaData> submitted = ArgumentCaptor.forClass(FunctionMetaData.class);
        Mockito.verify(mockedManager).updateFunctionOnLeader(submitted.capture(), eq(false));
        FunctionMetaData stored = new FunctionMetaData();
        stored.parseFrom(submitted.getValue().toByteArray());
        ConsumerConfig storedInput = SinkConfigUtils.convertFromDetails(stored.getFunctionDetails())
                .getInputSpecs().get(topic);
        assertEquals(storedInput.getSerdeClassName(), expectedSerde);
        assertEquals(storedInput.getSchemaType(), expectedSchema);
        assertTrue(storedInput.isPoolMessages());
        assertEquals(storedInput.getConsumerProperties(), Map.of("marker", "old"));
        assertEquals(mockedFunctionMetaData.toByteArray(), originalMetadata);

        // A subsequent unrelated update must succeed against the persisted metadata
        when(mockedManager.getFunctionMetaData(eq(TENANT), eq(NAMESPACE), eq(sink))).thenReturn(stored);
        SinkConfig parallelismUpdate = new SinkConfig();
        parallelismUpdate.setParallelism(PARALLELISM + 1);
        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, parallelismUpdate, null, null);

        Mockito.verify(mockedManager, times(2)).updateFunctionOnLeader(submitted.capture(), eq(false));
        FunctionMetaData updated = new FunctionMetaData();
        updated.parseFrom(submitted.getValue().toByteArray());
        assertEquals(updated.getFunctionDetails().getParallelism(), PARALLELISM + 1);
        ConsumerConfig updatedInput = SinkConfigUtils.convertFromDetails(updated.getFunctionDetails())
                .getInputSpecs().get(topic);
        assertEquals(updatedInput.getSerdeClassName(), expectedSerde);
        assertEquals(updatedInput.getSchemaType(), expectedSchema);
    }

    @DataProvider
    public Object[][] sinkEncodingPreservationCases() {
        return new Object[][] {
                {false, DEFAULT_SERDE, null},
                {true, null, "STRING"}
        };
    }

    @Test(dataProvider = "sinkEncodingPreservationCases")
    public void testUpdateSinkPreservesEncodingOnPartialInputSpecUpdate(boolean startWithSchema,
                                                                        String expectedSerde,
                                                                        String expectedSchema)
            throws Exception {
        String topic = "test_src";
        mockFunctionCommon(TENANT, NAMESPACE, sink);
        mockedFunctionMetaData.setPackageLocation().setPackagePath(getPulsarIODataGenNar().toURI().toString());
        if (startWithSchema) {
            mockedFunctionMetaData.getFunctionDetails().getSource().getInputSpecs(topic)
                    .clearSerdeClassName().setSchemaType("STRING");
        }

        SinkConfig request = new SinkConfig();
        request.setInputSpecs(Map.of(topic,
                ConsumerConfig.builder().consumerProperties(Map.of("k", "v")).build()));
        resource.updateSink(TENANT, NAMESPACE, sink, null, null, null, request, null, null);

        ArgumentCaptor<FunctionMetaData> submitted = ArgumentCaptor.forClass(FunctionMetaData.class);
        Mockito.verify(mockedManager).updateFunctionOnLeader(submitted.capture(), eq(false));
        FunctionMetaData stored = new FunctionMetaData();
        stored.parseFrom(submitted.getValue().toByteArray());
        ConsumerConfig storedInput = SinkConfigUtils.convertFromDetails(stored.getFunctionDetails())
                .getInputSpecs().get(topic);
        assertEquals(storedInput.getSerdeClassName(), expectedSerde);
        assertEquals(storedInput.getSchemaType(), expectedSchema);
        assertEquals(storedInput.getConsumerProperties(), Map.of("k", "v"));
    }

    @Test
    public void testUpdateSinkWithNoChange() throws IOException {
        mockWorkerUtils();

        // No change on config,
        SinkConfig sinkConfig = createDefaultSinkConfig();

        mockStatic(SinkConfigUtils.class, ctx -> {
            ctx.when(() -> SinkConfigUtils.convertFromDetails(any())).thenReturn(sinkConfig);
        });

        mockFunctionCommon(sinkConfig.getTenant(), sinkConfig.getNamespace(), sinkConfig.getName());

        // config has not changes and don't update auth, should fail
        try {
            resource.updateSink(
                    sinkConfig.getTenant(),
                    sinkConfig.getNamespace(),
                    sinkConfig.getName(),
                    null,
                    mockedFormData,
                    null,
                    sinkConfig,
                    null,
                    null);
            fail("Update without changes should fail");
        } catch (RestException e) {
            assertTrue(e.getMessage().contains("Update contains no change"));
        }

        try {
            UpdateOptionsImpl updateOptions = new UpdateOptionsImpl();
            updateOptions.setUpdateAuthData(false);
            resource.updateSink(
                    sinkConfig.getTenant(),
                    sinkConfig.getNamespace(),
                    sinkConfig.getName(),
                    null,
                    mockedFormData,
                    null,
                    sinkConfig,
                    null,
                    updateOptions);
            fail("Update without changes should fail");
        } catch (RestException e) {
            assertTrue(e.getMessage().contains("Update contains no change"));
        }

        // no changes but set the auth-update flag to true, should not fail
        UpdateOptionsImpl updateOptions = new UpdateOptionsImpl();
        updateOptions.setUpdateAuthData(true);
        try (FileInputStream inputStream = new FileInputStream(getPulsarIODataGenNar())) {
            resource.updateSink(
                    sinkConfig.getTenant(),
                    sinkConfig.getNamespace(),
                    sinkConfig.getName(),
                    inputStream,
                    mockedFormData,
                    null,
                    sinkConfig,
                    null,
                    updateOptions);
        }
    }
}
