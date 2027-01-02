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
package org.apache.pulsar.functions.worker.rest.api.v2;

import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.StreamingOutput;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;
import java.util.Map;
import org.apache.pulsar.broker.authentication.AuthenticationParameters;
import org.apache.pulsar.common.functions.FunctionConfig;
import org.apache.pulsar.common.functions.UpdateOptionsImpl;
import org.apache.pulsar.common.functions.WindowConfig;
import org.apache.pulsar.common.util.RestException;
import org.apache.pulsar.functions.api.examples.CommaWindowFunction;
import org.apache.pulsar.functions.proto.CompressionType;
import org.apache.pulsar.functions.proto.FunctionDetails;
import org.apache.pulsar.functions.proto.FunctionMetaData;
import org.apache.pulsar.functions.proto.ProcessingGuarantees;
import org.apache.pulsar.functions.proto.SourceSpec;
import org.apache.pulsar.functions.proto.SubscriptionPosition;
import org.apache.pulsar.functions.utils.FunctionConfigUtils;
import org.apache.pulsar.functions.worker.rest.api.FunctionsImplV2;
import org.apache.pulsar.functions.worker.rest.api.v3.AbstractFunctionApiResourceTest;
import org.glassfish.jersey.media.multipart.FormDataContentDisposition;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class FunctionApiV2ResourceTest extends AbstractFunctionApiResourceTest {
    private FunctionsImplV2 resource;
    @Override
    protected void doSetup() {
        super.doSetup();
        this.resource = spy(new FunctionsImplV2(() -> mockedWorkerService));
    }

    protected void registerFunction(String tenant, String namespace, String function, InputStream inputStream,
                                    FormDataContentDisposition details, String functionPkgUrl,
                                    FunctionConfig functionConfig) throws IOException {
        resource.registerFunction(
                tenant,
                namespace,
                function,
                inputStream,
                details,
                functionPkgUrl,
                FunctionConfigUtils.convert(functionConfig).toJson(),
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
                                  UpdateOptionsImpl updateOptions) throws IOException {
        resource.updateFunction(tenant, namespace, functionName, uploadedInputStream, fileDetail, functionPkgUrl,
                FunctionConfigUtils.convert(functionConfig).toJson(), authParams);
    }

    @Test
    public void testUpdateExplicitSourceDefaults() {
        FunctionDetails existing = mockedFunctionMetadata.getFunctionDetails();
        existing.getSource().setSubscriptionPosition(SubscriptionPosition.EARLIEST);
        existing.getSink().setForwardSourceMessageProperty(true);
        mockedFunctionMetadata.setPackageLocation().setPackagePath(getPulsarApiExamplesNar().toURI().toString());
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);
        JsonObject update = JsonParser.parseString(existing.toJson()).getAsJsonObject();
        update.getAsJsonObject("source").addProperty("subscriptionPosition", "LATEST");
        update.getAsJsonObject("sink").addProperty("forwardSourceMessageProperty", false);
        resource.updateFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, update.toString(), null);

        ArgumentCaptor<FunctionMetaData> metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        FunctionDetails details = metadata.getValue().getFunctionDetails();
        assertEquals(details.getSource().getSubscriptionPosition(), SubscriptionPosition.LATEST);
        assertEquals(details.getSink().isForwardSourceMessageProperty(), false);
    }

    @Test
    public void testUpdateParallelismKeepsOmittedSubscriptionPosition() {
        mockedFunctionMetadata.getFunctionDetails().getSource().setSubscriptionPosition(SubscriptionPosition.EARLIEST);
        mockedFunctionMetadata.setPackageLocation().setPackagePath(getPulsarApiExamplesNar().toURI().toString());
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);

        JsonObject update = JsonParser.parseString(mockedFunctionMetadata.getFunctionDetails().toJson())
                .getAsJsonObject();
        update.addProperty("parallelism", PARALLELISM + 1);
        update.getAsJsonObject("source").remove("subscriptionPosition");
        resource.updateFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, update.toString(), null);

        ArgumentCaptor<FunctionMetaData> metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        FunctionDetails details = metadata.getValue().getFunctionDetails();
        assertEquals(details.getParallelism(), PARALLELISM + 1);
        assertEquals(details.getSource().getSubscriptionPosition(), SubscriptionPosition.EARLIEST);
    }

    @Test(dataProvider = "legacyProducerUpdates")
    public void testPartialRetryAndBatchingSettings(boolean enabled) {
        FunctionDetails existing = mockedFunctionMetadata.getFunctionDetails();
        existing.setRetryDetails().setMaxMessageRetries(3);
        existing.getSink().setProducerSpec().setBatchingSpec().setEnabled(enabled).setBatchingMaxMessages(10)
                .setBatchingMaxPublishDelayMs(42);
        FunctionDetails request = new FunctionDetails().copyFrom(existing);
        request.getRetryDetails().clearMaxMessageRetries().setDeadLetterTopic("dlq");
        request.getSink().getProducerSpec().getBatchingSpec()
                .clearEnabled().clearBatchingMaxPublishDelayMs().setBatchingMaxMessages(20);
        FunctionDetails updated = updateDetails(request);
        assertEquals(updated.getRetryDetails().getMaxMessageRetries(), 3);
        assertEquals(updated.getRetryDetails().getDeadLetterTopic(), "dlq");
        var batching = updated.getSink().getProducerSpec().getBatchingSpec();
        assertEquals(batching.isEnabled(), enabled);
        assertEquals(batching.getBatchingMaxMessages(), 20);
        assertEquals(batching.getBatchingMaxPublishDelayMs(), 42);
    }

    @Test
    public void testWindowOnlyConfigRemovesPreviousUserKeys() {
        FunctionDetails existing = mockedFunctionMetadata.getFunctionDetails();
        WindowConfig window = new WindowConfig().setWindowLengthCount(10)
                .setActualWindowFunctionClassName(CommaWindowFunction.class.getName());
        existing.setUserConfig(new Gson().toJson(Map.of(WindowConfig.WINDOW_CONFIG_KEY, window, "old", "value")));
        FunctionDetails request = new FunctionDetails().copyFrom(existing);
        request.setUserConfig(new Gson().toJson(Map.of(WindowConfig.WINDOW_CONFIG_KEY, window)));
        FunctionConfig updated = FunctionConfigUtils.convertFromDetails(updateDetails(request));
        assertEquals(updated.getUserConfig(), Map.of());
        assertEquals(updated.getWindowConfig().getWindowLengthCount(), Integer.valueOf(10));
    }

    private FunctionDetails updateDetails(FunctionDetails request) {
        mockedFunctionMetadata.setPackageLocation().setPackagePath(getPulsarApiExamplesNar().toURI().toString());
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);
        resource.updateFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, request.toJson(), null);
        ArgumentCaptor<FunctionMetaData> metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        return metadata.getValue().getFunctionDetails();
    }

    @DataProvider
    public Object[][] legacyProducerUpdates() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "legacyProducerUpdates")
    public void testUpdatePreservesOmittedLegacyConfig(boolean updatePendingMessages) {
        FunctionDetails existing = mockedFunctionMetadata.getFunctionDetails();
        String userConfig = "{\"mode\":\"strict\"}";
        existing.setUserConfig(userConfig);
        existing.getSource().setCleanupSubscription(true);
        existing.getSink().setProducerSpec().setCompressionType(CompressionType.ZSTD)
                .setUseThreadLocalProducers(true).setBatchBuilder("KEY_BASED").setMaxPendingMessages(25);
        mockedFunctionMetadata.setPackageLocation().setPackagePath(getPulsarApiExamplesNar().toURI().toString());
        when(mockedManager.containsFunction(TENANT, NAMESPACE, FUNCTION)).thenReturn(true);

        FunctionDetails request = new FunctionDetails();
        request.copyFrom(existing);
        request.setParallelism(PARALLELISM + 1);
        request.clearUserConfig();
        request.getSource().clearCleanupSubscription();
        request.getSink().clearProducerSpec();
        if (updatePendingMessages) {
            request.getSink().setProducerSpec().setMaxPendingMessages(50);
        }
        resource.updateFunction(TENANT, NAMESPACE, FUNCTION, null, null, null, request.toJson(), null);

        ArgumentCaptor<FunctionMetaData> metadata = ArgumentCaptor.forClass(FunctionMetaData.class);
        verify(mockedManager).updateFunctionOnLeader(metadata.capture(), eq(false));
        FunctionDetails updated = metadata.getValue().getFunctionDetails();
        assertEquals(updated.getParallelism(), PARALLELISM + 1);
        assertEquals(updated.getUserConfig(), userConfig);
        assertEquals(updated.getSource().isCleanupSubscription(), true);
        var producer = updated.getSink().getProducerSpec();
        assertEquals(producer.getCompressionType(), CompressionType.ZSTD);
        assertEquals(producer.isUseThreadLocalProducers(), true);
        assertEquals(producer.getBatchBuilder(), "KEY_BASED");
        assertEquals(producer.getMaxPendingMessages(), updatePendingMessages ? 50 : 25);
    }

    protected File downloadFunction(final String path, final AuthenticationParameters authParams)
            throws IOException {
        Response response = resource.downloadFunction(path, authParams);
        StreamingOutput streamingOutput = readEntity(response, StreamingOutput.class);
        File pkgFile = File.createTempFile("testpkg", "nar");
        try (OutputStream output = new FileOutputStream(pkgFile)) {
            streamingOutput.write(output);
        }
        return pkgFile;
    }

    private <T> T readEntity(Response response, Class<T> clazz) {
        return clazz.cast(response.getEntity());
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
    ) throws IOException {
        resource.getFunctionInfo(
                tenant,
                namespace,
                function, null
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

    @SuppressWarnings("unchecked")
    protected List<String> listDefaultFunctions() {
        return new Gson().fromJson(readEntity(resource.listFunctions(
                TENANT,
                NAMESPACE, null
        ), String.class), List.class);
    }

    private FunctionDetails getDefaultFunctionInfo() throws IOException {
        String json = (String) resource.getFunctionInfo(
                TENANT,
                NAMESPACE,
                FUNCTION,
                AuthenticationParameters.builder().build()
        ).getEntity();
        FunctionDetails functionDetails = new FunctionDetails();
        functionDetails.parseFromJson(json);
        return functionDetails;
    }

    @Test(expectedExceptions = RestException.class, expectedExceptionsMessageRegExp =
            "Function test-function doesn't exist")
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
        functionDetails.setName(FUNCTION);
        functionDetails.setNamespace(NAMESPACE);
        functionDetails.setProcessingGuarantees(ProcessingGuarantees.ATMOST_ONCE);
        functionDetails.setAutoAck(true);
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

        FunctionDetails actual = getDefaultFunctionInfo();
        assertEquals(
                functionDetails.toByteArray(),
                actual.toByteArray());
    }
}
