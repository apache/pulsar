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
package org.apache.pulsar.broker.admin;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import lombok.Cleanup;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.PulsarServerException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.auth.MockAuthenticationProvider;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.authentication.AuthenticationDataHttps;
import org.apache.pulsar.broker.lookup.LookupResult;
import org.apache.pulsar.broker.namespace.LookupOptions;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.namespace.TopicExistsInfo;
import org.apache.pulsar.broker.rest.Topics;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.BrokerServiceException.MetadataSessionLostException;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.schema.StringSchema;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.apache.pulsar.common.policies.data.ClusterDataImpl;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.websocket.data.ProducerAcks;
import org.apache.pulsar.websocket.data.ProducerMessage;
import org.apache.pulsar.websocket.data.ProducerMessages;
import org.assertj.core.api.SoftAssertions;
import org.mockito.ArgumentCaptor;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * REST produce tests that replace the broker's services or start a second broker, so each one runs on a broker of
 * its own. {@link TopicsTest} has the tests that share one.
 */
public class TopicsOwnBrokerTest extends MockedPulsarServiceBaseTest {

    private Topics topics;
    private final String testLocalCluster = "test";
    private final String testTenant = "my-tenant";
    private final String testNamespace = "my-namespace";
    private final String testTopicName = "my-topic";

    @Override
    @BeforeMethod
    protected void setup() throws Exception {
        super.internalSetup();
        topics = spy(new Topics());
        topics.setPulsar(pulsar);
        HttpServletRequest request = mock(HttpServletRequest.class);
        doReturn("http").when(request).getScheme();
        topics.setHttpRequest(request);
        doReturn(TopicDomain.persistent.value()).when(topics).domain();
        doReturn("test-app").when(topics).clientAppId();
        doReturn(mock(AuthenticationDataHttps.class)).when(topics).clientAuthData();
        doReturn(null).when(topics).getWebServiceListenerName();
        admin.clusters().createCluster(testLocalCluster, new ClusterDataImpl());
        admin.tenants().createTenant(testTenant, new TenantInfoImpl(Set.of("role1", "role2"),
                Set.of(testLocalCluster)));
        admin.namespaces().createNamespace(testTenant + "/" + testNamespace,
                                           Set.of(testLocalCluster));
    }

    @Override
    @AfterMethod
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testProduceWithMissingNamespaceOrTopic() throws Exception {
        String namespace = testTenant + "/" + testNamespace;
        admin.namespaces().setAutoTopicCreation(namespace,
                AutoTopicCreationOverride.builder().allowAutoTopicCreation(false).build());

        try (HttpClient client = HttpClient.newHttpClient()) {
            SoftAssertions softly = new SoftAssertions();
            assertProduceNotFound(softly, client, pulsar, namespace + "-missing/" + testTopicName,
                    "Namespace not found");
            assertProduceNotFound(softly, client, pulsar, namespace + "/" + testTopicName, "not found");
            softly.assertAll();
        }
    }

    @Test
    public void testProduceWithMissingTenantDuringAuthorization() throws Exception {
        ServiceConfiguration authConf = getDefaultConf();
        authConf.setAuthenticationEnabled(true);
        authConf.setAuthorizationEnabled(true);
        authConf.setAuthenticationProviders(Set.of(MockAuthenticationProvider.class.getName()));
        try (PulsarTestContext context = createAdditionalPulsarTestContext(authConf);
                HttpClient client = HttpClient.newHttpClient()) {
            SoftAssertions softly = new SoftAssertions();
            assertProduceNotFound(softly, client, context.getPulsarService(),
                    testTenant + "-missing/" + testNamespace + "/" + testTopicName, "Tenant does not exist");
            softly.assertAll();
        }
    }

    private static void assertProduceNotFound(SoftAssertions softly, HttpClient client, PulsarService broker,
                                              String topicPath, String reason) throws Exception {
        for (TopicDomain domain : List.of(TopicDomain.persistent, TopicDomain.non_persistent)) {
            for (String suffix : List.of("", "/partitions/0")) {
                URI uri = URI.create(broker.getWebServiceAddress() + "/topics/" + domain + "/" + topicPath + suffix);
                HttpRequest request = HttpRequest.newBuilder(uri)
                        .header("Content-Type", "application/json")
                        .header("mockuser", "pass.pass")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"messages\":[{\"payload\":\"aGVsbG8=\"}]}"))
                        .build();
                HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
                softly.assertThat(response.statusCode()).as("POST %s: %s", uri, response.body()).isEqualTo(404);
                softly.assertThat(response.body()).as("POST %s response", uri).contains(reason);
            }
        }
    }

    @Test
    public void testProduceFailed() throws Exception {
        admin.topics().createNonPartitionedTopic("persistent://" + testTenant + "/" + testNamespace
                + "/" + testTopicName);
        pulsar.getBrokerService().getTopic("persistent://" + testTenant + "/" + testNamespace
                + "/" + testTopicName, false).thenAccept(topic -> {
            try {
                PersistentTopic mockPersistentTopic = spy((PersistentTopic) topic.get());
                AtomicInteger count = new AtomicInteger();
                doAnswer(new Answer() {
                    @Override
                    public Object answer(InvocationOnMock invocationOnMock) throws Throwable {
                        Topic.PublishContext publishContext = invocationOnMock.getArgument(1);
                        if (count.getAndIncrement() < 2) {
                            publishContext.completed(null, -1, -1);
                        } else {
                            publishContext.completed(new BrokerServiceException.TopicFencedException("Fake exception"),
                                    -1, -1);
                        }
                        return null;
                    }
                }).when(mockPersistentTopic).publishMessage(any(), any());
                BrokerService mockBrokerService = spy(pulsar.getBrokerService());
                doReturn(CompletableFuture.completedFuture(Optional.of(mockPersistentTopic)))
                        .when(mockBrokerService).getTopic(anyString(), anyBoolean());
                doReturn(mockBrokerService).when(pulsar).getBrokerService();
                AsyncResponse asyncResponse = mock(AsyncResponse.class);
                Schema<String> schema = StringSchema.utf8();
                ProducerMessages producerMessages = new ProducerMessages();
                producerMessages.setKeySchema(ObjectMapperFactory.getMapper().getObjectMapper().
                        writeValueAsString(schema.getSchemaInfo()));
                producerMessages.setValueSchema(ObjectMapperFactory.getMapper().getObjectMapper().
                        writeValueAsString(schema.getSchemaInfo()));
                String message = "["
                        + "{\"key\":\"my-key\",\"payload\":\"RestProducer:1\","
                        + "\"eventTime\":1603045262772,\"sequenceId\":1},"
                        + "{\"key\":\"my-key\",\"payload\":\"RestProducer:2\","
                        + "\"eventTime\":1603045262772,\"sequenceId\":2},"
                        + "{\"key\":\"my-key\",\"payload\":\"RestProducer:3\","
                        + "\"eventTime\":1603045262772,\"sequenceId\":3},"
                        + "{\"key\":\"my-key\",\"payload\":\"RestProducer:4\","
                        + "\"eventTime\":1603045262772,\"sequenceId\":4}]";
                producerMessages.setMessages(TopicsTest.createMessages(message));
                // Previous request should trigger namespace bundle loading, retry produce.
                topics.produceOnPersistentTopic(asyncResponse, testTenant, testNamespace, testTopicName,
                        false, producerMessages);
                ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
                verify(asyncResponse, timeout(5000).times(1)).resume(responseCaptor.capture());
                Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.OK.getStatusCode());
                Object responseEntity = responseCaptor.getValue().getEntity();
                Assert.assertTrue(responseEntity instanceof ProducerAcks);
                ProducerAcks response = (ProducerAcks) responseEntity;
                Assert.assertEquals(response.getMessagePublishResults().size(), 4);
                int errorResponse = 0;
                for (int index = 0; index < response.getMessagePublishResults().size(); index++) {
                    int errorCode = response.getMessagePublishResults().get(index).getErrorCode();
                    if (0 == errorCode) {
                        Assert.assertEquals(Integer.parseInt(response.getMessagePublishResults().get(index)
                                .getMessageId().split(":")[2]), -1);
                        Assert.assertTrue(response.getMessagePublishResults().get(index)
                                .getMessageId().length() > 0);
                    } else {
                        errorResponse++;
                        Assert.assertEquals(errorCode, 2);
                        Assert.assertEquals(response.getMessagePublishResults().get(index).getErrorMsg(),
                                "org.apache.pulsar.broker.service.BrokerServiceException$"
                                         + "TopicFencedException: Fake exception");
                    }
                }
                // Add entry start to fail after 2nd operation, we published 4 msg so expecting 2 error response.
                Assert.assertTrue(errorResponse == 2);
            } catch (Throwable e) {
                Assert.fail(e.getMessage());
            }
        }).get();
    }

    @Test
    public void testRedirectAfterBundleMove() throws Exception {
        String namespace = testTenant + "/" + testNamespace;
        TopicName topic = TopicName.get("persistent://" + namespace + "/" + testTopicName);
        admin.topics().createPartitionedTopic(topic.toString(), 3);
        ProducerMessages messages = new ProducerMessages();
        messages.setMessages(TopicsTest.createMessages("[{\"payload\":\"one\",\"sequenceId\":1}]"));
        AsyncResponse initial = mock(AsyncResponse.class);
        topics.produceOnPersistentTopic(initial, testTenant, testNamespace, testTopicName, false, messages);
        ArgumentCaptor<Response> response = ArgumentCaptor.forClass(Response.class);
        verify(initial, timeout(5000)).resume(response.capture());
        Assert.assertEquals(response.getValue().getStatus(), 200);
        Assert.assertTrue(pulsar.getBrokerService().getTopicReference(topic.getPartition(0).toString()).isPresent());
        Assert.assertTrue(pulsar.getBrokerService().getTopicReference(topic.getPartition(1).toString()).isEmpty());

        conf.setBrokerServicePort(Optional.of(0));
        conf.setWebServicePort(Optional.of(0));
        @Cleanup
        PulsarTestContext second = createAdditionalPulsarTestContext(conf);
        PulsarService owner = second.getPulsarService();
        var previousOwner = pulsar.getNamespaceService().getBrokerServiceUrlAsync(topic.getPartition(1),
                LookupOptions.builder().build()).get();
        Assert.assertEquals(previousOwner.orElseThrow().getLookupData().getBrokerId(), pulsar.getBrokerId());
        admin.namespaces().unload(namespace);
        var lookup = owner.getNamespaceService().getBrokerServiceUrlAsync(topic.getPartition(1),
                LookupOptions.builder().authoritative(true).build()).get().orElseThrow();
        Assert.assertEquals(lookup.getLookupData().getBrokerId(), owner.getBrokerId());

        UriInfo uriInfo = mock(UriInfo.class);
        FieldUtils.writeField(topics, "uri", uriInfo, true);
        for (int partition : new int[]{-1, 1}) {
            String path = "/topics/persistent/" + namespace + "/" + testTopicName
                    + (partition == -1 ? "" : "/partitions/" + partition);
            doReturn(URI.create(pulsar.getWebServiceAddress() + path)).when(uriInfo).getRequestUri();
            AsyncResponse retry = mock(AsyncResponse.class);
            if (partition == -1) {
                topics.produceOnPersistentTopic(retry, testTenant, testNamespace, testTopicName, false, messages);
            } else {
                topics.produceOnPersistentTopicPartition(retry, testTenant, testNamespace, testTopicName,
                        partition, false, messages);
            }
            verify(retry, timeout(5000)).resume(response.capture());
            Assert.assertEquals(response.getValue().getStatus(), 307);
            Assert.assertEquals(response.getValue().getLocation(), URI.create(owner.getWebServiceAddress() + path));
        }

        // Replay a local lookup result that arrives after the unload. Other partitions point to the new owner.
        NamespaceService namespaceService = pulsar.getNamespaceService();
        doReturn(CompletableFuture.completedFuture(previousOwner)).when(namespaceService)
                .getBrokerServiceUrlAsync(eq(topic.getPartition(1)), any());
        AsyncResponse delayed = mock(AsyncResponse.class);
        topics.produceOnPersistentTopic(delayed, testTenant, testNamespace, testTopicName, false, messages);
        verify(delayed, timeout(5000)).resume(response.capture());
        Assert.assertEquals(response.getValue().getStatus(), 307);
        Assert.assertFalse(pulsar.getRestProducerContext().isTopicOwned(topic.toString()));
    }

    @Test
    public void testLookUpWithRedirect() throws Exception {
        String topicName = "persistent://" + testTenant + "/" + testNamespace + "/" + testTopicName;
        URI requestPath = URI.create(pulsar.getWebServiceAddress() + "/topics/my-tenant/my-namespace/my-topic");
        //create topic on one broker
        admin.topics().createNonPartitionedTopic(topicName);
        conf.setBrokerServicePort(Optional.of(0));
        conf.setBrokerServicePortTls(Optional.of(0));
        conf.setWebServicePort(Optional.of(0));
        conf.setWebServicePortTls(Optional.of(0));
        conf.setTlsTrustCertsFilePath(CA_CERT_FILE_PATH);
        conf.setTlsCertificateFilePath(BROKER_CERT_FILE_PATH);
        conf.setTlsKeyFilePath(BROKER_KEY_FILE_PATH);
        @Cleanup
        PulsarTestContext pulsarTestContext2 = createAdditionalPulsarTestContext(conf);
        PulsarService pulsar2 = pulsarTestContext2.getPulsarService();
        doReturn(false).when(topics).isRequestHttps();
        UriInfo uriInfo = mock(UriInfo.class);
        doReturn(requestPath).when(uriInfo).getRequestUri();
        FieldUtils.writeField(topics, "uri", uriInfo, true);
        //do produce on another broker
        topics.setPulsar(pulsar2);
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        ProducerMessages producerMessages = new ProducerMessages();
        producerMessages.setValueSchema(ObjectMapperFactory.getMapper().getObjectMapper().
                writeValueAsString(Schema.INT64.getSchemaInfo()));
        String message = "[]";
        producerMessages.setMessages(TopicsTest.createMessages(message));
        topics.produceOnPersistentTopic(asyncResponse, testTenant, testNamespace, testTopicName,
                false, producerMessages);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(asyncResponse, timeout(5000).times(1)).resume(responseCaptor.capture());
        // Verify got redirect response
        Assert.assertEquals(responseCaptor.getValue().getStatusInfo(), Response.Status.TEMPORARY_REDIRECT);
        // Verify URI point to address of broker the topic was created on
        Assert.assertEquals(responseCaptor.getValue().getLocation().toString(), requestPath.toString());
    }

    @Test
    public void testProduceWithThrottledOwnerLookup() throws Exception {
        String partitionedTopic = "my-partitioned-topic";
        String namespace = testTenant + "/" + testNamespace;
        // The first broker owns the topics.
        admin.topics().createNonPartitionedTopic("persistent://" + namespace + "/" + testTopicName);
        admin.topics().createPartitionedTopic("persistent://" + namespace + "/" + partitionedTopic, 2);
        // Produce with a stored schema version, as a new schema can only be added by the owner broker.
        admin.schemas().createSchema("persistent://" + namespace + "/" + testTopicName,
                Schema.STRING.getSchemaInfo());
        admin.schemas().createSchema("persistent://" + namespace + "/" + partitionedTopic,
                Schema.STRING.getSchemaInfo());
        conf.setBrokerServicePort(Optional.of(0));
        conf.setWebServicePort(Optional.of(0));
        @Cleanup
        PulsarTestContext pulsarTestContext2 = createAdditionalPulsarTestContext(conf);
        PulsarService pulsar2 = pulsarTestContext2.getPulsarService();
        topics.setPulsar(pulsar2);
        pulsar2.getBrokerService().getLookupRequestSemaphore().drainPermits();

        assertProduceRejected(response -> topics.produceOnPersistentTopic(response, testTenant, testNamespace,
                testTopicName, false, createStringMessage()), 503, "Too many concurrent lookup request");
        assertProduceRejected(response -> topics.produceOnPersistentTopic(response, testTenant, testNamespace,
                partitionedTopic, false, createStringMessage()), 503, "Too many concurrent lookup request");
        assertProduceRejected(response -> topics.produceOnPersistentTopicPartition(response, testTenant,
                testNamespace, partitionedTopic, 0, false, createStringMessage()), 503,
                "Too many concurrent lookup request");
    }

    @DataProvider
    public Object[][] lookupsWithoutBroker() {
        return new Object[][]{
                {new BrokerServiceException("Fake lookup failure"), 500, "Fake lookup failure"},
                {new MetadataSessionLostException("Fake lost session"), 503, "Fake lost session"},
                // The lookup selected this broker, which can't acquire the bundle.
                {new PulsarServerException("Fake acquire failure",
                        new CompletionException(new MetadataSessionLostException("Fake lost session"))),
                        503, "Fake lost session"},
                // The lookup completes without a broker.
                {null, 503, "No broker was found available"},
        };
    }

    @Test(dataProvider = "lookupsWithoutBroker")
    public void testProduceWithoutOwnerBroker(Throwable lookupFailure, int expectedStatus, String expectedMessage)
            throws Exception {
        String topicName = "persistent://" + testTenant + "/" + testNamespace + "/" + testTopicName;
        admin.topics().createNonPartitionedTopic(topicName);
        admin.schemas().createSchema(topicName, Schema.STRING.getSchemaInfo());
        NamespaceService namespaceService = pulsar.getNamespaceService();
        doReturn(createLookupWithoutBroker(lookupFailure))
                .when(namespaceService).getBrokerServiceUrlAsync(eq(TopicName.get(topicName)), any());

        assertProduceRejected(response -> topics.produceOnPersistentTopic(response, testTenant, testNamespace,
                testTopicName, false, createStringMessage()), expectedStatus, expectedMessage);
    }

    @DataProvider
    public Object[][] retryableLookups() {
        return new Object[][]{
                {new MetadataSessionLostException("Fake lost session"), "Fake lost session"},
                // The lookup completes without a broker.
                {null, "No broker was found available"},
        };
    }

    @Test(dataProvider = "retryableLookups")
    public void testProduceWhenOnePartitionLookupIsRetryable(Throwable lookupFailure, String expectedMessage)
            throws Exception {
        String topicName = "persistent://" + testTenant + "/" + testNamespace + "/" + testTopicName;
        admin.topics().createPartitionedTopic(topicName, 2);
        admin.schemas().createSchema(topicName, Schema.STRING.getSchemaInfo());
        NamespaceService namespaceService = pulsar.getNamespaceService();
        doReturn(CompletableFuture.failedFuture(new BrokerServiceException("Fake lookup failure")))
                .when(namespaceService).getBrokerServiceUrlAsync(eq(TopicName.get(topicName).getPartition(0)), any());
        doReturn(createLookupWithoutBroker(lookupFailure))
                .when(namespaceService).getBrokerServiceUrlAsync(eq(TopicName.get(topicName).getPartition(1)), any());

        assertProduceRejected(response -> topics.produceOnPersistentTopic(response, testTenant, testNamespace,
                testTopicName, false, createStringMessage()), 503, expectedMessage);
    }

    @Test
    public void testProduceRedirectsWhenOnePartitionLookupFails() throws Exception {
        String topicName = "persistent://" + testTenant + "/" + testNamespace + "/" + testTopicName;
        admin.topics().createPartitionedTopic(topicName, 2);
        // The first broker owns the partitions.
        admin.lookups().lookupPartitionedTopic(topicName);
        URI requestPath = URI.create(pulsar.getWebServiceAddress() + "/topics/my-tenant/my-namespace/my-topic");
        conf.setBrokerServicePort(Optional.of(0));
        conf.setWebServicePort(Optional.of(0));
        @Cleanup
        PulsarTestContext pulsarTestContext2 = createAdditionalPulsarTestContext(conf);
        PulsarService pulsar2 = pulsarTestContext2.getPulsarService();
        NamespaceService namespaceService = pulsar2.getNamespaceService();
        doReturn(CompletableFuture.failedFuture(new BrokerServiceException("Fake lookup failure")))
                .when(namespaceService).getBrokerServiceUrlAsync(eq(TopicName.get(topicName).getPartition(0)), any());
        topics.setPulsar(pulsar2);
        doReturn(false).when(topics).isRequestHttps();
        UriInfo uriInfo = mock(UriInfo.class);
        doReturn(requestPath).when(uriInfo).getRequestUri();
        FieldUtils.writeField(topics, "uri", uriInfo, true);

        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        topics.produceOnPersistentTopic(asyncResponse, testTenant, testNamespace, testTopicName, false,
                createStringMessage());

        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(asyncResponse, timeout(5000).times(1)).resume(responseCaptor.capture());
        assertThat(responseCaptor.getValue().getStatusInfo()).isEqualTo(Response.Status.TEMPORARY_REDIRECT);
        assertThat(responseCaptor.getValue().getLocation()).isEqualTo(requestPath);
    }

    private static CompletableFuture<Optional<LookupResult>> createLookupWithoutBroker(Throwable lookupFailure) {
        return lookupFailure == null
                ? CompletableFuture.completedFuture(Optional.empty()) : CompletableFuture.failedFuture(lookupFailure);
    }

    private static ProducerMessages createStringMessage() {
        ProducerMessage message = new ProducerMessage();
        message.setPayload("RestProducer:1");
        ProducerMessages producerMessages = new ProducerMessages();
        producerMessages.setSchemaVersion(0);
        producerMessages.setMessages(List.of(message));
        return producerMessages;
    }

    private static void assertProduceRejected(Consumer<AsyncResponse> request, int expectedStatus,
                                              String expectedMessage) {
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        request.accept(asyncResponse);
        ArgumentCaptor<RestException> responseCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(asyncResponse, timeout(5000).times(1)).resume(responseCaptor.capture());
        assertThat(responseCaptor.getValue()).hasMessageContaining(expectedMessage);
        assertThat(responseCaptor.getValue().getResponse().getStatus()).isEqualTo(expectedStatus);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLookUpWithException() throws Exception {
        String topicName = "persistent://" + testTenant + "/" + testNamespace + "/" + testTopicName;
        admin.topics().createNonPartitionedTopic(topicName);
        NamespaceService nameSpaceService = mock(NamespaceService.class);
        CompletableFuture future = new CompletableFuture();
        future.completeExceptionally(new BrokerServiceException("Fake Exception"));
        CompletableFuture existFuture = new CompletableFuture();
        existFuture.complete(TopicExistsInfo.newNonPartitionedTopicExists());
        doReturn(future).when(nameSpaceService).getBrokerServiceUrlAsync(any(), any());
        doReturn(existFuture).when(nameSpaceService).checkTopicExistsAsync(any());
        CompletableFuture existBooleanFuture = new CompletableFuture();
        existBooleanFuture.complete(false);
        doReturn(existBooleanFuture).when(nameSpaceService).checkNonPartitionedTopicExists(any());
        doReturn(nameSpaceService).when(pulsar).getNamespaceService();
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        ProducerMessages producerMessages = new ProducerMessages();
        producerMessages.setValueSchema(ObjectMapperFactory.getMapper().getObjectMapper().
                writeValueAsString(Schema.INT64.getSchemaInfo()));
        String message = "[]";
        producerMessages.setMessages(TopicsTest.createMessages(message));
        topics.produceOnPersistentTopic(asyncResponse, testTenant, testNamespace, testTopicName,
                false, producerMessages);
        ArgumentCaptor<RestException> responseCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(asyncResponse, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertTrue(responseCaptor.getValue().getMessage().contains(topicName + " not found"));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testLookUpTopicNotExist() throws Exception {
        String topicName = "persistent://" + testTenant + "/" + testNamespace + "/" + testTopicName;
        NamespaceService nameSpaceService = mock(NamespaceService.class);
        CompletableFuture existFuture = new CompletableFuture();
        existFuture.complete(TopicExistsInfo.newTopicNotExists());
        CompletableFuture existBooleanFuture = new CompletableFuture();
        existBooleanFuture.complete(false);
        doReturn(existFuture).when(nameSpaceService).checkTopicExistsAsync(any());
        doReturn(existBooleanFuture).when(nameSpaceService).checkNonPartitionedTopicExists(any());
        doReturn(nameSpaceService).when(pulsar).getNamespaceService();
        AsyncResponse asyncResponse = mock(AsyncResponse.class);
        ProducerMessages producerMessages = new ProducerMessages();
        producerMessages.setValueSchema(ObjectMapperFactory.getMapper().getObjectMapper().
                writeValueAsString(Schema.INT64.getSchemaInfo()));
        String message = "[]";
        producerMessages.setMessages(TopicsTest.createMessages(message));
        topics.produceOnPersistentTopic(asyncResponse, testTenant, testNamespace, testTopicName,
                false, producerMessages);
        ArgumentCaptor<RestException> responseCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(asyncResponse, timeout(5000).times(1)).resume(responseCaptor.capture());
        System.out.println(responseCaptor.getValue().getMessage());
        Assert.assertTrue(responseCaptor.getValue().getMessage()
                .contains(String.format("Topic %s not found", topicName)));
    }
}
