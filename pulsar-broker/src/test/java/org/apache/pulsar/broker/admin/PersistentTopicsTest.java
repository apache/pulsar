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

import static org.apache.pulsar.client.admin.internal.TopicsImpl.TXN_CONSUMABLE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import jakarta.servlet.ServletContext;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.InternalServerErrorException;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import java.lang.reflect.Field;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.admin.v2.NonPersistentTopics;
import org.apache.pulsar.broker.admin.v2.PersistentTopics;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.authentication.AuthenticationDataHttps;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.TopicResources;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.LongRunningProcessStatus;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.Topics;
import org.apache.pulsar.client.admin.internal.TopicsImpl;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.interceptor.ProducerInterceptor;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.ProducerBase;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.ResetCursorData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.compression.CompressionCodec;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AutoSubscriptionCreationOverride;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SubscriptionStats;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.schema.LongSchemaVersion;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.utils.TestLogAppender;
import org.apache.zookeeper.KeeperException;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker-admin")
public class PersistentTopicsTest extends MockedPulsarServiceBaseTest {

    private PersistentTopics persistentTopics;
    private final String testTenant = "my-tenant";
    private final String testLocalCluster = "use";
    private final String testNamespace = "my-namespace";
    private final String testNamespaceLocal = "my-namespace-local";
    protected Field uriField;
    protected UriInfo uriInfo;
    private NonPersistentTopics nonPersistentTopic;
    private volatile NamespaceResources namespaceResourcesOverride;
    private volatile Function<NamespaceName, CompletableFuture<List<String>>> listPersistentTopicsAsyncHandler;
    // Spies that reference this method's broker, which Mockito's inline mock maker would keep, with the broker, until
    // the JVM exits: released once the broker is closed.
    private final List<Object> ownedMocks = new CopyOnWriteArrayList<>();

    private <T> T ownMock(T mock) {
        ownedMocks.add(mock);
        return mock;
    }

    @BeforeClass
    public void initPersistentTopics() throws Exception {
        uriField = PulsarWebResource.class.getDeclaredField("uri");
        uriField.setAccessible(true);
        uriInfo = mock(UriInfo.class);
    }

    @Override
    protected void doInitConf() throws Exception {
        configureInitialConfig(conf);
        conf.setCreateTopicToRemoteClusterForReplication(false);
    }

    @Override
    @BeforeMethod
    protected void setup() throws Exception {
        conf.setTopicLevelPoliciesEnabled(false);
        super.internalSetup();
        persistentTopics = ownMock(spy(PersistentTopics.class));
        persistentTopics.setServletContext(mock(ServletContext.class));
        persistentTopics.setPulsar(pulsar);
        doReturn(false).when(persistentTopics).isRequestHttps();
        doReturn(null).when(persistentTopics).originalPrincipal();
        doReturn("test").when(persistentTopics).clientAppId();
        doReturn(TopicDomain.persistent.value()).when(persistentTopics).domain();
        doNothing().when(persistentTopics).validateAdminAccessForTenant(this.testTenant);
        doReturn(mock(AuthenticationDataHttps.class)).when(persistentTopics).clientAuthData();


        nonPersistentTopic = ownMock(spy(NonPersistentTopics.class));
        nonPersistentTopic.setServletContext(mock(ServletContext.class));
        nonPersistentTopic.setPulsar(pulsar);
        doReturn(false).when(nonPersistentTopic).isRequestHttps();
        doReturn(null).when(nonPersistentTopic).originalPrincipal();
        doReturn("test").when(nonPersistentTopic).clientAppId();
        doReturn(TopicDomain.non_persistent.value()).when(nonPersistentTopic).domain();
        doNothing().when(nonPersistentTopic).validateAdminAccessForTenant(this.testTenant);
        doReturn(mock(AuthenticationDataHttps.class)).when(nonPersistentTopic).clientAuthData();

        TopicResources topicResources = ownMock(BrokerTestUtil.spyWithoutRecordingInvocations(
                new TopicResources(pulsar.getLocalMetadataStore())));
        PulsarResources resources = ownMock(BrokerTestUtil.spyWithoutRecordingInvocations(
                new PulsarResources(pulsar.getLocalMetadataStore(), pulsar.getConfigurationMetadataStore())));
        NamespaceResources namespaceResources = resources.getNamespaceResources();
        doAnswer(invocation -> {
            NamespaceResources override = namespaceResourcesOverride;
            return override != null ? override : namespaceResources;
        }).when(resources).getNamespaceResources();
        doReturn(topicResources).when(resources).getTopicResources();
        doAnswer(invocation -> {
            Function<NamespaceName, CompletableFuture<List<String>>> handler = listPersistentTopicsAsyncHandler;
            if (handler != null) {
                CompletableFuture<List<String>> result = handler.apply(invocation.getArgument(0));
                if (result != null) {
                    return result;
                }
            }
            return invocation.callRealMethod();
        }).when(topicResources).listPersistentTopicsAsync(any());
        FieldUtils.writeField(pulsar, "pulsarResources", resources, true);

        admin.clusters().createCluster("use", ClusterData.builder().serviceUrl("http://127.0.0.3:8082").build());
        admin.clusters().createCluster("test", ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        admin.tenants().createTenant(this.testTenant,
                new TenantInfoImpl(Set.of("role1", "role2"), Set.of(testLocalCluster, "test")));
        admin.tenants().createTenant("pulsar",
                new TenantInfoImpl(Set.of("role1", "role2"), Set.of(testLocalCluster, "test")));
        admin.namespaces().createNamespace(testTenant + "/" + testNamespace, Set.of(testLocalCluster, "test"));
        admin.namespaces().createNamespace("pulsar/system", 4);
        admin.namespaces().createNamespace(testTenant + "/" + testNamespaceLocal);
    }

    @Override
    @AfterMethod(alwaysRun = true)
    protected void cleanup() throws Exception {
        namespaceResourcesOverride = null;
        listPersistentTopicsAsyncHandler = null;
        super.internalCleanup();
        ownedMocks.forEach(mock -> Mockito.framework().clearInlineMock(mock));
        ownedMocks.clear();
        // TestNG keeps this test instance until the run ends
        persistentTopics = null;
        nonPersistentTopic = null;
    }

    @Test
    public void testGetSubscriptions() {
        String testLocalTopicName = "topic-not-found";

        // 1) Confirm that the topic does not exist
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.getSubscriptions(response, testTenant, testNamespace, testLocalTopicName, true);
        ArgumentCaptor<RestException> errorCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(5000).times(1)).resume(errorCaptor.capture());
        Assert.assertEquals(errorCaptor.getValue().getResponse().getStatus(),
                Response.Status.NOT_FOUND.getStatusCode());
        Assert.assertEquals(errorCaptor.getValue().getMessage(), String.format("Topic %s not found",
                "persistent://my-tenant/my-namespace/topic-not-found"));

        // 2) Confirm that the partitioned topic does not exist
        response = mock(AsyncResponse.class);
        persistentTopics.getSubscriptions(response, testTenant, testNamespace, testLocalTopicName + "-partition-0",
                true);
        errorCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(5000).times(1)).resume(errorCaptor.capture());
        Assert.assertEquals(errorCaptor.getValue().getResponse().getStatus(),
                Response.Status.NOT_FOUND.getStatusCode());
        Assert.assertEquals(errorCaptor.getValue().getMessage(),
                "Partitioned Topic not found: persistent://my-tenant/my-namespace/topic-not-found-partition-0 has "
                        + "zero partitions");

        // Confirm that the namespace does not exist
        String notExistNamespace = "not-exist-namespace";
        response = mock(AsyncResponse.class);
        persistentTopics.getSubscriptions(response, testTenant, notExistNamespace, testLocalTopicName,
                true);
        errorCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(5000).times(1)).resume(errorCaptor.capture());
        Assert.assertEquals(errorCaptor.getValue().getResponse().getStatus(),
                Response.Status.NOT_FOUND.getStatusCode());
        Assert.assertEquals(errorCaptor.getValue().getMessage(), "Namespace not found");

        // 3) Create the partitioned topic
        response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, testLocalTopicName, 3, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 4) Create a subscription
        response = mock(AsyncResponse.class);
        persistentTopics.createSubscription(response, testTenant, testNamespace, testLocalTopicName, "test", true,
                new ResetCursorData(MessageId.earliest), false);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 5) Confirm that the subscription exists
        response = mock(AsyncResponse.class);
        persistentTopics.getSubscriptions(response, testTenant, testNamespace, testLocalTopicName + "-partition-0",
                true);
        verify(response, timeout(5000).times(1)).resume(Set.of("test"));

        // 6) Delete the subscription
        response = mock(AsyncResponse.class);
        persistentTopics.deleteSubscription(response, testTenant, testNamespace, testLocalTopicName, "test", false,
                true);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 7) Confirm that the subscription does not exist
        response = mock(AsyncResponse.class);
        persistentTopics.getSubscriptions(response, testTenant, testNamespace, testLocalTopicName + "-partition-0",
                true);
        verify(response, timeout(5000).times(1)).resume(Set.of());

        // 8) Create a sub of partitioned-topic
        response = mock(AsyncResponse.class);
        persistentTopics.createSubscription(response, testTenant, testNamespace, testLocalTopicName + "-partition-1",
                "test", true,
                new ResetCursorData(MessageId.earliest), false);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        //
        response = mock(AsyncResponse.class);
        persistentTopics.getSubscriptions(response, testTenant, testNamespace, testLocalTopicName + "-partition-1",
                true);
        verify(response, timeout(5000).times(1)).resume(Set.of("test"));
        //
        response = mock(AsyncResponse.class);
        persistentTopics.getSubscriptions(response, testTenant, testNamespace, testLocalTopicName + "-partition-0",
                true);
        verify(response, timeout(5000).times(1)).resume(Set.of());
        //
        response = mock(AsyncResponse.class);
        persistentTopics.getSubscriptions(response, testTenant, testNamespace, testLocalTopicName, true);
        verify(response, timeout(5000).times(1)).resume(Set.of("test"));

        // 9) Delete the partitioned topic
        response = mock(AsyncResponse.class);
        persistentTopics.deletePartitionedTopic(response, testTenant, testNamespace, testLocalTopicName, true, true);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
    }


    @Test
    public void testCreateSubscriptions() throws Exception {
        final int numberOfMessages = 5;
        final String subEarliest = "sub-earliest";
        final String subLatest = "sub-latest";
        final String subNoneMessageId = "sub-none-message-id";

        String testLocalTopicName = "subWithPositionOrNot";
        final String topicName = "persistent://" + testTenant + "/" + testNamespace + "/" + testLocalTopicName;
        admin.topics().createNonPartitionedTopic(topicName);

        ProducerImpl<byte[]> producer = (ProducerImpl<byte[]>) pulsarClient.newProducer().topic(topicName)
                .maxPendingMessages(30000).create();

        // 1) produce numberOfMessages message to pulsar
        for (int i = 0; i < numberOfMessages; i++) {
            log.info().attr("messageId", producer.send(new byte[10])).log("Produce messages");
        }

        // 2) Create a subscription from earliest position

        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.createSubscription(response, testTenant, testNamespace, testLocalTopicName, subEarliest, true,
                new ResetCursorData(MessageId.earliest), false);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        persistentTopics.getStats(response, testTenant, testNamespace, testLocalTopicName,
                true, true, false, false, false, false);
        ArgumentCaptor<TopicStats> statCaptor = ArgumentCaptor.forClass(TopicStats.class);
        verify(response, timeout(5000).times(1)).resume(statCaptor.capture());
        TopicStats topicStats = statCaptor.getValue();
        long msgBacklog = topicStats.getSubscriptions().get(subEarliest).getMsgBacklog();
        log.info().attr("subscription", subEarliest).attr("msgBacklog", msgBacklog)
                .log("Message back log");
        Assert.assertEquals(msgBacklog, numberOfMessages);

        // 3) Create a subscription with form latest position

        response = mock(AsyncResponse.class);
        persistentTopics.createSubscription(response, testTenant, testNamespace, testLocalTopicName, subLatest, true,
                new ResetCursorData(MessageId.latest), false);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        persistentTopics.getStats(response, testTenant, testNamespace, testLocalTopicName,
                true, true, false, false, false, false);
        statCaptor = ArgumentCaptor.forClass(TopicStats.class);
        verify(response, timeout(5000).times(1)).resume(statCaptor.capture());
        topicStats = statCaptor.getValue();
        msgBacklog = topicStats.getSubscriptions().get(subLatest).getMsgBacklog();
        log.info().attr("subscription", subLatest).attr("msgBacklog", msgBacklog)
                .log("Message back log");
        Assert.assertEquals(msgBacklog, 0);

        // 4) Create a subscription without position

        response = mock(AsyncResponse.class);
        persistentTopics.createSubscription(response, testTenant, testNamespace, testLocalTopicName,
                subNoneMessageId, true,
                null, false);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        persistentTopics.getStats(response, testTenant, testNamespace, testLocalTopicName,
                true, true, false, false, false, false);
        statCaptor = ArgumentCaptor.forClass(TopicStats.class);
        verify(response, timeout(5000).times(1)).resume(statCaptor.capture());
        topicStats = statCaptor.getValue();
        msgBacklog = topicStats.getSubscriptions().get(subNoneMessageId).getMsgBacklog();
        log.info().attr("subscription", subNoneMessageId).attr("msgBacklog", msgBacklog)
                .log("Message back log");
        Assert.assertEquals(msgBacklog, 0);

        // 5) Create replicated subscription
        response = mock(AsyncResponse.class);
        String replicateSubName = "sub-none-message-id-replicated-sub";
        persistentTopics.createSubscription(response, testTenant, testNamespace, testLocalTopicName, replicateSubName,
                true,
                null, true);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        persistentTopics.getStats(response, testTenant, testNamespace, testLocalTopicName,
                true, true, false, false, false, false);
        statCaptor = ArgumentCaptor.forClass(TopicStats.class);
        verify(response, timeout(5000).times(1)).resume(statCaptor.capture());
        topicStats = statCaptor.getValue();
        Assert.assertNotNull(topicStats.getSubscriptions().get(replicateSubName));
        Assert.assertTrue(topicStats.getSubscriptions().get(replicateSubName).isReplicated());
        producer.close();
    }

    @Test
    public void testCreateSubscriptionForNonPersistentTopic() throws InterruptedException {
        doReturn(TopicDomain.non_persistent.value()).when(persistentTopics).domain();
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<WebApplicationException> responseCaptor = ArgumentCaptor.forClass(RestException.class);
        persistentTopics.createSubscription(response, testTenant, testNamespace,
                "testCreateSubscriptionForNonPersistentTopic", "sub",
                true, new ResetCursorData(MessageId.earliest), false);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getResponse().getStatus(),
                Response.Status.BAD_REQUEST.getStatusCode());
    }

    @Test
    public void testTerminatePartitionedTopic() {
        String testLocalTopicName = "topic-not-found";

        // 3) Create the partitioned topic
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, testLocalTopicName, 1, true);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 5) Create a subscription
        response = mock(AsyncResponse.class);
        persistentTopics.createSubscription(response, testTenant, testNamespace, testLocalTopicName, "test", true,
                new ResetCursorData(MessageId.earliest), false);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 9) terminate partitioned topic
        response = mock(AsyncResponse.class);
        persistentTopics.terminatePartitionedTopic(response, testTenant, testNamespace, testLocalTopicName, true);
        Map<Integer, MessageId> messageIds = new ConcurrentHashMap<>();
        messageIds.put(0, new MessageIdImpl(3, -1, -1));
        verify(response, timeout(5000).times(1)).resume(messageIds);
    }

    @DataProvider(name = "partitionTerminateErrors")
    public Object[][] partitionTerminateErrors() {
        String failedPartition = "persistent://" + testTenant + "/" + testNamespace
                + "/topic-terminate-failed-partition-partition-0";
        return new Object[][]{
                {new PulsarAdminException.NotFoundException(
                        new RuntimeException("Topic not found"),
                        "Topic " + failedPartition + " not found", 404), 404},
                {new PulsarAdminException.ConflictException(
                        new RuntimeException("Topic is fenced"), "Topic is fenced", 409), 409},
        };
    }

    @Test(dataProvider = "partitionTerminateErrors")
    public void testTerminatePartitionedTopicWithFailedPartition(PulsarAdminException error, int expectedStatus)
            throws Exception {
        String testLocalTopicName = "topic-terminate-failed-partition";
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, testLocalTopicName, 2, true);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // Terminating partition-0 fails, terminating partition-1 succeeds
        PulsarAdmin mockAdmin = ownMock(mock(PulsarAdmin.class));
        Topics mockTopics = ownMock(mock(Topics.class));
        doReturn(mockTopics).when(mockAdmin).topics();
        doAnswer(invocation -> {
            String topic = invocation.getArgument(0);
            if (topic.endsWith("-partition-0")) {
                return CompletableFuture.failedFuture(error);
            }
            return CompletableFuture.completedFuture(new MessageIdImpl(3, -1, -1));
        }).when(mockTopics).terminateTopicAsync(anyString());
        doReturn(mockAdmin).when(pulsar).getAdminClient();

        response = mock(AsyncResponse.class);
        persistentTopics.terminatePartitionedTopic(response, testTenant, testNamespace, testLocalTopicName, true);

        // The response is resumed once, with the status of the failed partition
        ArgumentCaptor<Throwable> errorCaptor = ArgumentCaptor.forClass(Throwable.class);
        verify(response, timeout(5000).atLeastOnce()).resume(errorCaptor.capture());
        Throwable first = errorCaptor.getAllValues().get(0);
        assertTrue(first instanceof RestException, "Expected a RestException but got: " + first);
        assertEquals(((RestException) first).getResponse().getStatus(), expectedStatus);
        if (error instanceof PulsarAdminException.NotFoundException) {
            assertTrue(first.getMessage().contains(testLocalTopicName + "-partition-0"),
                    "Expected the failed partition name in the error message but got: " + first.getMessage());
        }
        verify(response, after(1000).times(1)).resume(any(Throwable.class));
        verify(response, never()).resume(any(Object.class));
    }

    @DataProvider(name = "partitionCreateSubscriptionErrors")
    public Object[][] partitionCreateSubscriptionErrors() {
        PulsarAdminException conflict = new PulsarAdminException.ConflictException(
                new RuntimeException("Conflict"), "Conflict", 409);
        PulsarAdminException unavailable = new PulsarAdminException.ServerSideErrorException(
                new RuntimeException("Service unavailable"), "Service unavailable", "Service unavailable", 503);
        return new Object[][]{
                // A partition that already has the subscription must not hide the failure of the other partition
                {List.of(unavailable, conflict), true, 503},
                {List.of(conflict, unavailable), true, 503},
                // Neither must a partition that refuses the subscription
                {List.of(unavailable, conflict), false, 503},
                {List.of(conflict, unavailable), false, 503},
                // The subscription already exists on every partition
                {List.of(conflict, conflict), true, 409},
        };
    }

    @Test(dataProvider = "partitionCreateSubscriptionErrors")
    public void testCreateSubscriptionWhenAllPartitionsFail(List<PulsarAdminException> partitionErrors,
                                                            boolean existsAfterConflict,
                                                            int expectedStatus) throws Exception {
        String testLocalTopicName = "topic-create-subscription-failed-partitions";
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, testLocalTopicName,
                partitionErrors.size(), true);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // The futures have already failed, so the failures are handled in the order of the partitions
        PulsarAdmin mockAdmin = ownMock(mock(PulsarAdmin.class));
        Topics mockTopics = ownMock(mock(Topics.class));
        doReturn(mockTopics).when(mockAdmin).topics();
        doAnswer(invocation -> {
            String topic = invocation.getArgument(0);
            return CompletableFuture.failedFuture(partitionErrors.get(TopicName.get(topic).getPartitionIndex()));
        }).when(mockTopics).createSubscriptionAsync(anyString(), anyString(), any(), anyBoolean(), any());
        doReturn(CompletableFuture.completedFuture(existsAfterConflict ? List.of("test") : List.of()))
                .when(mockTopics).getSubscriptionsAsync(anyString());
        doReturn(mockAdmin).when(pulsar).getAdminClient();

        response = mock(AsyncResponse.class);
        persistentTopics.createSubscription(response, testTenant, testNamespace, testLocalTopicName, "test", true,
                new ResetCursorData(MessageId.latest), false);

        ArgumentCaptor<RestException> errorCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(5000).times(1)).resume(errorCaptor.capture());
        assertThat(errorCaptor.getValue().getResponse().getStatus())
                .as("status of the response when the partitions fail with %s and the subscription exists after a"
                        + " conflict: %s", partitionErrors, existsAfterConflict)
                .isEqualTo(expectedStatus);
    }

    @DataProvider(name = "refusingAndUnavailablePartitions")
    public Object[][] refusingAndUnavailablePartitions() {
        return new Object[][]{{1, 2}, {2, 1}};
    }

    @Test(dataProvider = "refusingAndUnavailablePartitions")
    public void testCopySubscriptionsReportsFailureOverRefusal(int refusingPartition, int unavailablePartition)
            throws Exception {
        TopicName topic = TopicName.get("persistent", testTenant, testNamespace, "topic-copy-subscription-failures");
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, topic.getLocalName(), 3, true);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        SubscriptionStats subscription = ownMock(mock(SubscriptionStats.class));
        doReturn(true).when(subscription).isDurable();
        TopicStats stats = ownMock(mock(TopicStats.class));
        doReturn(Map.of("test", subscription)).when(stats).getSubscriptions();
        PulsarAdmin mockAdmin = ownMock(mock(PulsarAdmin.class));
        Topics mockTopics = ownMock(mock(Topics.class));
        doReturn(mockTopics).when(mockAdmin).topics();
        doReturn(CompletableFuture.completedFuture(stats))
                .when(mockTopics).getStatsAsync(topic.getPartition(0).toString());
        // Copying the subscription of partition 0 answers a conflict for every partition
        doReturn(CompletableFuture.failedFuture(new PulsarAdminException.ConflictException(
                new RuntimeException("Conflict"), "Conflict", 409)))
                .when(mockTopics).createSubscriptionAsync(anyString(), anyString(), any(), anyBoolean(), any());
        doReturn(CompletableFuture.completedFuture(List.of("test")))
                .when(mockTopics).getSubscriptionsAsync(topic.getPartition(0).toString());
        doReturn(CompletableFuture.completedFuture(List.of()))
                .when(mockTopics).getSubscriptionsAsync(topic.getPartition(refusingPartition).toString());
        doReturn(CompletableFuture.failedFuture(new PulsarAdminException.ServerSideErrorException(
                new RuntimeException("Service unavailable"), "Service unavailable", "Service unavailable", 503)))
                .when(mockTopics).getSubscriptionsAsync(topic.getPartition(unavailablePartition).toString());
        doReturn(mockAdmin).when(pulsar).getAdminClient();

        response = mock(AsyncResponse.class);
        persistentTopics.updatePartitionedTopic(response, testTenant, testNamespace, topic.getLocalName(), true, true,
                true, 3);

        ArgumentCaptor<RestException> errorCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(5000).times(1)).resume(errorCaptor.capture());
        assertThat(errorCaptor.getValue().getResponse().getStatus())
                .as("status when partition %s refuses the subscription and partition %s is unavailable",
                        refusingPartition, unavailablePartition)
                .isEqualTo(503);
    }

    @Test
    public void testTerminate() {
        String testLocalTopicName = "topic-not-found";

        // 1) Create the nonPartitionTopic topic
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, testLocalTopicName, true, null);

        // 2) Create a subscription
        response = mock(AsyncResponse.class);
        persistentTopics.createSubscription(response, testTenant, testNamespace, testLocalTopicName, "test", true,
                new ResetCursorData(MessageId.earliest), false);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 3) Assert terminate persistent topic
        response = mock(AsyncResponse.class);
        persistentTopics.terminate(response, testTenant, testNamespace, testLocalTopicName, true);
        MessageId messageId = new MessageIdImpl(3, -1, -1);
        verify(response, timeout(5000).times(1)).resume(messageId);

        // 4) Assert terminate non-persistent topic
        String nonPersistentTopicName = "non-persistent-topic";
        try {
            nonPersistentTopic.terminate(response, testTenant, testNamespace, nonPersistentTopicName, true);
            Assert.fail("Should fail validation on non-persistent topic");
        } catch (RestException e) {
            Assert.assertEquals(Response.Status.NOT_ACCEPTABLE.getStatusCode(), e.getResponse().getStatus());
        }
    }

    @Test
    public void testNonPartitionedTopics() {
        final String nonPartitionTopic = BrokerTestUtil.newUniqueName("non-partitioned-topic");
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.createSubscription(response, testTenant, testNamespace, nonPartitionTopic, "test", true,
                new ResetCursorData(MessageId.latest), false);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        ArgumentCaptor<RestException> errorCaptor = ArgumentCaptor.forClass(RestException.class);
        persistentTopics.getSubscriptions(response, testTenant, testNamespace, nonPartitionTopic + "-partition-0",
                true);
        verify(response, timeout(5000).times(1)).resume(errorCaptor.capture());
        Assert.assertTrue(errorCaptor.getValue().getMessage().contains("zero partitions"));
        response = mock(AsyncResponse.class);
        final String nonPartitionTopic2 = BrokerTestUtil.newUniqueName("secondary-non-partitioned-topic");
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, nonPartitionTopic2, true, null);
        Awaitility.await().untilAsserted(() -> {
            Assert.assertTrue(admin.topics().getList(testTenant + "/" + testNamespace)
                    .contains("persistent://" + testTenant + "/" + testNamespace + "/" + nonPartitionTopic2));
        });

        AsyncResponse metaResponse = mock(AsyncResponse.class);
        ArgumentCaptor<PartitionedTopicMetadata> metaResponseCaptor =
                ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        persistentTopics.getPartitionedMetadata(metaResponse, testTenant, testNamespace, nonPartitionTopic, true,
                false);
        verify(metaResponse, timeout(5000).times(1)).resume(metaResponseCaptor.capture());
        Assert.assertEquals(metaResponseCaptor.getValue().partitions, 0);

        metaResponse = mock(AsyncResponse.class);
        metaResponseCaptor = ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        persistentTopics.getPartitionedMetadata(metaResponse, testTenant, testNamespace, nonPartitionTopic, true, true);
        verify(metaResponse, timeout(5000).times(1)).resume(metaResponseCaptor.capture());
        Assert.assertEquals(metaResponseCaptor.getValue().partitions, 0);
    }

    @Test
    public void testCreateNonPartitionedTopic() {
        final String topic = "testCreateNonPartitionedTopic-a";
        TopicName topicName = TopicName.get(TopicDomain.persistent.value(), testTenant, testNamespace, topic);
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, topic, true, null);
        Awaitility.await().untilAsserted(() -> {
            Assert.assertTrue(admin.topics().getList(testTenant + "/" + testNamespace).contains(topicName.toString()));
        });
        AsyncResponse metaResponse = mock(AsyncResponse.class);
        ArgumentCaptor<PartitionedTopicMetadata> metaResponseCaptor =
                ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        persistentTopics.getPartitionedMetadata(metaResponse, testTenant, testNamespace, topic, true, false);
        verify(metaResponse, timeout(5000).times(1)).resume(metaResponseCaptor.capture());
        Assert.assertEquals(metaResponseCaptor.getValue().partitions, 0);

        metaResponse = mock(AsyncResponse.class);
        metaResponseCaptor = ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        persistentTopics.getPartitionedMetadata(metaResponse,
                testTenant, testNamespace, topic, true, true);
        verify(metaResponse, timeout(5000).times(1)).resume(metaResponseCaptor.capture());
        Assert.assertEquals(metaResponseCaptor.getValue().partitions, 0);

        response = mock(AsyncResponse.class);
        metaResponse = mock(AsyncResponse.class);
        metaResponseCaptor = ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        final String topic2 = "testCreateNonPartitionedTopic-b";
        TopicName topicName2 = TopicName.get(TopicDomain.persistent.value(), testTenant, testNamespace, topic2);
        Map<String, String> topicMetadata = new HashMap<>();
        topicMetadata.put("key1", "value1");
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, topic2, true, topicMetadata);
        Awaitility.await().untilAsserted(() -> {
            Assert.assertTrue(admin.topics().getList(testTenant + "/" + testNamespace).contains(topicName2.toString()));
        });
        persistentTopics.getPartitionedMetadata(metaResponse,
                testTenant, testNamespace, topic2, true, false);
        verify(metaResponse, timeout(5000).times(1)).resume(metaResponseCaptor.capture());
        Assert.assertNull(metaResponseCaptor.getValue().properties);
        metaResponse = mock(AsyncResponse.class);
        ArgumentCaptor<Map> metaResponseCaptor2 = ArgumentCaptor.forClass(Map.class);
        persistentTopics.getProperties(metaResponse,
                testTenant, testNamespace, topic2, true);
        verify(metaResponse, timeout(5000).times(1)).resume(metaResponseCaptor2.capture());
        Assert.assertNotNull(metaResponseCaptor2.getValue());
        Assert.assertEquals(metaResponseCaptor2.getValue().get("key1"), "value1");
    }

    @Test
    public void testCreatePartitionedTopic() {
        final String topicName = "standard-partitioned-topic-a";
        persistentTopics.createPartitionedTopic(mock(AsyncResponse.class), testTenant, testNamespace, topicName, 2,
                true);
        Awaitility.await().untilAsserted(() -> {
            ArgumentCaptor<PartitionedTopicMetadata> responseCaptor =
                    ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
            AsyncResponse response = mock(AsyncResponse.class);
            persistentTopics.getPartitionedMetadata(response,
                    testTenant, testNamespace, topicName, true, false);
            verify(response, timeout(5000).atLeast(1)).resume(responseCaptor.capture());
            Assert.assertNull(responseCaptor.getValue().properties);
        });
        AsyncResponse response2 = mock(AsyncResponse.class);
        ArgumentCaptor<PartitionedTopicMetadata> responseCaptor2 =
                ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        final String topicName2 = "standard-partitioned-topic-b";
        Map<String, String> topicMetadata = new HashMap<>();
        topicMetadata.put("key1", "value1");
        PartitionedTopicMetadata metadata = new PartitionedTopicMetadata(2, topicMetadata);
        persistentTopics.createPartitionedTopic(response2, testTenant, testNamespace, topicName2, metadata, true);
        Awaitility.await().untilAsserted(() -> {
            persistentTopics.getPartitionedMetadata(response2,
                    testTenant, testNamespace, topicName2, true, false);
            verify(response2, timeout(5000).atLeast(1)).resume(responseCaptor2.capture());
            Assert.assertEquals(responseCaptor2.getValue().properties.size(), 1);
            Assert.assertEquals(responseCaptor2.getValue().properties, topicMetadata);
        });
        AsyncResponse response3 = mock(AsyncResponse.class);
        ArgumentCaptor<Map> metaResponseCaptor2 = ArgumentCaptor.forClass(Map.class);
        persistentTopics.getProperties(response3, testTenant, testNamespace, topicName2, true);
        verify(response3, timeout(5000).times(1)).resume(metaResponseCaptor2.capture());
        Assert.assertNotNull(metaResponseCaptor2.getValue());
        Assert.assertEquals(metaResponseCaptor2.getValue().get("key1"), "value1");
    }

    @Test
    public void testDeleteTopicAnswersWhenPartitionedTopicCheckFails() {
        NamespaceResources.PartitionedTopicResources partitionedTopicResources =
                mock(NamespaceResources.PartitionedTopicResources.class);
        doReturn(CompletableFuture.failedFuture(new MetadataStoreException("metadata store failure")))
                .when(partitionedTopicResources).partitionedTopicExistsAsync(any());
        namespaceResourcesOverride = mock(NamespaceResources.class);
        doReturn(partitionedTopicResources).when(namespaceResourcesOverride).getPartitionedTopicResources();

        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.deleteTopic(response, testTenant, testNamespace, "test-topic", false, true);

        ArgumentCaptor<RestException> errorCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(5000).times(1)).resume(errorCaptor.capture());
        Assert.assertEquals(errorCaptor.getValue().getResponse().getStatus(),
                Response.Status.INTERNAL_SERVER_ERROR.getStatusCode());
    }

    @Test
    public void testCreateTopicWithReplicationCluster() {
        final String topicName = "test-topic-ownership";
        NamespaceName namespaceName = NamespaceName.get(testTenant, testNamespace);
        CompletableFuture<Optional<Policies>> policyFuture = new CompletableFuture<>();
        Policies policies = new Policies();
        policyFuture.complete(Optional.of(policies));
        namespaceResourcesOverride = mock(NamespaceResources.class);
        doReturn(policyFuture).when(namespaceResourcesOverride).getPoliciesAsync(namespaceName);
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<RestException> errCaptor = ArgumentCaptor.forClass(RestException.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, topicName, 2, true);
        verify(response, timeout(5000).times(1)).resume(errCaptor.capture());
        Assert.assertEquals(errCaptor.getValue().getResponse().getStatus(),
                Response.Status.PRECONDITION_FAILED.getStatusCode());
        Assert.assertTrue(
                errCaptor.getValue().getMessage().contains("Namespace does not have any clusters configured"));
        // Test policy not exist and return 'Namespace not found'
        CompletableFuture<Optional<Policies>> policyFuture2 = new CompletableFuture<>();
        policyFuture2.complete(Optional.empty());
        doReturn(policyFuture2).when(namespaceResourcesOverride).getPoliciesAsync(namespaceName);
        response = mock(AsyncResponse.class);
        errCaptor = ArgumentCaptor.forClass(RestException.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, topicName, 2, true);
        verify(response, timeout(5000).times(1)).resume(errCaptor.capture());
        Assert.assertEquals(errCaptor.getValue().getResponse().getStatus(), Response.Status.NOT_FOUND.getStatusCode());
        Assert.assertTrue(errCaptor.getValue().getMessage().contains("Namespace not found"));
    }

    @Test
    public void testCreateNonPartitionedTopicWithInvalidName() {
        final String topicName = "standard-topic-partition-10";
        doAnswer(invocation -> {
            TopicName partitionedTopicName = invocation.getArgument(0, TopicName.class);
            assert (partitionedTopicName.getLocalName().equals("standard-topic"));
            return new PartitionedTopicMetadata(10);
        }).when(persistentTopics).getPartitionedTopicMetadata(any(), anyBoolean(), anyBoolean());
        final AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<RestException> responseCaptor = ArgumentCaptor.forClass(RestException.class);
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, topicName, true, null);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getResponse().getStatus(),
                Response.Status.PRECONDITION_FAILED.getStatusCode());
    }

    @Test
    public void testCreateTopicWithSurroundingWhitespaceIsRejected() {
        // Clients trim topic names, so a topic created with surrounding whitespace could never be reached.
        final String topicName = "topic-with-trailing-whitespace ";

        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<RestException> errCaptor = ArgumentCaptor.forClass(RestException.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, topicName, 2, true);
        verify(response, timeout(5000).times(1)).resume(errCaptor.capture());
        Assert.assertEquals(errCaptor.getValue().getResponse().getStatus(),
                Response.Status.PRECONDITION_FAILED.getStatusCode());
        Assert.assertTrue(errCaptor.getValue().getMessage().contains("must not have leading or trailing whitespace"));

        response = mock(AsyncResponse.class);
        errCaptor = ArgumentCaptor.forClass(RestException.class);
        nonPersistentTopic.createPartitionedTopic(response, testTenant, testNamespace, topicName, 2, true);
        verify(response, timeout(5000).times(1)).resume(errCaptor.capture());
        Assert.assertEquals(errCaptor.getValue().getResponse().getStatus(),
                Response.Status.PRECONDITION_FAILED.getStatusCode());

        response = mock(AsyncResponse.class);
        errCaptor = ArgumentCaptor.forClass(RestException.class);
        try {
            persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, topicName, true, null);
            Assert.fail("Should have thrown a RestException");
        } catch (RestException e) {
            Assert.assertEquals(e.getResponse().getStatus(), Response.Status.PRECONDITION_FAILED.getStatusCode());
        }
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testCreatePartitionedTopicHavingNonPartitionTopicWithPartitionSuffix()
            throws KeeperException, InterruptedException {
        // Test the case in which user already has topic like topic-name-partition-123 created before we enforce the
        // validation.
        final String nonPartitionTopicName1 = "standard-topic";
        final String nonPartitionTopicName2 = "special-topic-partition-123";
        final String partitionedTopicName = "special-topic";

        NamespaceName namespaceName = NamespaceName.get("my-tenant/my-namespace");
        listPersistentTopicsAsyncHandler = namespace -> namespaceName.equals(namespace)
                ? CompletableFuture.completedFuture(List.of(
                        "persistent://my-tenant/my-namespace/" + nonPartitionTopicName1,
                        "persistent://my-tenant/my-namespace/" + nonPartitionTopicName2
                ))
                : null;
//        doReturn(ImmutableSet.of(nonPartitionTopicName1, nonPartitionTopicName2)).when(mockZooKeeperChildrenCache)
//        .get(anyString());
//        doReturn(CompletableFuture.completedFuture(ImmutableSet.of(nonPartitionTopicName1, nonPartitionTopicName2))
//        ).when(mockZooKeeperChildrenCache).getAsync(anyString());
        doReturn(new Policies()).when(persistentTopics).getNamespacePolicies(any());
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<RestException> errCaptor = ArgumentCaptor.forClass(RestException.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, partitionedTopicName, 5, true);
        verify(response, timeout(5000).times(1)).resume(errCaptor.capture());
        Assert.assertEquals(errCaptor.getValue().getResponse().getStatus(), Response.Status.CONFLICT.getStatusCode());
    }

    @Test
    public void testUpdatePartitionedTopicHavingProperties() throws Exception {
        final String tenant = "tenant-testUpdatePartitionedTopicHavingProperties";
        final String namespace = "ns-testUpdatePartitionedTopicHavingProperties";
        final String topic = "topic-testUpdatePartitionedTopicHavingProperties";
        Map<String, String> topicMetadata = new HashMap<>();
        topicMetadata.put("key1", "value1");

        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant(tenant, tenantInfo);
        admin.namespaces().createNamespace(tenant + "/" + namespace, Set.of("test"));

        // create a 2 partition topic with properties key1->value1
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<PartitionedTopicMetadata> responseCaptor =
            ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        PartitionedTopicMetadata metadata = new PartitionedTopicMetadata(2, topicMetadata);
        persistentTopics.createPartitionedTopic(response, tenant, namespace, topic, metadata, true);
        Awaitility.await().untilAsserted(() -> {
            persistentTopics.getPartitionedMetadata(response,
                tenant, namespace, topic, true, false);
            verify(response, timeout(5000).atLeast(1)).resume(responseCaptor.capture());
            Assert.assertEquals(responseCaptor.getValue().properties.size(), 1);
            Assert.assertEquals(responseCaptor.getValue().properties, topicMetadata);
        });

        // update partition to 5
        final int updatedPartition = 5;
        AsyncResponse response2 = mock(AsyncResponse.class);
        ArgumentCaptor<PartitionedTopicMetadata> responseCaptor2 =
            ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        persistentTopics.updatePartitionedTopic(response2, tenant, namespace, topic,
                false, false, false, updatedPartition);
        Awaitility.await().untilAsserted(() -> {
            persistentTopics.getPartitionedMetadata(response2,
                tenant, namespace, topic, true, false);
            verify(response2, timeout(5000).atLeast(1)).resume(responseCaptor2.capture());
            Assert.assertEquals(responseCaptor2.getValue().partitions, updatedPartition);
            Assert.assertEquals(responseCaptor2.getValue().properties.size(), 1);
            Assert.assertEquals(responseCaptor2.getValue().properties, topicMetadata);
        });
    }

    @Test
    public void testUpdatePartitionedTopicHavingNonPartitionTopicWithPartitionSuffix() throws Exception {
        // Already have non partition topic special-topic-partition-10, shouldn't able to update number of
        // partitioned topic to more than 10.
        final String nonPartitionTopicName2 = "special-topic-partition-10";
        final String partitionedTopicName = "special-topic";
        pulsar.getDefaultManagedLedgerFactory()
                .open(TopicName.get(nonPartitionTopicName2).getPersistenceNamingEncoding());
        doAnswer(invocation -> {
            persistentTopics.namespaceName = NamespaceName.get("tenant", "namespace");
            persistentTopics.topicName = TopicName.get("persistent", "tenant", "namespace", "topicname");
            return null;
        }).when(persistentTopics).validatePartitionedTopicName(any(), any(), any());

        doNothing().when(persistentTopics).validateAdminAccessForTenant(anyString());
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, partitionedTopicName, 5, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        ArgumentCaptor<RestException> errorCaptor = ArgumentCaptor.forClass(RestException.class);
        persistentTopics.updatePartitionedTopic(response, testTenant, testNamespace, partitionedTopicName, false, false,
                false,
                10);
        verify(response, timeout(5000).times(1)).resume(errorCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
    }

    @Test(timeOut = 10_000)
    public void testUnloadTopic() {
        final String topicName = "standard-topic-to-be-unload";
        final String partitionTopicName = "partition-topic-to-be-unload";

        // 1) not exist topic
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.unloadTopic(response, testTenant, testNamespace, "topic-not-exist", true);
        ArgumentCaptor<RestException> errCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(45_000).times(1)).resume(errCaptor.capture());
        Assert.assertEquals(errCaptor.getValue().getResponse().getStatus(), Response.Status.NOT_FOUND.getStatusCode());

        // 2) create non partitioned topic and unload
        response = mock(AsyncResponse.class);
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, topicName, true, null);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        persistentTopics.unloadTopic(response, testTenant, testNamespace, topicName, true);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 3) create partitioned topic and unload
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, partitionTopicName, 6, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        persistentTopics.unloadTopic(response, testTenant, testNamespace, partitionTopicName, true);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 4) delete partitioned topic
        response = mock(AsyncResponse.class);
        persistentTopics.deletePartitionedTopic(response, testTenant, testNamespace, partitionTopicName, true, true);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
    }

    @Test(timeOut = 10_000)
    public void testUnloadTopicShallThrowNotFoundWhenTopicNotExist() {
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.unloadTopic(response, testTenant, testNamespace, "non-existent-topic", true);
        ArgumentCaptor<RestException> responseCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(45_000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getResponse().getStatus(),
                Response.Status.NOT_FOUND.getStatusCode());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGetPartitionedTopicsList() throws KeeperException, InterruptedException, PulsarAdminException {
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, "test-topic1", 3, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        nonPersistentTopic.createPartitionedTopic(response, testTenant, testNamespace, "test-topic2", 3, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, "__change_events", 3, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        ArgumentCaptor<List<String>> listOfStringsCaptor = ArgumentCaptor.forClass(List.class);
        persistentTopics.getPartitionedTopicList(response, testTenant, testNamespace, false);
        verify(response, timeout(5000).times(1)).resume(listOfStringsCaptor.capture());
        List<String> persistentPartitionedTopics = listOfStringsCaptor.getValue();
        Assert.assertEquals(persistentPartitionedTopics.size(), 1);
        Assert.assertEquals(TopicName.get(persistentPartitionedTopics.get(0)).getDomain().value(),
                TopicDomain.persistent.value());

        response = mock(AsyncResponse.class);
        listOfStringsCaptor = ArgumentCaptor.forClass(List.class);
        persistentTopics.getPartitionedTopicList(response, testTenant, testNamespace, true);
        verify(response, timeout(5000).times(1)).resume(listOfStringsCaptor.capture());
        persistentPartitionedTopics = listOfStringsCaptor.getValue();
        Assert.assertEquals(persistentPartitionedTopics.size(), 2);

        response = mock(AsyncResponse.class);
        listOfStringsCaptor = ArgumentCaptor.forClass(List.class);
        nonPersistentTopic.getPartitionedTopicList(response, testTenant, testNamespace, false);
        verify(response, timeout(5000).times(1)).resume(listOfStringsCaptor.capture());
        List<String> nonPersistentPartitionedTopics = listOfStringsCaptor.getValue();
        Assert.assertEquals(nonPersistentPartitionedTopics.size(), 1);
        Assert.assertEquals(TopicName.get(nonPersistentPartitionedTopics.get(0)).getDomain().value(),
                TopicDomain.non_persistent.value());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGetList() throws Exception {
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, "test-topic-1", 1, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, "__change_events", 1, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        ArgumentCaptor<List<String>> listOfStringsCaptor = ArgumentCaptor.forClass(List.class);
        persistentTopics.getList(response, testTenant, testNamespace, null, false, null);
        verify(response, timeout(5000).times(1)).resume(listOfStringsCaptor.capture());
        List<String> topics = listOfStringsCaptor.getValue();
        Assert.assertEquals(topics.size(), 1);

        response = mock(AsyncResponse.class);
        listOfStringsCaptor = ArgumentCaptor.forClass(List.class);
        persistentTopics.getList(response, testTenant, testNamespace, null, true, null);
        verify(response, timeout(5000).times(1)).resume(listOfStringsCaptor.capture());
        topics = listOfStringsCaptor.getValue();
        Assert.assertEquals(topics.size(), 2);

        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        nonPersistentTopic.createNonPartitionedTopic(response, testTenant, testNamespace, "test-topic-2", false, null);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        nonPersistentTopic.createNonPartitionedTopic(response, testTenant, testNamespace, "__change_events", false,
                null);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        listOfStringsCaptor = ArgumentCaptor.forClass(List.class);
        nonPersistentTopic.getList(response, testTenant, testNamespace, null, false, null);
        verify(response, timeout(5000).times(1)).resume(listOfStringsCaptor.capture());
        topics = listOfStringsCaptor.getValue();
        Assert.assertEquals(topics.size(), 1);

        response = mock(AsyncResponse.class);
        listOfStringsCaptor = ArgumentCaptor.forClass(List.class);
        nonPersistentTopic.getList(response, testTenant, testNamespace, null, true, null);
        verify(response, timeout(5000).times(1)).resume(listOfStringsCaptor.capture());
        topics = listOfStringsCaptor.getValue();
        Assert.assertEquals(topics.size(), 2);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGrantNonPartitionedTopic() {
        final String topicName = "non-partitioned-topic";
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, topicName, true, null);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        String role = "role";
        Set<AuthAction> expectActions = new HashSet<>();
        expectActions.add(AuthAction.produce);
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.grantPermissionsOnTopic(response, testTenant, testNamespace, topicName, role, expectActions);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        ArgumentCaptor<Map<String, Set<AuthAction>>> permissionsCaptor = ArgumentCaptor.forClass(Map.class);
        persistentTopics.getPermissionsOnTopic(response, testTenant, testNamespace, topicName);
        verify(response, timeout(5000).times(1)).resume(permissionsCaptor.capture());
        Map<String, Set<AuthAction>> permissions = permissionsCaptor.getValue();
        Assert.assertEquals(permissions.get(role), expectActions);
    }

    @Test
    public void testCreateExistedPartition() throws InterruptedException {
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        final String topicName = "testcreateexisted";
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, topicName, 3, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        final String partitionName = TopicName.get(topicName).getPartition(0).getLocalName();
        response = mock(AsyncResponse.class);
        ArgumentCaptor<RestException> restExceptionCaptor = ArgumentCaptor.forClass(RestException.class);
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, partitionName, true, null);
        verify(response, timeout(5000).times(1)).resume(restExceptionCaptor.capture());
        Assert.assertEquals(restExceptionCaptor.getValue().getResponse().getStatus(),
                Response.Status.CONFLICT.getStatusCode());
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testGrantPartitionedTopic() {
        final String partitionedTopicName = "partitioned-topic";
        final int numPartitions = 5;
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(
                response, testTenant, testNamespace, partitionedTopicName, numPartitions, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        String role = "role";
        Set<AuthAction> expectActions = new HashSet<>();
        expectActions.add(AuthAction.produce);
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.grantPermissionsOnTopic(response, testTenant, testNamespace, partitionedTopicName, role,
                expectActions);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        ArgumentCaptor<Map<String, Set<AuthAction>>> permissionsCaptor = ArgumentCaptor.forClass(Map.class);
        persistentTopics.getPermissionsOnTopic(response, testTenant, testNamespace, partitionedTopicName);
        verify(response, timeout(5000).times(1)).resume(permissionsCaptor.capture());
        Map<String, Set<AuthAction>> permissions = permissionsCaptor.getValue();
        Assert.assertEquals(permissions.get(role), expectActions);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testRevokeNonPartitionedTopic() {
        final String topicName = "non-partitioned-topic";
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, topicName, true, null);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        String role = "role";
        Set<AuthAction> expectActions = new HashSet<>();
        expectActions.add(AuthAction.produce);
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.grantPermissionsOnTopic(response, testTenant, testNamespace, topicName, role, expectActions);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.revokePermissionsOnTopic(response, testTenant, testNamespace, topicName, role);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        ArgumentCaptor<Map<String, Set<AuthAction>>> permissionsCaptor = ArgumentCaptor.forClass(Map.class);
        persistentTopics.getPermissionsOnTopic(response, testTenant, testNamespace, topicName);
        verify(response, timeout(5000).times(1)).resume(permissionsCaptor.capture());
        Map<String, Set<AuthAction>> permissions = permissionsCaptor.getValue();
        Assert.assertEquals(permissions.get(role), null);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testRevokePartitionedTopic() {
        final String partitionedTopicName = "partitioned-topic";
        final int numPartitions = 5;
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(
                response, testTenant, testNamespace, partitionedTopicName, numPartitions, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        String role = "role";
        Set<AuthAction> expectActions = new HashSet<>();
        expectActions.add(AuthAction.produce);
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.grantPermissionsOnTopic(response, testTenant, testNamespace, partitionedTopicName, role,
                expectActions);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        persistentTopics.revokePermissionsOnTopic(response, testTenant, testNamespace, partitionedTopicName, role);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        ArgumentCaptor<Map<String, Set<AuthAction>>> permissionsCaptor = ArgumentCaptor.forClass(Map.class);
        persistentTopics.getPermissionsOnTopic(response, testTenant, testNamespace, partitionedTopicName);
        verify(response, timeout(5000).times(1)).resume(permissionsCaptor.capture());
        Map<String, Set<AuthAction>> permissions = permissionsCaptor.getValue();
        Assert.assertEquals(permissions.get(role), null);
        TopicName topicName = TopicName.get(TopicDomain.persistent.value(), testTenant, testNamespace,
                partitionedTopicName);
        for (int i = 0; i < numPartitions; i++) {
            TopicName partition = topicName.getPartition(i);
            response = mock(AsyncResponse.class);
            permissionsCaptor = ArgumentCaptor.forClass(Map.class);
            persistentTopics.getPermissionsOnTopic(response, testTenant, testNamespace,
                    partition.getEncodedLocalName());
            verify(response, timeout(5000).times(1)).resume(permissionsCaptor.capture());
            Map<String, Set<AuthAction>> partitionPermissions =
                    permissionsCaptor.getValue();
            Assert.assertEquals(partitionPermissions.get(role), null);
        }
    }

    @Test
    public void testRevokePartitionedTopicWithReadonlyPolicies() throws Exception {
        final String partitionedTopicName = "testRevokePartitionedTopicWithReadonlyPolicies-topic";
        final int numPartitions = 5;
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(
                response, testTenant, testNamespace, partitionedTopicName, numPartitions, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        String role = "role";
        Set<AuthAction> expectActions = new HashSet<>();
        expectActions.add(AuthAction.produce);
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.grantPermissionsOnTopic(response, testTenant, testNamespace, partitionedTopicName, role,
                expectActions);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        doReturn(CompletableFuture.failedFuture(
                new RestException(Response.Status.FORBIDDEN,  "Broker is forbidden to do read-write operations"))
        ).when(persistentTopics).validatePoliciesReadOnlyAccessAsync();
        persistentTopics.revokePermissionsOnTopic(response, testTenant, testNamespace, partitionedTopicName, role);
        ArgumentCaptor<RestException> exceptionCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(5000).times(1)).resume(exceptionCaptor.capture());
        Assert.assertEquals(exceptionCaptor.getValue().getResponse().getStatus(),
                Response.Status.FORBIDDEN.getStatusCode());
    }

    @Test
    public void testTriggerCompactionTopic() {
        final String partitionTopicName = "test-part";
        final String nonPartitionTopicName = "test-non-part";

        // trigger compaction on non-existing topic
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.compact(response, testTenant, testNamespace, "non-existing-topic", true);
        ArgumentCaptor<RestException> errCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(5000).times(1)).resume(errCaptor.capture());
        Assert.assertEquals(errCaptor.getValue().getResponse().getStatus(), Response.Status.NOT_FOUND.getStatusCode());

        // create non partitioned topic and compaction on it
        response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, nonPartitionTopicName, true,
                null);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.compact(response, testTenant, testNamespace, nonPartitionTopicName, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // create partitioned topic and compaction on it
        response = mock(AsyncResponse.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, partitionTopicName, 2, true);
        persistentTopics.compact(response, testTenant, testNamespace, partitionTopicName, true);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
    }

    @Test
    public void testPeekWithSubscriptionNameNotExist() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("tenant-xyz", tenantInfo);
        admin.namespaces().createNamespace("tenant-xyz/ns-abc", Set.of("test"));
        RetentionPolicies retention = new RetentionPolicies(10, 10);
        admin.namespaces().setRetention("tenant-xyz/ns-abc", retention);
        final String topic = "persistent://tenant-xyz/ns-abc/topic-testPeekWithSubscriptionNameNotExist";
        final String subscriptionName = "sub";
        ((TopicsImpl) admin.topics()).createPartitionedTopicAsync(topic, 3, true, null).get();

        final String partitionedTopic = topic + "-partition-0";

        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).enableBatching(false).topic(topic).create();

        for (int i = 0; i < 10; ++i) {
            producer.send("test" + i);
        }

        admin.namespaces().setAutoSubscriptionCreation("tenant-xyz/ns-abc",
                AutoSubscriptionCreationOverride.builder().allowAutoSubscriptionCreation(false).build());
        PulsarAdminException.PreconditionFailedException exception = Assert.expectThrows(
                PulsarAdminException.PreconditionFailedException.class,
                () -> admin.topics().peekMessages(partitionedTopic, subscriptionName, 3));
        Assert.assertEquals(exception.getStatusCode(), Response.Status.PRECONDITION_FAILED.getStatusCode());
        Assert.assertTrue(admin.topics().getSubscriptions(partitionedTopic).isEmpty());

        admin.namespaces().setAutoSubscriptionCreation("tenant-xyz/ns-abc",
                AutoSubscriptionCreationOverride.builder().allowAutoSubscriptionCreation(true).build());
        List<Message<byte[]>> messages = admin.topics().peekMessages(partitionedTopic, subscriptionName, 3);

        Assert.assertEquals(messages.size(), 3);
        Assert.assertEquals(admin.topics().getSubscriptions(partitionedTopic), List.of(subscriptionName));

        producer.close();
    }

    @Test
    public void testGetBacklogSizeByMessageId() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("prop-xyz", tenantInfo);
        admin.namespaces().createNamespace("prop-xyz/ns1", Set.of("test"));
        final String topicName = "persistent://prop-xyz/ns1/testGetBacklogSize";

        admin.topics().createPartitionedTopic(topicName, 1);
        @Cleanup
        Producer<byte[]> batchProducer = pulsarClient.newProducer().topic(topicName)
                .enableBatching(false)
                .create();
        CompletableFuture<MessageId> completableFuture = new CompletableFuture<>();
        for (int i = 0; i < 10; i++) {
            completableFuture = batchProducer.sendAsync("a".getBytes());
        }
        completableFuture.get();
        Assert.assertEquals(Optional.ofNullable(
                        admin.topics().getBacklogSizeByMessageId(topicName + "-partition-0", MessageId.earliest)),
                Optional.of(320L));
    }

    @Test
    public void testGetLastMessageId() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("prop-xyz", tenantInfo);
        admin.namespaces().createNamespace("prop-xyz/ns1", Set.of("test"));
        final String topicName = "persistent://prop-xyz/ns1/testGetLastMessageId";

        admin.topics().createNonPartitionedTopic(topicName);
        @Cleanup
        Producer<byte[]> batchProducer = pulsarClient.newProducer().topic(topicName)
                .enableBatching(true)
                .batchingMaxMessages(100)
                .batchingMaxPublishDelay(2, TimeUnit.SECONDS)
                .create();
        admin.topics().createSubscription(topicName, "test", MessageId.earliest);
        CompletableFuture<MessageId> completableFuture = new CompletableFuture<>();
        for (int i = 0; i < 10; i++) {
            completableFuture = batchProducer.sendAsync("test".getBytes());
        }
        completableFuture.get();
        Assert.assertEquals(((BatchMessageIdImpl) admin.topics().getLastMessageId(topicName)).getBatchIndex(), 9);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
                .enableBatching(false)
                .create();
        producer.send("test".getBytes());

        Assert.assertTrue(admin.topics().getLastMessageId(topicName) instanceof MessageIdImpl);

    }

    @Test
    public void testExamineMessage() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("tenant-xyz", tenantInfo);
        admin.namespaces().createNamespace("tenant-xyz/ns-abc", Set.of("test"));
        final String topicName = "persistent://tenant-xyz/ns-abc/topic-123";

        admin.topics().createPartitionedTopic(topicName, 2);
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName + "-partition-0").create();

        // Check examine message not allowed on partitioned topic.
        try {
            admin.topics().examineMessage(topicName, "earliest", 1);
            Assert.fail("fail to check examine message not allowed on partitioned topic");
        } catch (PulsarAdminException e) {
            Assert.assertEquals(e.getMessage(),
                    "Examine messages on a partitioned topic is not allowed, please try examine message on specific "
                            + "topic partition");
        }

        try {
            admin.topics().examineMessage(topicName + "-partition-0", "earliest", 1);
            Assert.fail();
        } catch (PulsarAdminException e) {
            Assert.assertEquals(e.getMessage(),
                    "Could not examine messages due to the total message is zero");
        }

        producer.send("message1");
        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "earliest", 1).getData()),
                "message1");
        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "latest", 1).getData()),
                "message1");

        producer.send("message2");
        producer.send("message3");
        producer.send("message4");
        producer.send("message5");
        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "earliest", 1).getData()),
                "message1");
        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "earliest", 2).getData()),
                "message2");
        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "earliest", 3).getData()),
                "message3");
        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "earliest", 4).getData()),
                "message4");
        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "earliest", 5).getData()),
                "message5");

        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "latest", 1).getData()),
                "message5");
        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "latest", 2).getData()),
                "message4");
        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "latest", 3).getData()),
                "message3");
        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "latest", 4).getData()),
                "message2");
        Assert.assertEquals(
                new String(admin.topics().examineMessage(topicName + "-partition-0", "latest", 5).getData()),
                "message1");
    }

    @Test
    public void testExamineMessageMetadata() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("tenant-xyz", tenantInfo);
        admin.namespaces().createNamespace("tenant-xyz/ns-abc", Set.of("test"));
        final String topicName = "persistent://tenant-xyz/ns-abc/topic-testExamineMessageMetadata";

        admin.topics().createPartitionedTopic(topicName, 2);
        @Cleanup
        ProducerImpl<String> producer = (ProducerImpl<String>) pulsarClient.newProducer(Schema.STRING)
                .producerName("testExamineMessageMetadataProducer")
                .compressionType(CompressionType.LZ4)
                .topic(topicName + "-partition-0")
                .create();
        producer.getConfiguration().setCompressMinMsgBodySize(1);

        producer.newMessage()
                .keyBytes("partition123".getBytes())
                .orderingKey(new byte[]{0})
                .replicationClusters(List.of("a", "b"))
                .sequenceId(112233)
                .value("data")
                .send();

        MessageImpl<byte[]> message = (MessageImpl<byte[]>) admin.topics().examineMessage(
                topicName + "-partition-0", "earliest", 1);

        //test long
        Assert.assertEquals(112233, message.getSequenceId());
        //test byte[]
        Assert.assertEquals(new byte[]{0}, message.getOrderingKey());
        //test bool and byte[]
        Assert.assertEquals("partition123".getBytes(), message.getKeyBytes());
        Assert.assertTrue(message.hasBase64EncodedKey());
        //test arrays
        Assert.assertEquals(List.of("a", "b"), message.getReplicateTo());
        //test string
        Assert.assertEquals(producer.getProducerName(), message.getProducerName());
        //test enum
        Assert.assertEquals(CompressionType.LZ4.ordinal(), message.getMessageBuilder().getCompression().ordinal());

        Assert.assertEquals("data", new String(message.getData()));
    }

    @Test
    @SuppressWarnings("deprecation")
    public void testAdminMessageSchemaVersion() throws Exception {
        String topic = "persistent://" + testTenant + "/" + testNamespace + "/message-schema-version";
        admin.topics().createNonPartitionedTopic(topic);
        String subscription = "sub";
        admin.topics().createSubscription(topic, subscription, MessageId.earliest);

        byte[] expectedSchemaVersion = new LongSchemaVersion(0).bytes();
        MessageIdImpl messageId;
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic).enableBatching(false).create()) {
            messageId = (MessageIdImpl) producer.send("with-schema");
        }

        List<Message<byte[]>> peeked = admin.topics().peekMessages(topic, subscription, 1);
        assertThat(peeked).hasSize(1);
        assertThat(peeked.get(0).getSchemaVersion()).isEqualTo(expectedSchemaVersion);

        Message<byte[]> messageById = admin.topics().getMessageById(topic,
                messageId.getLedgerId(), messageId.getEntryId());
        assertThat(messageById.getSchemaVersion()).isEqualTo(expectedSchemaVersion);

        Message<byte[]> examined = admin.topics().examineMessage(topic, "earliest", 1);
        assertThat(examined.getSchemaVersion()).isEqualTo(expectedSchemaVersion);

        String noSchemaTopic = "persistent://" + testTenant + "/" + testNamespace + "/message-schema-version-none";
        admin.topics().createNonPartitionedTopic(noSchemaTopic);
        admin.topics().createSubscription(noSchemaTopic, subscription, MessageId.earliest);

        MessageIdImpl noSchemaMessageId;
        try (Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(noSchemaTopic).enableBatching(false).create()) {
            noSchemaMessageId = (MessageIdImpl) producer.send("without-schema".getBytes());
        }

        assertThat(admin.topics().peekMessages(noSchemaTopic, subscription, 1).get(0).getSchemaVersion()).isNull();
        assertThat(admin.topics().getMessageById(noSchemaTopic,
                noSchemaMessageId.getLedgerId(), noSchemaMessageId.getEntryId()).getSchemaVersion()).isNull();
        assertThat(admin.topics().examineMessage(noSchemaTopic, "earliest", 1).getSchemaVersion()).isNull();
    }

    @Test
    public void testExamineCompressedMessageChecksUncompressedSize() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("tenant-uncompressed-size", tenantInfo);
        admin.namespaces().createNamespace("tenant-uncompressed-size/ns", Set.of("test"));
        final String topicName = "persistent://tenant-uncompressed-size/ns/topic";
        admin.topics().createNonPartitionedTopic(topicName);
        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopic(topicName, false).get()
                .orElseThrow();
        byte[] data = "data".repeat(100).getBytes();

        // an uncompressed size larger than the payload decompresses to
        publishLz4Message(topic, data, data.length + 100);
        assertThatThrownBy(() -> admin.topics().examineMessage(topicName, "latest", 1))
                .isInstanceOf(PulsarAdminException.ServerSideErrorException.class);

        // an uncompressed size that matches the payload
        publishLz4Message(topic, data, data.length);
        assertEquals(admin.topics().examineMessage(topicName, "latest", 1).getData(), data);

        ServiceConfiguration config = pulsar.getConfiguration();
        int maxMessageUncompressedSize = config.getMaxMessageUncompressedSize();
        int maxMessageSize = config.getMaxMessageSize();
        try {
            // a limit below maxMessageSize is raised to it, so the message is returned
            config.setMaxMessageUncompressedSize(data.length - 1);
            assertEquals(admin.topics().examineMessage(topicName, "latest", 1).getData(), data);

            // an uncompressed size above maxMessageUncompressedSize, when maxMessageSize is lower too
            config.setMaxMessageSize(data.length - 1);
            assertThatThrownBy(() -> admin.topics().examineMessage(topicName, "latest", 1))
                    .isInstanceOf(PulsarAdminException.ServerSideErrorException.class);
        } finally {
            config.setMaxMessageSize(maxMessageSize);
            config.setMaxMessageUncompressedSize(maxMessageUncompressedSize);
        }
    }

    private static void publishLz4Message(PersistentTopic topic, byte[] data, int uncompressedSize)
            throws Exception {
        CompressionCodec codec = CompressionCodecProvider.getCompressionCodec(CompressionType.LZ4);
        ByteBuf payload = codec.encode(Unpooled.wrappedBuffer(data));
        MessageMetadata metadata = new MessageMetadata()
                .setProducerName("test-producer")
                .setSequenceId(0)
                .setPublishTime(System.currentTimeMillis())
                .setCompression(CompressionCodecProvider.convertToWireProtocol(CompressionType.LZ4))
                .setUncompressedSize(uncompressedSize);
        ByteBuf entry = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, payload);
        payload.release();
        CompletableFuture<Void> published = new CompletableFuture<>();
        topic.publishMessage(entry, new Topic.PublishContext() {
            @Override
            public void completed(Exception e, long ledgerId, long entryId) {
                if (e == null) {
                    published.complete(null);
                } else {
                    published.completeExceptionally(e);
                }
            }
        });
        try {
            published.get(10, TimeUnit.SECONDS);
        } finally {
            entry.release();
        }
    }

    @Test
    public void testOffloadWithNullMessageId() {
        final String topicName = "topic-123";
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, topicName, true, null);
        response = mock(AsyncResponse.class);
        persistentTopics.triggerOffload(
                response, testTenant, testNamespace, topicName, true, null);
        ArgumentCaptor<RestException> errCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(5000).times(1)).resume(errCaptor.capture());
        Assert.assertEquals(errCaptor.getValue().getResponse().getStatus(),
                Response.Status.BAD_REQUEST.getStatusCode());
    }

    @Test
    public void testSetReplicatedSubscriptionStatus() {
        final String topicName = "topic-with-repl-sub";
        final String partitionName = topicName + "-partition-0";
        final String subName = "sub";

        // 1) Return 404 if that the topic does not exist
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.setReplicatedSubscriptionStatus(response, testTenant, testNamespace, topicName, subName, true,
                true);
        ArgumentCaptor<RestException> errorCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(10000).times(1)).resume(errorCaptor.capture());
        Assert.assertEquals(errorCaptor.getValue().getResponse().getStatus(),
                Response.Status.NOT_FOUND.getStatusCode());

        // 2) Return 404 if that the partitioned topic does not exist
        response = mock(AsyncResponse.class);
        persistentTopics.setReplicatedSubscriptionStatus(response, testTenant, testNamespace, partitionName, subName,
                true, true);
        errorCaptor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(10000).times(1)).resume(errorCaptor.capture());
        Assert.assertEquals(errorCaptor.getValue().getResponse().getStatus(),
                Response.Status.NOT_FOUND.getStatusCode());

        // 3) Create the partitioned topic
        response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespace, topicName, 2, true);
        verify(response, timeout(10000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 4) Create a subscription
        response = mock(AsyncResponse.class);
        persistentTopics.createSubscription(response, testTenant, testNamespace, topicName, subName, true,
                new ResetCursorData(MessageId.latest), false);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(10000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 5) Enable replicated subscription on the partitioned topic
        response = mock(AsyncResponse.class);
        persistentTopics.setReplicatedSubscriptionStatus(response, testTenant, testNamespace, topicName, subName, true,
                true);
        verify(response, timeout(10000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 6) Disable replicated subscription on the partitioned topic
        response = mock(AsyncResponse.class);
        persistentTopics.setReplicatedSubscriptionStatus(response, testTenant, testNamespace, topicName, subName, true,
                false);
        verify(response, timeout(10000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 7) Enable replicated subscription on the partition
        response = mock(AsyncResponse.class);
        persistentTopics.setReplicatedSubscriptionStatus(response, testTenant, testNamespace, partitionName, subName,
                true, true);
        verify(response, timeout(10000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 8) Disable replicated subscription on the partition
        response = mock(AsyncResponse.class);
        persistentTopics.setReplicatedSubscriptionStatus(response, testTenant, testNamespace, partitionName, subName,
                true, false);
        verify(response, timeout(10000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 9) Delete the subscription
        response = mock(AsyncResponse.class);
        persistentTopics.deleteSubscription(response, testTenant, testNamespace, topicName, subName, false, true);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(10000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        // 10) Delete the partitioned topic
        response = mock(AsyncResponse.class);
        persistentTopics.deletePartitionedTopic(response, testTenant, testNamespace, topicName, true, true);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(10000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testGetMessageById() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("tenant-xyz", tenantInfo);
        admin.namespaces().createNamespace("tenant-xyz/ns-abc", Set.of("test"));
        final String topicName1 = "persistent://tenant-xyz/ns-abc/testGetMessageById1";
        final String topicName2 = "persistent://tenant-xyz/ns-abc/testGetMessageById2";
        admin.topics().createNonPartitionedTopic(topicName1);
        admin.topics().createNonPartitionedTopic(topicName2);
        @Cleanup
        ProducerBase<byte[]> producer1 = (ProducerBase<byte[]>) pulsarClient.newProducer().topic(topicName1)
                .enableBatching(false).create();
        String data1 = "test1";
        MessageIdImpl id1 = (MessageIdImpl) producer1.send(data1.getBytes());
        @Cleanup
        ProducerBase<byte[]> producer2 = (ProducerBase<byte[]>) pulsarClient.newProducer().topic(topicName2)
                .enableBatching(false).create();
        String data2 = "test2";
        MessageIdImpl id2 = (MessageIdImpl) producer2.send(data2.getBytes());

        Message<byte[]> message1 = admin.topics().getMessageById(topicName1, id1.getLedgerId(), id1.getEntryId());
        Assert.assertEquals(message1.getData(), data1.getBytes());

        Message<byte[]> message2 = admin.topics().getMessageById(topicName2, id2.getLedgerId(), id2.getEntryId());
        Assert.assertEquals(message2.getData(), data2.getBytes());

        Assert.expectThrows(PulsarAdminException.NotFoundException.class, () -> {
            admin.topics().getMessageById(topicName2, id1.getLedgerId(), id1.getEntryId());
        });
        Assert.expectThrows(PulsarAdminException.NotFoundException.class, () -> {
            admin.topics().getMessageById(topicName1, id2.getLedgerId(), id2.getEntryId());
        });

        Assert.expectThrows(PulsarAdminException.ServerSideErrorException.class, () -> {
            admin.topics().getMessageById(topicName1, id1.getLedgerId(), id1.getEntryId() + 10);
        });
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testGetMessageById4SpecialPropsInMsg() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("tenant-xyz", tenantInfo);
        admin.namespaces().createNamespace("tenant-xyz/ns-abc", Set.of("test"));
        final String topicName1 = "persistent://tenant-xyz/ns-abc/testGetMessageById1";
        admin.topics().createNonPartitionedTopic(topicName1);
        Map<String, String> inSpecialProps = new HashMap<>();
        inSpecialProps.put("city=shanghai", "tag");
        inSpecialProps.put("city,beijing", "haidian");
        @Cleanup
        ProducerBase<byte[]> producer1 = (ProducerBase<byte[]>) pulsarClient.newProducer().topic(topicName1)
                .enableBatching(false).create();
        String data1 = "test1";
        MessageIdImpl id1 = (MessageIdImpl) producer1.newMessage().value(data1.getBytes()).properties(inSpecialProps)
                .send();

        Message<byte[]> message1 = admin.topics().getMessageById(topicName1, id1.getLedgerId(), id1.getEntryId());
        Assert.assertEquals(message1.getData(), data1.getBytes());
        Map<String, String> outSpecialProps = message1.getProperties();
        for (String k : inSpecialProps.keySet()) {
            Assert.assertEquals(inSpecialProps.get(k), outSpecialProps.get(k));
        }
    }

    @Test
    public void testGetMessageIdByTimestamp() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("tenant-xyz", tenantInfo);
        admin.namespaces().createNamespace("tenant-xyz/ns-abc", Set.of("test"));
        final String topicName = "persistent://tenant-xyz/ns-abc/testGetMessageIdByTimestamp";
        admin.topics().createNonPartitionedTopic(topicName);

        AtomicLong publishTime = new AtomicLong(0);
        @Cleanup
        ProducerBase<byte[]> producer = (ProducerBase<byte[]>) pulsarClient.newProducer().topic(topicName)
                .enableBatching(false)
                .intercept(new ProducerInterceptor() {
                    @Override
                    public void close() {

                    }

                    @Override
                    public boolean eligible(Message message) {
                        return true;
                    }

                    @Override
                    public Message beforeSend(Producer producer, Message message) {
                        return message;
                    }

                    @Override
                    public void onSendAcknowledgement(Producer producer, Message message, MessageId msgId,
                                                      Throwable exception) {
                        publishTime.set(message.getPublishTime());
                    }
                })
                .create();

        MessageId id1 = producer.send("test1".getBytes());
        long publish1 = publishTime.get();

        Thread.sleep(10);
        MessageId id2 = producer.send("test2".getBytes());
        long publish2 = publishTime.get();

        Assert.assertTrue(publish1 < publish2);

        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish1 - 1), id1);
        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish1), id1);
        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish1 + 1), id2);
        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish2), id2);
        Assert.assertTrue(admin.topics().getMessageIdByTimestamp(topicName, publish2 + 1)
                .compareTo(id2) > 0);
    }

    @Test
    public void testGetMessageIdByTimestampWithCompaction() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("tenant-xyz", tenantInfo);
        admin.namespaces().createNamespace("tenant-xyz/ns-abc", Set.of("test"));
        final String topicName = "persistent://tenant-xyz/ns-abc/testGetMessageIdByTimestampWithCompaction";
        admin.topics().createNonPartitionedTopic(topicName);

        Map<MessageId, Long> publishTimeMap = new ConcurrentHashMap<>();
        @Cleanup
        ProducerBase<byte[]> producer = (ProducerBase<byte[]>) pulsarClient.newProducer().topic(topicName)
                .enableBatching(false)
                .intercept(new ProducerInterceptor() {
                    @Override
                    public void close() {

                    }

                    @Override
                    public boolean eligible(Message message) {
                        return true;
                    }

                    @Override
                    public Message beforeSend(Producer producer, Message message) {
                        return message;
                    }

                    @Override
                    public void onSendAcknowledgement(Producer producer, Message message, MessageId msgId,
                                                      Throwable exception) {
                        publishTimeMap.put(message.getMessageId(), message.getPublishTime());
                    }
                })
                .create();

        MessageId id1 = producer.newMessage().key("K1").value("test1".getBytes()).send();
        MessageId id2 = producer.newMessage().key("K2").value("test2".getBytes()).send();

        long publish1 = publishTimeMap.get(id1);
        long publish2 = publishTimeMap.get(id2);
        Assert.assertTrue(publish1 < publish2);

        admin.topics().triggerCompaction(topicName);
        Awaitility.await().untilAsserted(() ->
            assertSame(admin.topics().compactionStatus(topicName).status,
                LongRunningProcessStatus.Status.SUCCESS));

        admin.topics().unload(topicName);
        Awaitility.await().untilAsserted(() -> {
                PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topicName, false);
                assertEquals(internalStats.ledgers.size(), 1);
                assertEquals(internalStats.ledgers.get(0).entries, 0);
        });

        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish1 - 1), id1);
        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish1), id1);
        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish1 + 1), id2);
        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish2), id2);
        Assert.assertTrue(admin.topics().getMessageIdByTimestamp(topicName, publish2 + 1)
                .compareTo(id2) > 0);
    }

    @Test
    public void testGetBatchMessageIdByTimestamp() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("tenant-xyz", tenantInfo);
        admin.namespaces().createNamespace("tenant-xyz/ns-abc", Set.of("test"));
        final String topicName = "persistent://tenant-xyz/ns-abc/testGetBatchMessageIdByTimestamp";
        admin.topics().createNonPartitionedTopic(topicName);

        Map<MessageId, Long> publishTimeMap = new ConcurrentHashMap<>();

        @Cleanup
        ProducerBase<byte[]> producer = (ProducerBase<byte[]>) pulsarClient.newProducer().topic(topicName)
                .enableBatching(true)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES)
                .batchingMaxMessages(2)
                .intercept(new ProducerInterceptor() {
                    @Override
                    public void close() {

                    }

                    @Override
                    public boolean eligible(Message message) {
                        return true;
                    }

                    @Override
                    public Message beforeSend(Producer producer, Message message) {
                        return message;
                    }

                    @Override
                    public void onSendAcknowledgement(Producer producer, Message message, MessageId msgId,
                                                      Throwable exception) {
                        log.info().attr("message", message).attr("msgId", msgId)
                                .attr("publishTime", message.getPublishTime())
                                .attr("exception", exception)
                                .log("onSendAcknowledgement");
                        publishTimeMap.put(msgId, message.getPublishTime());

                    }
                })
                .create();

        List<CompletableFuture<MessageId>> idFutureList = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            idFutureList.add(producer.sendAsync(new byte[]{(byte) i}));
            Thread.sleep(5);
        }

        List<MessageIdImpl> ids = new ArrayList<>();
        for (CompletableFuture<MessageId> future : idFutureList) {
            MessageId id = future.get();
            ids.add((MessageIdImpl) id);
        }

        for (MessageIdImpl messageId : ids) {
            Assert.assertTrue(publishTimeMap.containsKey(messageId));
            log.info().attr("messageId", messageId).attr("publishTime", publishTimeMap.get(messageId))
                    .log("Message publish time");
        }

        //message 0, 1 are in the same batch, as batchingMaxMessages is set to 2.
        Assert.assertEquals(ids.get(0).getLedgerId(), ids.get(1).getLedgerId());
        MessageIdImpl id1 =
                new MessageIdImpl(ids.get(0).getLedgerId(), ids.get(0).getEntryId(), ids.get(0).getPartitionIndex());
        long publish1 = publishTimeMap.get(ids.get(0));

        Assert.assertEquals(ids.get(2).getLedgerId(), ids.get(3).getLedgerId());
        MessageIdImpl id2 =
                new MessageIdImpl(ids.get(2).getLedgerId(), ids.get(2).getEntryId(), ids.get(2).getPartitionIndex());
        long publish2 = publishTimeMap.get(ids.get(2));


        Assert.assertTrue(publish1 < publish2);

        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish1 - 1), id1);
        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish1), id1);
        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish1 + 1), id2);
        Assert.assertEquals(admin.topics().getMessageIdByTimestamp(topicName, publish2), id2);
        Assert.assertTrue(admin.topics().getMessageIdByTimestamp(topicName, publish2 + 1)
                .compareTo(id2) > 0);
    }

    @Test
    public void testDeleteTopic() throws Exception {
        final String topicName = "topic-1";
        AsyncResponse response = mock(AsyncResponse.class);
        BrokerService brokerService = ownMock(spy(pulsar.getBrokerService()));
        // Stub the spy once, before the broker can reach it: Mockito binds a pending doReturn(...).when(spy) to the
        // spy's next call from any thread, so re-stubbing it while broker threads call it can stub the wrong call.
        AtomicReference<CompletableFuture<Void>> deleteTopicResult = new AtomicReference<>();
        doAnswer(invocation -> deleteTopicResult.get()).when(brokerService).deleteTopic(anyString(), anyBoolean());
        doReturn(brokerService).when(pulsar).getBrokerService();
        persistentTopics.createNonPartitionedTopic(response, testTenant, testNamespace, topicName, false, null);
        CompletableFuture<Void> deleteTopicFuture = CompletableFuture.completedFuture(null);
        deleteTopicResult.set(deleteTopicFuture);

        response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.deleteTopic(response, testTenant, testNamespace, topicName, true, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        CompletableFuture<Void> deleteTopicFuture2 = new CompletableFuture<>();
        ArgumentCaptor<RestException> errorCaptor = ArgumentCaptor.forClass(RestException.class);
        deleteTopicFuture2.completeExceptionally(new MetadataStoreException("test exception"));
        deleteTopicResult.set(deleteTopicFuture2);
        response = mock(AsyncResponse.class);
        persistentTopics.deleteTopic(response, testTenant, testNamespace, topicName, true, true);
        verify(response, timeout(5000).times(1)).resume(errorCaptor.capture());
        Assert.assertEquals(errorCaptor.getValue().getResponse().getStatus(),
                Response.Status.INTERNAL_SERVER_ERROR.getStatusCode());

        CompletableFuture<Void> deleteTopicFuture3 = new CompletableFuture<>();
        response = mock(AsyncResponse.class);
        deleteTopicFuture3.completeExceptionally(new MetadataStoreException.NotFoundException());
        deleteTopicResult.set(deleteTopicFuture3);
        persistentTopics.deleteTopic(response, testTenant, testNamespace, topicName, false, true);
        verify(response, timeout(5000).times(1)).resume(errorCaptor.capture());
        Assert.assertEquals(errorCaptor.getValue().getResponse().getStatus(),
                Response.Status.NOT_FOUND.getStatusCode());
    }

    public void testAdminTerminatePartitionedTopic() throws Exception {
        TenantInfoImpl tenantInfo = new TenantInfoImpl(Set.of("role1", "role2"), Set.of("test"));
        admin.tenants().createTenant("prop-xyz", tenantInfo);
        admin.namespaces().createNamespace("prop-xyz/ns12", Set.of("test"));
        final String topicName = "persistent://prop-xyz/ns12/testTerminatePartitionedTopic";

        admin.topics().createPartitionedTopic(topicName, 1);
        Map<Integer, MessageId> results = new HashMap<>();
        results.put(0, new MessageIdImpl(3, -1, -1));
        Assert.assertEquals(admin.topics().terminatePartitionedTopic(topicName), results);

        // Check examine message not allowed on non-partitioned topic.
        admin.topics().createNonPartitionedTopic("persistent://prop-xyz/ns12/test");
        try {
            admin.topics().terminatePartitionedTopic(topicName);
        } catch (PulsarAdminException e) {
            Assert.assertEquals(e.getMessage(),
                    "Termination of a non-partitioned topic is not allowed using partitioned-terminate, please use "
                            + "terminate commands.");
        }
    }

    @Test
    public void testResetCursorReturnTimeoutWhenZKTimeout() {
        String topic = "persistent://" + testTenant + "/" + testNamespace + "/" + "topic-2";
        BrokerService brokerService = ownMock(spy(pulsar.getBrokerService()));
        doReturn(brokerService).when(pulsar).getBrokerService();
        CompletableFuture<Optional<Topic>> completableFuture = new CompletableFuture<>();
        doReturn(completableFuture).when(brokerService).getTopicIfExists(topic);
        completableFuture.completeExceptionally(new RuntimeException("TimeoutException"));
        try {
            admin.topics().resetCursor(topic, "my-sub", System.currentTimeMillis());
            Assert.fail();
        } catch (PulsarAdminException e) {
            String errorMsg = ((InternalServerErrorException) e.getCause()).getResponse().readEntity(String.class);
            Assert.assertTrue(errorMsg.contains("TimeoutException"));
        }
    }

    @Test
    public void testUpdatePartitionedTopic()
            throws KeeperException, InterruptedException, PulsarAdminException {
        String topicName = "testUpdatePartitionedTopic";
        String groupName = "cg_testUpdatePartitionedTopic";
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.createPartitionedTopic(response, testTenant, testNamespaceLocal, topicName, 2, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        persistentTopics.createSubscription(response, testTenant, testNamespaceLocal, topicName, groupName, true,
                new ResetCursorData(MessageId.latest), false);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        ArgumentCaptor<PartitionedTopicMetadata> metaCaptor = ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        persistentTopics.getPartitionedMetadata(response, testTenant, testNamespaceLocal, topicName, true, false);
        verify(response, timeout(5000).times(1)).resume(metaCaptor.capture());
        PartitionedTopicMetadata partitionedTopicMetadata = metaCaptor.getValue();
        Assert.assertEquals(partitionedTopicMetadata.partitions, 2);

        doNothing().when(persistentTopics).validatePartitionedTopicName(any(), any(), any());
        doReturn(CompletableFuture.completedFuture(null)).when(persistentTopics)
                .validatePartitionedTopicMetadataAsync();
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.updatePartitionedTopic(response, testTenant, testNamespaceLocal, topicName, false, true,
                true, 4);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());

        response = mock(AsyncResponse.class);
        metaCaptor = ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        persistentTopics.getPartitionedMetadata(response, testTenant, testNamespaceLocal, topicName, true, false);
        verify(response, timeout(5000).times(1)).resume(metaCaptor.capture());
        partitionedTopicMetadata = metaCaptor.getValue();
        Assert.assertEquals(partitionedTopicMetadata.partitions, 4);

        // check number of new partitions must be greater than existing number of partitions
        response = mock(AsyncResponse.class);
        ArgumentCaptor<Throwable> throwableCaptor = ArgumentCaptor.forClass(Throwable.class);
        persistentTopics.updatePartitionedTopic(response, testTenant, testNamespaceLocal, topicName, false, true,
                true, 3);
        verify(response, timeout(5000).times(1)).resume(throwableCaptor.capture());
        Assert.assertEquals(throwableCaptor.getValue().getMessage(),
                "Desired partitions 3 can't be less than the current partitions 4.");

        response = mock(AsyncResponse.class);
        metaCaptor = ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        persistentTopics.getPartitionedMetadata(response, testTenant, testNamespaceLocal, topicName, true, false);
        verify(response, timeout(5000).times(1)).resume(metaCaptor.capture());
        partitionedTopicMetadata = metaCaptor.getValue();
        Assert.assertEquals(partitionedTopicMetadata.partitions, 4);

        // test for configuration maxNumPartitionsPerPartitionedTopic
        conf.setMaxNumPartitionsPerPartitionedTopic(4);
        response = mock(AsyncResponse.class);
        throwableCaptor = ArgumentCaptor.forClass(Throwable.class);
        persistentTopics.updatePartitionedTopic(response, testTenant, testNamespaceLocal, topicName, false, true,
                true, 5);
        verify(response, timeout(5000).times(1)).resume(throwableCaptor.capture());
        Assert.assertEquals(throwableCaptor.getValue().getMessage(),
                "Desired partitions 5 can't be greater than the maximum partitions per topic 4.");

        response = mock(AsyncResponse.class);
        metaCaptor = ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        persistentTopics.getPartitionedMetadata(response, testTenant, testNamespaceLocal, topicName, true, false);
        verify(response, timeout(5000).times(1)).resume(metaCaptor.capture());
        partitionedTopicMetadata = metaCaptor.getValue();
        Assert.assertEquals(partitionedTopicMetadata.partitions, 4);

        conf.setMaxNumPartitionsPerPartitionedTopic(-1);
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.updatePartitionedTopic(response, testTenant, testNamespaceLocal, topicName, false, true,
                true, 5);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());

        response = mock(AsyncResponse.class);
        metaCaptor = ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        persistentTopics.getPartitionedMetadata(response, testTenant, testNamespaceLocal, topicName, true, false);
        verify(response, timeout(5000).times(1)).resume(metaCaptor.capture());
        partitionedTopicMetadata = metaCaptor.getValue();
        Assert.assertEquals(partitionedTopicMetadata.partitions, 5);

        conf.setMaxNumPartitionsPerPartitionedTopic(0);
        response = mock(AsyncResponse.class);
        responseCaptor = ArgumentCaptor.forClass(Response.class);
        persistentTopics.updatePartitionedTopic(response, testTenant, testNamespaceLocal, topicName, false, true,
                true, 6);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());

        response = mock(AsyncResponse.class);
        metaCaptor = ArgumentCaptor.forClass(PartitionedTopicMetadata.class);
        persistentTopics.getPartitionedMetadata(response, testTenant, testNamespaceLocal, topicName, true, false);
        verify(response, timeout(5000).times(1)).resume(metaCaptor.capture());
        partitionedTopicMetadata = metaCaptor.getValue();
        Assert.assertEquals(partitionedTopicMetadata.partitions, 6);
    }

    @Test
    public void testSetReplicatedSubscriptionStatusKeepsErrorOfPartition() throws Exception {
        String topicName = "testSetReplicatedSubscriptionStatusKeepsErrorOfPartition";
        admin.topics().createPartitionedTopic("persistent://" + testTenant + "/" + testNamespaceLocal + "/"
                + topicName, 2);
        PulsarAdmin adminFromPulsar = ownMock(spy(pulsar.getAdminClient()));
        doReturn(adminFromPulsar).when(pulsar).getAdminClient();
        Topics topics = ownMock(spy(adminFromPulsar.topics()));
        doReturn(topics).when(adminFromPulsar).topics();
        doReturn(CompletableFuture.failedFuture(new PulsarAdminException.ConflictException(
                new Exception("test cause"), "test conflict", Response.Status.CONFLICT.getStatusCode())))
                .when(topics).setReplicatedSubscriptionStatusAsync(anyString(), anyString(), anyBoolean());

        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.setReplicatedSubscriptionStatus(response, testTenant, testNamespaceLocal, topicName, "sub",
                false, true);

        ArgumentCaptor<RestException> captor = ArgumentCaptor.forClass(RestException.class);
        verify(response, timeout(5000).times(1)).resume(captor.capture());
        assertThat(captor.getValue().getResponse().getStatus()).as("status code").isEqualTo(409);
        assertThat(captor.getValue().getMessage()).as("reason").isEqualTo("test conflict");
    }

    @Test
    public void testInternalGetReplicatedSubscriptionStatusFromLocal() throws Exception {
        String topicName = "persistent://" + testTenant + "/" + testNamespaceLocal
                + "/testInternalGetReplicatedSubscriptionStatusFromLocal";
        String subName = "sub_testInternalGetReplicatedSubscriptionStatusFromLocal";
        TopicName topic = TopicName.get(topicName);
        admin.topics().createPartitionedTopic(topicName, 2);
        admin.topics().createSubscription(topicName, subName, MessageId.latest);

        // partition-0 call from local and partition-1 call from admin.
        NamespaceService namespaceService = pulsar.getNamespaceService();
        doReturn(CompletableFuture.completedFuture(true))
                .when(namespaceService).isServiceUnitOwnedAsync(topic.getPartition(0));
        doReturn(CompletableFuture.completedFuture(false))
                .when(namespaceService).isServiceUnitOwnedAsync(topic.getPartition(1));

        doReturn(namespaceService).when(pulsar).getNamespaceService();

        PulsarAdmin adminFromPulsar = ownMock(spy(pulsar.getAdminClient()));
        doReturn(adminFromPulsar).when(pulsar).getAdminClient();
        Topics topics = ownMock(spy(adminFromPulsar.topics()));
        doReturn(topics).when(adminFromPulsar).topics();

        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.getReplicatedSubscriptionStatus(response, testTenant, testNamespaceLocal, topic.getLocalName(),
                subName, false);
        verify(response, timeout(5000).times(1)).resume(any());

        // verify we only call getReplicatedSubscriptionStatusAsync once.
        verify(topics, times(1)).getReplicatedSubscriptionStatusAsync(any(), any());
    }

    @Test
    public void testGetReplicatedSubscriptionStatusDoesNotLogRedirectAsError() throws Exception {
        // A 307 means this broker does not own the partition and the caller is being sent to the one that
        // does. That is normal routing rather than a failure, so it must not be reported at ERROR level: a
        // broker that fans out per-partition admin calls would otherwise log a stack trace per redirect.
        // The logger is the one inherited from PulsarWebResource, not PersistentTopicsBase: the inherited
        // field is derived via LOG.with().build(), and slog keeps the parent's name when deriving.
        @Cleanup
        TestLogAppender logAppender = TestLogAppender.create(PulsarWebResource.class);

        String topicName = "persistent://" + testTenant + "/" + testNamespaceLocal
                + "/testGetReplicatedSubscriptionStatusDoesNotLogRedirectAsError";
        String subName = "sub_testGetReplicatedSubscriptionStatusDoesNotLogRedirectAsError";
        TopicName partition = TopicName.get(topicName).getPartition(0);
        admin.topics().createPartitionedTopic(topicName, 1);
        admin.topics().createSubscription(topicName, subName, MessageId.latest);

        // validateTopicOwnershipAsync() builds the redirect location from the request URI.
        uriField.set(persistentTopics, uriInfo);
        doReturn(URI.create(pulsar.getWebServiceAddress() + "/admin/v2/persistent/" + testTenant + "/"
                + testNamespaceLocal + "/" + partition.getLocalName() + "/subscription/" + subName
                + "/replicatedSubscriptionStatus")).when(uriInfo).getRequestUri();

        // Pretend the partition moved to another broker between the lookup and this call.
        NamespaceService namespaceService = pulsar.getNamespaceService();
        doReturn(CompletableFuture.completedFuture(false))
                .when(namespaceService).isServiceUnitOwnedAsync(partition);
        doReturn(namespaceService).when(pulsar).getNamespaceService();

        logAppender.clearEvents();

        // Passing the partition name directly routes straight into
        // internalGetReplicatedSubscriptionStatusForNonPartitionedTopic, whose handler is the one under
        // test. The outer handler in internalGetReplicatedSubscriptionStatus is not chained to this call,
        // so an ERROR captured here can only have come from the inner one.
        AsyncResponse response = mock(AsyncResponse.class);
        persistentTopics.getReplicatedSubscriptionStatus(response, testTenant, testNamespaceLocal,
                partition.getLocalName(), subName, false);

        ArgumentCaptor<WebApplicationException> captor = ArgumentCaptor.forClass(WebApplicationException.class);
        verify(response, timeout(5000).times(1)).resume(captor.capture());
        assertEquals(captor.getValue().getResponse().getStatus(),
                Response.Status.TEMPORARY_REDIRECT.getStatusCode());

        assertTrue(logAppender.getEvents().stream()
                        .noneMatch(event -> event.getLevel() == Level.ERROR
                                && event.getMessage().toString()
                                .contains("Failed to get replicated subscription status")),
                "A 307 redirect must not be logged at ERROR level");
    }

    @Test
    public void testGetStatsDoesNotLogAuthorizationFailureAsError() throws Exception {
        // A 401 that validateTopicOperationAsync() raises for a role without GET_STATS permission answers the
        // client: it is not a broker failure. It must not be logged at ERROR level with a stack trace, and the
        // client must still receive the 401.
        // The logger is the one inherited from PulsarWebResource, not PersistentTopicsBase: the inherited
        // field is derived via LOG.with().build(), and slog keeps the parent's name when deriving.
        @Cleanup
        TestLogAppender logAppender = TestLogAppender.create(PulsarWebResource.class);

        String topic = "testGetStatsDoesNotLogAuthorizationFailureAsError";
        String fullTopicName = "persistent://" + testTenant + "/" + testNamespaceLocal + "/" + topic;
        // The exception PulsarWebResource.validateTopicOperationAsync() raises when authorization denies the
        // operation to the caller's role.
        RestException unauthorized = new RestException(Response.Status.UNAUTHORIZED, String.format(
                "Unauthorized to validateTopicOperation for operation [%s] on topic [%s]",
                TopicOperation.GET_STATS, fullTopicName));
        PersistentTopics unauthorizedTopics = new PersistentTopics() {
            @Override
            protected String domain() {
                return TopicDomain.persistent.value();
            }

            @Override
            public String clientAppId() {
                return "test";
            }

            @Override
            public CompletableFuture<Void> validateTopicOperationAsync(TopicName topicName,
                    TopicOperation operation) {
                return CompletableFuture.failedFuture(unauthorized);
            }
        };
        unauthorizedTopics.setHttpRequest(mock(HttpServletRequest.class));

        logAppender.clearEvents();

        AsyncResponse response = mock(AsyncResponse.class);
        unauthorizedTopics.getStats(response, testTenant, testNamespaceLocal, topic, false, false, true, false,
                false, false);

        // The client still receives the 401 ...
        ArgumentCaptor<WebApplicationException> captor = ArgumentCaptor.forClass(WebApplicationException.class);
        verify(response, timeout(5000).times(1)).resume(captor.capture());
        assertEquals(captor.getValue().getResponse().getStatus(),
                Response.Status.UNAUTHORIZED.getStatusCode());

        // ... and the authorization denial is not reported at ERROR level.
        assertTrue(logAppender.getEvents().stream()
                        .noneMatch(event -> event.getLevel() == Level.ERROR
                                && event.getMessage().toString().contains("Failed to get stats")),
                "A 401 authorization denial must not be logged at ERROR level");
    }

    @Test
    public void testDeleteSubscriptionWithConnectedConsumersDoesNotLogError() throws Exception {
        // Deleting a subscription whose consumers are still connected is rejected with 412: an expected
        // precondition, retried by the caller once the consumers are gone or with force=true, not a broker
        // failure. It must not reach the log at ERROR level, neither from the subscription nor from the
        // fan-out over the partitions of a partitioned topic, and the response must stay a 412 carrying the
        // same message on both paths.
        @Cleanup
        TestLogAppender webResourceLog = TestLogAppender.create(PulsarWebResource.class);
        @Cleanup
        TestLogAppender subscriptionLog = TestLogAppender.create(PersistentSubscription.class);

        String partitionedTopic = "persistent://" + testTenant + "/" + testNamespaceLocal
                + "/testDeleteSubscriptionWithConnectedConsumersDoesNotLogError-partitioned";
        String nonPartitionedTopic = "persistent://" + testTenant + "/" + testNamespaceLocal
                + "/testDeleteSubscriptionWithConnectedConsumersDoesNotLogError";
        String subName = "sub";
        admin.topics().createPartitionedTopic(partitionedTopic, 3);
        admin.topics().createNonPartitionedTopic(nonPartitionedTopic);
        admin.topics().createSubscription(partitionedTopic, subName, MessageId.latest);
        admin.topics().createSubscription(nonPartitionedTopic, subName, MessageId.latest);

        // A consumer subscribed to the partitioned topic name attaches to every partition, so each of them
        // refuses the delete in the same way.
        @Cleanup
        Consumer<String> partitionedConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(partitionedTopic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
        @Cleanup
        Consumer<String> nonPartitionedConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(nonPartitionedTopic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        webResourceLog.clearEvents();
        subscriptionLog.clearEvents();

        assertBusyDeleteRejected(partitionedTopic, subName, subscriptionLog, 3);
        assertBusyDeleteRejected(nonPartitionedTopic, subName, subscriptionLog, 1);

        // Nothing of the fan-out is logged, and nothing reaches ERROR level: the only output is the warning each
        // refusing subscription raises itself.
        assertTrue(webResourceLog.getEvents().stream()
                        .noneMatch(event -> event.getMessage().toString()
                                .contains("Failed to delete subscription from partition")),
                "The fan-out must not log each partition refusal again");
        for (TestLogAppender appender : List.of(webResourceLog, subscriptionLog)) {
            assertTrue(appender.getEvents().stream().noneMatch(event -> event.getLevel() == Level.ERROR),
                    "A delete rejected because consumers are connected must not be logged at ERROR level, got: "
                            + appender.getEvents().stream().filter(e -> e.getLevel() == Level.ERROR)
                            .map(e -> e.getMessage().toString()).collect(Collectors.joining(", ")));
        }

        // The subscription is still there on both topics: the rejection did not delete anything.
        assertTrue(admin.topics().getSubscriptions(partitionedTopic).contains(subName));
        assertTrue(admin.topics().getSubscriptions(nonPartitionedTopic).contains(subName));

        // And a force delete still goes through for both.
        admin.topics().deleteSubscription(partitionedTopic, subName, true);
        admin.topics().deleteSubscription(nonPartitionedTopic, subName, true);
    }

    private void assertBusyDeleteRejected(String topic, String subName, TestLogAppender subscriptionLog,
                                         int expectedWarnings) {
        long before = countBusyWarnings(subscriptionLog);
        PulsarAdminException e = Assert.expectThrows(PulsarAdminException.class,
                () -> admin.topics().deleteSubscription(topic, subName));
        assertEquals(e.getStatusCode(), Response.Status.PRECONDITION_FAILED.getStatusCode());
        assertEquals(e.getMessage(), PersistentTopics.SUBSCRIPTION_BUSY_MESSAGE);
        // Each subscription that refused the delete reports it once, by itself: one per partition of a partitioned
        // topic, one for a plain topic. Nothing else, in particular not the fan-out, adds a line on top of that. The
        // count assumes every partition is owned by this broker, as it is in this single-broker setup: on a cluster,
        // each partition reports on the broker that owns it.
        assertEquals(countBusyWarnings(subscriptionLog) - before, expectedWarnings,
                "Each refusing subscription reports the rejection once");
    }

    private static long countBusyWarnings(TestLogAppender appender) {
        return appender.getEvents().stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .filter(event -> event.getMessage().toString().startsWith("Error closing subscription"))
                .count();
    }

    @Test
    public void testBusyIsRecognizedByTypeAndNotByResponseReason() {
        // Every 412 of the endpoint is answered with the same reason, so the reason cannot tell a busy subscription
        // from any other rejection: only the exception raised for it can.
        assertTrue(AdminResource.isSubscriptionBusyException(
                new BrokerServiceException.SubscriptionBusyException(
                        PersistentTopics.SUBSCRIPTION_BUSY_MESSAGE)));
        assertTrue(AdminResource.isSubscriptionBusyException(
                new RestException(Response.Status.PRECONDITION_FAILED,
                        new BrokerServiceException.SubscriptionBusyException(
                                PersistentTopics.SUBSCRIPTION_BUSY_MESSAGE))));

        assertFalse(AdminResource.isSubscriptionBusyException(
                new RestException(Response.Status.PRECONDITION_FAILED,
                        PersistentTopics.SUBSCRIPTION_BUSY_MESSAGE)));
        assertFalse(AdminResource.isSubscriptionBusyException(
                new RestException(Response.Status.PRECONDITION_FAILED,
                        "Can't find owner for topic persistent://t/n/t-partition-0")));
    }

    @Test
    public void testRepeatedDeleteOfPartitionedSubscriptionLogsNoError() throws Exception {
        // A delete repeated on a subscription that is already gone is answered with 404 for every partition. That is
        // a routine retry: it must not turn into a stack trace per partition, nor add anything to the request-level
        // log the parent endpoint already produces.
        @Cleanup
        TestLogAppender webResourceLog = TestLogAppender.create(PulsarWebResource.class);

        String topic = "persistent://" + testTenant + "/" + testNamespaceLocal
                + "/testRepeatedDeleteOfPartitionedSubscriptionLogsNoError";
        String subName = "sub";
        admin.topics().createPartitionedTopic(topic, 3);
        admin.topics().createSubscription(topic, subName, MessageId.latest);
        admin.topics().deleteSubscription(topic, subName);

        webResourceLog.clearEvents();

        PulsarAdminException e = Assert.expectThrows(PulsarAdminException.class,
                () -> admin.topics().deleteSubscription(topic, subName));
        assertEquals(e.getStatusCode(), Response.Status.NOT_FOUND.getStatusCode());

        // The fan-out adds nothing, and the 404 is the answer to the caller, so the endpoint does not log it at ERROR
        // either.
        assertEquals(webResourceLog.getEvents().stream()
                .filter(event -> event.getLevel() == Level.ERROR)
                .filter(event -> event.getMessage().toString().contains("Failed to delete subscription from partition"))
                .count(), 0);
        assertEquals(webResourceLog.getEvents().stream()
                .filter(event -> event.getLevel() == Level.ERROR)
                .filter(event -> event.getMessage().toString().contains("Failed to delete subscription from topic"))
                .count(), 0);
    }

    @Test
    public void testNamespaceResources() throws Exception {
        String ns1V1 = testNamespace + "v1";
        String ns1V2 = testNamespace + "v2";
        admin.namespaces().createNamespace(testTenant + "/" + ns1V1);
        admin.namespaces().createNamespace(testTenant + "/" + ns1V2);

        List<String> namespaces = pulsar.getPulsarResources().getNamespaceResources().listNamespacesAsync(testTenant)
                .get();
        assertTrue(namespaces.contains(ns1V2));
        assertTrue(namespaces.contains(ns1V1));
    }

    @Test
    public void testCreateMissingPartitions() throws Exception {
        String topicName = "persistent://" + testTenant + "/" + testNamespaceLocal + "/testCreateMissingPartitions";
        assertThrows(PulsarAdminException.NotFoundException.class, () -> admin.topics()
                .createMissedPartitions(topicName));
    }

    @Test
    public void testForceDeleteSubscription() throws Exception {
        try {
            pulsar.getConfiguration().setAllowAutoSubscriptionCreation(false);
            String topicName = "persistent://" + testTenant + "/" + testNamespaceLocal + "/testForceDeleteSubscription";
            String subName = "sub1";
            admin.topics().createNonPartitionedTopic(topicName);
            admin.topics().createSubscription(topicName, subName, MessageId.latest);

            @Cleanup
            Consumer<String> c0 = pulsarClient.newConsumer(Schema.STRING)
                    .topic(topicName)
                    .subscriptionName(subName)
                    .subscriptionType(SubscriptionType.Shared)
                    .subscribe();
            @Cleanup
            Consumer<String> c1 = pulsarClient.newConsumer(Schema.STRING)
                    .topic(topicName)
                    .subscriptionName(subName)
                    .subscriptionType(SubscriptionType.Shared)
                    .subscribe();

            admin.topics().deleteSubscription(topicName, subName, true);
        } finally {
            pulsar.getConfiguration().setAllowAutoSubscriptionCreation(true);
        }
    }

    @Test
    public void testUpdatePropertiesOnNonDurableSub() throws Exception {
        String topic = "persistent://" + testTenant + "/" + testNamespaceLocal + "/testUpdatePropertiesOnNonDurableSub";
        String subscription = "sub";
        admin.topics().createNonPartitionedTopic(topic);

        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING)
                .startMessageId(MessageId.earliest)
                .subscriptionName(subscription)
                .topic(topic)
                .create();

        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).get().get();
        PersistentSubscription subscription1 = persistentTopic.getSubscriptions().get(subscription);
        assertNotNull(subscription1);
        ManagedCursor cursor = subscription1.getCursor();

        Map<String, String> properties = admin.topics().getSubscriptionProperties(topic, subscription);
        assertEquals(properties.size(), 0);
        assertTrue(MapUtils.isEmpty(cursor.getCursorProperties()));

        admin.topics().updateSubscriptionProperties(topic, subscription, Map.of("foo", "bar"));
        properties = admin.topics().getSubscriptionProperties(topic, subscription);
        assertEquals(properties.size(), 1);
        assertEquals(properties.get("foo"), "bar");

        assertEquals(cursor.getCursorProperties().size(), 1);
        assertEquals(cursor.getCursorProperties().get("foo"), "bar");
    }

    @Test
    public void testNonPersistentNonPartitionedTopicWithTransactionSuffixIsNotRejected() {
        // NonPersistentTopics inherits createNonPartitionedTopic from PersistentTopics, so this guards the
        // non-partitioned non-persistent path against the transaction-internal-name check. If validateCreateTopic
        // wrongly rejected the transaction-internal suffix here, the async response would resume with an error
        // status rather than NO_CONTENT.
        AsyncResponse response = mock(AsyncResponse.class);
        nonPersistentTopic.createNonPartitionedTopic(response, testTenant, testNamespace,
                "foo__transaction_pending_ack", true, null);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());
    }

    @Test
    public void testPeekMessageOnSubscriptionStartingWithReplicatorPrefix() throws Exception {
        // A subscription whose name merely starts with the replicator prefix (default "pulsar.repl") is an
        // ordinary subscription, not a replicator cursor, so peeking it must read the subscription rather
        // than route to the replicator lookup (which returns 404 and surfaces as an empty backlog).
        String topicName = "persistent://" + testTenant + "/" + testNamespaceLocal
                + "/testPeekReplicatorPrefixSibling";
        admin.topics().createNonPartitionedTopic(topicName);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).enableBatching(false).create();
        producer.send("replay-message".getBytes());

        List<Message<byte[]>> peeked = admin.topics().peekMessages(topicName, "pulsar.replay", 1);
        assertEquals(peeked.size(), 1);
        assertEquals(new String(peeked.get(0).getData()), "replay-message");
    }

    @Test
    public void testSubscriptionStartingWithReplicatorPrefixIsAdmittedAndSurvivesReload() throws Exception {
        // A consumer subscription whose name merely starts with the replicator prefix (default "pulsar.repl")
        // is an ordinary subscription: it must be admitted on persistent and non-persistent topics and survive a
        // persistent-topic reload. This exercises the admission and reload sites the peek-path test does not.
        final String persistentTopic = "persistent://" + testTenant + "/" + testNamespaceLocal
                + "/testReplicatorPrefixSiblingAdmission";
        admin.topics().createNonPartitionedTopic(persistentTopic);

        // Admission on a persistent topic (PersistentTopic.subscribe); a bare-prefix check would throw here.
        Consumer<byte[]> persistentConsumer = pulsarClient.newConsumer()
                .topic(persistentTopic)
                .subscriptionName("pulsar.replay")
                .subscribe();
        assertTrue(admin.topics().getSubscriptions(persistentTopic).contains("pulsar.replay"));

        // Reload: close the consumer, unload the topic, and assert the durable subscription is restored by the
        // reload path (createPersistentSubscriptions) before any reconnect, so a fresh subscribe cannot mask it.
        persistentConsumer.close();
        admin.topics().unload(persistentTopic);
        Awaitility.await().untilAsserted(() ->
                assertTrue(admin.topics().getSubscriptions(persistentTopic).contains("pulsar.replay")));

        // Admission on a non-persistent topic (NonPersistentTopic.subscribe).
        final String nonPersistentTopicName = "non-persistent://" + testTenant + "/" + testNamespaceLocal
                + "/testReplicatorPrefixSiblingNonPersistent";
        @Cleanup
        Consumer<byte[]> nonPersistentConsumer = pulsarClient.newConsumer()
                .topic(nonPersistentTopicName)
                .subscriptionName("pulsar.replay")
                .subscribe();
        assertTrue(admin.topics().getSubscriptions(nonPersistentTopicName).contains("pulsar.replay"));
    }

    @Test
    public void testPeekMessageWithProperties() throws Exception {
        String topicName = "persistent://" + testTenant + "/" + testNamespaceLocal + "/testPeekMessageWithProperties";
        admin.topics().createNonPartitionedTopic(topicName);

        // Test non-batch messages
        @Cleanup
        Producer<String> nonBatchProducer = pulsarClient.newProducer(Schema.STRING)
                .topic(topicName)
                .enableBatching(false)
                .create();

        Map<String, String> props1 = new HashMap<>();
        props1.put("key1", "value1");
        props1.put("KEY2", "VALUE2");
        props1.put("KeY3", "VaLuE3");

        nonBatchProducer.newMessage()
                .properties(props1)
                .value("non-batch-message")
                .send();

        Message<byte[]> peekedMessage = admin.topics().peekMessages(topicName, "sub-peek", 1).get(0);
        assertEquals(new String(peekedMessage.getData()), "non-batch-message");
        assertEquals(peekedMessage.getProperties().size(), 4);
        assertEquals(peekedMessage.getProperties().get("key1"), "value1");
        assertEquals(peekedMessage.getProperties().get("KEY2"), "VALUE2");
        assertEquals(peekedMessage.getProperties().get("KeY3"), "VaLuE3");
        assertEquals(peekedMessage.getProperties().get(TXN_CONSUMABLE), "true");

        admin.topics().truncate(topicName);

        // Test batch messages
        @Cleanup
        Producer<String> batchProducer = pulsarClient.newProducer(Schema.STRING)
                .topic(topicName)
                .enableBatching(true)
                .batchingMaxPublishDelay(1, TimeUnit.SECONDS)
                .batchingMaxMessages(2)
                .create();

        Map<String, String> props2 = new HashMap<>();
        props2.put("batch-key1", "batch-value1");
        props2.put("BATCH-KEY2", "BATCH-VALUE2");
        props2.put("BaTcH-kEy3", "BaTcH-vAlUe3");

        batchProducer.newMessage()
                .properties(props2)
                .value("batch-message-1")
                .sendAsync();

        batchProducer.newMessage()
                .properties(props2)
                .value("batch-message-2")
                .send();

        List<Message<byte[]>> peekedMessages = admin.topics().peekMessages(topicName, "sub-peek", 2);
        assertEquals(peekedMessages.size(), 2);

        for (int i = 0; i < 2; i++) {
            Message<byte[]> batchMessage = peekedMessages.get(i);
            assertEquals(new String(batchMessage.getData()), "batch-message-" + (i + 1));
            assertEquals(batchMessage.getProperties().size(),
                    3 + 2 + 1 // 3 properties from the message + 2 properties from the batch + 1 property from TNX
            );
            assertEquals(batchMessage.getProperties().get("X-Pulsar-num-batch-message"), "2");
            assertNotNull(batchMessage.getProperties().get("X-Pulsar-batch-size"));
            assertEquals(peekedMessage.getProperties().get(TXN_CONSUMABLE), "true");
            assertEquals(batchMessage.getProperties().get("batch-key1"), "batch-value1");
            assertEquals(batchMessage.getProperties().get("BATCH-KEY2"), "BATCH-VALUE2");
            assertEquals(batchMessage.getProperties().get("BaTcH-kEy3"), "BaTcH-vAlUe3");
        }
    }

    @Test
    public void testPeekBatchedMessageMetadata() throws Exception {
        String topic = "persistent://" + testTenant + "/" + testNamespaceLocal + "/testPeekBatchedMessageMetadata";
        admin.topics().createNonPartitionedTopic(topic);
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(true).batchingMaxPublishDelay(1, TimeUnit.MINUTES).batchingMaxMessages(3).create();
        producer.newMessage().key("a").orderingKey(new byte[]{1}).property("p", "1")
                .sequenceId(10).value("first").sendAsync();
        producer.newMessage().keyBytes(new byte[]{2}).property("p", "2")
                .sequenceId(11).eventTime(1234).value(null).sendAsync();
        producer.newMessage().key(null).property("q", "3").sequenceId(12).value("").send();

        List<Message<byte[]>> messages = admin.topics().peekMessages(topic, "sub-peek", 3);
        assertThat(messages).allSatisfy(m -> assertThat(m.getProperty("X-Pulsar-num-batch-message")).isEqualTo("3"));
        assertThat(messages).extracting(Message::getKey, m -> m.getProperty("p"), m -> m.getProperty("q"))
                .containsExactly(tuple("a", "1", null), tuple("Ag==", "2", null), tuple(null, null, "3"));
        assertThat(messages.get(0).getOrderingKey()).containsExactly(1);
        assertThat(messages.get(1).hasOrderingKey()).isFalse();
        assertThat(messages.get(1).getKeyBytes()).containsExactly(2);
        assertThat(messages.get(1).getData()).isNull();
        assertThat(messages.get(2).getData()).isEmpty();
        assertThat(messages).extracting(Message::getEventTime).containsExactly(0L, 1234L, 0L);
        assertThat(messages).extracting(Message::getSequenceId).containsExactly(10L, 11L, 12L);
    }

    @Test
    public void testCreateNonPersistentPartitionedTopic() {
        AsyncResponse response = mock(AsyncResponse.class);
        ArgumentCaptor<Response> responseCaptor = ArgumentCaptor.forClass(Response.class);
        nonPersistentTopic.createPartitionedTopic(response, testTenant, testNamespace, "test-topic", 3, true);
        verify(response, timeout(5000).times(1)).resume(responseCaptor.capture());
        Assert.assertEquals(responseCaptor.getValue().getStatus(), Response.Status.NO_CONTENT.getStatusCode());

        response = mock(AsyncResponse.class);
        ArgumentCaptor<RestException> errorCaptor = ArgumentCaptor.forClass(RestException.class);
        nonPersistentTopic.createPartitionedTopic(response, testTenant, testNamespace, "test-topic-partition-0", 3,
                true);
        verify(response, timeout(5000).times(1)).resume(errorCaptor.capture());
        Assert.assertEquals(errorCaptor.getValue().getResponse().getStatus(),
                Response.Status.PRECONDITION_FAILED.getStatusCode());
    }
}
