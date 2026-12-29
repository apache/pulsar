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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import jakarta.ws.rs.client.Client;
import jakarta.ws.rs.client.ClientBuilder;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.client.Invocation;
import jakarta.ws.rs.client.WebTarget;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.net.ConnectException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;
import javax.crypto.SecretKey;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.authentication.AuthenticationProviderToken;
import org.apache.pulsar.broker.authentication.utils.AuthTokenUtils;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminBuilder;
import org.apache.pulsar.client.admin.internal.TopicsImpl;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.client.impl.schema.StringSchema;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.ClusterDataImpl;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.utils.TestLogAppender;
import org.apache.pulsar.websocket.data.ProducerMessage;
import org.apache.pulsar.websocket.data.ProducerMessages;
import org.glassfish.jersey.client.ClientConfig;
import org.glassfish.jersey.client.ClientProperties;
import org.glassfish.jersey.media.multipart.MultiPartFeature;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class TopicsAuthTest extends MockedPulsarServiceBaseTest {

    private final String testLocalCluster = "test";
    private final String testTenant = "my-tenant";
    private final String testNamespace = "my-namespace";
    private final String testTopicName = "my-topic";
@SuppressWarnings("deprecation")

    private static final SecretKey SECRET_KEY = AuthTokenUtils.createSecretKey(SignatureAlgorithm.HS256);
    @SuppressWarnings("deprecation")
    private static final String ADMIN_TOKEN = Jwts.builder().setSubject("admin").signWith(SECRET_KEY).compact();
    @SuppressWarnings("deprecation")
    private static final String PRODUCE_TOKEN = Jwts.builder().setSubject("producer").signWith(SECRET_KEY).compact();
    @SuppressWarnings("deprecation")
    private static final String CONSUME_TOKEN = Jwts.builder().setSubject("consumer").signWith(SECRET_KEY).compact();

    @Override
    @BeforeMethod
    protected void setup() throws Exception {
        // enable auth&auth and use JWT at broker
        conf.setAuthenticationEnabled(true);
        conf.setAuthorizationEnabled(true);
        // getMessageIdByIndex is rejected with 412 before the authorization check without broker entry metadata
        conf.setBrokerEntryMetadataInterceptors(
                Set.of("org.apache.pulsar.common.intercept.AppendIndexMetadataInterceptor"));
        conf.getProperties().setProperty("tokenSecretKey", "data:;base64,"
                + Base64.getEncoder().encodeToString(SECRET_KEY.getEncoded()));
        Set<String> superUserRoles = new HashSet<>();
        superUserRoles.add("admin");
        conf.setSuperUserRoles(superUserRoles);
        Set<String> providers = new HashSet<>();
        providers.add(AuthenticationProviderToken.class.getName());
        conf.setAuthenticationProviders(providers);
        conf.setBrokerClientAuthenticationPlugin(AuthenticationToken.class.getName());
        conf.setBrokerClientAuthenticationParameters("token:" + ADMIN_TOKEN);
        super.internalSetup();
        PulsarAdminBuilder pulsarAdminBuilder = PulsarAdmin.builder().serviceHttpUrl(brokerUrl != null
                ? brokerUrl.toString() : brokerUrlTls.toString())
                .authentication(AuthenticationToken.class.getName(),
                        ADMIN_TOKEN);
        closeAdmin();
        admin = Mockito.spy(pulsarAdminBuilder.build());
        admin.clusters().createCluster(testLocalCluster, new ClusterDataImpl());
        admin.tenants().createTenant(testTenant, new TenantInfoImpl(Set.of("role1", "role2"),
                Set.of(testLocalCluster)
        ));
        admin.namespaces().createNamespace(testTenant + "/" + testNamespace,
                Set.of(testLocalCluster));
        admin.namespaces().grantPermissionOnNamespace(testTenant + "/" + testNamespace, "producer",
                EnumSet.of(AuthAction.produce));
        admin.namespaces().grantPermissionOnNamespace(testTenant + "/" + testNamespace, "consumer",
                EnumSet.of(AuthAction.consume));
    }

    @Override
    @AfterMethod
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void publishTraceFanoutRequiresSuperuserAndPreservesExactRules() throws Exception {
        String topic = "persistent://" + testTenant + "/" + testNamespace + "/" + testTopicName;
        admin.topics().createPartitionedTopic(topic, 2);
        String first = topic + "-partition-0";
        String second = topic + "-partition-1";
        admin.lookups().lookupTopic(first);
        pulsar.getBrokerService().getOrCreateTopic(first).get(10, TimeUnit.SECONDS);
        admin.topics().unload(second);
        var request = new PublishTraceRequest(topic, 0.2, 30, 60);
        try (var tenant = PulsarAdmin.builder().serviceHttpUrl(brokerUrl.toString())
                .authentication(AuthenticationToken.class.getName(), PRODUCE_TOKEN).build()) {
            Assert.expectThrows(Exception.class, () -> tenant.topics().startPublishTraceAsync(request).get());
        }
        var result = admin.topics().startPublishTraceAsync(request).get(10, TimeUnit.SECONDS);
        Assert.assertEquals(result.results().get(0).target(), first);
        Assert.assertEquals(result.results().get(0).status(), "started");
        Assert.assertEquals(result.results().get(1).status(), "failed");
        Assert.assertEquals(result.results().get(1).retryable(), Boolean.TRUE);
        var exact = new PublishTraceRequest(first, 1, 0, 60);
        var started = admin.topics().startPublishTraceAsync(exact).get().results().get(0);
        Assert.assertEquals(started.status(), "started");
        var retained = admin.topics().startPublishTraceAsync(exact).get().results().get(0);
        Assert.assertEquals(retained.expiresAt(), started.expiresAt());
        Assert.assertEquals(admin.topics().startPublishTraceAsync(new PublishTraceRequest(first, 0.2, 30, 60))
                .get().results().get(0).status(), "failed");
        admin.lookups().lookupTopic(second);
        pulsar.getBrokerService().getOrCreateTopic(second).get(10, TimeUnit.SECONDS);
        var retry = admin.topics().startPublishTraceAsync(request).get().results();
        Assert.assertEquals(retry.get(0).status(), "retained");
        Assert.assertEquals(retry.get(0).sampleRate(), Double.valueOf(1));
        Assert.assertEquals(retry.get(1).status(), "started");
    }

    @Test
    public void retryAfterLostFanoutReplyRetainsTheInstalledDeadline() throws Exception {
        String topic = "persistent://" + testTenant + "/" + testNamespace + "/" + testTopicName;
        admin.topics().createPartitionedTopic(topic, 3);
        String first = topic + "-partition-0";
        String second = topic + "-partition-1";
        String third = topic + "-partition-2";
        for (String partition : List.of(first, second, third)) {
            admin.lookups().lookupTopic(partition);
            pulsar.getBrokerService().getOrCreateTopic(partition).get(10, TimeUnit.SECONDS);
        }
        var original = pulsar.getAdminClient();
        var real = (TopicsImpl) original.topics();
        var client = Mockito.spy(real);
        var internal = Mockito.spy(original);
        Mockito.doReturn(client).when(internal).topics();
        Mockito.doReturn(internal).when(pulsar).getAdminClient();
        var request = new PublishTraceRequest(topic, 1, 0, 60);
        var applied = new CompletableFuture<String>();
        Mockito.doAnswer(call -> {
            var sent = real.startLogicalPublishTraceAsync(call.getArgument(0), call.getArgument(1));
            return sent.thenCompose(response -> {
                applied.complete(response.results().get(0).expiresAt());
                return CompletableFuture.failedFuture(new TimeoutException("reply lost after apply"));
            });
        }).doCallRealMethod().when(client).startLogicalPublishTraceAsync(
                Mockito.argThat(r -> r.target().equals(second)), Mockito.anyLong());
        Mockito.doReturn(CompletableFuture.failedFuture(new ConnectException("owner unavailable")))
                .doCallRealMethod().when(client).startLogicalPublishTraceAsync(
                        Mockito.argThat(r -> r.target().equals(third)), Mockito.anyLong());
        try {
            var rows = admin.topics().startPublishTraceAsync(request).get(10, TimeUnit.SECONDS).results();
            Assert.assertEquals(rows.size(), 3);
            Assert.assertEquals(rows.get(0).status(), "started");
            Assert.assertEquals(rows.get(1).status(), "retained");
            Assert.assertEquals(rows.get(2).status(), "started");
            String originalDeadline = applied.get(10, TimeUnit.SECONDS);
            Assert.assertEquals(rows.get(0).expiresAt(), originalDeadline);
            Assert.assertEquals(rows.get(1).expiresAt(), originalDeadline);
            Assert.assertTrue(Instant.parse(rows.get(2).expiresAt()).isAfter(Instant.parse(originalDeadline)));
            Mockito.verify(client, Mockito.times(2)).checkPublishTraceFanoutAsync();
        } finally {
            Mockito.doReturn(original).when(pulsar).getAdminClient();
        }
    }

    @Test
    public void scalableStartEnumeratesOnlyCurrentWriteSegments() throws Exception {
        String topic = "topic://" + testTenant + "/" + testNamespace + "/" + testTopicName;
        admin.scalableTopics().createScalableTopic(topic, 1);
        var segment = admin.scalableTopics().getMetadata(topic).getSegments().values().iterator().next();
        String parent = topic.replace("topic://", "segment://") + "/0000-ffff-" + segment.getSegmentId();
        pulsar.getBrokerService().getOrCreateTopic(parent).get(10, TimeUnit.SECONDS);
        var request = new PublishTraceRequest(topic, 1, 0, 60);
        var before = admin.topics().startPublishTraceAsync(request).get(10, TimeUnit.SECONDS).results();
        Assert.assertEquals(before.size(), 1);
        Assert.assertEquals(before.get(0).target(), parent);
        Assert.assertEquals(before.get(0).status(), "started");
        admin.scalableTopics().splitSegment(topic, segment.getSegmentId());
        var after = admin.topics().startPublishTraceAsync(request).get(10, TimeUnit.SECONDS).results();
        Assert.assertEquals(after.size(), 2);
        Assert.assertTrue(after.stream().noneMatch(r -> r.target().equals(parent) || r.status().equals("retained")));
    }

    @DataProvider(name = "variations")
    public static Object[][] variations() {
        return new Object[][]{
                {CONSUME_TOKEN, 401},
                {PRODUCE_TOKEN, 200}
        };
    }

    @Test(dataProvider = "variations")
    public void testProduceToNonPartitionedTopic(String token, int status) throws Exception {
        innerTestProduce(testTopicName, true, false, token, status);
    }

    @Test(dataProvider = "variations")
    public void testProduceToPartitionedTopic(String token, int status) throws Exception {
        innerTestProduce(testTopicName, true, true, token, status);
    }

    @Test(dataProvider = "variations")
    public void testProduceOnNonPersistentNonPartitionedTopic(String token, int status) throws Exception {
        innerTestProduce(testTopicName, false, false, token, status);
    }

    @Test(dataProvider = "variations")
    public void testProduceOnNonPersistentPartitionedTopic(String token, int status) throws Exception {
        innerTestProduce(testTopicName, false, true, token, status);
    }

    @Test
    public void testDeniedGetOfPartitionedMetadataLogsNoError() throws Exception {
        // A role without any permission is denied the partitioned-metadata lookup with 401. That is the right answer
        // to an unauthorized request, not a broker failure: the endpoint must not report it at ERROR with a stack
        // trace, while still answering the client with the 401.
        String topicName = "deniedMetadataTopic";
        String topic = "persistent://" + testTenant + "/" + testNamespace + "/" + topicName;
        admin.topics().createPartitionedTopic(topic, 3);

        String lowPrivToken = Jwts.builder().setSubject("lowpriv").signWith(SECRET_KEY).compact();

        try (TestLogAppender webResourceLog = TestLogAppender.create(PulsarWebResource.class)) {
            WebTarget target = buildWebClient();
            Response response = target.path("/admin/v2/persistent/" + testTenant + "/" + testNamespace
                            + "/" + topicName + "/partitions")
                    .request(MediaType.APPLICATION_JSON)
                    .header("Authorization", "Bearer " + lowPrivToken)
                    .get();
            Assert.assertEquals(response.getStatus(), Response.Status.UNAUTHORIZED.getStatusCode(),
                    "The role without permission must be denied the lookup of the partitioned topic");

            var denialErrors = webResourceLog.getEvents().stream()
                    .filter(event -> event.getLevel() == Level.ERROR)
                    .filter(event -> event.getMessage().toString()
                            .contains("Failed to get partitioned metadata topic"))
                    .toList();
            Assert.assertEquals(denialErrors.size(), 0,
                    "A 401 denial of the partitioned-metadata request must not be logged at ERROR, but got: "
                            + denialErrors);
        }
    }

    @Test
    public void testDeniedTopicAdminRequestsLogNoError() throws Exception {
        String topicName = "deniedAdminTopic";
        String topic = "persistent://" + testTenant + "/" + testNamespace + "/" + topicName;
        admin.topics().createPartitionedTopic(topic, 3);

        String lowPrivToken = Jwts.builder().setSubject("lowpriv").signWith(SECRET_KEY).compact();
        String base = "/admin/v2/persistent/" + testTenant + "/" + testNamespace + "/" + topicName;
        List<Map.Entry<String, Function<Invocation.Builder, Response>>> requests = new ArrayList<>();
        requests.add(Map.entry(base + "/permissions", Invocation.Builder::get));
        requests.add(Map.entry(base + "/permissions/role1", b -> b.post(Entity.json(List.of("produce")))));
        requests.add(Map.entry(base + "/permissions/role1", Invocation.Builder::delete));
        requests.add(Map.entry(base + "/subscription/sub", Invocation.Builder::delete));
        requests.add(Map.entry(base + "/subscription/sub/resetcursor/1", b -> b.post(Entity.json(""))));
        requests.add(Map.entry(base + "/truncate", Invocation.Builder::delete));
        requests.add(Map.entry(base + "/getMessageIdByIndex", Invocation.Builder::get));
        requests.add(Map.entry(base + "/createMissedPartitions", b -> b.post(Entity.json(""))));
        requests.add(Map.entry(base + "/partitions", b -> b.put(Entity.json(3))));
        requests.add(Map.entry("/admin/v2/non-persistent/" + testTenant + "/" + testNamespace + "/" + topicName
                + "/partitions", b -> b.put(Entity.json(3))));

        try (TestLogAppender webResourceLog = TestLogAppender.create(PulsarWebResource.class)) {
            WebTarget target = buildWebClient();
            requests.forEach(request -> {
                String path = request.getKey();
                var call = request.getValue();
                int status = call.apply(target.path(path).request(MediaType.APPLICATION_JSON)
                        .header("Authorization", "Bearer " + lowPrivToken)).getStatus();
                Assert.assertTrue(status == 401 || status == 403, path + " answered " + status);
            });
            Assert.assertEquals(webResourceLog.getEvents().stream()
                    .filter(event -> event.getLevel() == Level.ERROR).toList(), List.of());
        }
    }

    @Test
    public void testDeniedCreateMissedPartitionsAfterLookupLogsNoError() throws Exception {
        String topicName = "deniedMissedPartitionsTopic";
        String topic = "persistent://" + testTenant + "/" + testNamespace + "/" + topicName;
        admin.topics().createPartitionedTopic(topic, 3);

        // The consumer role passes the lookup check, so the request reaches the callback that checks CREATE_TOPIC.
        try (TestLogAppender webResourceLog = TestLogAppender.create(PulsarWebResource.class)) {
            WebTarget target = buildWebClient();
            int status = target.path("/admin/v2/persistent/" + testTenant + "/" + testNamespace
                            + "/" + topicName + "/createMissedPartitions")
                    .request(MediaType.APPLICATION_JSON)
                    .header("Authorization", "Bearer " + CONSUME_TOKEN)
                    .post(Entity.json(""))
                    .getStatus();
            Assert.assertEquals(status, 403);
            Assert.assertEquals(webResourceLog.getEvents().stream()
                    .filter(event -> event.getLevel() == Level.ERROR).toList(), List.of());
        }
    }

    @Test
    public void testInvalidNonPersistentPartitionedTopicNameLogsNoError() throws Exception {
        // The 412 answer for an invalid partitioned topic name is a client error, not a broker failure.
        try (TestLogAppender webResourceLog = TestLogAppender.create(PulsarWebResource.class)) {
            WebTarget target = buildWebClient();
            int status = target.path("/admin/v2/non-persistent/" + testTenant + "/" + testNamespace
                            + "/invalidName-partition-1/partitions")
                    .request(MediaType.APPLICATION_JSON)
                    .header("Authorization", "Bearer " + ADMIN_TOKEN)
                    .put(Entity.json(3))
                    .getStatus();
            Assert.assertEquals(status, 412);
            Assert.assertEquals(webResourceLog.getEvents().stream()
                    .filter(event -> event.getLevel() == Level.ERROR).toList(), List.of());
        }
    }

    private void innerTestProduce(String createTopicName, boolean isPersistent, boolean isPartition,
                                  String token, int status) throws Exception {
        String topicPrefix = null;
        if (isPersistent) {
            topicPrefix = "persistent";
        } else {
            topicPrefix = "non-persistent";
        }
        if (isPartition) {
            admin.topics().createPartitionedTopic(topicPrefix + "://" + testTenant + "/"
                    + testNamespace + "/" + createTopicName, 5);
        } else {
            admin.topics().createNonPartitionedTopic(topicPrefix + "://" + testTenant + "/"
                    + testNamespace + "/" + createTopicName);
        }
        Schema<String> schema = StringSchema.utf8();
        ProducerMessages producerMessages = new ProducerMessages();
        producerMessages.setKeySchema(ObjectMapperFactory.getMapper().getObjectMapper().
                writeValueAsString(schema.getSchemaInfo()));
        producerMessages.setValueSchema(ObjectMapperFactory.getMapper().getObjectMapper().
                writeValueAsString(schema.getSchemaInfo()));
        String message = "["
                + "{\"key\":\"my-key\",\"payload\":\"RestProducer:1\",\"eventTime\":1603045262772,\"sequenceId\":1},"
                + "{\"key\":\"my-key\",\"payload\":\"RestProducer:2\",\"eventTime\":1603045262772,\"sequenceId\":2}]";
        producerMessages.setMessages(createMessages(message));

        WebTarget root = buildWebClient();
        String requestPath = null;
        if (isPartition) {
            requestPath = "/topics/" + topicPrefix + "/" + testTenant + "/" + testNamespace + "/"
                    + createTopicName + "/partitions/2";
        } else {
            requestPath = "/topics/" + topicPrefix + "/" + testTenant + "/" + testNamespace + "/" + createTopicName;
        }

        Response response = root.path(requestPath)
                .request(MediaType.APPLICATION_JSON)
                .header("Authorization", "Bearer " + token)
                .post(Entity.json(producerMessages));
        Assert.assertEquals(response.getStatus(), status);
    }

    private static List<ProducerMessage> createMessages(String message) throws JsonProcessingException {
        return ObjectMapperFactory.getMapper().reader()
                .forType(new TypeReference<List<ProducerMessage>>() {
                }).readValue(message);
    }

    WebTarget buildWebClient() throws Exception {
        ClientConfig httpConfig = new ClientConfig();
        httpConfig.property(ClientProperties.FOLLOW_REDIRECTS, true);
        httpConfig.property(ClientProperties.ASYNC_THREADPOOL_SIZE, 8);
        httpConfig.register(MultiPartFeature.class);

        jakarta.ws.rs.client.ClientBuilder clientBuilder = ClientBuilder.newBuilder().withConfig(httpConfig);
        Client client = clientBuilder.build();
        return client.target(brokerUrl.toString());
    }

}
