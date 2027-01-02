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

import static org.apache.bookkeeper.mledger.ManagedLedgerConfig.PROPERTY_SOURCE_TOPIC_KEY;
import static org.apache.pulsar.broker.web.AuthenticationFilter.PULSAR_AUTH_METHOD_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import io.jsonwebtoken.Jwts;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import lombok.SneakyThrows;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.authentication.AuthenticationDataSource;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.plugin.EntryFilterDefinition;
import org.apache.pulsar.broker.service.plugin.EntryFilterProvider;
import org.apache.pulsar.broker.service.plugin.EntryFilterTest;
import org.apache.pulsar.broker.testcontext.MockEntryFilterProvider;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AutoSubscriptionCreationOverride;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.DelayedDeliveryPolicies;
import org.apache.pulsar.common.policies.data.DispatchRate;
import org.apache.pulsar.common.policies.data.EntryFilters;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.OffloadPolicies;
import org.apache.pulsar.common.policies.data.PersistencePolicies;
import org.apache.pulsar.common.policies.data.PolicyName;
import org.apache.pulsar.common.policies.data.PolicyOperation;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.PublishTraceRequest;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.TenantInfo;
import org.apache.pulsar.common.policies.data.TopicOperation;
import org.awaitility.Awaitility;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class TopicAuthZTest extends AuthZTest {

    @SneakyThrows
    @BeforeClass(alwaysRun = true)
    public void setup() {
        getServiceConfiguration().setEnableShadowTopics(true);
        configureTokenAuthentication();
        configureDefaultAuthorization();
        start();
        this.superUserAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(SUPER_USER_TOKEN))
                .build();
        final TenantInfo tenantInfo = superUserAdmin.tenants().getTenantInfo("public");
        tenantInfo.getAdminRoles().add(TENANT_ADMIN_SUBJECT);
        superUserAdmin.tenants().updateTenant("public", tenantInfo);
        this.tenantManagerAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(TENANT_ADMIN_TOKEN))
                .build();

    }

    @SneakyThrows
    @AfterClass(alwaysRun = true)
    public void cleanup() {
        close();
    }

    private AtomicBoolean setAuthorizationPolicyOperationChecker(String role, Object policyName, Object operation) {
        AtomicBoolean execFlag = new AtomicBoolean(false);
        if (operation instanceof PolicyOperation) {

            doReturn(true)
            .when(authorizationService).isValidOriginalPrincipal(Mockito.any(), Mockito.any(), Mockito.any());

            Mockito.doAnswer(invocationOnMock -> {
                String role1 = invocationOnMock.getArgument(4);
                if (role.equals(role1)) {
                    PolicyName policyName1 = invocationOnMock.getArgument(1);
                    PolicyOperation operation1 = invocationOnMock.getArgument(2);
                    Assert.assertEquals(operation1, operation);
                    Assert.assertEquals(policyName1, policyName);
                }
                execFlag.set(true);
                return invocationOnMock.callRealMethod();
            }).when(authorizationService).allowTopicPolicyOperationAsync(Mockito.any(), Mockito.any(), Mockito.any(),
                    Mockito.any(), Mockito.any(), Mockito.any());
        } else {
            throw new IllegalArgumentException("");
        }
        return execFlag;
    }

    @DataProvider(name = "partitioned")
    public static Object[][] partitioned() {
        return new Object[][] {
                {true},
                {false}
        };
    }


    @SneakyThrows
    @Test
    public void testUnloadAndCompactAndTrim() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject = UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        superUserAdmin.topics().createPartitionedTopic(topic, 2);

        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        // test superuser
        superUserAdmin.topics().unload(topic);
        superUserAdmin.topics().triggerCompaction(topic);
        superUserAdmin.topics().trimTopic(TopicName.get(topic).getPartition(0).getLocalName());
        superUserAdmin.topicPolicies().getSchemaCompatibilityStrategy(topic, false);

        // test tenant manager
        tenantManagerAdmin.topics().unload(topic);
        tenantManagerAdmin.topics().triggerCompaction(topic);
        tenantManagerAdmin.topics().trimTopic(TopicName.get(topic).getPartition(0).getLocalName());
        tenantManagerAdmin.topicPolicies().getSchemaCompatibilityStrategy(topic, false);

        // test nobody
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().unload(topic));

        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().triggerCompaction(topic));

        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().trimTopic(TopicName.get(topic).getPartition(0).getLocalName()));

        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getSchemaCompatibilityStrategy(topic, false));

        // Test only super/admin can do the operation, other auth are not permitted.
        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));

            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().unload(topic));

            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().triggerCompaction(topic));

            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().trimTopic(topic));

            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topicPolicies().getSchemaCompatibilityStrategy(topic, false));

            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        superUserAdmin.topics().deletePartitionedTopic(topic, true);
    }

    @Test
    @SneakyThrows
    public void testGetManagedLedgerInfo() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        superUserAdmin.topics().createPartitionedTopic(topic, 2);

        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        // test superuser
        superUserAdmin.topics().getInternalInfo(topic);

        // test tenant manager
        tenantManagerAdmin.topics().getInternalInfo(topic);

        // test nobody
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getInternalInfo(topic));

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.GET_STATS);

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (action == AuthAction.produce || action == AuthAction.consume) {
                subAdmin.topics().getInternalInfo(topic);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().getInternalInfo(topic));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }

        Assert.assertTrue(execFlag.get());

        superUserAdmin.topics().deletePartitionedTopic(topic, true);
    }

    @Test
    @SneakyThrows
    public void testGetPartitionedStatsAndInternalStats() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        superUserAdmin.topics().createPartitionedTopic(topic, 2);

        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        // test superuser
        superUserAdmin.topics().getPartitionedStats(topic, false);
        superUserAdmin.topics().getPartitionedInternalStats(topic);

        // test tenant manager
        tenantManagerAdmin.topics().getPartitionedStats(topic, false);
        tenantManagerAdmin.topics().getPartitionedInternalStats(topic);

        // test nobody
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getPartitionedStats(topic, false));

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.GET_STATS);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getPartitionedInternalStats(topic));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (action == AuthAction.produce || action == AuthAction.consume) {
                subAdmin.topics().getPartitionedStats(topic, false);
                subAdmin.topics().getPartitionedInternalStats(topic);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().getPartitionedStats(topic, false));

                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().getPartitionedInternalStats(topic));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        superUserAdmin.topics().deletePartitionedTopic(topic, true);
    }

    @Test
    @SneakyThrows
    public void testGetPartitionedStatsWithTopicPermissionWhenAllPartitionsAreMissing() {
        final String topic = "persistent://public/default/" + UUID.randomUUID();
        final String subject = UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        superUserAdmin.topics().createPartitionedTopic(topic, 2);
        superUserAdmin.topics().grantPermission(topic, subject, Set.of(AuthAction.consume));
        // the cleanup of inactive topics also deletes the partitions and keeps the partitioned topic
        superUserAdmin.topics().delete(TopicName.get(topic).getPartition(0).toString());
        superUserAdmin.topics().delete(TopicName.get(topic).getPartition(1).toString());

        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        // the role must not need GET_TOPICS on the namespace to learn that the partitions are missing
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getList("public/default"));
        assertThat(subAdmin.topics().getPartitionedStats(topic, false).getPartitions())
                .as("partitions without perPartition").isEmpty();
        assertThat(subAdmin.topics().getPartitionedStats(topic, true).getPartitions())
                .as("placeholder for the missing partitions").containsOnlyKeys(topic);

        superUserAdmin.topics().deletePartitionedTopic(topic, true);
    }

    @Test
    @SneakyThrows
    public void testGetNonPersistentPartitionedStats() {
        final String random = UUID.randomUUID().toString();
        final String topic = "non-persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        superUserAdmin.topics().createPartitionedTopic(topic, 2);

        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        // test superuser
        superUserAdmin.topics().getPartitionedStats(topic, false);

        // test tenant manager
        tenantManagerAdmin.topics().getPartitionedStats(topic, false);

        // test nobody
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getPartitionedStats(topic, false));

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (action == AuthAction.produce || action == AuthAction.consume) {
                subAdmin.topics().getPartitionedStats(topic, false);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().getPartitionedStats(topic, false));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }

        // GET_STATS is checked on the partitioned topic itself, not only LOOKUP
        superUserAdmin.topics().grantPermission(topic, subject, Set.of(AuthAction.consume));
        denyTopicOperation(topic, subject, TopicOperation.GET_STATS);
        try {
            subAdmin.lookups().lookupPartitionedTopic(topic);
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().getPartitionedStats(topic, false));
            superUserAdmin.topics().getPartitionedStats(topic, false);
            tenantManagerAdmin.topics().getPartitionedStats(topic, false);
        } finally {
            clearTopicOperationDenial();
        }
        superUserAdmin.topics().deletePartitionedTopic(topic, true);
    }

    @Test
    @SneakyThrows
    public void testCreateSubscriptionAndUpdateSubscriptionPropertiesAndAnalyzeSubscriptionBacklog() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        superUserAdmin.topics().createPartitionedTopic(topic, 2);
        AtomicInteger suffix = new AtomicInteger(1);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        superUserAdmin.topics().createSubscription(topic, "test-sub" + suffix.incrementAndGet(), MessageId.earliest);

        // test tenant manager
        tenantManagerAdmin.topics().createSubscription(topic, "test-sub" + suffix.incrementAndGet(),
                MessageId.earliest);

        // test nobody
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().createSubscription(topic, "test-sub"
                        + suffix.incrementAndGet(), MessageId.earliest));

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (action == AuthAction.consume) {
                subAdmin.topics().createSubscription(topic, "test-sub" + suffix.incrementAndGet(),
                        MessageId.earliest);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().createSubscription(topic, "test-sub"
                                + suffix.incrementAndGet(), MessageId.earliest));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        // test UpdateSubscriptionProperties
        Map<String, String> properties = new HashMap<>();
        superUserAdmin.topics().createSubscription(topic, "test-sub", MessageId.earliest);
        // test superuser
        superUserAdmin.topics().updateSubscriptionProperties(topic, "test-sub" , properties);
        superUserAdmin.topics().getSubscriptionProperties(topic, "test-sub");
        superUserAdmin.topics().analyzeSubscriptionBacklog(TopicName.get(topic).getPartition(0)
                .getLocalName(), "test-sub", Optional.empty());

        // test tenant manager
        tenantManagerAdmin.topics().updateSubscriptionProperties(topic, "test-sub" , properties);
        tenantManagerAdmin.topics().getSubscriptionProperties(topic, "test-sub");
        tenantManagerAdmin.topics().analyzeSubscriptionBacklog(TopicName.get(topic).getPartition(0)
                .getLocalName(), "test-sub", Optional.empty());

        // test nobody
        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.CONSUME);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().updateSubscriptionProperties(topic, "test-sub", properties));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.CONSUME);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getSubscriptionProperties(topic, "test-sub"));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.CONSUME);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().analyzeSubscriptionBacklog(TopicName.get(topic)
                        .getPartition(0).getLocalName(), "test-sub", Optional.empty()));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (action == AuthAction.consume) {
                subAdmin.topics().updateSubscriptionProperties(topic, "test-sub", properties);
                subAdmin.topics().getSubscriptionProperties(topic, "test-sub");
                subAdmin.topics().analyzeSubscriptionBacklog(TopicName.get(topic).getPartition(0)
                        .getLocalName(), "test-sub", Optional.empty());
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().updateSubscriptionProperties(topic, "test-sub", properties));

                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().getSubscriptionProperties(topic, "test-sub"));

                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().analyzeSubscriptionBacklog(TopicName.get(topic).getPartition(0)
                                .getLocalName(), "test-sub", Optional.empty()));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        superUserAdmin.topics().deletePartitionedTopic(topic, true);
    }

    @Test
    @SneakyThrows
    public void testCreateMissingPartition() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        superUserAdmin.topics().createPartitionedTopic(topic, 2);
        AtomicInteger suffix = new AtomicInteger(1);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        superUserAdmin.topics().createMissedPartitions(topic);

        // test tenant manager

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, NamespaceOperation.CREATE_TOPIC);
        tenantManagerAdmin.topics().createMissedPartitions(topic);
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.LOOKUP);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().createMissedPartitions(topic));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().createMissedPartitions(topic));
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        superUserAdmin.topics().deletePartitionedTopic(topic, true);
    }

    @Test(dataProvider = "partitioned")
    @SneakyThrows
    public void testPartitionedTopicMetadata(boolean partitioned) {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, partitioned);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        superUserAdmin.topics().getPartitionedTopicMetadata(topic);

        // test tenant manager
        tenantManagerAdmin.topics().getPartitionedTopicMetadata(topic);

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.LOOKUP);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getPartitionedTopicMetadata(topic));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.produce == action || AuthAction.consume == action) {
                subAdmin.topics().getPartitionedTopicMetadata(topic);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().getPartitionedTopicMetadata(topic));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, partitioned);
    }

    @Test(dataProvider = "partitioned")
    @SneakyThrows
    public void testGetProperties(boolean partitioned) {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, partitioned);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        Map<String, String> properties = new HashMap<>();
        properties.put("key1", "value1");
        superUserAdmin.topics().getProperties(topic);

        // test tenant manager
        tenantManagerAdmin.topics().getProperties(topic);

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.GET_METADATA);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getProperties(topic));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.produce == action || AuthAction.consume == action) {
                subAdmin.topics().getProperties(topic);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().getProperties(topic));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, partitioned);
    }

    @Test(dataProvider = "partitioned")
    @SneakyThrows
    public void testUpdateProperties(boolean partitioned) {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, partitioned);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        Map<String, String> properties = new HashMap<>();
        properties.put("key1", "value1");
        superUserAdmin.topics().updateProperties(topic, properties);

        // test tenant manager
        tenantManagerAdmin.topics().updateProperties(topic, properties);

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.UPDATE_METADATA);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().updateProperties(topic, properties));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().updateProperties(topic, properties));
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, partitioned);
    }

    @Test(dataProvider = "partitioned")
    @SneakyThrows
    public void testRemoveProperties(boolean partitioned) {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, partitioned);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        superUserAdmin.topics().removeProperties(topic, "key1");

        // test tenant manager
        tenantManagerAdmin.topics().removeProperties(topic, "key1");

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.DELETE_METADATA);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().removeProperties(topic, "key1"));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().removeProperties(topic, "key1"));
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, partitioned);
    }

    @Test
    @SneakyThrows
    public void testDeletePartitionedTopic() {
        final String random = UUID.randomUUID().toString();
        String ns = "public/default/";
        final String topic = "persistent://" + ns + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        createTopic(topic , true);
        superUserAdmin.topics().deletePartitionedTopic(topic);

        // test tenant manager
        createTopic(topic, true);
        tenantManagerAdmin.topics().deletePartitionedTopic(topic);

        createTopic(topic, true);

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, NamespaceOperation.DELETE_TOPIC);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().deletePartitionedTopic(topic));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.namespaces().grantPermissionOnNamespace(ns, subject, Set.of(action));
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().deletePartitionedTopic(topic));
            superUserAdmin.namespaces().revokePermissionsOnNamespace(ns, subject);
        }
    }

    @Test(dataProvider = "partitioned")
    @SneakyThrows
    public void testGetSubscription(boolean partitioned) {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, partitioned);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        superUserAdmin.topics().getSubscriptions(topic);

        // test tenant manager
        tenantManagerAdmin.topics().getSubscriptions(topic);

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.GET_SUBSCRIPTIONS);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getSubscriptions(topic));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().getSubscriptions(topic);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().getSubscriptions(topic));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, partitioned);
    }

    @Test(dataProvider = "partitioned")
    @SneakyThrows
    public void testGetInternalStats(boolean partitioned) {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, partitioned);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        if (partitioned) {
            superUserAdmin.topics().getPartitionedInternalStats(topic);
        } else {
            superUserAdmin.topics().getInternalStats(topic);
        }

        // test tenant manager
        if (partitioned) {
            tenantManagerAdmin.topics().getPartitionedInternalStats(topic);
        } else {
            tenantManagerAdmin.topics().getInternalStats(topic);

        }

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.GET_STATS);
        if (partitioned) {
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().getPartitionedInternalStats(topic));
        } else {
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().getInternalStats(topic));
        }
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.produce == action || AuthAction.consume == action) {
                if (partitioned) {
                    subAdmin.topics().getPartitionedInternalStats(topic);
                } else {
                    subAdmin.topics().getInternalStats(topic);
                }
            } else {
                if (partitioned) {
                    Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                            () -> subAdmin.topics().getPartitionedInternalStats(topic));

                } else {
                    Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                            () -> subAdmin.topics().getInternalStats(topic));
                }
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, partitioned);
    }

    @Test
    public void testSubscriptionCursorInternalStatsAuthorization() throws Exception {
        TopicName topic = TopicName.get("persistent://public/default/" + UUID.randomUUID());
        TopicName firstPartition = topic.getPartition(0);
        TopicName secondPartition = topic.getPartition(1);
        String subscription = "cursor-stats-subscription";
        String subject = UUID.randomUUID().toString();
        String token = Jwts.builder().claim("sub", subject).signWith(SECRET_KEY).compact();
        Map<String, String> topicProperties = Map.of("owner", "analytics");
        superUserAdmin.topics().createPartitionedTopic(topic.toString(), 2, topicProperties);

        try (PulsarAdmin requester = PulsarAdmin.builder().serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token)).build()) {
            superUserAdmin.topics().createSubscription(topic.toString(), subscription, MessageId.earliest);

            record AuthorizationCheck(TopicName topic, String role, String subscription) { }
            var checks = new ConcurrentLinkedQueue<AuthorizationCheck>();
            var deniedPartitions = new AtomicReference<Set<TopicName>>(Set.of());
            var authorizationUnavailable = new AtomicBoolean();
            doAnswer(invocation -> {
                TopicName requestedTopic = invocation.getArgument(0);
                String role = invocation.getArgument(2);
                AuthenticationDataSource authData = invocation.getArgument(3);
                checks.add(new AuthorizationCheck(requestedTopic, role,
                        authData == null ? null : authData.getSubscription()));
                if (authorizationUnavailable.get() && subject.equals(role)) {
                    throw new IllegalArgumentException("Authorization provider configuration is unavailable");
                }
                if (BROKER_INTERNAL_CLIENT_SUBJECT.equals(role) && deniedPartitions.get().contains(requestedTopic)) {
                    return CompletableFuture.completedFuture(false);
                }
                return invocation.callRealMethod();
            }).when(authorizationService).allowTopicOperationAsync(
                    argThat(name -> name != null && name.getPartitionedTopicName().equals(topic.toString())),
                    eq(TopicOperation.GET_STATS), anyString(), nullable(AuthenticationDataSource.class));

            assertThatThrownBy(() -> requester.topics().getSubscriptionCursorInternalStats(
                    firstPartition.toString(), subscription))
                    .isInstanceOfSatisfying(PulsarAdminException.NotAuthorizedException.class,
                            error -> assertThat(error.getStatusCode()).isEqualTo(401));
            assertThatThrownBy(() -> requester.topics().getPartitionedSubscriptionCursorInternalStats(
                    topic.toString(), subscription))
                    .isInstanceOfSatisfying(PulsarAdminException.NotAuthorizedException.class,
                            error -> assertThat(error.getStatusCode()).isEqualTo(401));
            assertThat(checks).containsExactly(
                    new AuthorizationCheck(firstPartition, subject, subscription),
                    new AuthorizationCheck(topic, subject, subscription));

            checks.clear();
            superUserAdmin.topics().grantPermission(topic.toString(), subject, Set.of(AuthAction.produce));
            doReturn(CompletableFuture.completedFuture(false)).when(authorizationService).allowTopicOperationAsync(
                    eq(topic), argThat(op -> op == TopicOperation.GET_METADATA || op == TopicOperation.LOOKUP),
                    eq(subject), nullable(AuthenticationDataSource.class));
            assertThat(superUserAdmin.topics().getProperties(topic.toString())).containsAllEntriesOf(topicProperties);
            assertThatThrownBy(() -> requester.topics().getProperties(topic.toString()))
                    .isInstanceOf(PulsarAdminException.NotAuthorizedException.class);
            assertThat(requester.topics().getSubscriptionCursorInternalStats(firstPartition.toString(), subscription))
                    .isNotNull();
            assertThat(checks).containsExactly(new AuthorizationCheck(firstPartition, subject, subscription));

            checks.clear();
            var stats = requester.topics().getPartitionedSubscriptionCursorInternalStats(
                    topic.toString(), subscription);
            assertThat(stats.complete).isTrue();
            assertThat(stats.metadata.partitions).isEqualTo(2);
            assertThat(stats.metadata.properties).isNull();
            assertThat(checks).containsExactlyInAnyOrder(
                    new AuthorizationCheck(topic, subject, subscription),
                    new AuthorizationCheck(firstPartition, BROKER_INTERNAL_CLIENT_SUBJECT, subscription),
                    new AuthorizationCheck(secondPartition, BROKER_INTERNAL_CLIENT_SUBJECT, subscription));

            deniedPartitions.set(Set.of(secondPartition));
            var partial = requester.topics().getPartitionedSubscriptionCursorInternalStats(
                    topic.toString(), subscription);
            assertThat(partial.complete).isFalse();
            assertThat(partial.partitions).containsOnlyKeys(firstPartition.toString());
            assertThat(partial.errors).containsOnlyKeys(secondPartition.toString());
            var error = partial.errors.get(secondPartition.toString());
            assertThat(error.statusCode).isEqualTo(401);
            assertThat(error.errorCode).isEqualTo("AUTHORIZATION_FAILED");

            deniedPartitions.set(Set.of(firstPartition, secondPartition));
            assertThatThrownBy(() -> requester.topics().getPartitionedSubscriptionCursorInternalStats(
                    topic.toString(), subscription))
                    .isInstanceOfSatisfying(PulsarAdminException.class,
                            failure -> assertThat(failure.getStatusCode()).isEqualTo(503));

            authorizationUnavailable.set(true);
            assertThatThrownBy(() -> requester.topics().getSubscriptionCursorInternalStats(
                    firstPartition.toString(), subscription))
                    .isInstanceOfSatisfying(PulsarAdminException.class,
                            failure -> assertThat(failure.getStatusCode()).isEqualTo(503));
            assertThatThrownBy(() -> requester.topics().getPartitionedSubscriptionCursorInternalStats(
                    topic.toString(), subscription))
                    .isInstanceOfSatisfying(PulsarAdminException.class,
                            failure -> assertThat(failure.getStatusCode()).isEqualTo(503));
        } finally {
            superUserAdmin.topics().deletePartitionedTopic(topic.toString(), true);
        }
    }

    @Test
    public void testSubscriptionCursorInternalStatsRequiresAuthentication() throws Exception {
        String subscriptionPath = getPulsarService().getWebServiceAddress()
                + "/admin/v2/persistent/public/default/topic/subscription/encoded%2Fsubscription/";
        HttpRequest missingCredentials = HttpRequest.newBuilder(
                URI.create(subscriptionPath + "internalStats?includeIndividualDeletedMessages=true")).GET().build();
        HttpRequest invalidCredentials = HttpRequest.newBuilder(
                URI.create(subscriptionPath + "partitioned-internalStats"))
                .header(PULSAR_AUTH_METHOD_NAME, "token")
                .header("Authorization", "Bearer invalid-token")
                .GET().build();
        try (HttpClient client = HttpClient.newHttpClient()) {
            for (HttpRequest request : List.of(missingCredentials, invalidCredentials)) {
                assertThat(client.send(request, HttpResponse.BodyHandlers.discarding()).statusCode()).isEqualTo(401);
            }
        }
    }

    @Test(dataProvider = "partitioned")
    @SneakyThrows
    public void testDeleteSubscription(boolean partitioned) {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, partitioned);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        String subName = "test-sub";
        superUserAdmin.topics().createSubscription(topic, subName, MessageId.latest);
        superUserAdmin.topics().deleteSubscription(topic, subName);

        // test tenant manager
        superUserAdmin.topics().createSubscription(topic, subName, MessageId.latest);
        tenantManagerAdmin.topics().deleteSubscription(topic, subName);

        superUserAdmin.topics().createSubscription(topic, subName, MessageId.latest);
        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.UNSUBSCRIBE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().deleteSubscription(topic, subName));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().deleteSubscription(topic, "test-sub");
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().deleteSubscription(topic, "test-sub"));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, partitioned);
    }

    @Test(dataProvider = "partitioned")
    @SneakyThrows
    public void testSkipAllMessage(boolean partitioned) {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, partitioned);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        String subName = "test-sub";
        superUserAdmin.topics().createSubscription(topic, subName, MessageId.latest);
        superUserAdmin.topics().skipAllMessages(topic, subName);

        // test tenant manager
        tenantManagerAdmin.topics().skipAllMessages(topic, subName);
        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.SKIP);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().skipAllMessages(topic, subName));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().skipAllMessages(topic, subName);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().skipAllMessages(topic, subName));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, partitioned);
    }

    @Test
    @SneakyThrows
    public void testSkipMessage() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        String subName = "test-sub";
        superUserAdmin.topics().createSubscription(topic, subName, MessageId.latest);
        superUserAdmin.topics().skipMessages(topic, subName, 1);

        // test tenant manager
        tenantManagerAdmin.topics().skipMessages(topic, subName, 1);
        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.SKIP);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().skipMessages(topic, subName, 1));
        Assert.assertTrue(execFlag.get());
        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().skipMessages(topic, subName, 1);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().skipMessages(topic, subName, 1));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, false);
    }

    @Test(dataProvider = "partitioned")
    @SneakyThrows
    public void testExpireMessagesForAllSubscriptions(boolean partitioned) {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, partitioned);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        superUserAdmin.topics().expireMessagesForAllSubscriptions(topic, 1);

        // test tenant manager
        tenantManagerAdmin.topics().expireMessagesForAllSubscriptions(topic, 1);
        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.EXPIRE_MESSAGES);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().expireMessagesForAllSubscriptions(topic, 1));
        Assert.assertTrue(execFlag.get());
        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().expireMessagesForAllSubscriptions(topic, 1);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().expireMessagesForAllSubscriptions(topic, 1));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, partitioned);
    }

    @Test(dataProvider = "partitioned")
    @SneakyThrows
    public void testResetCursor(boolean partitioned) {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, partitioned);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        String subName = "test-sub";
        superUserAdmin.topics().createSubscription(topic, subName, MessageId.latest);
        superUserAdmin.topics().resetCursor(topic, subName, System.currentTimeMillis());

        // test tenant manager
        tenantManagerAdmin.topics().resetCursor(topic, subName, System.currentTimeMillis());
        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.RESET_CURSOR);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().resetCursor(topic, subName, System.currentTimeMillis()));
        Assert.assertTrue(execFlag.get());
        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().resetCursor(topic, subName, System.currentTimeMillis());
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().resetCursor(topic, subName, System.currentTimeMillis()));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, partitioned);
    }

    @Test
    @SneakyThrows
    public void testResetCursorOnPosition() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        String subName = "test-sub";
        superUserAdmin.topics().createSubscription(topic, subName, MessageId.latest);
        superUserAdmin.topics().resetCursor(topic, subName, MessageId.latest);

        // test tenant manager
        tenantManagerAdmin.topics().resetCursor(topic, subName, MessageId.latest);
        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.RESET_CURSOR);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().resetCursor(topic, subName, MessageId.latest));
        Assert.assertTrue(execFlag.get());
        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().resetCursor(topic, subName, MessageId.latest);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().resetCursor(topic, subName, MessageId.latest));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testGetMessageById() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        @Cleanup
        final PulsarClient pulsarClient = PulsarClient.builder()
                .serviceUrl(getPulsarService().getBrokerServiceUrl())
                .authentication(new AuthenticationToken(TENANT_ADMIN_TOKEN))
                .build();
        @Cleanup
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        final MessageIdImpl messageId = (MessageIdImpl) producer.send("test");
        superUserAdmin.topics().getMessagesById(topic, messageId.getLedgerId(), messageId.getEntryId());

        // test tenant manager
        tenantManagerAdmin.topics().getMessagesById(topic, messageId.getLedgerId(), messageId.getEntryId());

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.PEEK_MESSAGES);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getMessagesById(topic, messageId.getLedgerId(), messageId.getEntryId()));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().getMessagesById(topic, messageId.getLedgerId(), messageId.getEntryId());
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().getMessagesById(topic, messageId.getLedgerId(),
                                messageId.getEntryId()));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testPeekNthMessage() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        @Cleanup
        final PulsarClient pulsarClient = PulsarClient.builder()
                .serviceUrl(getPulsarService().getBrokerServiceUrl())
                .authentication(new AuthenticationToken(TENANT_ADMIN_TOKEN))
                .build();
        String subName = "test-sub";
        @Cleanup
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        producer.send("test");
        superUserAdmin.topics().peekMessages(topic, subName, 1);

        // test tenant manager
        tenantManagerAdmin.topics().peekMessages(topic, subName, 1);
        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.PEEK_MESSAGES);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().peekMessages(topic, subName, 1));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().peekMessages(topic, subName, 1);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().peekMessages(topic, subName, 1));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testExamineMessage() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        @Cleanup
        final PulsarClient pulsarClient = PulsarClient.builder()
                .serviceUrl(getPulsarService().getBrokerServiceUrl())
                .authentication(new AuthenticationToken(TENANT_ADMIN_TOKEN))
                .build();
        @Cleanup
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        producer.send("test");
        superUserAdmin.topics().examineMessage(topic, "latest", 1);

        // test tenant manager
        tenantManagerAdmin.topics().examineMessage(topic, "latest", 1);

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.PEEK_MESSAGES);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().examineMessage(topic, "latest", 1));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().examineMessage(topic, "latest", 1);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().examineMessage(topic, "latest", 1));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testExpireMessage() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        @Cleanup
        final PulsarClient pulsarClient = PulsarClient.builder()
                .serviceUrl(getPulsarService().getBrokerServiceUrl())
                .authentication(new AuthenticationToken(TENANT_ADMIN_TOKEN))
                .build();
        String subName = "test-sub";
        superUserAdmin.topics().createSubscription(topic, subName, MessageId.latest);
        @Cleanup
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        producer.send("test1");
        producer.send("test2");
        producer.send("test3");
        producer.send("test4");
        superUserAdmin.topics().expireMessages(topic, subName, 1);

        // test tenant manager
        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.EXPIRE_MESSAGES);
        tenantManagerAdmin.topics().expireMessages(topic, subName, 1);
        Assert.assertTrue(execFlag.get());

        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().expireMessages(topic, subName, 1));

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().expireMessages(topic, subName, 1);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().expireMessages(topic, subName, 1));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testExpireMessageByPosition() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        @Cleanup
        final PulsarClient pulsarClient = PulsarClient.builder()
                .serviceUrl(getPulsarService().getBrokerServiceUrl())
                .authentication(new AuthenticationToken(TENANT_ADMIN_TOKEN))
                .build();
        String subName = "test-sub";
        superUserAdmin.topics().createSubscription(topic, subName, MessageId.latest);
        @Cleanup
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        producer.send("test1");
        producer.send("test2");
        producer.send("test3");
        producer.send("test4");
        superUserAdmin.topics().expireMessages(topic, subName, MessageId.earliest, false);

        // test tenant manager
        tenantManagerAdmin.topics().expireMessages(topic, subName, MessageId.earliest, false);

        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject, TopicOperation.EXPIRE_MESSAGES);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().expireMessages(topic, subName, MessageId.earliest, false));
        Assert.assertTrue(execFlag.get());

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            if (AuthAction.consume == action) {
                subAdmin.topics().expireMessages(topic, subName, MessageId.earliest, false);
            } else {
                Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                        () -> subAdmin.topics().expireMessages(topic, subName, MessageId.earliest, false));
            }
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, false);
    }




    @Test
    @SneakyThrows
    public void testSchemaCompatibility() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject = UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        superUserAdmin.topicPolicies().getSchemaCompatibilityStrategy(topic, true);

        // test tenant manager
        tenantManagerAdmin.topicPolicies().getSchemaCompatibilityStrategy(topic, true);

        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getSchemaCompatibilityStrategy(topic, false));

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topicPolicies().getSchemaCompatibilityStrategy(topic, false));
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, false);
    }



    @DataProvider(name = "entryFilterTopicDomains")
    public static Object[][] entryFilterTopicDomains() {
        return new Object[][] {{"persistent"}, {"non-persistent"}};
    }

    @Test(dataProvider = "entryFilterTopicDomains")
    @SneakyThrows
    public void testGetEntryFilter(String domain) {
        final String random = UUID.randomUUID().toString();
        final String topic = domain + "://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        superUserAdmin.topicPolicies().getEntryFiltersPerTopic(topic, true);

        // test tenant manager
        tenantManagerAdmin.topicPolicies().getEntryFiltersPerTopic(topic, true);

        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.ENTRY_FILTERS, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getEntryFiltersPerTopic(topic, false));
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getEntryFiltersPerTopic(topic, true));

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topicPolicies().getEntryFiltersPerTopic(topic, false));
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        Assert.assertTrue(execFlag.get());
        deleteTopic(topic, false);
    }

    @Test(dataProvider = "entryFilterTopicDomains")
    @SneakyThrows
    public void testSetEntryFilter(String domain) {
        final String random = UUID.randomUUID().toString();
        final String topic = domain + "://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        final EntryFilterProvider oldEntryFilterProvider = getPulsarService()
                .getBrokerService().getEntryFilterProvider();
        @Cleanup
        final MockEntryFilterProvider testEntryFilterProvider =
                new MockEntryFilterProvider(getServiceConfiguration());

        testEntryFilterProvider
                .setMockEntryFilters(new EntryFilterDefinition(
                        "test",
                        null,
                        EntryFilterTest.class.getName()
                ));
        FieldUtils.writeField(getPulsarService().getBrokerService(),
                "entryFilterProvider", testEntryFilterProvider, true);
        final EntryFilters entryFilter = new EntryFilters("test");
        superUserAdmin.topicPolicies().setEntryFiltersPerTopic(topic, entryFilter);

        // test tenant manager
        tenantManagerAdmin.topicPolicies().setEntryFiltersPerTopic(topic, entryFilter);

        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.ENTRY_FILTERS, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setEntryFiltersPerTopic(topic, entryFilter));

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topicPolicies().setEntryFiltersPerTopic(topic, entryFilter));
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        Assert.assertTrue(execFlag.get());
        deleteTopic(topic, false);
        FieldUtils.writeField(getPulsarService().getBrokerService(),
                "entryFilterProvider", oldEntryFilterProvider, true);
    }

    @Test(dataProvider = "entryFilterTopicDomains")
    @SneakyThrows
    public void testRemoveEntryFilter(String domain) {
        final String random = UUID.randomUUID().toString();
        final String topic = domain + "://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        final EntryFilterProvider oldEntryFilterProvider = getPulsarService()
                .getBrokerService().getEntryFilterProvider();
        @Cleanup
        final MockEntryFilterProvider testEntryFilterProvider =
                new MockEntryFilterProvider(getServiceConfiguration());

        testEntryFilterProvider
                .setMockEntryFilters(new EntryFilterDefinition(
                        "test",
                        null,
                        EntryFilterTest.class.getName()
                ));
        FieldUtils.writeField(getPulsarService().getBrokerService(),
                "entryFilterProvider", testEntryFilterProvider, true);
        final EntryFilters entryFilter = new EntryFilters("test");
        superUserAdmin.topicPolicies().removeEntryFiltersPerTopic(topic);
        // test tenant manager
        tenantManagerAdmin.topicPolicies().removeEntryFiltersPerTopic(topic);

        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeEntryFiltersPerTopic(topic));

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topicPolicies().removeEntryFiltersPerTopic(topic));
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, false);
        FieldUtils.writeField(getPulsarService().getBrokerService(),
                "entryFilterProvider", oldEntryFilterProvider, true);
    }

    @DataProvider
    public Object[][] shadowTopicPartitionCounts() {
        return new Object[][] {{0}, {2}};
    }

    @Test(dataProvider = "shadowTopicPartitionCounts")
    public void testTenantAdminShadowTopicsRequireSameTenant(int partitions) throws Exception {
        String otherTenant = "shadow-tenant-" + UUID.randomUUID();
        String source = "persistent://" + otherTenant + "/ns/source";
        String destination = "persistent://public/default/shadow-" + UUID.randomUUID();
        superUserAdmin.tenants().createTenant(otherTenant, TenantInfo.builder()
                .allowedClusters(superUserAdmin.tenants().getTenantInfo("public").getAllowedClusters())
                .build());
        superUserAdmin.namespaces().createNamespace(otherTenant + "/ns");
        try {
            superUserAdmin.topics().createNonPartitionedTopic(source);
            Map<String, String> properties = Map.of(PROPERTY_SOURCE_TOPIC_KEY, source);
            assertThatThrownBy(() -> createTopicWithProperties(tenantManagerAdmin, destination, partitions, properties))
                    .isInstanceOf(PulsarAdminException.NotAuthorizedException.class);
            createTopicWithProperties(tenantManagerAdmin, destination, partitions, Map.of("key", "value"));
            assertThatThrownBy(() -> tenantManagerAdmin.topics().updateProperties(destination, properties))
                    .isInstanceOf(PulsarAdminException.NotAuthorizedException.class);
            assertThat(tenantManagerAdmin.topics().getProperties(destination)).containsExactlyEntriesOf(
                    Map.of("key", "value"));
            assertThatThrownBy(() -> tenantManagerAdmin.topics().setShadowTopics(destination, List.of(source)))
                    .isInstanceOf(PulsarAdminException.NotAuthorizedException.class);
            assertThat(tenantManagerAdmin.topics().getShadowTopics(destination)).isNull();
        } finally {
            deleteTopic(destination, partitions > 0);
            superUserAdmin.topics().delete(source, true);
            superUserAdmin.namespaces().deleteNamespace(otherTenant + "/ns");
            superUserAdmin.tenants().deleteTenant(otherTenant);
        }
    }

    @Test(dataProvider = "shadowTopicPartitionCounts")
    public void testSuperUserShadowTopicsAcrossTenants(int partitions) throws Exception {
        String otherTenant = "shadow-tenant-" + UUID.randomUUID();
        String source = "persistent://" + otherTenant + "/ns/source";
        String destination = "persistent://public/default/shadow-" + UUID.randomUUID();
        String updatedDestination = destination + "-updated";
        superUserAdmin.tenants().createTenant(otherTenant, TenantInfo.builder()
                .allowedClusters(superUserAdmin.tenants().getTenantInfo("public").getAllowedClusters())
                .build());
        superUserAdmin.namespaces().createNamespace(otherTenant + "/ns");
        try {
            createTopicWithProperties(superUserAdmin, source, partitions, Map.of());
            Map<String, String> properties = Map.of(PROPERTY_SOURCE_TOPIC_KEY, source);
            createTopicWithProperties(superUserAdmin, destination, partitions, properties);
            createTopicWithProperties(superUserAdmin, updatedDestination, partitions, Map.of());
            superUserAdmin.topics().updateProperties(destination, properties);
            assertThat(superUserAdmin.topics().getProperties(destination))
                    .containsEntry(PROPERTY_SOURCE_TOPIC_KEY, source);
            assertThatThrownBy(() -> superUserAdmin.topics().updateProperties(updatedDestination, properties))
                    .isInstanceOf(PulsarAdminException.PreconditionFailedException.class);
            assertThat(superUserAdmin.topics().getShadowSource(updatedDestination)).isNull();
            superUserAdmin.topics().setShadowTopics(source, List.of(destination));
            for (int i = 0; i < Math.max(1, partitions); i++) {
                String sourcePartition = partitions == 0 ? source : TopicName.get(source).getPartition(i).toString();
                String destinationPartition = partitions == 0 ? destination
                        : TopicName.get(destination).getPartition(i).toString();
                superUserAdmin.lookups().lookupTopic(destinationPartition);
                superUserAdmin.lookups().lookupTopic(sourcePartition);
                PersistentTopic sourceTopic = (PersistentTopic) getPulsarService().getBrokerService()
                        .getTopic(sourcePartition, true).get(10, TimeUnit.SECONDS).orElseThrow();
                PersistentTopic shadow = (PersistentTopic) getPulsarService().getBrokerService()
                        .getTopic(destinationPartition, true).get(10, TimeUnit.SECONDS).orElseThrow();
                assertThat(shadow.getShadowSourceTopic()).contains(TopicName.get(sourcePartition));
                Awaitility.await().untilAsserted(() -> {
                    assertThat(sourceTopic.getShadowReplicators()).containsKey(destination);
                    assertThat(((PersistentReplicator) sourceTopic.getShadowReplicators().get(destination))
                            .getState().toString()).isEqualTo("Started");
                });
            }
        } finally {
            superUserAdmin.topics().removeShadowTopics(source);
            deleteTopic(destination, partitions > 0);
            deleteTopic(updatedDestination, partitions > 0);
            deleteTopic(source, partitions > 0);
            superUserAdmin.namespaces().deleteNamespace(otherTenant + "/ns");
            superUserAdmin.tenants().deleteTenant(otherTenant);
        }
    }

    private void createTopicWithProperties(PulsarAdmin caller, String topic, int partitions,
                                          Map<String, String> properties) throws PulsarAdminException {
        if (partitions == 0) {
            caller.topics().createNonPartitionedTopic(topic, properties);
        } else {
            caller.topics().createPartitionedTopic(topic, partitions, properties);
        }
    }

    @Test
    public void shadowIsUnsupportedAndItsSourceCanBeTraced() throws Exception {
        String source = "persistent://public/default/" + UUID.randomUUID();
        String shadow = source + "-shadow";
        superUserAdmin.topics().createNonPartitionedTopic(source);
        superUserAdmin.topics().createShadowTopic(shadow, source);
        getPulsarService().getBrokerService().getOrCreateTopic(shadow).get();
        var failed = superUserAdmin.topics().startPublishTraceAsync(
                new PublishTraceRequest(shadow, 1, 0, 60)).get();
        assertThat(failed.results()).singleElement().satisfies(row -> {
            assertThat(row.status()).isEqualTo("failed");
            assertThat(row.reason()).contains("Shadow");
            assertThat(row.retryable()).isFalse();
        });
        getPulsarService().getBrokerService().getOrCreateTopic(source).get();
        assertThat(superUserAdmin.topics().startPublishTraceAsync(new PublishTraceRequest(source, 1, 0, 60)).get()
                .results().get(0).status()).isEqualTo("started");
    }

    @Test(dataProvider = "shadowTopicPartitionCounts")
    public void unloadedShadowTraceIsNotRetryable(int partitions) throws Exception {
        // Keep the policy system topic in a separate bundle so its reader can reconnect independently.
        String ns = "public/trace-shadow-" + partitions;
        superUserAdmin.namespaces().createNamespace(ns, 16);
        String source = "persistent://" + ns + "/source";
        String shadow = source + "-shadow";
        var topics = superUserAdmin.topics();
        var broker = getPulsarService().getBrokerService();
        createTopic(source, partitions > 0);
        topics.createShadowTopic(shadow, source);
        String physical = partitions == 0 ? shadow : TopicName.get(shadow).getPartition(0).toString();
        superUserAdmin.lookups().lookupTopic(physical);
        assertThat(broker.getTopicIfExists(physical).get()).isPresent();
        // Clear the bundle owner as well as the loaded instances.
        superUserAdmin.namespaces().unload(ns);
        assertThat(broker.getTopics()).doesNotContainKey(physical);
        var exact = topics.startPublishTraceAsync(new PublishTraceRequest(physical, 1, 0, 60)).get();
        assertThat(exact.results()).singleElement().satisfies(row -> {
            assertThat(row.target()).isEqualTo(physical);
            assertThat(row.status()).isEqualTo("failed");
            assertThat(row.reason()).contains("Shadow");
            assertThat(row.retryable()).isFalse();
        });
        assertThat(broker.getTopics()).doesNotContainKey(physical);
        if (partitions > 0) {
            var logical = topics.startPublishTraceAsync(new PublishTraceRequest(shadow, 1, 0, 60)).get();
            assertThat(logical.results()).hasSize(partitions).allSatisfy(row -> {
                assertThat(row.status()).isEqualTo("failed");
                assertThat(row.reason()).contains("Shadow");
                assertThat(row.retryable()).isFalse();
                assertThat(broker.getTopics()).doesNotContainKey(row.target());
            });
            String missing = TopicName.get(shadow).getPartition(partitions).toString();
            var absent = topics.startPublishTraceAsync(new PublishTraceRequest(missing, 1, 0, 60)).get();
            assertThat(absent.results()).singleElement().satisfies(row -> {
                assertThat(row.status()).isEqualTo("failed");
                assertThat(row.retryable()).isTrue();
            });
            assertThat(broker.getTopics()).doesNotContainKey(missing);
        }
        String regular = partitions == 0 ? source : TopicName.get(source).getPartition(0).toString();
        var unloaded = topics.startPublishTraceAsync(new PublishTraceRequest(regular, 1, 0, 60)).get();
        assertThat(unloaded.results()).singleElement().satisfies(row -> {
            assertThat(row.status()).isEqualTo("failed");
            assertThat(row.retryable()).isTrue();
        });
        assertThat(broker.getTopics()).doesNotContainKey(regular);
    }

    @Test
    @SneakyThrows
    public void testShadowTopic() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();

        String shadowTopic = topic + "-shadow-topic";
        tenantManagerAdmin.topics().createShadowTopic(shadowTopic, topic);
        superUserAdmin.topics().setShadowTopics(topic, Lists.newArrayList(shadowTopic));
        superUserAdmin.topics().getShadowTopics(topic);
        superUserAdmin.topics().removeShadowTopics(topic);


        // test tenant manager
        tenantManagerAdmin.topics().setShadowTopics(topic, Lists.newArrayList(shadowTopic));
        tenantManagerAdmin.topics().getShadowTopics(topic);
        tenantManagerAdmin.topics().removeShadowTopics(topic);

        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().setShadowTopics(topic,
                        Lists.newArrayList(shadowTopic)));
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getShadowTopics(topic));

        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().setShadowTopics(topic,
                            Lists.newArrayList(shadowTopic)));
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().getShadowTopics(topic));
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testList() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationTopicOperationChecker(subject,
                NamespaceOperation.GET_TOPICS);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getList("public/default"));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationTopicOperationChecker(subject, NamespaceOperation.GET_TOPICS);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getPartitionedTopicList("public/default"));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testPermissionsOnTopic() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        //
        superUserAdmin.topics().getPermissions(topic);
        superUserAdmin.topics().grantPermission(topic, subject,
                Sets.newHashSet(AuthAction.functions));
        superUserAdmin.topics().revokePermissions(topic, subject);

        // test tenant manager
        tenantManagerAdmin.topics().getPermissions(topic);
        tenantManagerAdmin.topics().grantPermission(topic, subject,
                Sets.newHashSet(AuthAction.functions));
        tenantManagerAdmin.topics().revokePermissions(topic, subject);

        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getPermissions(topic));
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().grantPermission(topic, subject,
                        Sets.newHashSet(AuthAction.functions)));
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().revokePermissions(topic, subject));

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testOffloadPolicies() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.OFFLOAD, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getOffloadPolicies(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.OFFLOAD, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setOffloadPolicies(topic,
                        OffloadPolicies.builder().build()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.OFFLOAD, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeOffloadPolicies(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testMaxUnackedMessagesOnConsumer() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_UNACKED, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getMaxUnackedMessagesOnConsumer(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject, PolicyName.MAX_UNACKED,
                PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setMaxUnackedMessagesOnConsumer(topic, 2));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject, PolicyName.MAX_UNACKED,
                PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeMaxUnackedMessagesOnConsumer(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testDeduplicationSnapshotInterval() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.DEDUPLICATION_SNAPSHOT, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getDeduplicationSnapshotInterval(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.DEDUPLICATION_SNAPSHOT, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setDeduplicationSnapshotInterval(topic, 2));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.DEDUPLICATION_SNAPSHOT, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeDeduplicationSnapshotInterval(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testInactiveTopicPolicies() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.INACTIVE_TOPIC, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getInactiveTopicPolicies(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.INACTIVE_TOPIC, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setInactiveTopicPolicies(topic,
                        new InactiveTopicPolicies()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.INACTIVE_TOPIC, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeInactiveTopicPolicies(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testMaxUnackedMessagesOnSubscription() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_UNACKED, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getMaxUnackedMessagesOnSubscription(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_UNACKED, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setMaxUnackedMessagesOnSubscription(topic, 2));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_UNACKED, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeMaxUnackedMessagesOnSubscription(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testDelayedDeliveryPolicies() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.DELAYED_DELIVERY, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getDelayedDeliveryPolicy(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.DELAYED_DELIVERY, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setDelayedDeliveryPolicy(topic,
                        DelayedDeliveryPolicies.builder().build()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.DELAYED_DELIVERY, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeDelayedDeliveryPolicy(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testAutoSubscriptionCreation() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.AUTO_SUBSCRIPTION_CREATION, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getAutoSubscriptionCreation(topic, false));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.AUTO_SUBSCRIPTION_CREATION, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setAutoSubscriptionCreation(topic,
                        AutoSubscriptionCreationOverride.builder().build()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.AUTO_SUBSCRIPTION_CREATION, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeAutoSubscriptionCreation(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testSubscribeRate() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.RATE, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getSubscribeRate(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject, PolicyName.RATE,
                PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setSubscribeRate(topic, new SubscribeRate()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.RATE, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeSubscribeRate(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testSubscriptionTypesEnabled() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.SUBSCRIPTION_AUTH_MODE, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getSubscriptionTypesEnabled(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.SUBSCRIPTION_AUTH_MODE, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setSubscriptionTypesEnabled(topic,
                        new HashSet<>()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.SUBSCRIPTION_AUTH_MODE, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeSubscriptionTypesEnabled(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testPublishRate() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.RATE, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getPublishRate(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.RATE, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setPublishRate(topic, new PublishRate()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.RATE, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removePublishRate(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testMaxConsumersPerSubscription() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_CONSUMERS, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getMaxConsumersPerSubscription(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_CONSUMERS, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setMaxConsumersPerSubscription(topic,
                        2));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_CONSUMERS, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeMaxConsumersPerSubscription(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testCompactionThreshold() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.COMPACTION, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getCompactionThreshold(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.COMPACTION, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setCompactionThreshold(topic, 20000));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.COMPACTION, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeCompactionThreshold(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testDispatchRate() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.RATE, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getDispatchRate(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.RATE, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setDispatchRate(topic,
                        DispatchRate.builder().build()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.RATE, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeDispatchRate(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testMaxConsumers() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_CONSUMERS, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getMaxConsumers(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_CONSUMERS, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setMaxConsumers(topic, 2));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_CONSUMERS, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeMaxConsumers(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testMaxProducers() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_PRODUCERS, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getMaxProducers(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_PRODUCERS, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setMaxProducers(topic, 2));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.MAX_PRODUCERS, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeMaxProducers(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testReplicatorDispatchRate() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.REPLICATION_RATE, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getReplicatorDispatchRate(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.REPLICATION_RATE, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setReplicatorDispatchRate(topic,
                        DispatchRate.builder().build()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.REPLICATION_RATE, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeReplicatorDispatchRate(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testPersistence() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.PERSISTENCE, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getPersistence(topic));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.PERSISTENCE, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setPersistence(topic,
                        new PersistencePolicies()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.PERSISTENCE, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removePersistence(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testRetention() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.RETENTION, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getRetention(topic, false));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.RETENTION, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setRetention(topic, new RetentionPolicies()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.RETENTION, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeRetention(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testDeduplication() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.DEDUPLICATION, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getDeduplicationStatus(topic, false));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.DEDUPLICATION, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setDeduplicationStatus(topic, false));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.DEDUPLICATION, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeDeduplicationStatus(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testMessageTTL() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.TTL, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getMessageTTL(topic, false));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.TTL, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setMessageTTL(topic, 2));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.TTL, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeMessageTTL(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test
    @SneakyThrows
    public void testBacklogQuota() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.BACKLOG, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().getBacklogQuotaMap(topic, false));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.BACKLOG, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().setBacklogQuota(topic,
                        BacklogQuota.builder().build()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.BACKLOG, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topicPolicies().removeBacklogQuota(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }

    @Test(dataProvider = "partitioned")
    @SneakyThrows
    public void testTruncate(boolean partitioned) {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        final String subName = "test-sub";
        createTopic(topic, partitioned);
        superUserAdmin.topics().createSubscription(topic, subName, MessageId.earliest);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        @Cleanup
        final PulsarClient pulsarClient = PulsarClient.builder()
                .serviceUrl(getPulsarService().getBrokerServiceUrl())
                .authentication(new AuthenticationToken(SUPER_USER_TOKEN))
                .build();
        final int numMessages = 4;
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic).enableBatching(false).create()) {
            for (int i = 0; i < numMessages; i++) {
                producer.send("msg-" + i);
            }
        }
        Assert.assertEquals(getBacklog(topic, subName, partitioned), numMessages);

        // Only super user and tenant admin can truncate, topic level permissions are not sufficient
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().truncate(topic));
        for (AuthAction action : AuthAction.values()) {
            superUserAdmin.topics().grantPermission(topic, subject, Set.of(action));
            Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                    () -> subAdmin.topics().truncate(topic));
            superUserAdmin.topics().revokePermissions(topic, subject);
        }
        superUserAdmin.topics().grantPermission(topic, subject, Set.of(AuthAction.produce, AuthAction.consume));
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().truncate(topic));
        superUserAdmin.topics().revokePermissions(topic, subject);
        Assert.assertEquals(getBacklog(topic, subName, partitioned), numMessages);

        tenantManagerAdmin.topics().truncate(topic);
        Assert.assertEquals(getBacklog(topic, subName, partitioned), 0);
        superUserAdmin.topics().truncate(topic);

        deleteTopic(topic, partitioned);
    }

    private long getBacklog(String topic, String subName, boolean partitioned) throws Exception {
        if (partitioned) {
            return superUserAdmin.topics().getPartitionedStats(topic, false)
                    .getSubscriptions().get(subName).getMsgBacklog();
        }
        return superUserAdmin.topics().getStats(topic).getSubscriptions().get(subName).getMsgBacklog();
    }

    @Test
    @SneakyThrows
    public void testReplicationClusters() {
        final String random = UUID.randomUUID().toString();
        final String topic = "persistent://public/default/" + random;
        final String subject =  UUID.randomUUID().toString();
        final String token = Jwts.builder()
                .claim("sub", subject).signWith(SECRET_KEY).compact();
        createTopic(topic, false);
        @Cleanup
        final PulsarAdmin subAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(token))
                .build();
        AtomicBoolean execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.REPLICATION, PolicyOperation.READ);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().getReplicationClusters(topic, false));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.REPLICATION, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().setReplicationClusters(topic, new ArrayList<>()));
        Assert.assertTrue(execFlag.get());

        execFlag = setAuthorizationPolicyOperationChecker(subject,
                PolicyName.REPLICATION, PolicyOperation.WRITE);
        Assert.assertThrows(PulsarAdminException.NotAuthorizedException.class,
                () -> subAdmin.topics().removeReplicationClusters(topic));
        Assert.assertTrue(execFlag.get());

        deleteTopic(topic, false);
    }
}
