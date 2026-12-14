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

import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import java.util.List;
import java.util.Set;
import lombok.Cleanup;
import lombok.SneakyThrows;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.BrokerStatsImpl;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.ResourceGroup;
import org.apache.pulsar.common.policies.data.ResourceQuota;
import org.apache.pulsar.common.policies.data.ScalableSubscriptionType;
import org.apache.pulsar.security.MockedPulsarStandalone;
import org.apache.pulsar.utils.TestLogAppender;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A request that the authorization check denies is answered with a 401 or 403. That is a client mistake, so the
 * resource quota, resource group, broker-stats and scalable topic admin handlers must not log it at ERROR.
 */
@Test(groups = "broker-admin")
public class AdminAuthorizationDenialLogTest extends MockedPulsarStandalone {

    private static final String NAMESPACE = "public/default";
    private static final String BUNDLE = "0x00000000_0xffffffff";
    private static final String SCALABLE_TOPIC = NAMESPACE + "/denied-request-log-scalable";
    private static final String SUBSCRIPTION = "sub";

    private PulsarAdmin superUserAdmin;
    private PulsarAdmin nobodyAdmin;

    @FunctionalInterface
    private interface AdminCall {
        void run(PulsarAdmin admin) throws Exception;
    }

    @SneakyThrows
    @BeforeClass(alwaysRun = true)
    public void setup() {
        configureTokenAuthentication();
        configureDefaultAuthorization();
        start();
        superUserAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(SUPER_USER_TOKEN))
                .build();
        nobodyAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(NOBODY_TOKEN))
                .build();
        superUserAdmin.scalableTopics().createScalableTopic(SCALABLE_TOPIC, 1);
    }

    @SneakyThrows
    @AfterClass(alwaysRun = true)
    public void cleanup() {
        if (superUserAdmin != null) {
            superUserAdmin.close();
            superUserAdmin = null;
        }
        if (nobodyAdmin != null) {
            nobodyAdmin.close();
            nobodyAdmin = null;
        }
        close();
    }

    @DataProvider(name = "deniedRequests")
    public Object[][] deniedRequests() {
        return new Object[][]{
                // resource quotas
                {"get default resource quota", (AdminCall) admin -> admin.resourceQuotas().getDefaultResourceQuota()},
                {"set default resource quota",
                        (AdminCall) admin -> admin.resourceQuotas().setDefaultResourceQuota(new ResourceQuota())},
                {"get bundle resource quota", (AdminCall) admin -> admin.resourceQuotas()
                        .getNamespaceBundleResourceQuota(NAMESPACE, BUNDLE)},
                {"set bundle resource quota", (AdminCall) admin -> admin.resourceQuotas()
                        .setNamespaceBundleResourceQuota(NAMESPACE, BUNDLE, new ResourceQuota())},
                {"reset bundle resource quota", (AdminCall) admin -> admin.resourceQuotas()
                        .resetNamespaceBundleResourceQuota(NAMESPACE, BUNDLE)},
                // resource groups
                {"create or update resource group",
                        (AdminCall) admin -> admin.resourcegroups().createResourceGroup("rg", new ResourceGroup())},
                {"delete resource group", (AdminCall) admin -> admin.resourcegroups().deleteResourceGroup("rg")},
                // broker stats
                {"get broker resource availability", (AdminCall) admin ->
                        ((BrokerStatsImpl) admin.brokerStats()).getBrokerResourceAvailability(NAMESPACE)},
                // scalable topics
                {"list scalable topics", (AdminCall) admin -> admin.scalableTopics().listScalableTopics(NAMESPACE)},
                {"create scalable topic", (AdminCall) admin -> admin.scalableTopics()
                        .createScalableTopic(NAMESPACE + "/denied-create", 1)},
                {"migrate to scalable", (AdminCall) admin -> admin.scalableTopics()
                        .migrateToScalable(NAMESPACE + "/denied-migrate", false)},
                {"get scalable topic metadata",
                        (AdminCall) admin -> admin.scalableTopics().getMetadata(SCALABLE_TOPIC)},
                {"get auto scale policy",
                        (AdminCall) admin -> admin.scalableTopics().getAutoScalePolicy(SCALABLE_TOPIC)},
                {"set auto scale policy", (AdminCall) admin -> admin.scalableTopics().setAutoScalePolicy(
                        SCALABLE_TOPIC, AutoScalePolicyOverride.builder().enabled(false).build())},
                {"remove auto scale policy",
                        (AdminCall) admin -> admin.scalableTopics().removeAutoScalePolicy(SCALABLE_TOPIC)},
                {"get permissions", (AdminCall) admin -> admin.scalableTopics().getPermissions(SCALABLE_TOPIC)},
                {"grant permission", (AdminCall) admin -> admin.scalableTopics()
                        .grantPermission(SCALABLE_TOPIC, "role", Set.of(AuthAction.consume))},
                {"revoke permissions",
                        (AdminCall) admin -> admin.scalableTopics().revokePermissions(SCALABLE_TOPIC, "role")},
                {"delete scalable topic",
                        (AdminCall) admin -> admin.scalableTopics().deleteScalableTopic(SCALABLE_TOPIC, true)},
                {"get stats", (AdminCall) admin -> admin.scalableTopics().getStats(SCALABLE_TOPIC)},
                {"get segment stats", (AdminCall) admin -> admin.scalableTopics().getSegmentStats(SCALABLE_TOPIC, 0L)},
                {"create subscription", (AdminCall) admin -> admin.scalableTopics()
                        .createSubscription(SCALABLE_TOPIC, SUBSCRIPTION, ScalableSubscriptionType.STREAM)},
                {"delete subscription",
                        (AdminCall) admin -> admin.scalableTopics().deleteSubscription(SCALABLE_TOPIC, SUBSCRIPTION)},
                {"seek subscription", (AdminCall) admin -> admin.scalableTopics()
                        .seekSubscription(SCALABLE_TOPIC, SUBSCRIPTION, 0L)},
                {"clear backlog",
                        (AdminCall) admin -> admin.scalableTopics().clearBacklog(SCALABLE_TOPIC, SUBSCRIPTION)},
                {"split segment", (AdminCall) admin -> admin.scalableTopics().splitSegment(SCALABLE_TOPIC, 0L)},
                {"rebucket segment",
                        (AdminCall) admin -> admin.scalableTopics().rebucketSegment(SCALABLE_TOPIC, 0L, 2)},
                {"merge segments", (AdminCall) admin -> admin.scalableTopics().mergeSegments(SCALABLE_TOPIC, 0L, 1L)},
        };
    }

    @Test(dataProvider = "deniedRequests")
    public void testDeniedRequestIsNotLoggedAtError(String request, AdminCall call) throws Exception {
        @Cleanup
        TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class);

        PulsarAdminException denied = expectThrows(PulsarAdminException.class, () -> call.run(nobodyAdmin));
        assertTrue(denied.getStatusCode() == 401 || denied.getStatusCode() == 403,
                request + ": expected a denial, got " + denied.getStatusCode() + " " + denied.getMessage());

        List<String> errors = appender.getEvents().stream()
                .filter(event -> Level.ERROR.equals(event.getLevel()))
                .map(event -> event.getMessage().getFormattedMessage())
                .toList();
        assertTrue(errors.isEmpty(), request + ": the denial was logged at ERROR: " + errors);
    }
}
