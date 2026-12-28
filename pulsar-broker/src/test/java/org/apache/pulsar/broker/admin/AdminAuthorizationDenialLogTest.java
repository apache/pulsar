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
import lombok.Cleanup;
import lombok.SneakyThrows;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.internal.BrokerStatsImpl;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.common.policies.data.ResourceGroup;
import org.apache.pulsar.common.policies.data.ResourceQuota;
import org.apache.pulsar.security.MockedPulsarStandalone;
import org.apache.pulsar.utils.TestLogAppender;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A request that the authorization check denies is answered with a 401 or 403. That is a client mistake, so the
 * resource quota, resource group and broker-stats admin handlers must not log it at ERROR.
 */
@Test(groups = "broker-admin")
public class AdminAuthorizationDenialLogTest extends MockedPulsarStandalone {

    private static final String NAMESPACE = "public/default";
    private static final String BUNDLE = "0x00000000_0xffffffff";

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
        nobodyAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(NOBODY_TOKEN))
                .build();
    }

    @SneakyThrows
    @AfterClass(alwaysRun = true)
    public void cleanup() {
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
