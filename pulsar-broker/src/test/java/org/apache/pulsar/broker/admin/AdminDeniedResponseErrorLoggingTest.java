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

import java.util.LinkedHashSet;
import lombok.SneakyThrows;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.impl.auth.AuthenticationToken;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.security.MockedPulsarStandalone;
import org.apache.pulsar.utils.TestLogAppender;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * A 401 answer to an admin request is the correct response to a caller that lacks the required
 * rights, not a broker failure. The cluster, tenant and broker admin handlers must therefore not
 * report such an answer at ERROR level with a stack trace, the way the sibling topic handlers
 * already skip every 4xx with {@code isNot307And4xxException()}. The same holds for a 4xx answer
 * that a handler maps from a non-REST cause, such as a missing cluster or an invalid cluster name.
 * See apache/pulsar#27987.
 */
@Test(groups = "broker-admin")
public class AdminDeniedResponseErrorLoggingTest extends MockedPulsarStandalone {

    private PulsarAdmin nobodyAdmin;
    private PulsarAdmin superUserAdmin;

    @SneakyThrows
    @BeforeClass(alwaysRun = true)
    public void setup() {
        configureTokenAuthentication();
        configureDefaultAuthorization();
        start();
        // A role that is not a super user and holds no permission on any endpoint.
        this.nobodyAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(NOBODY_TOKEN))
                .build();
        this.superUserAdmin = PulsarAdmin.builder()
                .serviceHttpUrl(getPulsarService().getWebServiceAddress())
                .authentication(new AuthenticationToken(SUPER_USER_TOKEN))
                .build();
    }

    @SneakyThrows
    @AfterClass(alwaysRun = true)
    public void cleanup() {
        if (nobodyAdmin != null) {
            nobodyAdmin.close();
            nobodyAdmin = null;
        }
        if (superUserAdmin != null) {
            superUserAdmin.close();
            superUserAdmin = null;
        }
        super.close();
    }

    @Test
    public void testDeniedGetClustersLogsNoError() throws Exception {
        // GET /admin/v2/clusters answers a caller without super-user rights with 401. That is the
        // right answer, so ClustersBase.getClusters() must still answer the 401 but must not also
        // write an ERROR line with a stack trace for it.
        assertDeniedWithoutErrorLog(() -> nobodyAdmin.clusters().getClusters(), "Failed to get clusters");
    }

    @Test
    public void testDeniedGetTenantsLogsNoError() throws Exception {
        assertDeniedWithoutErrorLog(() -> nobodyAdmin.tenants().getTenants(), "Failed to get tenants list");
    }

    @Test
    public void testDeniedGetLeaderBrokerLogsNoError() throws Exception {
        assertDeniedWithoutErrorLog(() -> nobodyAdmin.brokers().getLeaderBroker(),
                "Failed to get the information of the leader broker.");
    }

    @Test
    public void testUpdateMissingClusterLogsNoError() throws Exception {
        // The handler maps the metadata store's NotFoundException to 404.
        assertAnsweredWithoutErrorLog(PulsarAdminException.NotFoundException.class,
                () -> superUserAdmin.clusters().updateCluster("no-such-cluster",
                        ClusterData.builder().serviceUrl("http://localhost:8080").build()),
                "Failed to update cluster");
    }

    @Test
    public void testSetPeersOfMissingClusterLogsNoError() throws Exception {
        // The handler maps the metadata store's NotFoundException to 404.
        assertAnsweredWithoutErrorLog(PulsarAdminException.NotFoundException.class,
                () -> superUserAdmin.clusters().updatePeerClusterNames("no-such-cluster", new LinkedHashSet<>()),
                "Failed to validate peer-cluster list");
    }

    @Test
    public void testCreateClusterWithInvalidNameLogsNoError() throws Exception {
        // The handler maps the IllegalArgumentException of the name check to 412.
        assertAnsweredWithoutErrorLog(PulsarAdminException.PreconditionFailedException.class,
                () -> superUserAdmin.clusters().createCluster("bad!name",
                        ClusterData.builder().serviceUrl("http://localhost:8080").build()),
                "Failed to create cluster");
    }

    private void assertDeniedWithoutErrorLog(Assert.ThrowingRunnable call, String errorMessage) throws Exception {
        // A role without super-user rights must be denied with 401.
        assertAnsweredWithoutErrorLog(PulsarAdminException.NotAuthorizedException.class, call, errorMessage);
    }

    private void assertAnsweredWithoutErrorLog(Class<? extends PulsarAdminException> expectedAnswer,
                                               Assert.ThrowingRunnable call, String errorMessage) throws Exception {
        try (TestLogAppender logAppender = TestLogAppender.create(PulsarWebResource.class)) {
            logAppender.clearEvents();

            Assert.assertThrows(expectedAnswer, call);

            var clientErrorLogs = logAppender.getEvents().stream()
                    .filter(event -> event.getLevel() == Level.ERROR)
                    .filter(event -> event.getMessage().toString().contains(errorMessage))
                    .toList();
            Assert.assertEquals(clientErrorLogs.size(), 0,
                    "A 4xx answer must not be logged at ERROR, but got: " + clientErrorLogs);
        }
    }
}
