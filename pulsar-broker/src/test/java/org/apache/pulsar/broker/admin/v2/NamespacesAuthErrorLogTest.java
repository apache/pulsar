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
package org.apache.pulsar.broker.admin.v2;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.core.Response.Status;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.ResourceGroupResources;
import org.apache.pulsar.broker.web.PulsarWebResource;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.AuthAction;
import org.apache.pulsar.common.policies.data.NamespaceOperation;
import org.apache.pulsar.common.policies.data.PolicyName;
import org.apache.pulsar.common.policies.data.PolicyOperation;
import org.apache.pulsar.common.policies.data.TenantOperation;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.utils.TestLogAppender;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Covers how the namespace admin handlers log a failed authorization check. When a role without permission calls
 * them, the 401 or 403 raised by the authorization check is a normal client error: the client already gets the right
 * status, so the broker must not log it at ERROR. Other failures are still logged.
 */
@Test(groups = "broker-admin")
public class NamespacesAuthErrorLogTest {

    private static final String TENANT = "public";
    private static final String NAMESPACE = "default";

    @DataProvider(name = "handlers")
    public Object[][] handlers() {
        return new Object[][] {
                {"getTenantNamespaces", (BiConsumer<Namespaces, AsyncResponse>) (ns, response) ->
                        ns.getTenantNamespaces(response, TENANT)},
                {"getPolicies", (BiConsumer<Namespaces, AsyncResponse>) (ns, response) ->
                        ns.getPolicies(response, TENANT, NAMESPACE)},
                {"createNamespace", (BiConsumer<Namespaces, AsyncResponse>) (ns, response) ->
                        ns.createNamespace(response, TENANT, NAMESPACE, null)},
                {"getPermissions", (BiConsumer<Namespaces, AsyncResponse>) (ns, response) ->
                        ns.getPermissions(response, TENANT, NAMESPACE)},
                {"grantPermissionOnNamespace", (BiConsumer<Namespaces, AsyncResponse>) (ns, response) ->
                        ns.grantPermissionOnNamespace(response, TENANT, NAMESPACE, "role", Set.of(AuthAction.produce))},
                {"getTopicHashPositions", (BiConsumer<Namespaces, AsyncResponse>) (ns, response) ->
                        ns.getTopicHashPositions(TENANT, NAMESPACE, "0x00000000_0xffffffff", List.of(), response)},
        };
    }

    @Test(dataProvider = "handlers")
    public void testAuthorizationRejectionIsNotLoggedAtError(String handler,
                                                             BiConsumer<Namespaces, AsyncResponse> call)
            throws Exception {
        for (Status status : List.of(Status.UNAUTHORIZED, Status.FORBIDDEN)) {
            assertEquals(countErrorEvents(call, status), 0,
                    "a " + status.getStatusCode() + " answer of " + handler + " must not be logged at ERROR");
        }
    }

    @Test(dataProvider = "handlers")
    public void testServerErrorIsStillLoggedAtError(String handler, BiConsumer<Namespaces, AsyncResponse> call)
            throws Exception {
        assertTrue(countErrorEvents(call, Status.INTERNAL_SERVER_ERROR) > 0,
                "a 500 answer of " + handler + " must be logged at ERROR");
    }

    @Test
    public void testMissingResourceGroupIsNotLoggedAtError() throws Exception {
        ResourceGroupResources resources = mock(ResourceGroupResources.class);
        when(resources.resourceGroupExists("rg")).thenReturn(false);
        try (TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class)) {
            RestException e = expectThrows(RestException.class,
                    () -> new ResourceGroupNamespaces(resources).setNamespaceResourceGroup(TENANT, NAMESPACE, "rg"));
            assertEquals(e.getResponse().getStatus(), Status.PRECONDITION_FAILED.getStatusCode());
            assertEquals(countErrors(appender), 0);
        }
    }

    @Test
    public void testResourceGroupLookupFailureIsStillLoggedAtError() throws Exception {
        ResourceGroupResources resources = mock(ResourceGroupResources.class);
        when(resources.resourceGroupExists("rg")).thenThrow(new MetadataStoreException("boom"));
        try (TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class)) {
            expectThrows(RestException.class,
                    () -> new ResourceGroupNamespaces(resources).setNamespaceResourceGroup(TENANT, NAMESPACE, "rg"));
            assertTrue(countErrors(appender) > 0);
        }
    }

    @DataProvider(name = "policyUpdateClientErrors")
    public Object[][] policyUpdateClientErrors() {
        return new Object[][] {
                {new MetadataStoreException.NotFoundException("missing"), Status.NOT_FOUND},
                {new MetadataStoreException.BadVersionException("stale"), Status.CONFLICT},
        };
    }

    @Test(dataProvider = "policyUpdateClientErrors")
    public void testModifyEncryptionRequiredClientErrorIsNotLoggedAtError(Exception failure, Status status)
            throws Exception {
        NamespaceResources resources = mock(NamespaceResources.class);
        when(resources.getOperationTimeoutSec()).thenReturn(30);
        when(resources.setPoliciesAsync(any(), any())).thenReturn(FutureUtil.failedFuture(failure));
        try (TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class)) {
            RestException e = expectThrows(RestException.class,
                    () -> new PolicyUpdateNamespaces(resources).modifyEncryptionRequired(TENANT, NAMESPACE, true));
            assertEquals(e.getResponse().getStatus(), status.getStatusCode());
            assertEquals(countErrors(appender), 0);
        }
    }

    private static long countErrors(TestLogAppender appender) {
        return appender.getEvents().stream().filter(event -> Level.ERROR.equals(event.getLevel())).count();
    }

    private static long countErrorEvents(BiConsumer<Namespaces, AsyncResponse> call, Status status)
            throws Exception {
        try (TestLogAppender appender = TestLogAppender.create(PulsarWebResource.class)) {
            AsyncResponse asyncResponse = mock(AsyncResponse.class);
            call.accept(new NamespacesUnderTest(status), asyncResponse);

            // The failure must still reach the client with its status.
            ArgumentCaptor<Throwable> captor = ArgumentCaptor.forClass(Throwable.class);
            verify(asyncResponse).resume(captor.capture());
            assertEquals(((RestException) captor.getValue()).getResponse().getStatus(), status.getStatusCode());

            return countErrors(appender);
        }
    }

    /** Passes the authorization check and the read-only check, so that the policy update is reached. */
    private static class PolicyUpdateNamespaces extends NamespacesUnderTest {
        private final NamespaceResources resources;

        PolicyUpdateNamespaces(NamespaceResources resources) {
            super(Status.FORBIDDEN);
            this.resources = resources;
        }

        @Override
        public void validateNamespacePolicyOperation(NamespaceName namespaceName, PolicyName policy,
                                                     PolicyOperation operation) {
        }

        @Override
        public void validatePoliciesReadOnlyAccess() {
        }

        @Override
        protected NamespaceResources namespaceResources() {
            return resources;
        }
    }

    /** Passes the authorization check and the read-only check, so that the resource group lookup is reached. */
    private static class ResourceGroupNamespaces extends NamespacesUnderTest {
        private final ResourceGroupResources resources;

        ResourceGroupNamespaces(ResourceGroupResources resources) {
            super(Status.FORBIDDEN);
            this.resources = resources;
        }

        @Override
        public void validateNamespacePolicyOperation(NamespaceName namespaceName, PolicyName policy,
                                                     PolicyOperation operation) {
        }

        @Override
        public void validatePoliciesReadOnlyAccess() {
        }

        @Override
        protected ResourceGroupResources resourceGroupResources() {
            return resources;
        }
    }

    /**
     * Runs the real handlers but rejects the authorization check, which is the only step this test cares about. The
     * handlers' failure callbacks are what log (or must not log) the error.
     */
    private static class NamespacesUnderTest extends Namespaces {
        private final Status status;

        NamespacesUnderTest(Status status) {
            this.status = status;
        }

        @Override
        public String clientAppId() {
            return "namespace-auth-log-test";
        }

        @Override
        public ServiceConfiguration config() {
            return new ServiceConfiguration();
        }

        @Override
        public CompletableFuture<Void> validateTenantOperationAsync(String tenant, TenantOperation operation) {
            return rejected();
        }

        @Override
        public CompletableFuture<Void> validateNamespaceOperationAsync(NamespaceName namespaceName,
                                                                       NamespaceOperation operation) {
            return rejected();
        }

        @Override
        public CompletableFuture<Void> validateNamespacePolicyOperationAsync(NamespaceName namespaceName,
                                                                             PolicyName policy,
                                                                             PolicyOperation operation) {
            return rejected();
        }

        private CompletableFuture<Void> rejected() {
            return FutureUtil.failedFuture(new RestException(status, "rejected"));
        }
    }
}
