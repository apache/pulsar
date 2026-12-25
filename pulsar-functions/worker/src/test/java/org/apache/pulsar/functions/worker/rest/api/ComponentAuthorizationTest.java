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
package org.apache.pulsar.functions.worker.rest.api;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import jakarta.ws.rs.core.Response.Status;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Supplier;
import org.apache.pulsar.broker.authentication.AuthenticationParameters;
import org.apache.pulsar.broker.authorization.AuthorizationService;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.common.configuration.PulsarConfigurationLoader;
import org.apache.pulsar.common.util.RestException;
import org.apache.pulsar.functions.worker.PulsarWorkerService;
import org.apache.pulsar.functions.worker.WorkerConfig;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.testng.annotations.Test;

public class ComponentAuthorizationTest {
    private static final String TENANT = "example-tenant";
    private static final AuthenticationParameters AUTH_PARAMS =
            AuthenticationParameters.builder().clientRole("caller").build();

    @Test
    public void listFunctionsReturnsNotFoundForMissingTenant() throws Exception {
        assertMissingTenant(FunctionsImpl::new);
    }

    @Test
    public void listSourcesReturnsNotFoundForMissingTenant() throws Exception {
        assertMissingTenant(SourcesImpl::new);
    }

    @Test
    public void listSinksReturnsNotFoundForMissingTenant() throws Exception {
        assertMissingTenant(SinksImpl::new);
    }

    private void assertMissingTenant(Function<Supplier<PulsarWorkerService>, ComponentImpl> componentFactory)
            throws Exception {
        try (MetadataStore store = MetadataStoreFactory.create("memory:component-auth",
                MetadataStoreConfig.builder().build())) {
            PulsarWorkerService worker = newWorker(new PulsarResources(null, store));
            ComponentImpl component = componentFactory.apply(() -> worker);
            assertThatThrownBy(() -> component.listFunctions(TENANT, "ns", AUTH_PARAMS))
                    .isInstanceOfSatisfying(RestException.class,
                            e -> assertThat(e.getResponse().getStatus()).isEqualTo(Status.NOT_FOUND.getStatusCode()))
                    .hasMessage("Tenant does not exist");
        }
    }

    @Test
    public void metadataFailureReturnsInternalServerError() throws Exception {
        PulsarResources resources = mock(PulsarResources.class);
        TenantResources tenants = mock(TenantResources.class);
        when(resources.getTenantResources()).thenReturn(tenants);
        when(tenants.getTenantAsync(TENANT))
                .thenReturn(CompletableFuture.failedFuture(new MetadataStoreException("metadata unavailable")));
        PulsarWorkerService worker = newWorker(resources);
        FunctionsImpl functions = new FunctionsImpl(() -> worker);
        assertThatThrownBy(() -> functions.listFunctions(TENANT, "ns", AUTH_PARAMS))
                .hasMessageContaining("metadata unavailable")
                .isInstanceOfSatisfying(RestException.class,
                        e -> assertThat(e.getResponse().getStatus())
                                .isEqualTo(Status.INTERNAL_SERVER_ERROR.getStatusCode()));
    }

    private PulsarWorkerService newWorker(PulsarResources resources) throws Exception {
        WorkerConfig config = new WorkerConfig();
        config.setAuthorizationEnabled(true);
        AuthorizationService authorization =
                new AuthorizationService(PulsarConfigurationLoader.convertFrom(config), resources);
        PulsarWorkerService worker = mock(PulsarWorkerService.class);
        when(worker.isInitialized()).thenReturn(true);
        when(worker.getWorkerConfig()).thenReturn(config);
        when(worker.getAuthorizationService()).thenReturn(authorization);
        return worker;
    }
}
