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
package org.apache.pulsar.common.naming;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.hash.Hashing;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resources.LocalPoliciesResources;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.testng.annotations.Test;

@Test(groups = "broker-naming")
public class NamespaceBundleFactoryLoadBundlesTest {

    @Test
    public void testLoadBundlesFutureCompletesWhenExecutorIsShutDown() throws Exception {
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        executor.shutdownNow();

        PulsarService pulsar = mock(PulsarService.class);
        MetadataStoreExtended store = mock(MetadataStoreExtended.class);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        when(pulsar.getLocalMetadataStore()).thenReturn(store);
        when(pulsar.getConfigurationMetadataStore()).thenReturn(store);
        when(pulsar.getExecutor()).thenReturn(executor);

        PulsarResources resources = mock(PulsarResources.class);
        when(pulsar.getPulsarResources()).thenReturn(resources);
        LocalPoliciesResources localPolicies = mock(LocalPoliciesResources.class);
        when(resources.getLocalPolicies()).thenReturn(localPolicies);
        when(localPolicies.getLocalPoliciesWithVersion(any())).thenReturn(
                CompletableFuture.completedFuture(Optional.empty()));
        NamespaceResources namespaceResources = mock(NamespaceResources.class);
        when(resources.getNamespaceResources()).thenReturn(namespaceResources);
        when(namespaceResources.getPoliciesAsync(any())).thenReturn(
                CompletableFuture.failedFuture(new RuntimeException("metadata store is closing")));

        NamespaceBundleFactory factory = NamespaceBundleFactory.createFactory(pulsar, Hashing.crc32());
        CompletableFuture<NamespaceBundles> future = factory.getBundlesAsync(NamespaceName.get("tenant/ns"));
        try {
            future.get(5, TimeUnit.SECONDS);
            fail("expected the bundles future to fail");
        } catch (TimeoutException e) {
            fail("the bundles future was never completed after the executor was shut down");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof RejectedExecutionException, String.valueOf(e.getCause()));
        }
    }
}
