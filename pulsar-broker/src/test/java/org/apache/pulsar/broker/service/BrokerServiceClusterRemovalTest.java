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
package org.apache.pulsar.broker.service;

import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import java.util.Optional;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.service.ConsumedLedgersCheckSchedulerTest.ManualScheduler;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.admin.Namespaces;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.common.naming.NamespaceBundleFactory;
import org.apache.pulsar.common.naming.NamespaceBundles;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.apache.pulsar.utils.TestLogAppender;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker", timeOut = 30000)
public class BrokerServiceClusterRemovalTest {

    private static final NamespaceName NAMESPACE = NamespaceName.get("tenant/ns");

    private PolicyStore store;
    private PulsarTestContext context;
    private NamespaceResources resources;
    private NamespaceBundleFactory factory;
    private ManualScheduler scheduler;

    private static class PolicyStore extends LocalMemoryMetadataStore {
        PolicyStore() throws MetadataStoreException {
            super("memory:local", MetadataStoreConfig.builder().build());
        }

        void notifyPolicyUpdate() throws Exception {
            receivedNotification(new Notification(NotificationType.Modified, "/admin/policies/" + NAMESPACE))
                    .get(5, SECONDS);
        }
    }

    @BeforeMethod
    public void setup() throws Exception {
        store = new PolicyStore();
        context = PulsarTestContext.builderForNonStartableContext().configurationMetadataStore(store)
                .registerCloseable(store).useTestPulsarResources().spyByDefault().build();
        var pulsar = context.getPulsarService();
        doReturn(PulsarService.State.Started).when(pulsar).getState();
        // Run immediate work inline so all callbacks have run when the notification returns.
        scheduler = new ManualScheduler();
        doAnswer(invocation -> {
            invocation.<Runnable>getArgument(0).run();
            return null;
        }).when(scheduler.executor()).execute(any(Runnable.class));
        doReturn(scheduler.executor()).when(pulsar).getExecutor();

        Policies removed = new Policies();
        removed.replication_clusters.add("remote");
        resources = pulsar.getPulsarResources().getNamespaceResources();
        doReturn(completedFuture(Optional.of(removed))).when(resources).getPoliciesAsync(NAMESPACE);
        factory = mock(NamespaceBundleFactory.class);
        when(pulsar.getNamespaceService().getNamespaceBundleFactory()).thenReturn(factory);
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        if (context != null) {
            context.close();
        }
    }

    @DataProvider
    public Object[][] failedReads() {
        return new Object[][]{{"bundles", false}, {"ownership", false}, {"ownership", true}};
    }

    @Test(dataProvider = "failedReads")
    public void testRetryBundleUnloadAfterMetadataFailure(String read, boolean clusterAddedBack) throws Exception {
        var pulsar = context.getPulsarService();
        var namespaceService = pulsar.getNamespaceService();
        var bundles = new NamespaceBundles(NAMESPACE, factory, Optional.empty());
        var bundle = bundles.getFullBundle();
        var failure = new MetadataStoreException("Failed to read " + read);
        if (read.equals("bundles")) {
            when(factory.getBundlesAsync(NAMESPACE)).thenReturn(failedFuture(failure))
                    .thenReturn(completedFuture(bundles));
            when(namespaceService.isNamespaceBundleOwned(bundle)).thenReturn(completedFuture(true));
        } else {
            when(factory.getBundlesAsync(NAMESPACE)).thenReturn(completedFuture(bundles));
            when(namespaceService.isNamespaceBundleOwned(bundle)).thenReturn(failedFuture(failure))
                    .thenReturn(completedFuture(true));
        }
        var admin = mock(PulsarAdmin.class);
        var namespaces = mock(Namespaces.class);
        doReturn(admin).when(pulsar).getAdminClient();
        when(admin.namespaces()).thenReturn(namespaces);
        when(namespaces.unloadNamespaceBundleAsync(NAMESPACE.toString(), bundle.getBundleRange()))
                .thenReturn(completedFuture(null));

        try (var logs = TestLogAppender.create(BrokerService.class)) {
            store.notifyPolicyUpdate();
            verify(factory).getBundlesAsync(NAMESPACE);
            if (read.equals("ownership")) {
                verify(namespaceService).isNamespaceBundleOwned(bundle);
            }
            verifyNoInteractions(namespaces);
            assertThat(scheduler.pendingCount()).as("retry after a failed %s read", read).isOne();
            assertThat(scheduler.nextDelayNanos()).isPositive();
            assertThat(logs.getEvents()).anyMatch(event ->
                    FutureUtil.unwrapCompletionException(event.getThrown()) == failure);
        }

        Policies current = new Policies();
        current.replication_clusters.add(clusterAddedBack ? pulsar.getConfig().getClusterName() : "remote");
        doReturn(completedFuture(Optional.of(current))).when(resources).refreshAndGetPoliciesAsync(NAMESPACE);
        scheduler.runNext();

        if (clusterAddedBack) {
            verifyNoInteractions(namespaces);
        } else {
            verify(namespaces).unloadNamespaceBundleAsync(NAMESPACE.toString(), bundle.getBundleRange());
        }
        assertThat(scheduler.pendingCount()).isZero();
    }

    @Test
    public void testRepeatedFailuresShareOneRetryAndShutdownCancelsIt() throws Exception {
        when(factory.getBundlesAsync(NAMESPACE)).thenReturn(failedFuture(new MetadataStoreException("bundles")));
        store.notifyPolicyUpdate();
        store.notifyPolicyUpdate();
        assertThat(scheduler.pendingCount()).isOne();

        doReturn(failedFuture(new MetadataStoreException("policies")))
                .when(resources).refreshAndGetPoliciesAsync(NAMESPACE);
        scheduler.runNext();
        assertThat(scheduler.pendingCount()).as("retry after a failed policy refresh").isOne();
        assertThat(scheduler.nextDelayNanos()).isPositive();

        context.getPulsarService().close();
        assertThat(scheduler.pendingCount()).isZero();
    }
}
