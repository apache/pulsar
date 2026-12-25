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
package org.apache.pulsar.broker.resourcegroup;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import lombok.Cleanup;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.common.policies.data.TenantInfo;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore;
import org.apache.pulsar.metadata.impl.FaultInjectionMetadataStore.OperationType;
import org.apache.pulsar.utils.TestLogAppender;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class ResourceGroupNamespaceConfigListenerTest {

    private static final String RESOURCE_GROUP = "rg";
    private static final NamespaceName HEALTHY_NAMESPACE = NamespaceName.get("tenant/healthy");
    private static final NamespaceName FAILING_NAMESPACE = NamespaceName.get("tenant/failing");
    private static final int TIMEOUT_MS = 10_000;

    private FaultInjectionMetadataStore store;
    private NamespaceResources namespaceResources;
    private PulsarService pulsarService;
    private ResourceGroupService rgService;

    @BeforeMethod
    public void setup() throws Exception {
        MetadataStoreExtended localStore =
                MetadataStoreExtended.create("memory:local", MetadataStoreConfig.builder().build());
        store = new FaultInjectionMetadataStore(localStore);

        // Written through separate resources, so that the caches used by the listener start empty
        new TenantResources(localStore, 30).createTenant("tenant", TenantInfo.builder().build());
        NamespaceResources setupResources = new NamespaceResources(localStore, 30);
        Policies policies = new Policies();
        policies.resource_group_name = RESOURCE_GROUP;
        setupResources.createPolicies(HEALTHY_NAMESPACE, policies);
        setupResources.createPolicies(FAILING_NAMESPACE, policies);

        namespaceResources = spy(new NamespaceResources(store, 30));
        PulsarResources pulsarResources = mock(PulsarResources.class);
        doReturn(new TenantResources(store, 30)).when(pulsarResources).getTenantResources();
        doReturn(namespaceResources).when(pulsarResources).getNamespaceResources();
        pulsarService = mock(PulsarService.class);
        doReturn(pulsarResources).when(pulsarService).getPulsarResources();
        rgService = mock(ResourceGroupService.class);
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() throws Exception {
        if (store != null) {
            store.close();
            store = null;
        }
    }

    @Test
    public void testNamespaceIsRegisteredAfterExistsCheckFailed() throws Exception {
        @Cleanup("shutdownNow")
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        doReturn(executor).when(pulsarService).getExecutor();
        @Cleanup
        TestLogAppender logAppender = TestLogAppender.create(ResourceGroupNamespaceConfigListener.class);
        failExistsChecks(2);

        @Cleanup
        ResourceGroupNamespaceConfigListener listener = newListener();

        verify(rgService, timeout(TIMEOUT_MS)).registerNameSpace(RESOURCE_GROUP, HEALTHY_NAMESPACE);
        verify(rgService, timeout(TIMEOUT_MS)).registerNameSpace(RESOURCE_GROUP, FAILING_NAMESPACE);
        assertThat(logAppender.getEvents())
                .as("each failed check is logged with the name of the namespace, only the first with a stack trace")
                .filteredOn(event -> event.getLevel() == Level.WARN
                        && ResourceGroupNamespaceConfigListener.class.getName().equals(event.getLoggerName()))
                .extracting(event -> event.getContextData().<Object>getValue("namespace").toString(),
                        event -> event.getThrown() != null)
                .containsExactly(tuple(FAILING_NAMESPACE.toString(), true),
                        tuple(FAILING_NAMESPACE.toString(), false));
    }

    @Test
    public void testReloadDoesNotAddRetryWhileOneIsPending() throws Exception {
        ScheduledExecutorService executor = mockExecutor();
        failExistsChecks(2);
        @Cleanup
        ResourceGroupNamespaceConfigListener listener = newListener();
        Runnable retry = getOnlyScheduledRetry(executor);

        listener.reloadAllNamespaceResourceGroups();
        verify(namespaceResources, timeout(TIMEOUT_MS).times(2)).namespaceExistsAsync(FAILING_NAMESPACE);

        retry.run();
        verify(rgService, timeout(TIMEOUT_MS)).registerNameSpace(RESOURCE_GROUP, FAILING_NAMESPACE);
        getOnlyScheduledRetry(executor);
    }

    @Test
    public void testPendingRetryDoesNothingAfterClose() throws Exception {
        ScheduledFuture<?> scheduledRetry = mock(ScheduledFuture.class);
        ScheduledExecutorService executor = mockExecutor(() -> scheduledRetry);
        failExistsChecks(1);
        ResourceGroupNamespaceConfigListener listener = newListener();
        Runnable retry = getOnlyScheduledRetry(executor);

        listener.close();
        // A retry that stays in the executor would delay the shutdown of the broker
        verify(scheduledRetry, timeout(TIMEOUT_MS).atLeastOnce()).cancel(false);
        // The retry may already be running when it is cancelled
        retry.run();

        // The only check is the one that failed before the listener was closed
        verify(namespaceResources).namespaceExistsAsync(FAILING_NAMESPACE);
        verify(rgService, never()).registerNameSpace(RESOURCE_GROUP, FAILING_NAMESPACE);
    }

    @Test
    public void testRetryScheduledDuringCloseIsCancelled() throws Exception {
        AtomicReference<ResourceGroupNamespaceConfigListener> listener = new AtomicReference<>();
        ScheduledFuture<?> scheduledRetry = mock(ScheduledFuture.class);
        // close() runs before the retry is recorded as pending, so it can't cancel it
        mockExecutor(() -> {
            listener.get().close();
            return scheduledRetry;
        });
        listener.set(newListener());

        failExistsChecks(1);
        listener.get().reloadAllNamespaceResourceGroups();

        verify(scheduledRetry, timeout(TIMEOUT_MS)).cancel(false);
    }

    private ResourceGroupNamespaceConfigListener newListener() {
        return new ResourceGroupNamespaceConfigListener(rgService, pulsarService,
                mock(ResourceGroupConfigListener.class));
    }

    private void failExistsChecks(int count) {
        for (int i = 0; i < count; i++) {
            store.failConditional(new MetadataStoreException("injected failure"), (op, path) ->
                    op == OperationType.EXISTS && path.equals("/admin/policies/" + FAILING_NAMESPACE));
        }
    }

    private ScheduledExecutorService mockExecutor() {
        return mockExecutor(() -> mock(ScheduledFuture.class));
    }

    // Runs tasks directly, but only records the scheduled ones, so that a test decides when a retry runs
    private ScheduledExecutorService mockExecutor(Supplier<ScheduledFuture<?>> schedule) {
        ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        doAnswer(invocation -> {
            invocation.getArgument(0, Runnable.class).run();
            return null;
        }).when(executor).execute(any());
        doAnswer(invocation -> schedule.get()).when(executor).schedule(any(Runnable.class), anyLong(), any());
        doReturn(executor).when(pulsarService).getExecutor();
        return executor;
    }

    private static Runnable getOnlyScheduledRetry(ScheduledExecutorService executor) {
        ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
        verify(executor, timeout(TIMEOUT_MS)).schedule(retry.capture(), anyLong(), any());
        return retry.getValue();
    }
}
