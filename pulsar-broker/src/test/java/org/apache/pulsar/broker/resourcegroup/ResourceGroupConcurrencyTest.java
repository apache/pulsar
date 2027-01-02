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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import io.netty.channel.embedded.EmbeddedChannel;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Delayed;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.qos.DefaultMonotonicClock;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ResourceGroupResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.Policies;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

public class ResourceGroupConcurrencyTest {

    private static PulsarResources mockPulsarResources(MetadataStore metadataStore) {
        PulsarResources pulsarResources = mock(PulsarResources.class);
        NamespaceResources namespaceResources = mock(NamespaceResources.class);
        TenantResources tenantResources = mock(TenantResources.class);
        ResourceGroupResources resourceGroupResources = mock(ResourceGroupResources.class);
        when(pulsarResources.getNamespaceResources()).thenReturn(namespaceResources);
        when(pulsarResources.getTenantResources()).thenReturn(tenantResources);
        when(pulsarResources.getResourcegroupResources()).thenReturn(resourceGroupResources);
        when(namespaceResources.getStore()).thenReturn(metadataStore);
        when(tenantResources.getStore()).thenReturn(metadataStore);
        when(resourceGroupResources.getStore()).thenReturn(metadataStore);
        when(tenantResources.listTenantsAsync())
                .thenReturn(CompletableFuture.completedFuture(Collections.emptyList()));
        when(resourceGroupResources.listResourceGroupsAsync())
                .thenReturn(CompletableFuture.completedFuture(Collections.emptyList()));
        return pulsarResources;
    }

    private static PulsarService mockPulsarService(ScheduledExecutorService executor,
                                                   PulsarResources pulsarResources) {
        PulsarService pulsar = mock(PulsarService.class);
        ServiceConfiguration config = new ServiceConfiguration();
        config.setResourceUsageTransportPublishIntervalInSecs(500);
        when(pulsar.getExecutor()).thenReturn(executor);
        when(pulsar.getConfiguration()).thenReturn(config);
        when(pulsar.getPulsarResources()).thenReturn(pulsarResources);
        when(pulsar.getMonotonicClock()).thenReturn(new DefaultMonotonicClock());
        return pulsar;
    }

    @Test(timeOut = 30000)
    public void testNamespaceUpdatesAreSerialized() throws Exception {
        MetadataStore metadataStore = mock(MetadataStore.class);
        when(metadataStore.registerCancellableListener(any())).thenReturn(() -> { });
        PulsarResources pulsarResources = mockPulsarResources(metadataStore);
        NamespaceResources namespaceResources = pulsarResources.getNamespaceResources();
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        PulsarService pulsar = mockPulsarService(executor, pulsarResources);
        try {
            NamespaceName ns = NamespaceName.get("test-tenant/test-namespace");
            Policies oldPolicy = new Policies();
            oldPolicy.resource_group_name = "rg-old";
            Policies newPolicy = new Policies();
            newPolicy.resource_group_name = "rg-new";

            CompletableFuture<Optional<Policies>> firstRead = new CompletableFuture<>();
            AtomicInteger readCount = new AtomicInteger();
            when(namespaceResources.getPoliciesAsync(ns)).thenAnswer(invocation ->
                    readCount.getAndIncrement() == 0
                            ? firstRead
                            : CompletableFuture.completedFuture(Optional.of(newPolicy)));

            ResourceGroupService rgService = mock(ResourceGroupService.class);
            when(rgService.getPulsar()).thenReturn(pulsar);
            ResourceGroup oldRg = new ResourceGroup(rgService, "rg-old",
                    new org.apache.pulsar.common.policies.data.ResourceGroup());
            ResourceGroup newRg = new ResourceGroup(rgService, "rg-new",
                    new org.apache.pulsar.common.policies.data.ResourceGroup());
            Map<String, ResourceGroup> groups = Map.of("rg-old", oldRg, "rg-new", newRg);
            Map<NamespaceName, ResourceGroup> registrations = new ConcurrentHashMap<>();
            AtomicInteger registrationOps = new AtomicInteger();
            when(rgService.getNamespaceResourceGroup(ns)).thenAnswer(invocation -> registrations.get(ns));
            doAnswer(invocation -> {
                registrations.put(invocation.getArgument(1), groups.get(invocation.getArgument(0)));
                registrationOps.incrementAndGet();
                return null;
            }).when(rgService).registerNameSpace(any(), any());
            doAnswer(invocation -> {
                registrations.remove(invocation.getArgument(1));
                registrationOps.incrementAndGet();
                return null;
            }).when(rgService).unRegisterNameSpace(any(), any());

            ResourceGroupNamespaceConfigListener listener = new ResourceGroupNamespaceConfigListener(
                    rgService, pulsar, mock(ResourceGroupConfigListener.class));
            Notification notification = new Notification(NotificationType.Modified,
                    "/admin/policies/test-tenant/test-namespace");
            listener.accept(notification);
            listener.accept(notification);

            // Let a callback for the newer policies run before the older read completes.
            executor.submit(() -> { }).get(5, TimeUnit.SECONDS);
            firstRead.complete(Optional.of(oldPolicy));

            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> registrationOps.get() == 3);
            assertNotNull(registrations.get(ns));
            assertEquals(registrations.get(ns).resourceGroupName, "rg-new");
            listener.close();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test(timeOut = 30000)
    public void testNamespaceUpdateCanEnqueueAnotherUpdate() {
        MetadataStore metadataStore = mock(MetadataStore.class);
        when(metadataStore.registerCancellableListener(any())).thenReturn(() -> { });
        PulsarResources pulsarResources = mockPulsarResources(metadataStore);
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        PulsarService pulsar = mockPulsarService(executor, pulsarResources);
        ResourceGroupService rgService = mock(ResourceGroupService.class);
        try (ResourceGroupNamespaceConfigListener listener = new ResourceGroupNamespaceConfigListener(
                rgService, pulsar, mock(ResourceGroupConfigListener.class))) {
            NamespaceName ns = NamespaceName.get("test-tenant/reentrant-namespace");
            Notification notification = new Notification(NotificationType.Modified,
                    "/admin/policies/test-tenant/reentrant-namespace");
            CompletableFuture<Optional<Policies>> firstRead = new CompletableFuture<>();
            AtomicInteger readCount = new AtomicInteger();
            when(pulsarResources.getNamespaceResources().getPoliciesAsync(ns)).thenAnswer(invocation -> {
                if (readCount.getAndIncrement() == 0) {
                    listener.accept(notification);
                    return firstRead;
                }
                return CompletableFuture.completedFuture(Optional.of(new Policies()));
            });

            listener.accept(notification);
            assertEquals(readCount.get(), 1);
            firstRead.complete(Optional.of(new Policies()));
            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .untilAsserted(() -> verify(rgService, times(2)).getNamespaceResourceGroup(ns));
        } finally {
            executor.shutdownNow();
        }
    }

    @Test(timeOut = 30000)
    public void testNamespaceUpdateContinuesAfterReadFailure() throws Exception {
        MetadataStore metadataStore = mock(MetadataStore.class);
        when(metadataStore.registerCancellableListener(any())).thenReturn(() -> { });
        PulsarResources pulsarResources = mockPulsarResources(metadataStore);
        NamespaceResources namespaceResources = pulsarResources.getNamespaceResources();
        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        PulsarService pulsar = mockPulsarService(executor, pulsarResources);
        try {
            NamespaceName ns = NamespaceName.get("test-tenant/failure-namespace");
            Policies newPolicy = new Policies();
            newPolicy.resource_group_name = "rg-new";
            CompletableFuture<Optional<Policies>> firstRead = new CompletableFuture<>();
            AtomicInteger readCount = new AtomicInteger();
            when(namespaceResources.getPoliciesAsync(ns)).thenAnswer(invocation ->
                    readCount.getAndIncrement() == 0
                            ? firstRead
                            : CompletableFuture.completedFuture(Optional.of(newPolicy)));

            ResourceGroupService rgService = mock(ResourceGroupService.class);
            when(rgService.getPulsar()).thenReturn(pulsar);
            ResourceGroup newRg = new ResourceGroup(rgService, "rg-new",
                    new org.apache.pulsar.common.policies.data.ResourceGroup());
            Map<NamespaceName, ResourceGroup> registrations = new ConcurrentHashMap<>();
            when(rgService.getNamespaceResourceGroup(ns)).thenAnswer(invocation -> registrations.get(ns));
            doAnswer(invocation -> {
                registrations.put(invocation.getArgument(1), newRg);
                return null;
            }).when(rgService).registerNameSpace(any(), any());

            ResourceGroupNamespaceConfigListener listener = new ResourceGroupNamespaceConfigListener(
                    rgService, pulsar, mock(ResourceGroupConfigListener.class));
            Notification notification = new Notification(NotificationType.Modified,
                    "/admin/policies/test-tenant/failure-namespace");
            listener.accept(notification);
            listener.accept(notification);
            assertEquals(readCount.get(), 1);
            firstRead.completeExceptionally(new RuntimeException("read failed"));

            Awaitility.await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> registrations.get(ns) != null);
            assertEquals(registrations.get(ns).resourceGroupName, "rg-new");
            listener.close();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void testRetryResourceGroupLoadRegistersNamespace() throws Exception {
        MetadataStore store = mock(MetadataStore.class);
        when(store.registerCancellableListener(any())).thenReturn(() -> { });
        PulsarResources resources = mockPulsarResources(store);
        EmbeddedChannel channel = new EmbeddedChannel();
        channel.freezeTime();
        PulsarService pulsar = mockPulsarService(channel.eventLoop(), resources);
        try (ResourceGroupService service = new ResourceGroupService(pulsar, TimeUnit.SECONDS,
                mock(ResourceUsageTopicTransportManager.class), new ResourceQuotaCalculatorImpl())) {
            ArgumentCaptor<ResourceGroupConfigListener> listener = ArgumentCaptor.forClass(
                    ResourceGroupConfigListener.class);
            verify(store).registerCancellableListener(listener.capture());
            channel.runPendingTasks();

            ResourceGroupResources groups = resources.getResourcegroupResources();
            when(groups.listResourceGroupsAsync())
                    .thenReturn(CompletableFuture.failedFuture(new MetadataStoreException("list failed")))
                    .thenReturn(CompletableFuture.completedFuture(List.of("rg-new")));
            when(groups.getResourceGroupAsync("rg-new"))
                    .thenReturn(CompletableFuture.failedFuture(new MetadataStoreException("read failed")))
                    .thenReturn(CompletableFuture.completedFuture(
                            Optional.of(new org.apache.pulsar.common.policies.data.ResourceGroup())));
            listener.getValue().accept(new Notification(NotificationType.Created, "/admin/resourcegroups/rg-new"));

            // The namespace policy arrives while the group is missing on this broker.
            NamespaceName ns = NamespaceName.get("test-tenant/test-namespace");
            Policies policies = new Policies();
            policies.resource_group_name = "rg-new";
            NamespaceResources namespaces = resources.getNamespaceResources();
            when(resources.getTenantResources().listTenantsAsync())
                    .thenReturn(CompletableFuture.completedFuture(List.of(ns.getTenant())));
            when(namespaces.listNamespacesAsync(ns.getTenant()))
                    .thenReturn(CompletableFuture.completedFuture(List.of(ns.getLocalName())));
            when(namespaces.namespaceExistsAsync(ns)).thenReturn(CompletableFuture.completedFuture(true));
            when(namespaces.getPoliciesAsync(ns)).thenReturn(CompletableFuture.completedFuture(Optional.of(policies)));
            listener.getValue().getRgNamespaceConfigListener().accept(
                    new Notification(NotificationType.Modified, "/admin/policies/" + ns));
            channel.runPendingTasks();
            verify(namespaces).getPoliciesAsync(ns);
            assertNull(service.getNamespaceResourceGroup(ns));

            // Recover both reads without sending another notification.
            runResourceGroupRetry(channel);
            verify(groups).getResourceGroupAsync("rg-new");
            assertNull(service.resourceGroupGet("rg-new"));
            runResourceGroupRetry(channel);
            assertNotNull(service.resourceGroupGet("rg-new"));
            assertNotNull(service.getNamespaceResourceGroup(ns));
            assertEquals(service.getNamespaceResourceGroup(ns).resourceGroupName, "rg-new");
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    @Test
    public void testRetryResourceGroupLoadSupersededByNotificationOrClose() {
        MetadataStore store = mock(MetadataStore.class);
        when(store.registerCancellableListener(any())).thenReturn(() -> { });
        PulsarResources resources = mockPulsarResources(store);
        ResourceGroupResources groups = resources.getResourcegroupResources();
        EmbeddedChannel channel = new EmbeddedChannel();
        channel.freezeTime();
        PulsarService pulsar = mockPulsarService(channel.eventLoop(), resources);
        Notification changed = new Notification(NotificationType.ChildrenChanged, "/admin/resourcegroups");
        try {
            try (var listener = new ResourceGroupConfigListener(mock(ResourceGroupService.class), pulsar)) {
                channel.runPendingTasks();
                CompletableFuture<List<String>> pending = new CompletableFuture<>();
                when(groups.listResourceGroupsAsync()).thenReturn(pending)
                        .thenReturn(CompletableFuture.completedFuture(List.of()));

                // A second notification can recover the failed load before its retry fires.
                listener.accept(changed);
                listener.accept(changed);
                pending.completeExceptionally(new MetadataStoreException("list failed"));
                channel.runPendingTasks();
                verify(resources.getTenantResources(), times(2)).listTenantsAsync();
                runResourceGroupRetry(channel);
                verify(groups, times(3)).listResourceGroupsAsync();

                when(groups.listResourceGroupsAsync())
                        .thenReturn(CompletableFuture.failedFuture(new MetadataStoreException("list failed")));
                listener.accept(changed);
            }
            runResourceGroupRetry(channel);
            verify(groups, times(4)).listResourceGroupsAsync();
        } finally {
            channel.finishAndReleaseAll();
        }
    }

    private static void runResourceGroupRetry(EmbeddedChannel channel) {
        channel.advanceTimeBy(1, TimeUnit.MINUTES);
        channel.runScheduledPendingTasks();
        channel.runPendingTasks();
    }

    @Test(timeOut = 30000)
    public void testRegisterDuringSchedulerStopKeepsRunningTasks() throws Exception {
        MetadataStore metadataStore = mock(MetadataStore.class);
        when(metadataStore.registerCancellableListener(any())).thenReturn(() -> { });
        PulsarResources pulsarResources = mockPulsarResources(metadataStore);
        ControllableScheduledExecutor executor = new ControllableScheduledExecutor();
        PulsarService pulsar = mockPulsarService(executor, pulsarResources);
        ResourceUsageTopicTransportManager transportManager = mock(ResourceUsageTopicTransportManager.class);
        ResourceGroupService service = new ResourceGroupService(pulsar, TimeUnit.SECONDS,
                transportManager, new ResourceQuotaCalculatorImpl());
        try {
            NamespaceName firstNamespace = NamespaceName.get("test-tenant/first-namespace");
            NamespaceName secondNamespace = NamespaceName.get("test-tenant/second-namespace");
            service.resourceGroupCreate("rg", new org.apache.pulsar.common.policies.data.ResourceGroup());
            service.registerNameSpace("rg", firstNamespace);
            assertNotNull(service.getAggregateLocalUsagePeriodicTask());
            assertNotNull(service.getCalculateQuotaPeriodicTask());

            executor.blockNextCancel();
            AtomicReference<Throwable> firstError = new AtomicReference<>();
            AtomicReference<Throwable> secondError = new AtomicReference<>();
            Thread unregisterThread = new Thread(() -> {
                try {
                    service.unRegisterNameSpace("rg", firstNamespace);
                } catch (Throwable t) {
                    firstError.set(t);
                }
            });
            Thread registerThread = new Thread(() -> {
                try {
                    service.registerNameSpace("rg", secondNamespace);
                } catch (Throwable t) {
                    secondError.set(t);
                }
            });

            unregisterThread.start();
            assertTrue(executor.awaitCancelStarted(5, TimeUnit.SECONDS));
            registerThread.start();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (registerThread.isAlive() && registerThread.getState() != Thread.State.BLOCKED
                    && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            executor.allowCancel();

            unregisterThread.join(5000);
            registerThread.join(5000);
            assertFalse(unregisterThread.isAlive());
            assertFalse(registerThread.isAlive());
            assertNull(firstError.get());
            assertNull(secondError.get());
            assertTrue(service.isSchedulersRunning());
            assertNotNull(service.getAggregateLocalUsagePeriodicTask());
            assertNotNull(service.getCalculateQuotaPeriodicTask());
            assertFalse(service.getAggregateLocalUsagePeriodicTask().isCancelled());
            assertFalse(service.getCalculateQuotaPeriodicTask().isCancelled());
        } finally {
            service.close();
            executor.shutdownNow();
        }
    }

    private static final class ControllableScheduledExecutor extends ScheduledThreadPoolExecutor {
        private final CountDownLatch cancelStarted = new CountDownLatch(1);
        private final CountDownLatch allowCancelLatch = new CountDownLatch(1);
        private final AtomicInteger blockedCancels = new AtomicInteger();

        private ControllableScheduledExecutor() {
            super(1);
        }

        void blockNextCancel() {
            blockedCancels.set(1);
        }

        boolean awaitCancelStarted(long timeout, TimeUnit unit) throws InterruptedException {
            return cancelStarted.await(timeout, unit);
        }

        void allowCancel() {
            allowCancelLatch.countDown();
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay, long period,
                                                      TimeUnit unit) {
            ScheduledFuture<?> delegate = super.scheduleAtFixedRate(command, initialDelay, period, unit);
            return new DelegatingScheduledFuture<>(delegate, this);
        }

        private void beforeCancel() {
            if (blockedCancels.compareAndSet(1, 0)) {
                cancelStarted.countDown();
                try {
                    if (!allowCancelLatch.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Timed out waiting to continue cancellation");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
        }
    }

    private static final class DelegatingScheduledFuture<T> implements ScheduledFuture<T> {
        private final ScheduledFuture<T> delegate;
        private final ControllableScheduledExecutor executor;

        private DelegatingScheduledFuture(ScheduledFuture<T> delegate, ControllableScheduledExecutor executor) {
            this.delegate = delegate;
            this.executor = executor;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return delegate.getDelay(unit);
        }

        @Override
        public int compareTo(Delayed other) {
            return delegate.compareTo(other);
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            executor.beforeCancel();
            return delegate.cancel(mayInterruptIfRunning);
        }

        @Override
        public boolean isCancelled() {
            return delegate.isCancelled();
        }

        @Override
        public boolean isDone() {
            return delegate.isDone();
        }

        @Override
        public T get() throws ExecutionException, InterruptedException {
            return delegate.get();
        }

        @Override
        public T get(long timeout, TimeUnit unit) throws ExecutionException, InterruptedException, TimeoutException {
            return delegate.get(timeout, unit);
        }
    }
}
