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

    @Test
    public void testResourceGroupRecreatedBetweenListReads() throws Exception {
        MetadataStore store = mock(MetadataStore.class);
        when(store.registerCancellableListener(any())).thenReturn(() -> { });
        PulsarResources resources = mockPulsarResources(store);
        ResourceGroupResources groups = resources.getResourcegroupResources();
        String name = "rg-recreated";
        String path = "/admin/resourcegroups/" + name;
        when(groups.listResourceGroupsAsync()).thenReturn(CompletableFuture.completedFuture(List.of(name, "other")));
        var original = publishRateConfig(100);
        when(groups.getResourceGroupAsync(name)).thenReturn(CompletableFuture.completedFuture(Optional.of(original)));
        when(groups.getResourceGroupAsync("other"))
                .thenReturn(CompletableFuture.completedFuture(Optional.of(original)));
        PulsarService pulsar = mockPulsarService(mock(ScheduledExecutorService.class), resources);
        try (ResourceGroupService service = new ResourceGroupService(pulsar)) {
            ResourceGroupConfigListener listener = getGroupListener(store);
            Notification changed = new Notification(NotificationType.ChildrenChanged, "/admin/resourcegroups");
            listener.accept(changed);
            assertEquals(service.getPublishRateLimiters(name).messages, 100);

            // Both changes have committed before the broker reads the group list again.
            when(groups.getResourceGroupAsync(name))
                    .thenReturn(CompletableFuture.completedFuture(Optional.of(publishRateConfig(999))));
            listener.accept(new Notification(NotificationType.Deleted, path));
            listener.accept(new Notification(NotificationType.Created, path));
            listener.accept(changed);
            assertEquals(service.getPublishRateLimiters(name).messages, 999);
            verify(groups).getResourceGroupAsync("other");
        }
    }

    @Test
    public void testResourceGroupRefreshIgnoresStaleReads() throws Exception {
        MetadataStore store = mock(MetadataStore.class);
        when(store.registerCancellableListener(any())).thenReturn(() -> { });
        PulsarResources resources = mockPulsarResources(store);
        ResourceGroupResources groups = resources.getResourcegroupResources();
        String name = "rg-refresh";
        String path = "/admin/resourcegroups/" + name;
        when(groups.listResourceGroupsAsync()).thenReturn(CompletableFuture.completedFuture(List.of(name)));
        PulsarService pulsar = mockPulsarService(mock(ScheduledExecutorService.class), resources);
        try (ResourceGroupService service = new ResourceGroupService(pulsar)) {
            ResourceGroupConfigListener listener = getGroupListener(store);
            service.resourceGroupCreate(name, publishRateConfig(100));
            Notification created = new Notification(NotificationType.Created, path);
            var delayed = new CompletableFuture<Optional<org.apache.pulsar.common.policies.data.ResourceGroup>>();
            var closing = new CompletableFuture<Optional<org.apache.pulsar.common.policies.data.ResourceGroup>>();
            when(groups.getResourceGroupAsync(name)).thenReturn(delayed)
                    .thenReturn(CompletableFuture.completedFuture(Optional.of(publishRateConfig(999))))
                    .thenReturn(CompletableFuture.completedFuture(Optional.empty()))
                    .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("read failed")))
                    .thenReturn(closing);

            listener.accept(created);
            listener.accept(new Notification(NotificationType.Modified, path));
            assertEquals(service.getPublishRateLimiters(name).messages, 999);
            delayed.complete(Optional.of(publishRateConfig(500)));
            assertEquals(service.getPublishRateLimiters(name).messages, 999);

            // The group can disappear again or the read can fail after the notification.
            listener.accept(created);
            listener.accept(created);
            assertEquals(service.getPublishRateLimiters(name).messages, 999);

            listener.accept(created);
            verify(groups, times(5)).getResourceGroupAsync(name);
            listener.close();
            closing.complete(Optional.of(publishRateConfig(200)));
            assertEquals(service.getPublishRateLimiters(name).messages, 999);
        }
    }

    private static ResourceGroupConfigListener getGroupListener(MetadataStore store) {
        ArgumentCaptor<ResourceGroupConfigListener> captor = ArgumentCaptor.captor();
        verify(store).registerCancellableListener(captor.capture());
        return captor.getValue();
    }

    private static org.apache.pulsar.common.policies.data.ResourceGroup publishRateConfig(int messages) {
        var config = new org.apache.pulsar.common.policies.data.ResourceGroup();
        config.setPublishRateInMsgs(messages);
        config.setPublishRateInBytes(-1L);
        return config;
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
