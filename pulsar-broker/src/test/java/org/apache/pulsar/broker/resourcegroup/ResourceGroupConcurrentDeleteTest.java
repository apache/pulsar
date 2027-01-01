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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.qos.MonotonicClock;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.BytesAndMessagesCount;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupMonitoringClass;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupRefTypes;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ResourceGroupResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsage;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.awaitility.Awaitility;
import org.awaitility.core.ThrowingRunnable;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** Tests for operations racing with resource group deletion. */
public class ResourceGroupConcurrentDeleteTest {

    private static final NamespaceName NS = NamespaceName.get("tenant/ns");

    @DataProvider
    public Object[][] references() {
        return new Object[][] {{ResourceGroupRefTypes.Tenants}, {ResourceGroupRefTypes.Namespaces}};
    }

    @Test(dataProvider = "references")
    public void testDeleteBeforeRegistration(ResourceGroupRefTypes type) throws Exception {
        String name = "rg-" + UUID.randomUUID();
        ResourceUsageTopicTransportManager transport = mock(ResourceUsageTopicTransportManager.class);
        try (ResourceGroupService service = newServiceWithMockedPulsar(transport)) {
            service.resourceGroupCreate(name, newRGConfig());
            ResourceGroup group = service.getResourceGroupInternal(name);
            ResourceUsage usage = new ResourceUsage();
            usage.setPublish().setBytesPerPeriod(10).setMessagesPerPeriod(1);
            // An in-flight report makes delete wait in markDeleted() after it counted zero references.
            Lock lock = group.getMonitoredEntity(ResourceGroupMonitoringClass.Publish).usageFromOtherBrokersLock;
            CompletableFuture<Void> report;
            CompletableFuture<Void> deletion;
            CompletableFuture<Void> registration;
            lock.lock();
            try {
                report = runUntilBlockedOrDone(() -> group.rgResourceUsageListener("broker", usage));
                deletion = runUntilBlockedOrDone(() -> service.resourceGroupDelete(name));
                registration = runUntilBlockedOrDone(() -> register(service, name, type));
            } finally {
                lock.unlock();
            }
            report.get(10, TimeUnit.SECONDS);
            deletion.get(10, TimeUnit.SECONDS);
            assertThatThrownBy(() -> registration.get(10, TimeUnit.SECONDS))
                    .cause().isInstanceOf(PulsarAdminException.class).hasMessageContaining("does not exist");
            assertThat(service.getNamespaceResourceGroup(NS)).isNull();
            assertThat(service.isSchedulersRunning()).isFalse();
            assertThat(incrementUsage(service)).isFalse();
            verifyNoInteractions(transport);

            service.resourceGroupCreate(name, newRGConfig());
            register(service, name, type);
            verifyRegistration(service, name, type);
        }
    }

    @Test(dataProvider = "references")
    public void testRegistrationBeforeDelete(ResourceGroupRefTypes type) throws Exception {
        String name = "rg-" + UUID.randomUUID();
        try (ResourceGroupService service = spy(newServiceWithMockedPulsar())) {
            service.resourceGroupCreate(name, newRGConfig());
            CountDownLatch resume = new CountDownLatch(1);
            // Only pause the first lookup, after registration has already found the group.
            doAnswer(invocation -> {
                Object group = invocation.callRealMethod();
                resume.await();
                return group;
            }).doCallRealMethod().when(service).getResourceGroupInternal(name);
            CompletableFuture<Void> registration;
            CompletableFuture<Void> deletion;
            try {
                registration = runUntilBlockedOrDone(() -> register(service, name, type));
                deletion = runUntilBlockedOrDone(() -> service.resourceGroupDelete(name));
            } finally {
                resume.countDown();
            }
            registration.get(10, TimeUnit.SECONDS);
            assertThatThrownBy(() -> deletion.get(10, TimeUnit.SECONDS))
                    .cause().isInstanceOf(PulsarAdminException.class).hasMessageContaining("still has");
            verifyRegistration(service, name, type);
        }
    }

    @Test(dataProvider = "references")
    public void testDeleteDuringLastUnregister(ResourceGroupRefTypes type) throws Exception {
        String name = "rg-" + UUID.randomUUID();
        ResourceUsageTopicTransportManager transport = mock(ResourceUsageTopicTransportManager.class);
        try (ResourceGroupService service = newServiceWithMockedPulsar(transport)) {
            service.resourceGroupCreate(name, newRGConfig());
            register(service, name, type);
            ResourceGroup original = service.getResourceGroupInternal(name);
            // The last reference is gone, but the transport still removes handlers by group name.
            CountDownLatch resume = new CountDownLatch(1);
            doAnswer(invocation -> {
                resume.await();
                return null;
            }).when(transport).unregisterResourceUsageConsumer(original.ruConsumer);
            CompletableFuture<Void> unregistration;
            CompletableFuture<Void> deletion;
            try {
                unregistration = runUntilBlockedOrDone(() -> unregister(service, name, type));
                deletion = runUntilBlockedOrDone(() -> {
                    service.resourceGroupDelete(name);
                    service.resourceGroupCreate(name, newRGConfig());
                    register(service, name, type);
                });
            } finally {
                resume.countDown();
            }
            unregistration.get(10, TimeUnit.SECONDS);
            deletion.get(10, TimeUnit.SECONDS);
            verifyRegistration(service, name, type);
        }
    }

    private static void verifyRegistration(ResourceGroupService service, String name,
                                           ResourceGroupRefTypes type) throws PulsarAdminException {
        assertThat(service.isSchedulersRunning()).isTrue();
        assertThat(incrementUsage(service)).isTrue();
        assertThat(service.getResourceGroupInternal(name)
                .getLocalUsageStats(ResourceGroupMonitoringClass.Publish).bytes).isEqualTo(10);
        unregister(service, name, type);
        assertThat(incrementUsage(service)).isFalse();
        assertThat(service.isSchedulersRunning()).isFalse();
        service.resourceGroupDelete(name);
    }

    private static void unregister(ResourceGroupService service, String name,
                                   ResourceGroupRefTypes type) throws PulsarAdminException {
        if (type == ResourceGroupRefTypes.Tenants) {
            service.unRegisterTenant(name, NS.getTenant());
        } else {
            service.unRegisterNameSpace(name, NS);
        }
    }

    private static void register(ResourceGroupService service, String name,
                                 ResourceGroupRefTypes type) throws PulsarAdminException {
        if (type == ResourceGroupRefTypes.Tenants) {
            service.registerTenant(name, NS.getTenant());
        } else {
            service.registerNameSpace(name, NS);
        }
    }

    private static boolean incrementUsage(ResourceGroupService service) throws PulsarAdminException {
        BytesAndMessagesCount count = new BytesAndMessagesCount();
        count.bytes = 10;
        count.messages = 1;
        return service.incrementUsage(NS.getTenant(), NS.getLocalName(), ResourceGroupMonitoringClass.Publish, count);
    }

    // Let each operation reach its lock or latch before starting the next one. On a broken
    // implementation the competing operation may finish instead, so also check the result.
    private static CompletableFuture<Void> runUntilBlockedOrDone(ThrowingRunnable action) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                action.run();
                result.complete(null);
            } catch (Throwable t) {
                result.completeExceptionally(t);
            }
        }, "resource-group-operation");
        thread.setDaemon(true);
        thread.start();
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> result.isDone()
                || thread.getState() == Thread.State.WAITING);
        return result;
    }

    @Test
    public void testResourceGroupUpdateDuringDeleteDoesNotThrowNpe() throws Exception {
        final String rgName = "rgConcurrentDelete-" + UUID.randomUUID();
        final ResourceGroupService rgs = newServiceWithMockedPulsar();
        try {
            rgs.resourceGroupCreate(rgName, newRGConfig());
            simulateDeleteWindow(rgs, rgName);
            assertThatThrownBy(() -> rgs.resourceGroupUpdate(rgName, newRGConfig()))
                    .as("update of a resource group that is being deleted")
                    .isInstanceOf(PulsarAdminException.class)
                    .hasMessageContaining("does not exist");
        } finally {
            rgs.close();
        }
    }

    @Test
    public void testGetPublishRateLimitersDuringDeleteDoesNotThrowNpe() throws Exception {
        final String rgName = "rgConcurrentDeleteRead-" + UUID.randomUUID();
        final ResourceGroupService rgs = newServiceWithMockedPulsar();
        try {
            rgs.resourceGroupCreate(rgName, newRGConfig());
            simulateDeleteWindow(rgs, rgName);
            assertThatThrownBy(() -> rgs.getPublishRateLimiters(rgName))
                    .as("publish rate read of a resource group that is being deleted")
                    .isInstanceOf(PulsarAdminException.class)
                    .hasMessageContaining("does not exist");
        } finally {
            rgs.close();
        }
    }

    /** Puts the group in the state resourceGroupDelete leaves it in before removing it from the map. */
    private static void simulateDeleteWindow(ResourceGroupService rgs, String rgName) {
        final ResourceGroup rg = rgs.getResourceGroupInternal(rgName);
        assertThat(rg).as("resource group " + rgName).isNotNull();
        rg.resourceGroupPublishLimiter = null;
    }

    /**
     * Builds a {@link ResourceGroupService} on a mocked {@link PulsarService}: enough of the metadata-store
     * wiring for the config listeners to initialize against empty lists, and an executor that runs tasks
     * inline, so no broker or metadata store is needed for this test.
     */
    private static ResourceGroupService newServiceWithMockedPulsar() {
        return newServiceWithMockedPulsar(mock(ResourceUsageTopicTransportManager.class));
    }

    private static ResourceGroupService newServiceWithMockedPulsar(ResourceUsageTopicTransportManager transport) {
        final PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        when(pulsar.getMonotonicClock()).thenReturn(mock(MonotonicClock.class));

        final ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        doAnswer(invocation -> {
            invocation.getArgument(0, Runnable.class).run();
            return null;
        }).when(executor).execute(any(Runnable.class));
        when(pulsar.getExecutor()).thenReturn(executor);

        final PulsarResources resources = mock(PulsarResources.class);
        when(pulsar.getPulsarResources()).thenReturn(resources);

        final MetadataStore rgStore = mock(MetadataStore.class);
        when(rgStore.registerCancellableListener(any())).thenReturn(() -> {
        });
        final ResourceGroupResources rgResources = mock(ResourceGroupResources.class);
        when(rgResources.getStore()).thenReturn(rgStore);
        when(rgResources.listResourceGroupsAsync())
                .thenReturn(CompletableFuture.completedFuture(Collections.emptyList()));
        when(resources.getResourcegroupResources()).thenReturn(rgResources);

        final MetadataStore nsStore = mock(MetadataStore.class);
        when(nsStore.registerCancellableListener(any())).thenReturn(() -> {
        });
        final NamespaceResources nsResources = mock(NamespaceResources.class);
        when(nsResources.getStore()).thenReturn(nsStore);
        when(resources.getNamespaceResources()).thenReturn(nsResources);

        final TenantResources tenantResources = mock(TenantResources.class);
        when(tenantResources.listTenantsAsync())
                .thenReturn(CompletableFuture.completedFuture(Collections.emptyList()));
        when(resources.getTenantResources()).thenReturn(tenantResources);

        final ResourceQuotaCalculator unusedQuotaCalculator = new ResourceQuotaCalculator() {
            @Override
            public boolean needToReportLocalUsage(long currentBytesUsed, long lastReportedBytes,
                                                  long currentMessagesUsed, long lastReportedMessages,
                                                  long lastReportTimeMSecsSinceEpoch) {
                return false;
            }

            @Override
            public long computeLocalQuota(long confUsage, long myUsage, long[] allUsages) {
                return 0;
            }
        };
        return new ResourceGroupService(pulsar, TimeUnit.MILLISECONDS, transport, unusedQuotaCalculator);
    }

    private static org.apache.pulsar.common.policies.data.ResourceGroup newRGConfig() {
        final org.apache.pulsar.common.policies.data.ResourceGroup config =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        config.setPublishRateInMsgs(0);
        config.setPublishRateInBytes(0L);
        config.setDispatchRateInMsgs(0);
        config.setDispatchRateInBytes(0L);
        return config;
    }
}