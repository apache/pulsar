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
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.logging.log4j.Level;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.qos.MonotonicClock;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ResourceGroupResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.Notification;
import org.apache.pulsar.metadata.api.NotificationType;
import org.apache.pulsar.utils.TestLogAppender;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

/**
 * A resource group that a concurrent resourceGroupDelete has already half-deleted (limiter cleared, still in the
 * map) must not turn an update or a publish-rate read into a NullPointerException (issue #28365).
 */
public class ResourceGroupConcurrentDeleteTest {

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

    @Test
    public void testDeleteAfterLastNamespaceUnregisters() throws Exception {
        String name = "rgDeferredDelete-" + UUID.randomUUID();
        NamespaceName ns = NamespaceName.get("tenant/ns");
        try (ResourceGroupService service = newServiceWithMockedPulsar()) {
            ResourceGroupResources resources = service.getPulsar().getPulsarResources().getResourcegroupResources();
            Consumer<Notification> listener = getGroupListener(resources);
            var config = newRGConfig();
            config.setPublishRateInMsgs(100);
            service.resourceGroupCreate(name, config);
            service.registerNameSpace(name, ns);

            // The empty group list arrives before the broker applies the namespace policy change.
            listener.accept(new Notification(NotificationType.ChildrenChanged, "/admin/resourcegroups"));
            assertThat(service.resourceGroupGet(name)).as("group still in use").isNotNull();
            service.unRegisterNameSpace(name, ns);
            assertThat(service.resourceGroupGet(name)).as("deleted group after its last reference").isNull();

            var replacement = newRGConfig();
            replacement.setPublishRateInMsgs(999);
            when(resources.listResourceGroupsAsync()).thenReturn(CompletableFuture.completedFuture(List.of(name)));
            when(resources.getResourceGroupAsync(name))
                    .thenReturn(CompletableFuture.completedFuture(Optional.of(replacement)));
            listener.accept(new Notification(NotificationType.Created, "/admin/resourcegroups/" + name));
            assertThat(service.getPublishRateLimiters(name).messages).isEqualTo(999);
        }
    }

    @Test
    public void testDeleteAfterLastTenantUnregisters() throws Exception {
        String name = "rgDeferredTenantDelete-" + UUID.randomUUID();
        try (ResourceGroupService service = newServiceWithMockedPulsar();
             TestLogAppender logs = TestLogAppender.create(ResourceGroupConfigListener.class)) {
            ResourceGroupResources resources = service.getPulsar().getPulsarResources().getResourcegroupResources();
            Consumer<Notification> listener = getGroupListener(resources);
            service.resourceGroupCreate(name, newRGConfig());
            service.registerTenant(name, "tenant");

            Notification changed = new Notification(NotificationType.ChildrenChanged, "/admin/resourcegroups");
            listener.accept(changed);
            listener.accept(changed);
            assertThat(service.resourceGroupGet(name)).as("tenant still registered").isNotNull();
            service.unRegisterTenant(name, "tenant");
            assertThat(service.resourceGroupGet(name)).as("deleted group after its last tenant").isNull();
            assertThat(logs.getEvents())
                    .filteredOn(event -> event.getLevel() == Level.WARN
                            && name.equals(event.getContextData().getValue("resourceGroup")))
                    .as("one warning for repeated notifications of the same pending delete").hasSize(1);
        }
    }

    @Test
    public void testDeferredDeleteCancelledWhenGroupReappears() throws Exception {
        String name = "rgRecreated-" + UUID.randomUUID();
        NamespaceName ns = NamespaceName.get("tenant/ns");
        try (ResourceGroupService service = newServiceWithMockedPulsar()) {
            ResourceGroupResources resources = service.getPulsar().getPulsarResources().getResourcegroupResources();
            Consumer<Notification> listener = getGroupListener(resources);
            service.resourceGroupCreate(name, newRGConfig());
            service.registerNameSpace(name, ns);
            service.registerTenant(name, "tenant");

            Notification changed = new Notification(NotificationType.ChildrenChanged, "/admin/resourcegroups");
            listener.accept(changed);
            service.unRegisterNameSpace(name, ns);
            assertThat(service.resourceGroupGet(name)).as("tenant still registered").isNotNull();

            when(resources.listResourceGroupsAsync()).thenReturn(CompletableFuture.completedFuture(List.of(name)));
            listener.accept(changed);
            service.unRegisterTenant(name, "tenant");
            assertThat(service.resourceGroupGet(name)).as("group present in metadata again").isNotNull();
            service.resourceGroupDelete(name);
        }
    }

    private static Consumer<Notification> getGroupListener(ResourceGroupResources resources) {
        ArgumentCaptor<Consumer<Notification>> listener = ArgumentCaptor.captor();
        verify(resources.getStore()).registerCancellableListener(listener.capture());
        return listener.getValue();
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
        return new ResourceGroupService(pulsar, TimeUnit.MILLISECONDS, mock(ResourceUsageTopicTransportManager.class),
                unusedQuotaCalculator);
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