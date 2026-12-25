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
import static org.mockito.Mockito.when;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.snapshots.CounterSnapshot;
import io.prometheus.metrics.model.snapshots.Labels;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import java.util.Collections;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.qos.MonotonicClock;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.BytesAndMessagesCount;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupMonitoringClass;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ResourceGroupResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.broker.service.resource.usage.NetworkUsage;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.testng.Assert;
import org.testng.annotations.Test;

/**
 * Verifies that deleting a resource group removes the per-group Prometheus counter series (labeled with the
 * resource group name) from the registry, instead of leaving frozen series of a group that no longer exists
 * (issue #28181). The test-only getters in {@link ResourceGroupService} create the series again when they read
 * a counter through {@code labelValues(...)}, so this test looks at the Prometheus registry directly.
 */
public class ResourceGroupDeleteMetricsCleanupTest {

    // The per-group counters of ResourceGroupService and ResourceGroup that carry a ResourceGroup label.
    private static final Set<String> EXPECTED_COUNTERS = Set.of(
            "pulsar_resource_group_calculated_bytes_quota",
            "pulsar_resource_group_calculated_messages_quota",
            "pulsar_resource_group_bytes_used",
            "pulsar_resource_group_messages_used",
            "pulsar_resource_group_updates",
            "pulsar_resource_group_tenant_registers",
            "pulsar_resource_group_tenant_unregisters",
            "pulsar_resource_group_namespace_registers",
            "pulsar_resource_group_namespace_unregisters",
            "pulsar_resource_group_local_usage_reported");

    @Test
    public void testResourceGroupDeleteRemovesCounterSeries() throws Exception {
        final String rgName = "rgMetricsCleanup-" + UUID.randomUUID();
        final String tenant = "tenant-" + rgName;
        final NamespaceName namespace = NamespaceName.get(tenant, "ns");
        final ResourceGroupService rgs = newServiceWithMockedPulsar();
        try {
            final org.apache.pulsar.common.policies.data.ResourceGroup rgConfig = newRGConfig();

            rgs.resourceGroupCreate(rgName, rgConfig);
            rgs.resourceGroupUpdate(rgName, rgConfig);
            rgs.registerTenant(rgName, tenant);
            rgs.registerNameSpace(rgName, namespace);

            final BytesAndMessagesCount usage = new BytesAndMessagesCount();
            usage.bytes = 100;
            usage.messages = 1;
            rgs.incrementUsage(tenant, namespace.getLocalName(), ResourceGroupMonitoringClass.Publish, usage);
            rgs.calculateQuotaForAllResourceGroups();
            rgs.getNamespaceResourceGroup(namespace)
                    .setUsageInMonitoredEntity(ResourceGroupMonitoringClass.Publish, new NetworkUsage());

            rgs.unRegisterNameSpace(rgName, namespace);
            rgs.unRegisterTenant(rgName, tenant);

            // Sanity check: while the group exists, every per-group counter has a series for it.
            Assert.assertEquals(exportedSeriesForGroup(rgName), EXPECTED_COUNTERS);

            rgs.resourceGroupDelete(rgName);

            // After the group is deleted, no series with its ResourceGroup label remains.
            final Set<String> remaining = exportedSeriesForGroup(rgName);
            Assert.assertTrue(remaining.isEmpty(),
                    "Series of the deleted resource group " + rgName + " are still exported: " + remaining);
        } finally {
            rgs.close();
        }
    }

    /**
     * Returns the names of all {@code pulsar_resource_group_*} counter families that currently export a data
     * point with the given ResourceGroup label value.
     */
    private static Set<String> exportedSeriesForGroup(String rgName) {
        final Set<String> series = new TreeSet<>();
        for (MetricSnapshot snapshot : PrometheusRegistry.defaultRegistry.scrape(
                metricName -> metricName.startsWith("pulsar_resource_group_"))) {
            if (!(snapshot instanceof CounterSnapshot counter)) {
                continue;
            }
            for (CounterSnapshot.CounterDataPointSnapshot point : counter.getDataPoints()) {
                final Labels labels = point.getLabels();
                for (int i = 0; i < labels.size(); i++) {
                    if ("ResourceGroup".equals(labels.getPrometheusName(i))
                            && rgName.equals(labels.getValue(i))) {
                        series.add(snapshot.getMetadata().getPrometheusName());
                        break;
                    }
                }
            }
        }
        return series;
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