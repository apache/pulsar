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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.qos.MonotonicClock;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.BytesAndMessagesCount;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.PerMonitoringClassFields;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupMonitoringClass;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ResourceGroupResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsage;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.testng.annotations.Test;

/**
 * Reproduces apache/pulsar#29251: lowering {@code resourceUsageTransportPublishIntervalInSecs} at runtime must not
 * expire the local broker's own usage report (which can throttle the resource group to 1 msg/s) or the still-valid
 * usage of remote brokers that have not yet moved to the new publish schedule.
 */
public class ResourceGroupIntervalChangeExpiryTest {
    private static final String LOCAL_BROKER = "pulsar://local-broker.test:6650";
    private static final String REMOTE_BROKER = "pulsar://remote-broker.test:6650";
    private static final long OLD_INTERVAL_SECS = 60;
    private static final long NEW_INTERVAL_SECS = 5;
    // Older than the new expiry window (8 * 5s), but still valid under the old window (8 * 60s).
    private static final long REPORT_AGE_MILLIS = TimeUnit.SECONDS.toMillis(100);

    @Test
    public void testLoweringIntervalKeepsLocalBrokerUsage() throws Exception {
        final String rgName = "rg-interval-local-" + UUID.randomUUID();
        final Context context = new Context(OLD_INTERVAL_SECS);
        try {
            final ResourceGroup rg = context.createResourceGroup(rgName);
            final PerMonitoringClassFields publish = rg.getMonitoredEntity(ResourceGroupMonitoringClass.Publish);

            rg.rgResourceUsageListener(LOCAL_BROKER, usage(rgName, 1000, 1000));
            rg.rgResourceUsageListener(REMOTE_BROKER, usage(rgName, 1000, 1000));
            publish.usageFromOtherBrokers.get(LOCAL_BROKER).lastResourceUsageReadTimeMSecsSinceEpoch =
                    System.currentTimeMillis() - REPORT_AGE_MILLIS;

            context.conf.setResourceUsageTransportPublishIntervalInSecs((int) NEW_INTERVAL_SECS);
            context.rgs.calculateQuotaForAllResourceGroups();

            assertTrue(publish.usageFromOtherBrokers.containsKey(LOCAL_BROKER),
                    "the local broker's own usage report must not be expired");
            final BytesAndMessagesCount quota = context.rgs.getPublishRateLimiters(rgName);
            assertEquals(quota.messages, 500L,
                    "both brokers' usage must be counted, so the local message quota must not drop to 1");
        } finally {
            context.close();
        }
    }

    @Test
    public void testLoweringIntervalKeepsRemoteBrokerUsageDuringTransition() throws Exception {
        final String rgName = "rg-interval-remote-" + UUID.randomUUID();
        final Context context = new Context(OLD_INTERVAL_SECS);
        try {
            final ResourceGroup rg = context.createResourceGroup(rgName);
            final PerMonitoringClassFields publish = rg.getMonitoredEntity(ResourceGroupMonitoringClass.Publish);

            rg.rgResourceUsageListener(LOCAL_BROKER, usage(rgName, 1000, 1000));
            rg.rgResourceUsageListener(REMOTE_BROKER, usage(rgName, 1000, 1000));
            publish.usageFromOtherBrokers.get(REMOTE_BROKER).lastResourceUsageReadTimeMSecsSinceEpoch =
                    System.currentTimeMillis() - REPORT_AGE_MILLIS;

            context.conf.setResourceUsageTransportPublishIntervalInSecs((int) NEW_INTERVAL_SECS);
            context.rgs.calculateQuotaForAllResourceGroups();
            // The local periodic tasks have now rescheduled to the new interval, but a remote broker can still be on
            // the old schedule for up to the old interval.
            context.rgs.calculateQuotaForAllResourceGroups();

            assertTrue(publish.usageFromOtherBrokers.containsKey(REMOTE_BROKER),
                    "a remote broker's usage that was valid under the old interval must survive the transition");
        } finally {
            context.close();
        }
    }

    @Test
    public void testLoweredIntervalExpiresStaleRemoteUsageAfterTransition() throws Exception {
        final String rgName = "rg-interval-expire-" + UUID.randomUUID();
        final Context context = new Context(5);
        try {
            final ResourceGroup rg = context.createResourceGroup(rgName);
            final PerMonitoringClassFields publish = rg.getMonitoredEntity(ResourceGroupMonitoringClass.Publish);

            rg.rgResourceUsageListener(LOCAL_BROKER, usage(rgName, 1000, 1000));
            rg.rgResourceUsageListener(REMOTE_BROKER, usage(rgName, 1000, 1000));
            // The grace period for lowering 5s to 1s is 6s; after it, the new expiry window is 8s.
            publish.usageFromOtherBrokers.get(REMOTE_BROKER).lastResourceUsageReadTimeMSecsSinceEpoch =
                    System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(3);
            publish.usageFromOtherBrokers.get(LOCAL_BROKER).lastResourceUsageReadTimeMSecsSinceEpoch =
                    System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(100);

            context.conf.setResourceUsageTransportPublishIntervalInSecs(1);
            context.rgs.calculateQuotaForAllResourceGroups();
            assertTrue(publish.usageFromOtherBrokers.containsKey(REMOTE_BROKER),
                    "the remote broker's usage must be kept during the transition");

            Thread.sleep(TimeUnit.SECONDS.toMillis(6) + 500);
            context.rgs.calculateQuotaForAllResourceGroups();

            assertFalse(publish.usageFromOtherBrokers.containsKey(REMOTE_BROKER),
                    "the stale remote broker's usage must expire once the transition grace period is over");
            assertTrue(publish.usageFromOtherBrokers.containsKey(LOCAL_BROKER),
                    "the local broker's own usage must never expire");
            assertEquals(context.rgs.getPublishRateLimiters(rgName).messages, 1000L,
                    "with the stale remote usage gone, the local broker must get the full configured limit");
        } finally {
            context.close();
        }
    }

    private static ResourceUsage usage(String owner, long bytes, long messages) {
        final ResourceUsage usage = new ResourceUsage();
        usage.setOwner(owner);
        usage.setPublish().setBytesPerPeriod(bytes).setMessagesPerPeriod(messages);
        return usage;
    }

    private static final class Context {
        private final ServiceConfiguration conf;
        private final ResourceGroupService rgs;

        private Context(long initialIntervalSecs) {
            conf = new ServiceConfiguration();
            conf.setResourceUsageTransportPublishIntervalInSecs((int) initialIntervalSecs);

            final PulsarService pulsar = mock(PulsarService.class);
            when(pulsar.getConfiguration()).thenReturn(conf);
            when(pulsar.getMonotonicClock()).thenReturn(mock(MonotonicClock.class));
            when(pulsar.getBrokerServiceUrl()).thenReturn(LOCAL_BROKER);

            final ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
            doAnswer(invocation -> {
                invocation.getArgument(0, Runnable.class).run();
                return null;
            }).when(executor).execute(any(Runnable.class));
            final ScheduledFuture<?> scheduledFuture = mock(ScheduledFuture.class);
            doReturn(scheduledFuture).when(executor)
                    .scheduleAtFixedRate(any(Runnable.class), anyLong(), anyLong(), any(TimeUnit.class));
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

            rgs = new ResourceGroupService(pulsar, TimeUnit.SECONDS,
                    mock(ResourceUsageTopicTransportManager.class), new ResourceQuotaCalculatorImpl());
        }

        private ResourceGroup createResourceGroup(String rgName) throws Exception {
            final org.apache.pulsar.common.policies.data.ResourceGroup rgConfig =
                    new org.apache.pulsar.common.policies.data.ResourceGroup();
            rgConfig.setPublishRateInBytes(10000L);
            rgConfig.setPublishRateInMsgs(1000);
            rgs.resourceGroupCreate(rgName, rgConfig);
            final NamespaceName namespace = NamespaceName.get("test-tenant", "test-ns-" + rgName);
            rgs.registerNameSpace(rgName, namespace);
            final ResourceGroup rg = rgs.getNamespaceResourceGroup(namespace);
            assertTrue(rg != null, "the live resource group must be retrievable");
            return rg;
        }

        private void close() throws Exception {
            rgs.close();
        }
    }
}
