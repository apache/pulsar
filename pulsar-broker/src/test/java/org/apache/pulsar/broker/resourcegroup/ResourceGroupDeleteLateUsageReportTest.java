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

import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupMonitoringClass;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsage;
import org.apache.pulsar.broker.service.scalable.PrometheusSamples;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ResourceGroup;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Reproduces apache/pulsar#28255: a remote usage report racing with {@code resourceGroupDelete} can recreate the
 * removed remote-usage metric series. {@code ResourceUsageTopicTransportManager} looks the consumer up with
 * {@code consumerMap.get(ru.getOwner())} and then calls {@code owner.acceptResourceUsage(...)}; a report that is
 * already past that lookup when the last namespace/tenant reference is removed (which unregisters the consumer) can
 * still run {@code labelValues(...).inc(...)} after {@code resourceGroupDelete} has removed the series. That creates
 * the series again, and nothing removes it afterwards: one leaked series per
 * (resource group, monitoring class, remote broker) for the remaining lifetime of the JVM.
 *
 * <p>Expected behaviour: after {@code resourceGroupDelete} returns, a late report for the deleted resource group does
 * not create the metric series again (the listener ignores reports once the group has been deleted).
 *
 * <p>The race is small and cannot be provoked deterministically with real messages, so the test fixes the order of
 * events: it captures the consumer reference exactly as the report-delivering thread does (the object stored in the
 * transport manager's consumerMap under the group name), then removes the last namespace reference (which unregisters
 * the consumer), deletes the resource group, and only then delivers the report to the captured consumer.
 */
public class ResourceGroupDeleteLateUsageReportTest extends MockedPulsarServiceBaseTest {

    private static final int PUBLISH_INTERVAL_SECS = 3600;
    private static final String BYTES_METRIC = "pulsar_resource_group_remote_usage_bytes_used_total";
    private static final String MESSAGES_METRIC = "pulsar_resource_group_remote_usage_messages_used_total";

    private ResourceUsageTopicTransportManager transportMgr;
    private ResourceGroupService rgs;
    // The remote-usage counters are static and cumulative, so the names are unique per test attempt: a retry in the
    // same JVM must not see the values accumulated by the previous attempt.
    private String rgName;

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        // Keep the service's own scheduled periodic tasks dormant; the test triggers them manually.
        pulsar.getConfiguration().setResourceUsageTransportPublishIntervalInSecs(PUBLISH_INTERVAL_SECS);
        // The transport manager creates its system tenant/namespace with the broker's cluster; it must exist first.
        admin.clusters().createCluster(pulsar.getConfiguration().getClusterName(),
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());

        ResourceQuotaCalculator dummyQuotaCalc = new ResourceQuotaCalculator() {
            @Override
            public boolean needToReportLocalUsage(long currentBytesUsed, long lastReportedBytes,
                    long currentMessagesUsed, long lastReportedMessages, long lastReportTimeMSecsSinceEpoch) {
                return false;
            }

            @Override
            public long computeLocalQuota(long confUsage, long myUsage, long[] allUsages) {
                return 0;
            }
        };
        this.transportMgr = new ResourceUsageTopicTransportManager(pulsar);
        this.rgs = new ResourceGroupService(pulsar, TimeUnit.SECONDS, transportMgr, dummyQuotaCalc);
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        try {
            if (transportMgr != null) {
                transportMgr.close();
            }
        } finally {
            if (rgs != null) {
                rgs.close();
            }
            super.internalCleanup();
        }
    }

    @Test
    public void testLateRemoteUsageReportAfterResourceGroupDeleteDoesNotRecreateSeries() throws Exception {
        final String suffix = UUID.randomUUID().toString();
        rgName = "rg-late-report-" + suffix;
        final String remoteBroker = "pulsar://late-report-broker-" + suffix + ".test:8080";

        org.apache.pulsar.common.policies.data.ResourceGroup rgConfig = new ResourceGroup();
        rgConfig.setPublishRateInBytes(10000L);
        rgConfig.setPublishRateInMsgs(1000);
        rgs.resourceGroupCreate(rgName, rgConfig);
        // The first namespace reference registers the group's usage consumer with the transport manager.
        NamespaceName ns = NamespaceName.get("rg-late-report-tenant", "rg-late-report-ns-" + suffix);
        rgs.registerNameSpace(rgName, ns);
        org.apache.pulsar.broker.resourcegroup.ResourceGroup rg = rgs.getNamespaceResourceGroup(ns);
        Assert.assertNotNull(rg, "the live resource group must be retrievable via the namespace");

        // The report-delivering thread looks the consumer up in the transport manager's consumerMap and keeps the
        // reference before it delivers (ResourceUsageTopicTransportManager.ResourceUsageReader#received).
        final ResourceUsageConsumer deliveringConsumer = rg.ruConsumer;

        // Sanity: no report has been delivered yet, so the group has no remote usage series.
        Assert.assertNull(sampleValue(BYTES_METRIC, remoteBroker),
                "no remote usage series may exist before any report was delivered");

        // The last namespace reference is removed: the consumer is unregistered from the transport manager, ...
        rgs.unRegisterNameSpace(rgName, ns);
        Assert.assertNull(rgs.getNamespaceResourceGroup(ns), "the namespace must no longer reference the group");
        // ... and then the resource group is deleted.
        rgs.resourceGroupDelete(rgName);
        Assert.assertNull(rgs.resourceGroupGet(rgName), "the resource group must be deleted");

        // A report that already passed the consumerMap lookup before the un-registration now reaches the consumer it
        // captured: this is the racing delivery of apache/pulsar#28255, with the event order fixed in the test.
        deliveringConsumer.acceptResourceUsage(remoteBroker, buildUsage(4444, 44));

        // Expected: a late report for the deleted group does not create the metric series again.
        Assert.assertNull(sampleValue(BYTES_METRIC, remoteBroker),
                "a late remote usage report must not create the series of the deleted resource group");
        Assert.assertNull(sampleValue(MESSAGES_METRIC, remoteBroker),
                "a late remote usage report must not create the series of the deleted resource group");
    }

    /**
     * A report that is already inside the listener when the group is deleted must complete before
     * {@code resourceGroupDelete} returns: a plain "deleted" flag would let it increment the counters after the
     * series was removed. The report is parked inside the listener by holding the monitored entity's lock on the
     * test thread.
     */
    @Test
    public void testResourceGroupDeleteWaitsForReportInsideListener() throws Exception {
        final String suffix = UUID.randomUUID().toString();
        rgName = "rg-inflight-report-" + suffix;
        final String inFlightBroker = "pulsar://inflight-report-broker-" + suffix + ".test:8080";
        final String lateBroker = "pulsar://late-report-broker-" + suffix + ".test:8080";

        ResourceGroup rgConfig = new ResourceGroup();
        rgConfig.setPublishRateInBytes(10000L);
        rgConfig.setPublishRateInMsgs(1000);
        rgs.resourceGroupCreate(rgName, rgConfig);
        NamespaceName ns = NamespaceName.get("rg-inflight-report-tenant", "rg-inflight-report-ns-" + suffix);
        rgs.registerNameSpace(rgName, ns);
        org.apache.pulsar.broker.resourcegroup.ResourceGroup rg = rgs.getNamespaceResourceGroup(ns);
        Assert.assertNotNull(rg, "the live resource group must be retrievable via the namespace");
        final ResourceUsageConsumer deliveringConsumer = rg.ruConsumer;
        final ReentrantLock entityLock = (ReentrantLock)
                rg.getMonitoredEntity(ResourceGroupMonitoringClass.Publish).usageFromOtherBrokersLock;

        rgs.unRegisterNameSpace(rgName, ns);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            entityLock.lock();
            CompletableFuture<Void> report;
            CompletableFuture<Void> delete;
            try {
                // The report enters the listener and parks on the entity lock held by this thread.
                report = CompletableFuture.runAsync(
                        () -> deliveringConsumer.acceptResourceUsage(inFlightBroker, buildUsage(5555, 55)),
                        executor);
                Awaitility.await().atMost(10, TimeUnit.SECONDS).until(entityLock::hasQueuedThreads);

                delete = CompletableFuture.runAsync(() -> {
                    try {
                        rgs.resourceGroupDelete(rgName);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }, executor);
                // The delete must wait for the report that is inside the listener.
                try {
                    delete.get(1, TimeUnit.SECONDS);
                    Assert.fail("resourceGroupDelete returned while a report was still inside the listener");
                } catch (TimeoutException expected) {
                    // expected
                }
            } finally {
                entityLock.unlock();
            }
            report.get(10, TimeUnit.SECONDS);
            delete.get(10, TimeUnit.SECONDS);
        } finally {
            executor.shutdownNow();
        }
        Assert.assertNull(rgs.resourceGroupGet(rgName), "the resource group must be deleted");
        // The in-flight report was applied before the delete removed the series, so no series of the deleted group is
        // left behind.
        Assert.assertNull(sampleValue(BYTES_METRIC, inFlightBroker),
                "the series of the report that was inside the listener must be removed together with the group");
        Assert.assertNull(sampleValue(MESSAGES_METRIC, inFlightBroker),
                "the series of the report that was inside the listener must be removed together with the group");

        // A report that reaches the listener after the delete is ignored.
        deliveringConsumer.acceptResourceUsage(lateBroker, buildUsage(4444, 44));
        Assert.assertNull(sampleValue(BYTES_METRIC, lateBroker),
                "a late remote usage report must not create the series of the deleted resource group");
        Assert.assertNull(sampleValue(MESSAGES_METRIC, lateBroker),
                "a late remote usage report must not create the series of the deleted resource group");
    }

    private ResourceUsage buildUsage(long bytes, long messages) {
        ResourceUsage usage = new ResourceUsage();
        usage.setOwner(rgName);
        usage.setPublish().setBytesPerPeriod(bytes).setMessagesPerPeriod(messages);
        return usage;
    }

    private Double sampleValue(String metricName, String remoteBroker) {
        return PrometheusSamples.getSampleValue(PrometheusRegistry.defaultRegistry, metricName,
                new String[] {"ResourceGroup", "MonitoringClass", "RemoteBroker"},
                new String[] {rgName, "Publish", remoteBroker});
    }
}