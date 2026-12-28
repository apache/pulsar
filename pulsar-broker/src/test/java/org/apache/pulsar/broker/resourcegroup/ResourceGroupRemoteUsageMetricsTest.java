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

import io.prometheus.client.Collector;
import io.prometheus.client.CollectorRegistry;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.resource.usage.NetworkUsage;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsage;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Tests that the static Prometheus counters of the remote resource-group usage
 * (pulsar_resource_group_remote_usage_bytes_used_total and
 * pulsar_resource_group_remote_usage_messages_used_total) do not keep label series of a
 * resource group forever. See https://github.com/apache/pulsar/issues/28160.
 */
public class ResourceGroupRemoteUsageMetricsTest extends MockedPulsarServiceBaseTest {

    private ResourceGroupService rgs;
    private ResourceUsageTopicTransportManager transportMgr;

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        // Keep the periodic quota/aggregation tasks dormant during the test.
        this.conf.setResourceUsageTransportPublishIntervalInSecs(3600);
        if (!admin.clusters().getClusters().contains(configClusterName)) {
            admin.clusters().createCluster(configClusterName,
                    ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        }
        this.transportMgr = new ResourceUsageTopicTransportManager(pulsar);
        this.rgs = new ResourceGroupService(pulsar, TimeUnit.SECONDS, transportMgr,
                new ResourceQuotaCalculator() {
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
                });
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        try {
            if (rgs != null) {
                rgs.close();
            }
        } finally {
            try {
                if (transportMgr != null) {
                    transportMgr.close();
                }
            } finally {
                super.internalCleanup();
            }
        }
    }

    @Test
    public void testResourceGroupDeleteRemovesRemoteUsageSeries() throws Exception {
        // The counters are static and outlive the test instance, so a unique name keeps a TestNG retry of this
        // method from seeing the series of the previous attempt.
        final String rgName = "rg-remote-usage-series-test-" + UUID.randomUUID();
        final String remoteBroker = "pulsar://stale-broker-1.test:8080";
        final NamespaceName ns = NamespaceName.get("rgum-tenant/rgum-ns");

        rgs.resourceGroupCreate(rgName, new org.apache.pulsar.common.policies.data.ResourceGroup());
        // The namespace attachment is only a handle to reach the live ResourceGroup object; the
        // transport manager delivers remote usage reports to it.
        rgs.registerNameSpace(rgName, ns);
        ResourceGroup rg = rgs.getNamespaceResourceGroup(ns);
        Assert.assertNotNull(rg);

        // Simulate a usage report received from a remote broker.
        ResourceUsage usage = new ResourceUsage();
        NetworkUsage publish = usage.setPublish();
        publish.setBytesPerPeriod(1111);
        publish.setMessagesPerPeriod(11);
        NetworkUsage dispatch = usage.setDispatch();
        dispatch.setBytesPerPeriod(2222);
        dispatch.setMessagesPerPeriod(22);
        rg.rgResourceUsageListener(remoteBroker, usage);

        // Sanity: the per-remote-broker series exist and carry the reported values.
        Assert.assertEquals(ResourceGroup.getRgRemoteUsageByteCount(rgName, "Publish", remoteBroker), 1111.0, 0.0);
        Assert.assertEquals(ResourceGroup.getRgRemoteUsageMessageCount(rgName, "Publish", remoteBroker), 11.0, 0.0);
        Assert.assertEquals(ResourceGroup.getRgRemoteUsageByteCount(rgName, "Dispatch", remoteBroker), 2222.0, 0.0);
        Assert.assertEquals(ResourceGroup.getRgRemoteUsageMessageCount(rgName, "Dispatch", remoteBroker), 22.0, 0.0);

        // Delete the resource group.
        rgs.unRegisterNameSpace(rgName, ns);
        rgs.resourceGroupDelete(rgName);
        Assert.assertNull(rgs.resourceGroupGet(rgName));

        // Deleting the resource group removes its label series from the remote-usage counters, so they never
        // show up on /metrics again. Look at the registry instead of reading the counters, because reading a
        // counter creates the series again.
        Assert.assertEquals(countRemoteUsageSeries("pulsar_resource_group_remote_usage_bytes_used", rgName), 0,
                "the pulsar_resource_group_remote_usage_bytes_used series of the deleted resource group"
                        + " must be removed");
        Assert.assertEquals(countRemoteUsageSeries("pulsar_resource_group_remote_usage_messages_used", rgName), 0,
                "the pulsar_resource_group_remote_usage_messages_used series of the deleted resource group"
                        + " must be removed");
    }

    private static long countRemoteUsageSeries(String metricName, String rgName) {
        return Collections.list(CollectorRegistry.defaultRegistry.metricFamilySamples()).stream()
                .filter(family -> family.name.equals(metricName))
                .flatMap(family -> family.samples.stream())
                .filter(sample -> hasLabelValue(sample, "ResourceGroup", rgName))
                .count();
    }

    private static boolean hasLabelValue(Collector.MetricFamilySamples.Sample sample, String label, String value) {
        int index = sample.labelNames.indexOf(label);
        return index >= 0 && value.equals(sample.labelValues.get(index));
    }
}
