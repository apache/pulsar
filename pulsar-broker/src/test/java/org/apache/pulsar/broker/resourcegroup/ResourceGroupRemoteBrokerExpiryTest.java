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
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.BytesAndMessagesCount;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.PerMonitoringClassFields;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupMonitoringClass;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsage;
import org.apache.pulsar.broker.service.scalable.PrometheusSamples;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ResourceGroup;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Reproduces apache/pulsar#28160 (part 2): the {@code usageFromOtherBrokers} entries of remote brokers that stop
 * reporting are never expired. {@code lastResourceUsageReadTimeMSecsSinceEpoch} is written but never read, so the
 * {@code RemoteBroker} label series of {@code pulsar_resource_group_remote_usage_{bytes,messages}_used_total} stay
 * exported forever while the resource group exists, and the frozen usage keeps counting in {@code getGlobalUsageStats}.
 *
 * <p>Expected behaviour: an entry of a broker that stopped reporting is dropped by the periodic quota calculation after
 * a timeout, and its label series are removed. A broker that is still running can stay silent for up to
 * {@code MaxUsageReportSuppressRounds} rounds when its usage barely changes, so its entry must be kept.
 */
public class ResourceGroupRemoteBrokerExpiryTest extends MockedPulsarServiceBaseTest {

    private static final String RG_NAME = "rg-remote-broker-expiry";
    private static final String STALE_BROKER = "pulsar://stale-remote-broker.test:8080";
    private static final String QUIET_BROKER = "pulsar://quiet-remote-broker.test:8080";
    private static final String ACTIVE_BROKER = "pulsar://active-remote-broker.test:8080";
    private static final int PUBLISH_INTERVAL_SECS = 3600;
    private static final long PUBLISH_INTERVAL_MILLIS = TimeUnit.SECONDS.toMillis(PUBLISH_INTERVAL_SECS);
    // A running broker that suppresses its reports because its usage barely changes is silent for up to
    // MaxUsageReportSuppressRounds + 1 publish rounds.
    private static final long QUIET_AGE_MILLIS =
            (ResourceGroupService.MaxUsageReportSuppressRounds + 1) * PUBLISH_INTERVAL_MILLIS;
    // A broker that stopped reporting long ago.
    private static final long STALE_AGE_MILLIS =
            (ResourceGroupService.MaxUsageReportSuppressRounds + 100) * PUBLISH_INTERVAL_MILLIS;
    private static final String BYTES_METRIC = "pulsar_resource_group_remote_usage_bytes_used_total";
    private static final String MESSAGES_METRIC = "pulsar_resource_group_remote_usage_messages_used_total";

    private ResourceUsageTopicTransportManager transportMgr;
    private ResourceGroupService rgs;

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
    public void testStaleRemoteBrokerUsageIsRemoved() throws Exception {
        org.apache.pulsar.common.policies.data.ResourceGroup rgConfig = new ResourceGroup();
        rgConfig.setPublishRateInBytes(10000L);
        rgConfig.setPublishRateInMsgs(1000);
        rgs.resourceGroupCreate(RG_NAME, rgConfig);
        // Attach a namespace only to obtain the live ResourceGroup object (resourceGroupGet returns a copy).
        NamespaceName ns = NamespaceName.get("rg-expiry-tenant", "rg-expiry-ns");
        rgs.registerNameSpace(RG_NAME, ns);
        org.apache.pulsar.broker.resourcegroup.ResourceGroup rg = rgs.getNamespaceResourceGroup(ns);
        Assert.assertNotNull(rg, "the live resource group must be retrievable via the namespace");

        // Two remote brokers report their usage.
        rg.rgResourceUsageListener(STALE_BROKER, buildUsage(1111, 11));
        rg.rgResourceUsageListener(QUIET_BROKER, buildUsage(3333, 33));

        // Sanity: the per-broker entry and both Prometheus series exist, and the usage is counted globally.
        PerMonitoringClassFields publishFields = rg.getMonitoredEntity(ResourceGroupMonitoringClass.Publish);
        Assert.assertTrue(publishFields.usageFromOtherBrokers.containsKey(STALE_BROKER),
                "the reporting broker must have an entry in usageFromOtherBrokers");
        Assert.assertEquals(sampleValue(BYTES_METRIC, STALE_BROKER), Double.valueOf(1111.0),
                "the bytes series of the reporting broker must carry the reported value");
        Assert.assertEquals(rg.getGlobalUsageStats(ResourceGroupMonitoringClass.Publish).bytes, 1111L + 3333L,
                "the reporting brokers' usage must count in the global usage stats");

        // One remote broker stopped reporting long ago; the other one is silent only for as long as a running broker
        // that suppresses its reports can be.
        final long now = System.currentTimeMillis();
        publishFields.usageFromOtherBrokers.get(STALE_BROKER).lastResourceUsageReadTimeMSecsSinceEpoch =
                now - STALE_AGE_MILLIS;
        publishFields.usageFromOtherBrokers.get(QUIET_BROKER).lastResourceUsageReadTimeMSecsSinceEpoch =
                now - QUIET_AGE_MILLIS;
        rg.rgResourceUsageListener(ACTIVE_BROKER, buildUsage(2222, 22));

        // The periodic quota calculation drops the usage of the brokers that stopped reporting.
        rgs.calculateQuotaForAllResourceGroups();

        // Expected: the entry of the broker that stopped reporting is dropped ...
        Assert.assertFalse(publishFields.usageFromOtherBrokers.containsKey(STALE_BROKER),
                "the usage entry of the broker that stopped reporting must be expired");
        // ... while the entries of the brokers that are still running are kept.
        Assert.assertTrue(publishFields.usageFromOtherBrokers.containsKey(ACTIVE_BROKER),
                "the entry of the still-reporting broker must be kept");
        Assert.assertTrue(publishFields.usageFromOtherBrokers.containsKey(QUIET_BROKER),
                "the entry of a broker that only suppressed its reports must be kept");

        // Expected: the stopped broker's label series are removed from the counters (a removed series reads as absent).
        Assert.assertNull(sampleValue(BYTES_METRIC, STALE_BROKER),
                "the RemoteBroker bytes series of the expired broker must be removed");
        Assert.assertNull(sampleValue(MESSAGES_METRIC, STALE_BROKER),
                "the RemoteBroker messages series of the expired broker must be removed");
        Assert.assertEquals(sampleValue(BYTES_METRIC, ACTIVE_BROKER), Double.valueOf(2222.0),
                "the still-reporting broker's series must remain");
        Assert.assertEquals(sampleValue(BYTES_METRIC, QUIET_BROKER), Double.valueOf(3333.0),
                "the series of a broker that only suppressed its reports must remain");

        // Expected: the expired broker's frozen usage no longer counts in the global usage stats.
        BytesAndMessagesCount globalAfter = rg.getGlobalUsageStats(ResourceGroupMonitoringClass.Publish);
        Assert.assertEquals(globalAfter.bytes, 2222L + 3333L,
                "the global usage stats must not include the expired broker's frozen usage");
        Assert.assertEquals(globalAfter.messages, 22L + 33L,
                "the global usage stats must not include the expired broker's frozen usage");
    }

    private ResourceUsage buildUsage(long bytes, long messages) {
        ResourceUsage usage = new ResourceUsage();
        usage.setOwner(RG_NAME);
        usage.setPublish().setBytesPerPeriod(bytes).setMessagesPerPeriod(messages);
        return usage;
    }

    private Double sampleValue(String metricName, String remoteBroker) {
        return PrometheusSamples.getSampleValue(PrometheusRegistry.defaultRegistry, metricName,
                new String[] {"ResourceGroup", "MonitoringClass", "RemoteBroker"},
                new String[] {RG_NAME, "Publish", remoteBroker});
    }
}