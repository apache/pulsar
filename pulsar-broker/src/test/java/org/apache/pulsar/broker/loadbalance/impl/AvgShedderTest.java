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
package org.apache.pulsar.broker.loadbalance.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Multimap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LoadData;
import org.apache.pulsar.broker.resources.LoadBalanceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.common.util.ObjectMapperFactory;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.policies.data.loadbalancer.BrokerData;
import org.apache.pulsar.policies.data.loadbalancer.BundleData;
import org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.policies.data.loadbalancer.ResourceUsage;
import org.apache.pulsar.policies.data.loadbalancer.SystemResourceUsage;
import org.apache.pulsar.policies.data.loadbalancer.TimeAverageBrokerData;
import org.apache.pulsar.policies.data.loadbalancer.TimeAverageMessageData;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class AvgShedderTest {
    private AvgShedder avgShedder;
    private final ServiceConfiguration conf;

    public AvgShedderTest() {
        conf = new ServiceConfiguration();
    }

    @BeforeMethod
    public void setup() {
        avgShedder = new AvgShedder();
    }

    private BrokerData initBrokerData() {
        LocalBrokerData localBrokerData = new LocalBrokerData();
        localBrokerData.setCpu(new ResourceUsage());
        localBrokerData.setMemory(new ResourceUsage());
        localBrokerData.setBandwidthIn(new ResourceUsage());
        localBrokerData.setBandwidthOut(new ResourceUsage());
        BrokerData brokerData = new BrokerData(localBrokerData);
        TimeAverageBrokerData timeAverageBrokerData = new TimeAverageBrokerData();
        brokerData.setTimeAverageData(timeAverageBrokerData);
        return brokerData;
    }

    @Test
    public void testHitHighThreshold() {
        LoadData loadData = new LoadData();
        BrokerData brokerData1 = initBrokerData();
        BrokerData brokerData2 = initBrokerData();
        BrokerData brokerData3 = initBrokerData();
        loadData.getBrokerData().put("broker1", brokerData1);
        loadData.getBrokerData().put("broker2", brokerData2);
        loadData.getBrokerData().put("broker3", brokerData3);
        // AvgShedder will distribute the load evenly between the highest and lowest brokers
        conf.setMaxUnloadPercentage(0.5);

        // Set the high threshold to 40% and hit count high threshold to 2
        int hitCountForHighThreshold = 2;
        conf.setLoadBalancerAvgShedderHighThreshold(40);
        conf.setLoadBalancerAvgShedderHitCountHighThreshold(hitCountForHighThreshold);
        brokerData1.getLocalData().setCpu(new ResourceUsage(80, 100));
        brokerData2.getLocalData().setCpu(new ResourceUsage(30, 100));
        brokerData1.getLocalData().setMsgRateIn(10000);
        brokerData1.getLocalData().setMsgRateOut(10000);
        brokerData2.getLocalData().setMsgRateIn(1000);
        brokerData2.getLocalData().setMsgRateOut(1000);

        // broker3 is in the middle
        brokerData3.getLocalData().setCpu(new ResourceUsage(50, 100));
        brokerData3.getLocalData().setMsgRateIn(5000);
        brokerData3.getLocalData().setMsgRateOut(5000);

        // expect to shed bundles with message rate(in+out) ((10000+10000)-(1000+1000))/2 = 9000
        // each bundle with 450 msg rate in and 450 msg rate out
        // so 9000/(450+450)=10 bundles will be shed
        for (int i = 0; i < 11; i++) {
            brokerData1.getLocalData().getBundles().add("bundle-" + i);
            // A nonzero history lets BundleData.update record the refreshed load-report sample below.
            BundleData bundle = new BundleData(1, 1);
            TimeAverageMessageData timeAverageMessageData = new TimeAverageMessageData(1);
            timeAverageMessageData.setMsgRateIn(450);
            timeAverageMessageData.setMsgRateOut(450);
            bundle.setShortTermData(timeAverageMessageData);
            loadData.getBundleData().put("bundle-" + i, bundle);
        }

        // do shedding for the first time, expect to shed nothing because hit count is not enough
        Multimap<String, String> bundlesToUnload = avgShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.size(), 0);

        // do shedding for the second time, expect to shed 10 bundles
        bundlesToUnload = avgShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.size(), 10);

        // assert that all the bundles are shed from broker1
        for (String broker : bundlesToUnload.keys()) {
            assertEquals(broker, "broker1");
        }
        // assert that all the bundles are shed to broker2
        for (String bundle : bundlesToUnload.values()) {
            BundleData bundleData = loadData.getBundleData().get(bundle);
            assertEquals(avgShedder.selectBrokerForBundle(loadData.getBrokerData().keySet(),
                    bundle, bundleData, loadData, conf).get(), "broker2");
        }

        // The bundle data is updated in place by a load report. The plan must remain usable during the same
        // unload attempt, even when selection temporarily falls back because the planned broker is unavailable.
        String plannedBundle = bundlesToUnload.values().iterator().next();
        BundleData plannedBundleData = loadData.getBundleData().get(plannedBundle);
        NamespaceBundleStats updatedStats = new NamespaceBundleStats();
        updatedStats.topics = plannedBundleData.getTopics() + 1;
        plannedBundleData.update(updatedStats);
        assertEquals(plannedBundleData.getTopics(), updatedStats.topics);
        assertEquals(avgShedder.selectBrokerForBundle(Set.of("broker2", "broker3"), plannedBundle,
                plannedBundleData, loadData, conf), Optional.of("broker2"));
        avgShedder.onActiveBrokersChange(Set.of("broker1", "broker3"));
        assertEquals(avgShedder.selectBrokerForBundle(Set.of("broker1", "broker3"), plannedBundle,
                plannedBundleData, loadData, conf), Optional.of("broker3"));
        assertEquals(avgShedder.selectBrokerForBundle(Set.of("broker1"), plannedBundle,
                plannedBundleData, loadData, conf), Optional.empty());
        assertTrue(avgShedder.hasPendingDestination(plannedBundle));
        assertEquals(avgShedder.selectBrokerForBundle(Set.of("broker2", "broker3"), plannedBundle,
                plannedBundleData, loadData, conf), Optional.of("broker2"));

        // If the planned destination becomes overloaded, select only from healthy alternatives. The shedding source
        // is not eligible even below the overload threshold, and the plan is retained when no alternative remains.
        conf.setLoadBalancerBrokerOverloadedThresholdPercentage(85);
        brokerData1.getLocalData().setCpu(new ResourceUsage(80, 100));
        brokerData2.getLocalData().setCpu(new ResourceUsage(90, 100));
        brokerData3.getLocalData().setCpu(new ResourceUsage(50, 100));
        assertEquals(avgShedder.selectBrokerForBundle(Set.of("broker1", "broker2", "broker3"), plannedBundle,
                plannedBundleData, loadData, conf), Optional.of("broker3"));

        brokerData3.getLocalData().setCpu(new ResourceUsage(95, 100));
        assertEquals(avgShedder.selectBrokerForBundle(Set.of("broker1", "broker2", "broker3"), plannedBundle,
                plannedBundleData, loadData, conf), Optional.of("broker2"));

        Set<String> plannedBundles = Set.copyOf(bundlesToUnload.values());
        plannedBundles.forEach(bundle -> assertTrue(avgShedder.hasPendingDestination(bundle)));
        avgShedder.onUnloadAttemptCompleted();
        plannedBundles.forEach(bundle -> assertFalse(avgShedder.hasPendingDestination(bundle)));
    }

    @Test
    public void testHitLowThreshold() {
        LoadData loadData = new LoadData();
        BrokerData brokerData1 = initBrokerData();
        BrokerData brokerData2 = initBrokerData();
        BrokerData brokerData3 = initBrokerData();
        loadData.getBrokerData().put("broker1", brokerData1);
        loadData.getBrokerData().put("broker2", brokerData2);
        loadData.getBrokerData().put("broker3", brokerData3);
        // AvgShedder will distribute the load evenly between the highest and lowest brokers
        conf.setMaxUnloadPercentage(0.5);

        // Set the low threshold to 20% and hit count low threshold to 6
        int hitCountForLowThreshold = 6;
        conf.setLoadBalancerAvgShedderLowThreshold(20);
        conf.setLoadBalancerAvgShedderHitCountLowThreshold(hitCountForLowThreshold);
        brokerData1.getLocalData().setCpu(new ResourceUsage(60, 100));
        brokerData2.getLocalData().setCpu(new ResourceUsage(40, 100));
        brokerData1.getLocalData().setMsgRateIn(10000);
        brokerData1.getLocalData().setMsgRateOut(10000);
        brokerData2.getLocalData().setMsgRateIn(1000);
        brokerData2.getLocalData().setMsgRateOut(1000);

        // broker3 is in the middle
        brokerData3.getLocalData().setCpu(new ResourceUsage(50, 100));
        brokerData3.getLocalData().setMsgRateIn(5000);
        brokerData3.getLocalData().setMsgRateOut(5000);

        // expect to shed bundles with message rate(in+out) ((10000+10000)-(1000+1000))/2 = 9000
        // each bundle with 450 msg rate in and 450 msg rate out
        // so 9000/(450+450)=10 bundles will be shed
        for (int i = 0; i < 11; i++) {
            brokerData1.getLocalData().getBundles().add("bundle-" + i);
            BundleData bundle = new BundleData();
            TimeAverageMessageData timeAverageMessageData = new TimeAverageMessageData();
            timeAverageMessageData.setMsgRateIn(450);
            timeAverageMessageData.setMsgRateOut(450);
            bundle.setShortTermData(timeAverageMessageData);
            loadData.getBundleData().put("bundle-" + i, bundle);
        }

        // do shedding for (lowCountForHighThreshold - 1) times, expect to shed nothing because hit count is not enough
        Multimap<String, String> bundlesToUnload;
        for (int i = 0; i < hitCountForLowThreshold - 1; i++) {
            bundlesToUnload = avgShedder.findBundlesForUnloading(loadData, conf);
            assertEquals(bundlesToUnload.size(), 0);
        }

        // do shedding for the last time, expect to shed 10 bundles
        bundlesToUnload = avgShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.size(), 10);

        // assert that all the bundles are shed from broker1
        for (String broker : bundlesToUnload.keys()) {
            assertEquals(broker, "broker1");
        }
        // assert that all the bundles are shed to broker2
        for (String bundle : bundlesToUnload.values()) {
            BundleData bundleData = loadData.getBundleData().get(bundle);
            assertEquals(avgShedder.selectBrokerForBundle(loadData.getBrokerData().keySet(),
                    bundle, bundleData, loadData, conf).get(), "broker2");
        }
    }

    @Test
    public void testSheddingMultiplePairs() {
        LoadData loadData = new LoadData();
        BrokerData brokerData1 = initBrokerData();
        BrokerData brokerData2 = initBrokerData();
        BrokerData brokerData3 = initBrokerData();
        BrokerData brokerData4 = initBrokerData();
        loadData.getBrokerData().put("broker1", brokerData1);
        loadData.getBrokerData().put("broker2", brokerData2);
        loadData.getBrokerData().put("broker3", brokerData3);
        loadData.getBrokerData().put("broker4", brokerData4);
        // AvgShedder will distribute the load evenly between the highest and lowest brokers
        conf.setMaxUnloadPercentage(0.5);

        // Set the high threshold to 40% and hit count high threshold to 2
        int hitCountForHighThreshold = 2;
        conf.setLoadBalancerAvgShedderHighThreshold(40);
        conf.setLoadBalancerAvgShedderHitCountHighThreshold(hitCountForHighThreshold);

        // pair broker1 and broker2
        brokerData1.getLocalData().setCpu(new ResourceUsage(80, 100));
        brokerData2.getLocalData().setCpu(new ResourceUsage(30, 100));
        brokerData1.getLocalData().setMsgRateIn(10000);
        brokerData1.getLocalData().setMsgRateOut(10000);
        brokerData2.getLocalData().setMsgRateIn(1000);
        brokerData2.getLocalData().setMsgRateOut(1000);

        // pair broker3 and broker4
        brokerData3.getLocalData().setCpu(new ResourceUsage(75, 100));
        brokerData3.getLocalData().setMsgRateIn(10000);
        brokerData3.getLocalData().setMsgRateOut(10000);
        brokerData4.getLocalData().setCpu(new ResourceUsage(35, 100));
        brokerData4.getLocalData().setMsgRateIn(1000);
        brokerData4.getLocalData().setMsgRateOut(1000);

        // expect to shed bundles with message rate(in+out) ((10000+10000)-(1000+1000))/2 = 9000
        // each bundle with 450 msg rate in and 450 msg rate out
        // so 9000/(450+450)=10 bundles will be shed
        for (int i = 0; i < 11; i++) {
            brokerData1.getLocalData().getBundles().add("bundle1-" + i);
            brokerData3.getLocalData().getBundles().add("bundle3-" + i);

            BundleData bundle = new BundleData();
            TimeAverageMessageData timeAverageMessageData = new TimeAverageMessageData();
            timeAverageMessageData.setMsgRateIn(450);
            timeAverageMessageData.setMsgRateOut(450);
            bundle.setShortTermData(timeAverageMessageData);
            loadData.getBundleData().put("bundle1-" + i, bundle);

            bundle = new BundleData();
            timeAverageMessageData = new TimeAverageMessageData();
            timeAverageMessageData.setMsgRateIn(450);
            timeAverageMessageData.setMsgRateOut(450);
            bundle.setShortTermData(timeAverageMessageData);
            loadData.getBundleData().put("bundle3-" + i, bundle);
        }

        assertEquals(loadData.getBundleData().get("bundle1-0"), loadData.getBundleData().get("bundle3-0"));
        assertNotSame(loadData.getBundleData().get("bundle1-0"), loadData.getBundleData().get("bundle3-0"));

        // do shedding for the first time, expect to shed nothing because hit count is not enough
        Multimap<String, String> bundlesToUnload = avgShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.size(), 0);

        // do shedding for the second time, expect to shed 10*2=20 bundles
        bundlesToUnload = avgShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.size(), 20);

        // assert that half of the bundles are shed from broker1, and the other half are shed from broker3
        for (String broker : bundlesToUnload.keys()) {
            if (broker.equals("broker1")) {
                assertEquals(bundlesToUnload.get(broker).size(), 10);
            } else if (broker.equals("broker3")) {
                assertEquals(bundlesToUnload.get(broker).size(), 10);
            } else {
                fail();
            }
        }

        // assert that all the bundles from broker1 are shed to broker2,
        // and all the bundles from broker3 are shed to broker4
        for (String bundle : bundlesToUnload.values()) {
            BundleData bundleData = loadData.getBundleData().get(bundle);
            if (bundle.startsWith("bundle1-")) {
                assertEquals(avgShedder.selectBrokerForBundle(loadData.getBrokerData().keySet(), bundle,
                        bundleData, loadData, conf).get(), "broker2");
            } else if (bundle.startsWith("bundle3-")) {
                assertEquals(avgShedder.selectBrokerForBundle(loadData.getBrokerData().keySet(), bundle,
                        bundleData, loadData, conf).get(), "broker4");
            } else {
                fail();
            }
        }
    }

    private void addBundles(LoadData loadData, BrokerData brokerData, String prefix, int count, double msgRate) {
        for (int i = 0; i < count; i++) {
            String bundle = prefix + i;
            brokerData.getLocalData().getBundles().add(bundle);
            TimeAverageMessageData shortTermData = new TimeAverageMessageData();
            shortTermData.setMsgRateIn(msgRate / 2);
            shortTermData.setMsgRateOut(msgRate / 2);
            BundleData bundleData = new BundleData();
            bundleData.setShortTermData(shortTermData);
            loadData.getBundleData().put(bundle, bundleData);
        }
    }

    @DataProvider
    public Object[][] historyModes() {
        return new Object[][] {
                {0, 26.0},
                {1, 20.0}
        };
    }

    @Test(dataProvider = "historyModes")
    public void testRespectUnloadBudgetAfterHistoryRestore(int topK, double expectedStoredX) throws Exception {
        final double mib = 1024.0 * 1024;
        final String range = "/0x00000000_0xffffffff";
        final String bundleX = "tenant/x" + range;
        final String bundleY = "tenant/y" + range;
        final String bundleZ = "tenant/z" + range;
        final String bundleP = "tenant/p" + range;
        final String bundleQ = "tenant/q" + range;

        ServiceConfiguration testConf = new ServiceConfiguration();
        testConf.setLoadBalancerMaxNumberOfBundlesInBundleLoadReport(topK);
        testConf.setLoadBalancerAvgShedderHitCountHighThreshold(1);
        testConf.setMaxUnloadPercentage(0.5);

        try (var store = MetadataStoreExtended.create("memory:local", MetadataStoreConfig.builder().build())) {
            try (var resources = new PulsarResources(store, store)) {
                var writer = newTestLoadManager(testConf, store, resources);
                try {
                    var a = brokerReport(90, Map.of(
                            bundleX, bundleSample(20, mib),
                            bundleY, bundleSample(15, mib),
                            bundleZ, bundleSample(15, mib)));
                    writer.getLoadData().getBrokerData().put("A", a);
                    writer.getLoadData().getBrokerData().put("B", brokerReport(10, Map.of()));
                    for (int i = 0; i < 10; i++) {
                        writer.writeBundleDataOnZooKeeper();
                    }
                    BundleData initial = ObjectMapperFactory.getMapper().reader().readValue(
                            store.get(LoadBalanceResources.BUNDLE_DATA_BASE_PATH + "/" + bundleX)
                                    .join().orElseThrow().getValue(),
                            BundleData.class);
                    assertEquals(initial.getShortTermData().getNumSamples(), 10);
                    assertEquals(initial.getShortTermData().getMsgThroughputIn() / mib, 20.0);

                    // Two hotter bundles on B outrank X when persisting Top-K bundles.
                    writer.getLoadData().getBrokerData().put("A", brokerReport(90, Map.of(
                            bundleX, bundleSample(80, mib),
                            bundleY, bundleSample(15, mib),
                            bundleZ, bundleSample(15, mib))));
                    writer.getLoadData().getBrokerData().put("B", brokerReport(10, Map.of(
                            bundleP, bundleSample(120, mib),
                            bundleQ, bundleSample(100, mib))));
                    writer.writeBundleDataOnZooKeeper();

                    assertEquals(writer.getLoadData().getBundleData().get(bundleX)
                            .getShortTermData().getMsgThroughputIn() / mib, 26.0);
                    BundleData persistedX = ObjectMapperFactory.getMapper().reader().readValue(
                            store.get(LoadBalanceResources.BUNDLE_DATA_BASE_PATH + "/" + bundleX)
                                    .join().orElseThrow().getValue(),
                            BundleData.class);
                    assertEquals(persistedX.getShortTermData().getMsgThroughputIn() / mib, expectedStoredX);
                } finally {
                    writer.stop();
                }
            }

            // Use a fresh manager that restores persisted bundle history from metadata store.
            try (var resources = new PulsarResources(store, store)) {
                var reader = newTestLoadManager(testConf, store, resources);
                try {
                    var load = reader.getLoadData();
                    assertTrue(load.getBundleData().isEmpty());
                    var a = brokerReport(90, Map.of(
                            bundleX, bundleSample(80, mib),
                            bundleY, bundleSample(15, mib),
                            bundleZ, bundleSample(15, mib)));
                    var b = brokerReport(10, Map.of(
                            bundleP, bundleSample(25, mib),
                            bundleQ, bundleSample(25, mib)));
                    load.getBrokerData().put("A", a);
                    load.getBrokerData().put("B", b);
                    reader.writeBundleDataOnZooKeeper();

                    var selected = Set.copyOf(new AvgShedder().findBundlesForUnloading(load, testConf).get("A"));
                    double budget = (a.getLocalData().getMsgThroughputIn() - b.getLocalData().getMsgThroughputIn())
                            * testConf.getMaxUnloadPercentage() / mib;
                    double reported = selected.stream().mapToDouble(bundle ->
                            a.getLocalData().getLastStats().get(bundle).msgThroughputIn / mib).sum();
                    assertEquals(budget, 30.0);
                    assertTrue(reported <= budget, "Selected " + selected + " reported=" + reported
                            + " exceeded budget=" + budget);
                    assertEquals(selected, Set.of(bundleY, bundleZ));
                } finally {
                    reader.stop();
                }
            }
        }
    }

    @Test
    public void testMaxUnloadBundleNumPerSheddingLimitsBrokerPair() {
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setMaxUnloadPercentage(0.5);
        conf.setLoadBalancerAvgShedderHighThreshold(40);
        conf.setLoadBalancerAvgShedderHitCountHighThreshold(2);
        conf.setMaxUnloadBundleNumPerShedding(4);

        LoadData loadData = new LoadData();
        BrokerData brokerData1 = initBrokerData();
        BrokerData brokerData2 = initBrokerData();
        loadData.getBrokerData().put("broker1", brokerData1);
        loadData.getBrokerData().put("broker2", brokerData2);
        brokerData1.getLocalData().setCpu(new ResourceUsage(80, 100));
        brokerData1.getLocalData().setMsgRateIn(10000);
        brokerData1.getLocalData().setMsgRateOut(10000);
        brokerData2.getLocalData().setCpu(new ResourceUsage(30, 100));
        brokerData2.getLocalData().setMsgRateIn(1000);
        brokerData2.getLocalData().setMsgRateOut(1000);
        // Without a limit, AvgShedder sheds (20000 - 2000) * 0.5 / 900 = 10 of these bundles.
        addBundles(loadData, brokerData1, "bundle1-", 11, 900);

        assertEquals(avgShedder.findBundlesForUnloading(loadData, conf).size(), 0);
        Multimap<String, String> bundlesToUnload = avgShedder.findBundlesForUnloading(loadData, conf);

        assertEquals(bundlesToUnload.size(), 4);
        assertEquals(bundlesToUnload.get("broker1").size(), 4);
    }

    @Test
    public void testMaxUnloadBundleNumPerSheddingDefersNextBrokerPair() {
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setMaxUnloadPercentage(0.5);
        conf.setLoadBalancerAvgShedderHighThreshold(40);
        conf.setLoadBalancerAvgShedderHitCountHighThreshold(2);
        conf.setMaxUnloadBundleNumPerShedding(10);

        LoadData loadData = new LoadData();
        BrokerData brokerData1 = initBrokerData();
        BrokerData brokerData2 = initBrokerData();
        BrokerData brokerData3 = initBrokerData();
        BrokerData brokerData4 = initBrokerData();
        loadData.getBrokerData().put("broker1", brokerData1);
        loadData.getBrokerData().put("broker2", brokerData2);
        loadData.getBrokerData().put("broker3", brokerData3);
        loadData.getBrokerData().put("broker4", brokerData4);
        brokerData1.getLocalData().setCpu(new ResourceUsage(80, 100));
        brokerData2.getLocalData().setCpu(new ResourceUsage(30, 100));
        brokerData3.getLocalData().setCpu(new ResourceUsage(76, 100));
        brokerData4.getLocalData().setCpu(new ResourceUsage(34, 100));
        for (BrokerData overloaded : new BrokerData[]{brokerData1, brokerData3}) {
            overloaded.getLocalData().setMsgRateIn(10000);
            overloaded.getLocalData().setMsgRateOut(10000);
        }
        for (BrokerData underloaded : new BrokerData[]{brokerData2, brokerData4}) {
            underloaded.getLocalData().setMsgRateIn(1000);
            underloaded.getLocalData().setMsgRateOut(1000);
        }
        // Without a limit, AvgShedder sheds 10 bundles from each overloaded broker.
        addBundles(loadData, brokerData1, "bundle1-", 11, 900);
        addBundles(loadData, brokerData3, "bundle3-", 11, 900);

        assertEquals(avgShedder.findBundlesForUnloading(loadData, conf).size(), 0);

        Multimap<String, String> bundlesToUnload = avgShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.get("broker1").size(), 10,
                "the first pair, broker2 and broker1, reaches the limit");
        assertEquals(bundlesToUnload.size(), 10, "the second pair waits for the next shedding round");
        bundlesToUnload.values().forEach(bundle -> loadData.getRecentlyUnloadedBundles().put(bundle, 0L));

        bundlesToUnload = avgShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.get("broker3").size(), 10,
                "the second pair, broker4 and broker3, kept its hit counts and sheds without new hits");
        assertEquals(bundlesToUnload.size(), 10);
    }

    private LoadData initLoadDataForBrokerPair(double overloadedMsgRate, double underloadedMsgRate) {
        LoadData loadData = new LoadData();
        BrokerData overloaded = initBrokerData();
        overloaded.getLocalData().setCpu(new ResourceUsage(80, 100));
        overloaded.getLocalData().setMsgRateIn(overloadedMsgRate);
        loadData.getBrokerData().put("overloaded", overloaded);
        BrokerData underloaded = initBrokerData();
        underloaded.getLocalData().setCpu(new ResourceUsage(10, 100));
        underloaded.getLocalData().setMsgRateIn(underloadedMsgRate);
        loadData.getBrokerData().put("underloaded", underloaded);
        return loadData;
    }

    private static ServiceConfiguration initConfForBrokerPair() {
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setMaxUnloadPercentage(0.5);
        conf.setLoadBalancerAvgShedderHitCountHighThreshold(1);
        return conf;
    }

    @Test
    public void testKeepSmallBundlesWhenHotBundleExceedsShare() {
        // The share is (71000 - 11000) * 0.5 = 30000. The hot bundle doesn't fit, and the small bundles carry 250.
        LoadData loadData = initLoadDataForBrokerPair(71000, 11000);
        BrokerData overloaded = loadData.getBrokerData().get("overloaded");
        addBundles(loadData, overloaded, "hot-", 1, 67000);
        addBundles(loadData, overloaded, "small-", 250, 1);

        assertThat(avgShedder.findBundlesForUnloading(loadData, initConfForBrokerPair()).values())
                .as("the small bundles carry less than 1% of the share")
                .isEmpty();
    }

    @Test
    public void testKeepSmallBundlesAfterMediumBundle() {
        // The share is 30000. The medium bundle fits, and the small bundles carry 250.
        LoadData loadData = initLoadDataForBrokerPair(71000, 11000);
        BrokerData overloaded = loadData.getBrokerData().get("overloaded");
        addBundles(loadData, overloaded, "hot-", 1, 60000);
        addBundles(loadData, overloaded, "medium-", 1, 5000);
        addBundles(loadData, overloaded, "small-", 250, 1);

        assertThat(avgShedder.findBundlesForUnloading(loadData, initConfForBrokerPair()).values())
                .as("the medium bundle fits, and the small bundles carry less than 1% of the share")
                .containsExactly("medium-0");
    }

    @Test
    public void testKeepSmallBundlesWhenShareIsNearlyFull() {
        // The share is (21000 - 2200) * 0.5 = 9400. Ten large bundles fill 9000 of it, which leaves 400.
        LoadData loadData = initLoadDataForBrokerPair(21000, 2200);
        BrokerData overloaded = loadData.getBrokerData().get("overloaded");
        addBundles(loadData, overloaded, "large-", 20, 900);
        addBundles(loadData, overloaded, "small-", 1000, 3);

        assertThat(avgShedder.findBundlesForUnloading(loadData, initConfForBrokerPair()).values())
                .as("the small bundles carry 3000, but only 400 of it fits into the share")
                .hasSize(10)
                .allMatch(bundle -> bundle.startsWith("large-"));
    }

    @Test
    public void testOffloadThroughputOfBundlesWithLowMsgRate() {
        // The message rate share is 101250 * 0.5 = 50625. The hot bundle doesn't fit, and the large message bundles
        // carry only 1000. They carry 1000 MB/s, almost all of the throughput of the broker.
        final double mb = 1024 * 1024;
        LoadData loadData = initLoadDataForBrokerPair(101250, 0);
        BrokerData overloaded = loadData.getBrokerData().get("overloaded");
        overloaded.getLocalData().setMsgThroughputIn(1010 * mb);
        addBundles(loadData, overloaded, "hot-", 1, 100000);
        addBundles(loadData, overloaded, "large-messages-", 20, 50);
        addBundles(loadData, overloaded, "small-", 250, 1);
        loadData.getBundleData().get("hot-0").getShortTermData().setMsgThroughputIn(10 * mb);
        for (int i = 0; i < 20; i++) {
            loadData.getBundleData().get("large-messages-" + i).getShortTermData().setMsgThroughputIn(50 * mb);
        }

        assertThat(avgShedder.findBundlesForUnloading(loadData, initConfForBrokerPair()).values())
                .as("the bundles with large messages carry the load of the broker, the small bundles don't")
                .isNotEmpty()
                .allMatch(bundle -> bundle.startsWith("large-messages-"));
    }

    @Test
    public void testManySmallBundlesFillShare() {
        // A broker without load, for example after a restart. The share is 20000 * 0.5 = 10000, which is 500 bundles.
        // Each bundle carries only 0.2% of the share.
        LoadData loadData = initLoadDataForBrokerPair(20000, 0);
        addBundles(loadData, loadData.getBrokerData().get("overloaded"), "small-", 1000, 20);

        assertThat(avgShedder.findBundlesForUnloading(loadData, initConfForBrokerPair()).values())
                .as("the bundles fill at least 95% of the share")
                .hasSizeBetween(475, 500);
    }

    @Test
    public void testMaxUnloadBundleNumPerSheddingDoesNotStopSmallBundles() {
        // The share is 10000. The 10 bundles that the limit allows carry 200, which is 2% of the share.
        LoadData loadData = initLoadDataForBrokerPair(20000, 0);
        addBundles(loadData, loadData.getBrokerData().get("overloaded"), "small-", 1000, 20);
        ServiceConfiguration conf = initConfForBrokerPair();
        conf.setMaxUnloadBundleNumPerShedding(10);

        assertThat(avgShedder.findBundlesForUnloading(loadData, conf).values())
                .as("the limit makes a shedding round smaller, it doesn't stop the shedding")
                .hasSize(10);
    }

    @Test
    public void testRespectUnloadBudgetInMsgRateModeWithLaggingHistory() {
        ServiceConfiguration testConf = new ServiceConfiguration();
        testConf.setMaxUnloadPercentage(0.5);
        testConf.setLoadBalancerAvgShedderHitCountHighThreshold(1);
        testConf.setMinUnloadMessage(100);

        LoadData loadData = new LoadData();
        // With budget=3000 ((8000 - 2000) * 0.5), bundle-x reports 2500 msg/s (shortTerm=1000) and bundle-y
        // reports 1500 msg/s. Selecting bundle-x must deduct 2500 from the budget so bundle-y is skipped.
        NamespaceBundleStats statsX = new NamespaceBundleStats();
        statsX.msgRateIn = 2500;
        NamespaceBundleStats statsY = new NamespaceBundleStats();
        statsY.msgRateIn = 1500;
        NamespaceBundleStats statsOther = new NamespaceBundleStats();
        statsOther.msgRateIn = 4000;
        BrokerData overloaded = brokerReport(90, Map.of("bundle-x", statsX, "bundle-y", statsY,
                "bundle-other", statsOther));

        NamespaceBundleStats destStats = new NamespaceBundleStats();
        destStats.msgRateIn = 2000;
        BrokerData underloaded = brokerReport(10, Map.of("bundle-dest", destStats));

        loadData.getBrokerData().put("overloaded", overloaded);
        loadData.getBrokerData().put("underloaded", underloaded);

        putBundleData(loadData, "bundle-x", 1000);
        putBundleData(loadData, "bundle-y", 1500);
        putBundleData(loadData, "bundle-other", 4000);

        AvgShedder shedder = new AvgShedder();
        Set<String> selected = Set.copyOf(shedder.findBundlesForUnloading(loadData, testConf).get("overloaded"));
        double reportedSelectedMsgRate = selected.stream()
                .mapToDouble(b -> overloaded.getLocalData().getLastStats().get(b).msgRateIn)
                .sum();
        assertTrue(reportedSelectedMsgRate <= 3000.0,
                "Selected " + selected + " msgRate=" + reportedSelectedMsgRate + " exceeded budget=3000.0");
        assertEquals(selected, Set.of("bundle-x"));
    }

    private static void putBundleData(LoadData loadData, String bundle, double shortTermMsgRateIn) {
        BundleData bundleData = new BundleData(10, 1000);
        bundleData.getShortTermData().setMsgRateIn(shortTermMsgRateIn);
        loadData.getBundleData().put(bundle, bundleData);
    }

    private static ModularLoadManagerImpl newTestLoadManager(ServiceConfiguration conf, MetadataStoreExtended store,
                                                             PulsarResources resources) {
        var pulsar = mock(PulsarService.class, RETURNS_DEEP_STUBS);
        when(pulsar.getConfiguration()).thenReturn(conf);
        when(pulsar.getLocalMetadataStore()).thenReturn(store);
        when(pulsar.getPulsarResources()).thenReturn(resources);
        when(pulsar.getLeaderElectionService().isLeader()).thenReturn(true);
        var manager = new ModularLoadManagerImpl();
        manager.initialize(pulsar);
        return manager;
    }

    private static BrokerData brokerReport(int cpuPercent, Map<String, NamespaceBundleStats> samples) {
        var usage = new SystemResourceUsage();
        usage.cpu = new ResourceUsage(cpuPercent, 100);
        var local = new LocalBrokerData();
        local.update(usage, samples);
        return new BrokerData(local);
    }

    private static NamespaceBundleStats bundleSample(int mibPerSecond, double mib) {
        var sample = new NamespaceBundleStats();
        sample.msgThroughputIn = mibPerSecond * mib;
        sample.msgRateIn = 100;
        return sample;
    }
}
