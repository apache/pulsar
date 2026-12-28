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
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import com.google.common.collect.Multimap;
import java.util.HashMap;
import java.util.Map;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LoadData;
import org.apache.pulsar.policies.data.loadbalancer.BrokerData;
import org.apache.pulsar.policies.data.loadbalancer.BundleData;
import org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData;
import org.apache.pulsar.policies.data.loadbalancer.NamespaceBundleStats;
import org.apache.pulsar.policies.data.loadbalancer.SystemResourceUsage;
import org.apache.pulsar.policies.data.loadbalancer.TimeAverageMessageData;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class UniformLoadShedderTest {
    private UniformLoadShedder uniformLoadShedder;

    private final ServiceConfiguration conf;

    public UniformLoadShedderTest() {
        conf = new ServiceConfiguration();
    }

    @BeforeMethod
    public void setup() {
        uniformLoadShedder = new UniformLoadShedder();
    }

    @Test
    public void testMaxUnloadBundleNumPerShedding(){
        conf.setMaxUnloadBundleNumPerShedding(2);
        int numBundles = 20;
        LoadData loadData = new LoadData();

        LocalBrokerData broker1 = new LocalBrokerData();
        LocalBrokerData broker2 = new LocalBrokerData();

        String broker2Name = "broker2";

        double brokerThroughput = 0;

        for (int i = 1; i <= numBundles; ++i) {
            broker1.getBundles().add("bundle-" + i);

            BundleData bundle = new BundleData();

            TimeAverageMessageData timeAverageMessageData = new TimeAverageMessageData();

            double throughput = 1 * 1024 * 1024;
            timeAverageMessageData.setMsgThroughputIn(throughput);
            timeAverageMessageData.setMsgThroughputOut(throughput);
            bundle.setShortTermData(timeAverageMessageData);
            loadData.getBundleData().put("bundle-" + i, bundle);

            brokerThroughput += throughput;
        }

        broker1.setMsgThroughputIn(brokerThroughput);
        broker1.setMsgThroughputOut(brokerThroughput);

        loadData.getBrokerData().put("broker-1", new BrokerData(broker1));
        loadData.getBrokerData().put(broker2Name, new BrokerData(broker2));

        Multimap<String, String> bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.size(), 2);
    }

    @Test
    public void testBrokerWithMultipleBundles() {
        int numBundles = 10;
        LoadData loadData = new LoadData();

        LocalBrokerData broker1 = new LocalBrokerData();
        LocalBrokerData broker2 = new LocalBrokerData();

        String broker2Name = "broker2";

        double brokerThroughput = 0;

        for (int i = 1; i <= numBundles; ++i) {
            broker1.getBundles().add("bundle-" + i);

            BundleData bundle = new BundleData();

            TimeAverageMessageData timeAverageMessageData = new TimeAverageMessageData();

            double throughput = i * 1024 * 1024;
            timeAverageMessageData.setMsgThroughputIn(throughput);
            timeAverageMessageData.setMsgThroughputOut(throughput);
            bundle.setShortTermData(timeAverageMessageData);
            loadData.getBundleData().put("bundle-" + i, bundle);

            brokerThroughput += throughput;
        }

        broker1.setMsgThroughputIn(brokerThroughput);
        broker1.setMsgThroughputOut(brokerThroughput);

        loadData.getBrokerData().put("broker-1", new BrokerData(broker1));
        loadData.getBrokerData().put(broker2Name, new BrokerData(broker2));

        Multimap<String, String> bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);
        assertFalse(bundlesToUnload.isEmpty());
    }

    @Test
    public void testOverloadBrokerSelect() {
        conf.setMaxUnloadBundleNumPerShedding(1);
        conf.setMaxUnloadPercentage(0.5);
        int numBrokers = 5;
        int numBundles = 5;
        LoadData loadData = new LoadData();

        LocalBrokerData[] localBrokerDatas = new LocalBrokerData[]{
                new LocalBrokerData(),
                new LocalBrokerData(),
                new LocalBrokerData(),
                new LocalBrokerData(),
                new LocalBrokerData()};

        String[] brokerNames = new String[]{"broker0", "broker1", "broker2", "broker3", "broker4"};

        double[] brokerMsgRates = new double[]{
                50000, // broker0
                60000, // broker1
                70000, // broker2
                10000, // broker3
                20000}; // broker4

        double[] brokerMsgThroughputs = new double[]{
                50 * 1024 * 1024, // broker0
                60 * 1024 * 1024, // broker1
                70 * 1024 * 1024, // broker2
                80 * 1024 * 1024, // broker3
                10 * 1024 * 1024}; // broker4


        for (int brokerId = 0; brokerId < numBrokers; brokerId++) {
            double msgRate = brokerMsgRates[brokerId] / numBundles;
            double throughput = brokerMsgThroughputs[brokerId] / numBundles;
            for (int i = 0; i < numBundles; ++i) {
                String bundleName = "broker-" + brokerId + "-bundle-" + i;
                localBrokerDatas[brokerId].getBundles().add(bundleName);
                localBrokerDatas[brokerId].setMsgRateIn(brokerMsgRates[brokerId]);
                localBrokerDatas[brokerId].setMsgThroughputIn(brokerMsgThroughputs[brokerId]);
                BundleData bundle = new BundleData();

                TimeAverageMessageData timeAverageMessageData = new TimeAverageMessageData();
                timeAverageMessageData.setMsgRateIn(msgRate);
                timeAverageMessageData.setMsgThroughputIn(throughput);
                bundle.setShortTermData(timeAverageMessageData);
                loadData.getBundleData().put(bundleName, bundle);
            }
           loadData.getBrokerData().put(brokerNames[brokerId], new BrokerData(localBrokerDatas[brokerId]));
        }

        // disable throughput based load shedding, enable rate based load shedding only
        conf.setLoadBalancerMsgRateDifferenceShedderThreshold(50);
        conf.setLoadBalancerMsgThroughputMultiplierDifferenceShedderThreshold(0);

        Multimap<String, String> bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.size(), 1);
        assertTrue(bundlesToUnload.containsKey("broker2"));


        // disable rate based load shedding, enable throughput based load shedding only
        conf.setLoadBalancerMsgRateDifferenceShedderThreshold(0);
        conf.setLoadBalancerMsgThroughputMultiplierDifferenceShedderThreshold(2);

        bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.size(), 1);
        assertTrue(bundlesToUnload.containsKey("broker3"));

        // enable both rate and throughput based load shedding, but rate based load shedding has higher priority
        conf.setLoadBalancerMsgRateDifferenceShedderThreshold(50);
        conf.setLoadBalancerMsgThroughputMultiplierDifferenceShedderThreshold(2);

        bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.size(), 1);
        assertTrue(bundlesToUnload.containsKey("broker2"));
    }

    @Test
    public void testSmallTrafficShedding(){
        conf.setMinUnloadMessage(0);
        conf.setMinUnloadMessageThroughput(0);
        conf.setMaxUnloadPercentage(0.5);
        conf.setMaxUnloadBundleNumPerShedding(-1);

        // The situation under small msgRate
        int numBundles = 5;
        LoadData loadData = new LoadData();

        LocalBrokerData broker1 = new LocalBrokerData();
        LocalBrokerData broker2 = new LocalBrokerData();

        double brokerMsgRateIn = 0;
        double brokerMsgRateOut = 0;

        for (int i = 1; i <= numBundles; ++i) {
            broker1.getBundles().add("bundle-" + i);

            BundleData bundle = new BundleData();

            double msgRateIn = 50;
            double msgRateOut = 50;
            TimeAverageMessageData timeAverageMessageData = new TimeAverageMessageData();
            timeAverageMessageData.setMsgRateIn(msgRateIn);
            timeAverageMessageData.setMsgRateOut(msgRateOut);
            bundle.setShortTermData(timeAverageMessageData);
            loadData.getBundleData().put("bundle-" + i, bundle);

            brokerMsgRateIn += msgRateIn;
            brokerMsgRateOut += msgRateOut;
        }

        broker1.setMsgRateIn(brokerMsgRateIn);
        broker1.setMsgRateOut(brokerMsgRateOut);

        loadData.getBrokerData().put("broker-1", new BrokerData(broker1));
        loadData.getBrokerData().put("broker-2", new BrokerData(broker2));

        Multimap<String, String> bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.size(), 2);


        // The situation under small throughput
        loadData = new LoadData();

        broker1 = new LocalBrokerData();
        broker2 = new LocalBrokerData();

        double brokerThroughputIn = 0;
        double brokerThroughputOut = 0;

        for (int i = 1; i <= numBundles; ++i) {
            broker1.getBundles().add("bundle-" + i);

            BundleData bundle = new BundleData();

            double msgThroughputIn = 1024;
            double msgThroughputOut = 1024;
            TimeAverageMessageData timeAverageMessageData = new TimeAverageMessageData();
            timeAverageMessageData.setMsgThroughputIn(msgThroughputIn);
            timeAverageMessageData.setMsgThroughputOut(msgThroughputOut);
            bundle.setShortTermData(timeAverageMessageData);
            loadData.getBundleData().put("bundle-" + i, bundle);

            brokerThroughputIn += msgThroughputIn;
            brokerThroughputOut += msgThroughputOut;
        }

        broker1.setMsgThroughputIn(brokerThroughputIn);
        broker1.setMsgThroughputOut(brokerThroughputOut);

        loadData.getBrokerData().put("broker-1", new BrokerData(broker1));
        loadData.getBrokerData().put("broker-2", new BrokerData(broker2));

        bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);
        assertEquals(bundlesToUnload.size(), 2);
    }

    @Test
    public void testSkipsBundleWhenLatestOwnerReportExceedsRemainingBudget() {
        // The unload budget is computed from the owner's latest broker-level totals, but each
        // candidate bundle is costed with its short-term average. When the short-term average
        // lags the owner's latest report, a bundle can pass the budget check even though its
        // latest owner-reported traffic is far above the budget. Such a bundle must be skipped.
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setLoadBalancerMsgRateDifferenceShedderThreshold(0);
        conf.setLoadBalancerMsgThroughputMultiplierDifferenceShedderThreshold(2);
        conf.setMaxUnloadPercentage(0.5);
        conf.setMinUnloadMessageThroughput(0);
        conf.setMaxUnloadBundleNumPerShedding(-1);

        double mib = 1024 * 1024;
        LoadData loadData = new LoadData();

        LocalBrokerData broker1 = new LocalBrokerData();
        LocalBrokerData broker2 = new LocalBrokerData();

        // bundle-X: the short-term average lags the owner's latest report (26 MiB/s vs 80 MiB/s).
        BundleData bundleX = new BundleData();
        TimeAverageMessageData xShortTerm = new TimeAverageMessageData();
        xShortTerm.setMsgThroughputIn(26 * mib);
        bundleX.setShortTermData(xShortTerm);
        loadData.getBundleData().put("bundle-X", bundleX);

        // bundle-Y: the short-term average and the latest report agree (2 MiB/s).
        BundleData bundleY = new BundleData();
        TimeAverageMessageData yShortTerm = new TimeAverageMessageData();
        yShortTerm.setMsgThroughputIn(2 * mib);
        bundleY.setShortTermData(yShortTerm);
        loadData.getBundleData().put("bundle-Y", bundleY);

        // The owner's latest per-bundle report. Broker-1's totals are recomputed from it,
        // giving a broker throughput of 82 MiB/s against broker-2's 0.
        Map<String, NamespaceBundleStats> lastStats = new HashMap<>();
        NamespaceBundleStats xLatest = new NamespaceBundleStats();
        xLatest.msgThroughputIn = 80 * mib;
        lastStats.put("bundle-X", xLatest);
        NamespaceBundleStats yLatest = new NamespaceBundleStats();
        yLatest.msgThroughputIn = 2 * mib;
        lastStats.put("bundle-Y", yLatest);
        broker1.update(new SystemResourceUsage(), lastStats);

        loadData.getBrokerData().put("broker-1", new BrokerData(broker1));
        loadData.getBrokerData().put("broker-2", new BrokerData(broker2));

        Multimap<String, String> bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);

        // The throughput budget is (82 MiB/s - 1) * 0.5 ~= 41 MiB/s. bundle-X carries 80 MiB/s
        // on the owner's own report, more than the whole budget, so it must be skipped.
        // bundle-Y (2 MiB/s) is within budget and must still be unloaded.
        assertFalse(bundlesToUnload.containsEntry("broker-1", "bundle-X"),
                "bundle-X carries 80 MiB/s on the owner's latest report, above the ~41 MiB/s budget");
        assertTrue(bundlesToUnload.containsEntry("broker-1", "bundle-Y"));
    }

    @DataProvider
    public Object[][] fractionalBundleTraffic() {
        // {shed by message rate, traffic of each bundle}
        return new Object[][]{{true, 0.5}, {true, 1.5}, {false, 0.5}};
    }

    @Test(dataProvider = "fractionalBundleTraffic")
    public void testUnloadsNoMoreThanTargetWithFractionalBundleTraffic(boolean byMsgRate, double bundleTraffic) {
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setMaxUnloadPercentage(0.5);
        conf.setMinUnloadMessageThroughput(0);

        // broker-1 owns 5000 bundles with the same traffic and broker-2 carries as much as 1000 of them, so the
        // traffic to unload is (5000 - 1000) * 0.5 = 2000 bundles.
        LocalBrokerData broker1 = new LocalBrokerData();
        LocalBrokerData broker2 = new LocalBrokerData();
        LoadData loadData = new LoadData();
        for (int i = 0; i < 5000; i++) {
            TimeAverageMessageData shortTermData = new TimeAverageMessageData();
            if (byMsgRate) {
                shortTermData.setMsgRateIn(bundleTraffic);
            } else {
                shortTermData.setMsgThroughputIn(bundleTraffic);
            }
            BundleData bundle = new BundleData();
            bundle.setShortTermData(shortTermData);
            loadData.getBundleData().put("bundle-" + i, bundle);
            broker1.getBundles().add("bundle-" + i);
        }
        if (byMsgRate) {
            broker1.setMsgRateIn(5000 * bundleTraffic);
            broker2.setMsgRateIn(1000 * bundleTraffic);
        } else {
            broker1.setMsgThroughputIn(5000 * bundleTraffic);
            broker2.setMsgThroughputIn(1000 * bundleTraffic);
        }
        loadData.getBrokerData().put("broker-1", new BrokerData(broker1));
        loadData.getBrokerData().put("broker-2", new BrokerData(broker2));

        Multimap<String, String> bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);

        assertThat(bundlesToUnload.get("broker-1")).hasSize(2000);
    }

    @Test
    public void testUnloadsBundleWithThroughputAboveIntegerMaxValue() {
        double gib = 1024 * 1024 * 1024;
        LocalBrokerData broker1 = new LocalBrokerData();
        LocalBrokerData broker2 = new LocalBrokerData();
        LoadData loadData = new LoadData();
        for (int i = 0; i < 3; i++) {
            TimeAverageMessageData shortTermData = new TimeAverageMessageData();
            shortTermData.setMsgThroughputIn(4 * gib);
            BundleData bundle = new BundleData();
            bundle.setShortTermData(shortTermData);
            loadData.getBundleData().put("bundle-" + i, bundle);
            broker1.getBundles().add("bundle-" + i);
        }
        broker1.setMsgThroughputIn(12 * gib);
        broker2.setMsgThroughputIn(gib);
        loadData.getBrokerData().put("broker-1", new BrokerData(broker1));
        loadData.getBrokerData().put("broker-2", new BrokerData(broker2));

        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setMaxUnloadPercentage(0.5);
        Multimap<String, String> bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);

        // The traffic to unload is (12 GiB/s - 1 GiB/s) * 0.5 = 5.5 GiB/s, enough for one bundle of 4 GiB/s.
        assertThat(bundlesToUnload.get("broker-1")).hasSize(1);
    }

    @DataProvider
    public Object[][] brokerThroughputsAboveIntegerMaxValue() {
        // {GiB/s of broker-1, GiB/s of broker-2, expected number of unloaded bundles with 0.25 GiB/s}
        return new Object[][]{
                // The ratio is 1.2, which is below the threshold of 4.
                {12, 10, 0},
                // The ratio is 6 and the traffic to unload is (30 GiB/s - 5 GiB/s) * 0.5 = 12.5 GiB/s.
                {30, 5, 50}};
    }

    @Test(dataProvider = "brokerThroughputsAboveIntegerMaxValue")
    public void testComparesBrokersWithThroughputAboveIntegerMaxValue(int broker1Gib, int broker2Gib,
                                                                      int expectedBundles) {
        double gib = 1024 * 1024 * 1024;
        LocalBrokerData broker1 = new LocalBrokerData();
        LocalBrokerData broker2 = new LocalBrokerData();
        LoadData loadData = new LoadData();
        for (int i = 0; i < broker1Gib * 4; i++) {
            TimeAverageMessageData shortTermData = new TimeAverageMessageData();
            shortTermData.setMsgThroughputIn(0.25 * gib);
            BundleData bundle = new BundleData();
            bundle.setShortTermData(shortTermData);
            loadData.getBundleData().put("bundle-" + i, bundle);
            broker1.getBundles().add("bundle-" + i);
        }
        broker1.setMsgThroughputIn(broker1Gib * gib);
        broker2.setMsgThroughputIn(broker2Gib * gib);
        loadData.getBrokerData().put("broker-1", new BrokerData(broker1));
        loadData.getBrokerData().put("broker-2", new BrokerData(broker2));

        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setMaxUnloadPercentage(0.5);
        Multimap<String, String> bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);

        assertThat(bundlesToUnload.get("broker-1")).hasSize(expectedBundles);
    }

    @Test
    public void testSkipsBundleWhenLatestOwnerMsgRateExceedsRemainingBudget() {
        // Same as above for the msg-rate branch: bundle-X's short-term average (2600 msg/s) lags the owner's
        // latest report (8000 msg/s), and the msg-rate budget is (8200 - 1) * 0.5 ~= 4100 msg/s.
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setLoadBalancerMsgRateDifferenceShedderThreshold(50);
        conf.setLoadBalancerMsgThroughputMultiplierDifferenceShedderThreshold(0);
        conf.setMaxUnloadPercentage(0.5);
        conf.setMinUnloadMessage(0);
        conf.setMaxUnloadBundleNumPerShedding(-1);

        LoadData loadData = new LoadData();

        LocalBrokerData broker1 = new LocalBrokerData();
        LocalBrokerData broker2 = new LocalBrokerData();

        BundleData bundleX = new BundleData();
        TimeAverageMessageData xShortTerm = new TimeAverageMessageData();
        xShortTerm.setMsgRateIn(2600);
        bundleX.setShortTermData(xShortTerm);
        loadData.getBundleData().put("bundle-X", bundleX);

        BundleData bundleY = new BundleData();
        TimeAverageMessageData yShortTerm = new TimeAverageMessageData();
        yShortTerm.setMsgRateIn(200);
        bundleY.setShortTermData(yShortTerm);
        loadData.getBundleData().put("bundle-Y", bundleY);

        Map<String, NamespaceBundleStats> lastStats = new HashMap<>();
        NamespaceBundleStats xLatest = new NamespaceBundleStats();
        xLatest.msgRateIn = 8000;
        lastStats.put("bundle-X", xLatest);
        NamespaceBundleStats yLatest = new NamespaceBundleStats();
        yLatest.msgRateIn = 200;
        lastStats.put("bundle-Y", yLatest);
        broker1.update(new SystemResourceUsage(), lastStats);

        loadData.getBrokerData().put("broker-1", new BrokerData(broker1));
        loadData.getBrokerData().put("broker-2", new BrokerData(broker2));

        Multimap<String, String> bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);

        assertFalse(bundlesToUnload.containsEntry("broker-1", "bundle-X"),
                "bundle-X carries 8000 msg/s on the owner's latest report, above the ~4100 msg/s budget");
        assertTrue(bundlesToUnload.containsEntry("broker-1", "bundle-Y"));
    }

    @Test
    public void testKeepsShortTermAverageWhenLatestOwnerReportIsLower() {
        // The cost of a bundle is the larger of its short-term average and the owner's latest report. When the
        // traffic is falling, the average is the larger one and must still be used.
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setLoadBalancerMsgRateDifferenceShedderThreshold(0);
        conf.setLoadBalancerMsgThroughputMultiplierDifferenceShedderThreshold(2);
        conf.setMaxUnloadPercentage(0.5);
        conf.setMinUnloadMessageThroughput(0);
        conf.setMaxUnloadBundleNumPerShedding(-1);

        double mib = 1024 * 1024;
        LoadData loadData = new LoadData();

        LocalBrokerData broker1 = new LocalBrokerData();
        LocalBrokerData broker2 = new LocalBrokerData();

        // bundle-X: short-term average 30 MiB/s, latest report 5 MiB/s (traffic is falling).
        BundleData bundleX = new BundleData();
        TimeAverageMessageData xShortTerm = new TimeAverageMessageData();
        xShortTerm.setMsgThroughputIn(30 * mib);
        bundleX.setShortTermData(xShortTerm);
        loadData.getBundleData().put("bundle-X", bundleX);

        // bundle-Y: 40 MiB/s on both the average and the latest report, above the budget.
        BundleData bundleY = new BundleData();
        TimeAverageMessageData yShortTerm = new TimeAverageMessageData();
        yShortTerm.setMsgThroughputIn(40 * mib);
        bundleY.setShortTermData(yShortTerm);
        loadData.getBundleData().put("bundle-Y", bundleY);

        Map<String, NamespaceBundleStats> lastStats = new HashMap<>();
        NamespaceBundleStats xLatest = new NamespaceBundleStats();
        xLatest.msgThroughputIn = 5 * mib;
        lastStats.put("bundle-X", xLatest);
        NamespaceBundleStats yLatest = new NamespaceBundleStats();
        yLatest.msgThroughputIn = 40 * mib;
        lastStats.put("bundle-Y", yLatest);
        broker1.update(new SystemResourceUsage(), lastStats);

        loadData.getBrokerData().put("broker-1", new BrokerData(broker1));
        loadData.getBrokerData().put("broker-2", new BrokerData(broker2));

        // The budget is (45 MiB/s - 1) * 0.5 ~= 22.5 MiB/s. bundle-X is costed at its 30 MiB/s average, above
        // the budget, so it is skipped; costing it at the latest 5 MiB/s would unload it.
        assertTrue(uniformLoadShedder.findBundlesForUnloading(loadData, conf).isEmpty());
    }

    @DataProvider
    public Object[][] shedByMsgRate() {
        return new Object[][]{{true}, {false}};
    }

    @Test(dataProvider = "shedByMsgRate")
    public void testDoesNotUnloadBundlesWithoutTraffic(boolean byMsgRate) {
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setMaxUnloadPercentage(0.5);
        if (!byMsgRate) {
            // The msg-rate threshold has priority, disable it to shed by throughput.
            conf.setLoadBalancerMsgRateDifferenceShedderThreshold(0);
        }

        // broker-1 owns 11 bundles with the same traffic and 100 bundles without traffic. broker-2 carries as much
        // as one active bundle, so the traffic to unload is (11 - 1) * 0.5 = 5 active bundles.
        double msgRate = 1000;
        double msgThroughput = 1024 * 1024;
        LocalBrokerData broker1 = new LocalBrokerData();
        LocalBrokerData broker2 = new LocalBrokerData();
        LoadData loadData = new LoadData();
        for (int i = 0; i < 111; i++) {
            boolean active = i < 11;
            String bundleName = (active ? "active-" : "idle-") + i;
            TimeAverageMessageData shortTermData = new TimeAverageMessageData();
            shortTermData.setMsgRateIn(active ? msgRate : 0);
            shortTermData.setMsgThroughputIn(active ? msgThroughput : 0);
            BundleData bundle = new BundleData();
            bundle.setShortTermData(shortTermData);
            loadData.getBundleData().put(bundleName, bundle);
            broker1.getBundles().add(bundleName);
        }
        broker1.setMsgRateIn(11 * msgRate);
        broker1.setMsgThroughputIn(11 * msgThroughput);
        broker2.setMsgRateIn(msgRate);
        broker2.setMsgThroughputIn(msgThroughput);
        loadData.getBrokerData().put("broker-1", new BrokerData(broker1));
        loadData.getBrokerData().put("broker-2", new BrokerData(broker2));

        Multimap<String, String> bundlesToUnload = uniformLoadShedder.findBundlesForUnloading(loadData, conf);

        // Unloading a bundle without traffic moves no load, it only closes its topics.
        assertThat(bundlesToUnload.get("broker-1"))
                .hasSize(5)
                .allMatch(bundle -> bundle.startsWith("active-"));
    }
}
