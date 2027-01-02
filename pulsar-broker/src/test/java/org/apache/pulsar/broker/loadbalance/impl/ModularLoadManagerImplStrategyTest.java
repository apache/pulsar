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
import java.util.Set;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LoadData;
import org.apache.pulsar.broker.loadbalance.LoadSheddingStrategy;
import org.apache.pulsar.policies.data.loadbalancer.BrokerData;
import org.apache.pulsar.policies.data.loadbalancer.BundleData;
import org.apache.pulsar.policies.data.loadbalancer.LocalBrokerData;
import org.apache.pulsar.policies.data.loadbalancer.ResourceUsage;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Tests the pairing of the placement strategy and the load shedding strategy in
 * {@link ModularLoadManagerImpl#createLoadBalanceStrategies(ServiceConfiguration)}.
 */
@Test(groups = "broker")
public class ModularLoadManagerImplStrategyTest {

    @Test
    public void testDefaultsPairAvgShedderForSheddingAndPlacement() {
        ServiceConfiguration conf = new ServiceConfiguration();

        assertThat(conf.getLoadBalancerLoadSheddingStrategy()).isEqualTo(AvgShedder.class.getName());
        assertThat(conf.getLoadBalancerLoadPlacementStrategy()).isEqualTo(AvgShedder.class.getName());
        assertThat(conf.getMaxUnloadPercentage()).isEqualTo(0.5);
        assertThat(conf.isLoadBalancerDistributeBundlesEvenlyEnabled()).isFalse();

        ModularLoadManagerImpl.LoadBalanceStrategies strategies =
                ModularLoadManagerImpl.createLoadBalanceStrategies(conf);

        assertThat(strategies.placementStrategy()).isInstanceOf(AvgShedder.class);
        // the shedding and the placement strategy must be the same instance so that the shedder's planned
        // destinations are honored by placement
        assertThat(strategies.loadSheddingStrategy()).isSameAs(strategies.placementStrategy());
    }

    @Test
    public void testExplicitClassicShedderFallsBackToLeastLongTermMessageRatePlacement() {
        // a configuration written before AvgShedder became the default typically sets only the shedding strategy
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setLoadBalancerLoadSheddingStrategy(ThresholdShedder.class.getName());

        ModularLoadManagerImpl.LoadBalanceStrategies strategies =
                ModularLoadManagerImpl.createLoadBalanceStrategies(conf);

        assertThat(strategies.loadSheddingStrategy()).isInstanceOf(ThresholdShedder.class);
        assertThat(strategies.placementStrategy()).isInstanceOf(LeastLongTermMessageRate.class);
    }

    @Test
    public void testExplicitPlacementIsKeptWithClassicShedder() {
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setLoadBalancerLoadSheddingStrategy(ThresholdShedder.class.getName());
        conf.setLoadBalancerLoadPlacementStrategy(LeastResourceUsageWithWeight.class.getName());

        ModularLoadManagerImpl.LoadBalanceStrategies strategies =
                ModularLoadManagerImpl.createLoadBalanceStrategies(conf);

        assertThat(strategies.loadSheddingStrategy()).isInstanceOf(ThresholdShedder.class);
        assertThat(strategies.placementStrategy()).isInstanceOf(LeastResourceUsageWithWeight.class);
    }

    @Test
    public void testAvgShedderSheddingWithOtherPlacementIsNotPaired() {
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setLoadBalancerLoadPlacementStrategy(LeastResourceUsageWithWeight.class.getName());

        ModularLoadManagerImpl.LoadBalanceStrategies strategies =
                ModularLoadManagerImpl.createLoadBalanceStrategies(conf);

        assertThat(strategies.loadSheddingStrategy()).isInstanceOf(AvgShedder.class);
        assertThat(strategies.placementStrategy()).isInstanceOf(LeastResourceUsageWithWeight.class);
    }

    @DataProvider
    public Object[][] sheddingStrategies() {
        return new Object[][] {
                {AvgShedder.class}, {ThresholdShedder.class}, {OverloadShedder.class}, {UniformLoadShedder.class}
        };
    }

    @Test(dataProvider = "sheddingStrategies")
    public void testExcludedNamespacesDoNotConsumeUnloadBudget(Class<? extends LoadSheddingStrategy> strategy) {
        ServiceConfiguration conf = new ServiceConfiguration();
        conf.setLoadBalancerLoadSheddingStrategy(strategy.getName());
        conf.setLoadBalancerSheddingExcludedNamespaces(Set.of("public/excluded"));
        conf.setLoadBalancerAvgShedderHitCountHighThreshold(1);
        conf.setLoadBalancerBrokerOverloadedThresholdPercentage(80);
        LoadSheddingStrategy shedder = ModularLoadManagerImpl.createLoadBalanceStrategies(conf).loadSheddingStrategy();

        LoadData loadData = new LoadData();
        LocalBrokerData busy = new LocalBrokerData();
        busy.setCpu(new ResourceUsage(90, 100));
        busy.setMsgThroughputIn(100 * 1024 * 1024);
        loadData.getBrokerData().put("busy", new BrokerData(busy));
        LocalBrokerData idle = new LocalBrokerData();
        idle.setCpu(new ResourceUsage(10, 100));
        idle.setMsgThroughputIn(10 * 1024 * 1024);
        loadData.getBrokerData().put("idle", new BrokerData(idle));

        // One excluded bundle would consume enough of the budget to prevent either movable bundle being picked.
        String first = "public/movable/0x00000000_0x80000000";
        String second = "public/movable/0x80000000_0xffffffff";
        addBundle(loadData, busy, "public/excluded/0x00000000_0x80000000", 40);
        addBundle(loadData, busy, "public/excluded/0x80000000_0xffffffff", 40);
        addBundle(loadData, busy, first, 10);
        addBundle(loadData, busy, second, 10);

        assertThat(shedder.findBundlesForUnloading(loadData, conf).get("busy"))
                .containsExactlyInAnyOrder(first, second);

        conf.setLoadBalancerSheddingExcludedNamespaces(Set.of("public/excluded", "public/movable"));
        assertThat(shedder.findBundlesForUnloading(loadData, conf).isEmpty()).isTrue();
        assertThat(loadData.getBundleData()).hasSize(4);
    }

    private static void addBundle(LoadData loadData, LocalBrokerData broker, String name, int throughputMiB) {
        BundleData data = new BundleData(1, 1);
        data.getShortTermData().setMsgThroughputIn(throughputMiB * 1024 * 1024);
        loadData.getBundleData().put(name, data);
        broker.getBundles().add(name);
    }
}
