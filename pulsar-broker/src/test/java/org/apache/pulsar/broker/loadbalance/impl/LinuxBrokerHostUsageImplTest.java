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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.loadbalance.LinuxInfoUtils;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;

@CustomLog
public class LinuxBrokerHostUsageImplTest {

    @Test
    public void checkOverrideBrokerNicSpeedGbps() {
        @Cleanup("shutdown")
        ScheduledExecutorService executorService = Executors.newSingleThreadScheduledExecutor();
        LinuxBrokerHostUsageImpl linuxBrokerHostUsage =
                new LinuxBrokerHostUsageImpl(1, Optional.of(3.0), new ArrayList<>(), executorService);
        List<String> nics = new ArrayList<>();
        nics.add("1");
        nics.add("2");
        nics.add("3");
        double totalLimit = linuxBrokerHostUsage.getTotalNicLimitWithConfiguration(nics);
        Assert.assertEquals(totalLimit, 3.0 * 1000 * 1000 * 3);
    }

    @Test
    public void checkOverrideBrokerNics() {
        try (MockedStatic<LinuxInfoUtils> mockedUtils = Mockito.mockStatic(LinuxInfoUtils.class)) {
            mockedUtils.when(() -> LinuxInfoUtils.getTotalNicUsage(any(), any(), any())).thenReturn(3.0d);
            mockedUtils.when(LinuxInfoUtils::getCpuUsageForEntireHost).thenReturn(LinuxInfoUtils.ResourceUsage.empty());
            List<String> nics = new ArrayList<>();
            nics.add("1");
            nics.add("2");
            nics.add("3");
            ServiceConfiguration config = new ServiceConfiguration();
            config.setLoadBalancerOverrideBrokerNicSpeedGbps(Optional.of(3.0d));
            config.setLoadBalancerOverrideBrokerNics(nics);
            PulsarService pulsarService = mock(PulsarService.class);
            when(pulsarService.getConfiguration()).thenReturn(config);
            @Cleanup("shutdown")
            ScheduledExecutorService executorService = Executors.newSingleThreadScheduledExecutor();
            when(pulsarService.getLoadManagerExecutor()).thenReturn(executorService);
            LinuxBrokerHostUsageImpl linuxBrokerHostUsage = new LinuxBrokerHostUsageImpl(pulsarService);
            linuxBrokerHostUsage.calculateBrokerHostUsage();
            double totalLimit = linuxBrokerHostUsage.getTotalNicLimitWithConfiguration(nics);
            Assert.assertEquals(totalLimit, 3.0 * 1000 * 1000 * 3);
            double totalNicLimitRx = linuxBrokerHostUsage.getBrokerHostUsage().getBandwidthIn().limit;
            double totalNicLimitTx = linuxBrokerHostUsage.getBrokerHostUsage().getBandwidthOut().limit;
            Assert.assertEquals(totalNicLimitRx, 3.0 * 1000 * 1000 * 3);
            Assert.assertEquals(totalNicLimitTx, 3.0 * 1000 * 1000 * 3);
        }
    }

    @Test
    public void testCpuUsage() throws InterruptedException {
        if (!LinuxInfoUtils.isLinux()) {
            return;
        }

        @Cleanup("shutdown")
        ScheduledExecutorService executorService = Executors.newSingleThreadScheduledExecutor();
        LinuxBrokerHostUsageImpl linuxBrokerHostUsage =
                new LinuxBrokerHostUsageImpl(Integer.MAX_VALUE, Optional.empty(),
                        new ArrayList<>(), executorService);

        linuxBrokerHostUsage.calculateBrokerHostUsage();
        TimeUnit.SECONDS.sleep(1);
        linuxBrokerHostUsage.calculateBrokerHostUsage();

        double usage = linuxBrokerHostUsage.getBrokerHostUsage().getCpu().usage;
        double limit = linuxBrokerHostUsage.getBrokerHostUsage().getCpu().limit;
        float percentUsage = linuxBrokerHostUsage.getBrokerHostUsage().getCpu().percentUsage();

        Assert.assertTrue(usage > 0);
        Assert.assertTrue(limit > 0);
        // Without a cgroup CPU quota, the limit comes from the JVM's CPU count, while the usage covers all the CPUs
        // that the cgroup's processes use. With the CPU count set lower than that (-PtestCpuCount), the usage can
        // exceed the limit.
        boolean cpuCountOverridden = ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
                .anyMatch(arg -> arg.startsWith("-XX:ActiveProcessorCount="));
        if (!cpuCountOverridden) {
            Assert.assertTrue(limit >= usage);
        }
        Assert.assertTrue(percentUsage > 0);

        log.info().attr("usage", usage).attr("limit", limit)
                .attr("percentUsage", percentUsage).log("Host usage");
    }
}
