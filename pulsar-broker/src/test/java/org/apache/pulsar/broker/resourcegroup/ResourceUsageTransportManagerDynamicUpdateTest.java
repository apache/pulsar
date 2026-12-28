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

import static org.testng.Assert.assertTrue;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsage;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Reproducer for apache/pulsar#28223.
 *
 * <p>{@code resourceUsageTransportPublishIntervalInSecs} is a dynamic field whose documentation promises that
 * "Dynamic changes take effect at runtime and reschedule any running tasks", and that the interval "also controls how
 * frequently usage reports are published for cross-broker coordination". {@link ResourceGroupService} honours this by
 * cancelling and re-scheduling its periodic tasks when the period changes. However, the usage report publisher inside
 * {@link ResourceUsageTopicTransportManager} reads the interval once when the manager is created and never
 * re-schedules, so reports keep going out at the startup interval until the broker restarts.
 *
 * <p>This test starts the manager with a short (1s) publish interval, lets reports flow, then updates the interval to
 * a much larger value (the runtime equivalent of {@code pulsar-admin brokers update-dynamic-config}). It asserts the
 * publisher stops emitting at the old 1s cadence. Before the fix it keeps publishing every second and the assertion
 * fails.
 */
public class ResourceUsageTransportManagerDynamicUpdateTest extends MockedPulsarServiceBaseTest {

    private static final int INITIAL_PUBLISH_INTERVAL_SECS = 1;
    private static final int UPDATED_PUBLISH_INTERVAL_SECS = 600;
    private static final int OBSERVATION_WINDOW_MS = 10_000;
    /**
     * With the bug the publisher keeps emitting one report every second, so roughly
     * {@code OBSERVATION_WINDOW_MS / 1000} reports arrive in the window. After the fix it reschedules to the new
     * {@link #UPDATED_PUBLISH_INTERVAL_SECS} cadence, so at most a couple of in-flight/detecting reports may arrive.
     * This bound separates the two outcomes with a wide margin on both sides.
     */
    private static final int MAX_REPORTS_AFTER_UPDATE = 5;
    private static final int WARMUP_REPORT_TARGET = 3;
    private static final long WARMUP_TIMEOUT_MS = 30_000;

    private ResourceUsageTopicTransportManager tManager;

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        prepareData();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        if (tManager != null) {
            tManager.close();
        }
        super.internalCleanup();
    }

    @Test(timeOut = 120_000)
    public void testDynamicIntervalUpdateReschedulesPublisher() throws Exception {
        AtomicInteger received = new AtomicInteger(0);

        ResourceUsagePublisher publisher = new ResourceUsagePublisher() {
            @Override
            public String getID() {
                return "dynamic-interval-rg";
            }

            @Override
            public void fillResourceUsage(ResourceUsage resourceUsage) {
                resourceUsage.setOwner(getID());
                resourceUsage.setPublish().setMessagesPerPeriod(1).setBytesPerPeriod(1);
                resourceUsage.setStorage().setTotalBytes(1);
            }
        };

        ResourceUsageConsumer consumer = new ResourceUsageConsumer() {
            @Override
            public String getID() {
                return "dynamic-interval-rg";
            }

            @Override
            public void acceptResourceUsage(String broker, ResourceUsage resourceUsage) {
                received.incrementAndGet();
            }
        };

        tManager.registerResourceUsagePublisher(publisher);
        tManager.registerResourceUsageConsumer(consumer);
        try {
            // The manager started with a 1s interval, so reports must already be flowing.
            awaitReportCount(received, WARMUP_REPORT_TARGET, WARMUP_TIMEOUT_MS);

            // Simulate the runtime effect of `pulsar-admin brokers update-dynamic-config --config
            // resourceUsageTransportPublishIntervalInSecs --value 600`. A dynamic update is applied by setting this
            // field on the live ServiceConfiguration (see BrokerService#configValueChanged), which is exactly what
            // pulsar.getConfiguration() returns here.
            conf.setResourceUsageTransportPublishIntervalInSecs(UPDATED_PUBLISH_INTERVAL_SECS);

            int before = received.get();
            Thread.sleep(OBSERVATION_WINDOW_MS);
            int during = received.get() - before;

            // Expected behaviour: the publisher reschedules to the new 600s interval, so it must NOT keep emitting one
            // report per second (the startup interval). With the bug it does, and `during` is ~10 here.
            assertTrue(during <= MAX_REPORTS_AFTER_UPDATE,
                    "After resourceUsageTransportPublishIntervalInSecs was updated from "
                            + INITIAL_PUBLISH_INTERVAL_SECS + "s to " + UPDATED_PUBLISH_INTERVAL_SECS
                            + "s, the usage publisher kept publishing at the old interval: received " + during
                            + " reports within " + (OBSERVATION_WINDOW_MS / 1000) + "s (expected at most "
                            + MAX_REPORTS_AFTER_UPDATE + ").");
        } finally {
            tManager.unregisterResourceUsagePublisher(publisher);
            tManager.unregisterResourceUsageConsumer(consumer);
            conf.setResourceUsageTransportPublishIntervalInSecs(INITIAL_PUBLISH_INTERVAL_SECS);
        }
    }

    private void awaitReportCount(AtomicInteger received, int target, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (received.get() < target && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
        }
        assertTrue(received.get() >= target,
                "Expected at least " + target + " usage reports within " + timeoutMs + "ms, but received "
                        + received.get());
    }

    private void prepareData() throws Exception {
        this.conf.setResourceUsageTransportClassName(
                "org.apache.pulsar.broker.resourcegroup.ResourceUsageTopicTransportManager");
        this.conf.setResourceUsageTransportPublishIntervalInSecs(INITIAL_PUBLISH_INTERVAL_SECS);
        admin.clusters().createCluster("test", ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        tManager = new ResourceUsageTopicTransportManager(pulsar);
    }
}