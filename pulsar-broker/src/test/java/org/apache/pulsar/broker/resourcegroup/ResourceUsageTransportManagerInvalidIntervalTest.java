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

import static org.testng.Assert.assertNotNull;
import io.netty.buffer.ByteBuf;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsage;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsageInfo;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * A stored non-positive {@code resourceUsageTransportPublishIntervalInSecs} must not stop the usage transport:
 * the writer has to start with a fallback period, and the reader has to accept fresh usage reports instead of
 * treating them all as stale.
 */
public class ResourceUsageTransportManagerInvalidIntervalTest extends MockedPulsarServiceBaseTest {
    private static final String RG_ID = "invalid-interval-rg";

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        conf.setResourceUsageTransportClassName(
                "org.apache.pulsar.broker.resourcegroup.ResourceUsageTopicTransportManager");
        admin.clusters().createCluster("test",
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testNonPositiveStoredInterval() throws Exception {
        int originalInterval = conf.getResourceUsageTransportPublishIntervalInSecs();
        try {
            for (int interval : new int[] {0, -1}) {
                conf.setResourceUsageTransportPublishIntervalInSecs(interval);
                ResourceUsageTopicTransportManager mgr = new ResourceUsageTopicTransportManager(pulsar);
                try {
                    assertFreshReportAccepted(mgr);
                } finally {
                    mgr.close();
                }
            }
        } finally {
            conf.setResourceUsageTransportPublishIntervalInSecs(originalInterval);
        }
    }

    @Test
    public void testReaderAcceptsFreshReportAfterIntervalBecomesNonPositive() throws Exception {
        conf.setResourceUsageTransportPublishIntervalInSecs(1);
        ResourceUsageTopicTransportManager mgr = new ResourceUsageTopicTransportManager(pulsar);
        try {
            // Simulates a non-positive override reaching a running broker during a rolling upgrade.
            conf.setResourceUsageTransportPublishIntervalInSecs(0);
            assertFreshReportAccepted(mgr);
        } finally {
            conf.setResourceUsageTransportPublishIntervalInSecs(1);
            mgr.close();
        }
    }

    private void assertFreshReportAccepted(ResourceUsageTopicTransportManager mgr) throws Exception {
        AtomicReference<ResourceUsage> accepted = new AtomicReference<>();
        mgr.registerResourceUsageConsumer(new ResourceUsageConsumer() {
            @Override
            public String getID() {
                return RG_ID;
            }

            @Override
            public void acceptResourceUsage(String broker, ResourceUsage resourceUsage) {
                accepted.set(resourceUsage);
            }
        });
        try (Producer<ByteBuffer> producer = pulsarClient.newProducer(Schema.BYTEBUFFER)
                .topic(SystemTopicNames.RESOURCE_USAGE_TOPIC.toString())
                .create()) {
            ResourceUsageInfo info = new ResourceUsageInfo();
            info.setBroker("remote-broker");
            ResourceUsage usage = info.addUsageMap();
            usage.setOwner(RG_ID);
            usage.setPublish().setMessagesPerPeriod(1).setBytesPerPeriod(1);
            usage.setStorage().setTotalBytes(1);
            ByteBuf buf = PulsarByteBufAllocator.DEFAULT.heapBuffer(info.getSerializedSize());
            try {
                info.writeTo(buf);
                producer.sendAsync(buf.nioBuffer()).get(10, TimeUnit.SECONDS);
            } finally {
                buf.release();
            }
        }
        long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(10);
        while (accepted.get() == null && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertNotNull(accepted.get(), "fresh resource usage report must be accepted");
    }
}
