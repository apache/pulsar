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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsage;
import org.apache.pulsar.broker.service.resource.usage.ResourceUsageInfo;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * With a non-positive publish interval, the reader must use the writer's last scheduled interval,
 * or the default interval if the transport has just started.
 */
public class ResourceUsageTransportManagerInvalidIntervalTest extends MockedPulsarServiceBaseTest {
    private static final String RG_ID = "invalid-interval-rg";
    private final Clock publishClock = mock(Clock.class);
    private int originalPublishInterval;

    @Override
    protected void customizeNewPulsarClientBuilder(ClientBuilder clientBuilder) {
        clientBuilder.clock(publishClock);
    }

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        originalPublishInterval = conf.getResourceUsageTransportPublishIntervalInSecs();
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

    @AfterMethod(alwaysRun = true)
    public void restorePublishInterval() {
        conf.setResourceUsageTransportPublishIntervalInSecs(originalPublishInterval);
    }

    @DataProvider
    public Object[][] nonPositiveIntervals() {
        return new Object[][]{{0}, {-1}};
    }

    @Test(dataProvider = "nonPositiveIntervals")
    public void testReaderUsesDefaultWindowWhenStoredIntervalIsNonPositive(int invalidInterval) throws Exception {
        conf.setResourceUsageTransportPublishIntervalInSecs(invalidInterval);
        try (var transportManager = new ResourceUsageTopicTransportManager(pulsar)) {
            assertThat(sendUsageReportsAndAwaitFirstAcceptedBroker(transportManager, 121))
                    .as("The default 120-second window should reject a 121-second-old report")
                    .isEqualTo("fresh-broker");
            assertThat(sendUsageReportsAndAwaitFirstAcceptedBroker(transportManager, 110))
                    .as("The default 120-second window should accept a 110-second-old report")
                    .isEqualTo("delayed-broker");
        }
    }

    @Test(dataProvider = "nonPositiveIntervals")
    public void testReaderUsesLastValidIntervalUntilConfigurationRecovers(int invalidInterval) throws Exception {
        conf.setResourceUsageTransportPublishIntervalInSecs(15);
        try (var transportManager = new ResourceUsageTopicTransportManager(pulsar)) {
            // Simulates a non-positive override reaching a running broker during a rolling upgrade.
            conf.setResourceUsageTransportPublishIntervalInSecs(invalidInterval);
            assertThat(sendUsageReportsAndAwaitFirstAcceptedBroker(transportManager, 31))
                    .as("With the last valid interval of 15s, the reader should reject a 31-second-old report")
                    .isEqualTo("fresh-broker");

            conf.setResourceUsageTransportPublishIntervalInSecs(180);
            assertThat(sendUsageReportsAndAwaitFirstAcceptedBroker(transportManager, 121))
                    .as("The reader should accept a 121-second-old report as soon as the interval changes to 180s")
                    .isEqualTo("delayed-broker");
        }
    }

    @Test
    public void testReaderAcceptsDelayedReportWithinLastValidInterval() throws Exception {
        conf.setResourceUsageTransportPublishIntervalInSecs(180);
        try (var transportManager = new ResourceUsageTopicTransportManager(pulsar)) {
            conf.setResourceUsageTransportPublishIntervalInSecs(0);
            assertThat(sendUsageReportsAndAwaitFirstAcceptedBroker(transportManager, 361))
                    .as("The retained 360-second window should reject a 361-second-old report")
                    .isEqualTo("fresh-broker");
            // 121 seconds falls outside the default 120-second window but inside the retained 360-second window.
            assertThat(sendUsageReportsAndAwaitFirstAcceptedBroker(transportManager, 121))
                    .as("The retained 360-second window should accept a 121-second-old report")
                    .isEqualTo("delayed-broker");
        }
    }

    @Test
    public void testReaderUsesRescheduledIntervalAfterInvalidUpdate() throws Exception {
        conf.setResourceUsageTransportPublishIntervalInSecs(1);
        try (var transportManager = new ResourceUsageTopicTransportManager(pulsar)) {
            CompletableFuture<Void> publishAfterIntervalChange = new CompletableFuture<>();
            transportManager.registerResourceUsagePublisher(new ResourceUsagePublisher() {
                @Override
                public String getID() {
                    return "local-rg";
                }

                @Override
                public void fillResourceUsage(ResourceUsage resourceUsage) {
                    resourceUsage.setOwner(getID());
                    // Change the period during the first publish so the next run picks it up before publishing.
                    if (conf.getResourceUsageTransportPublishIntervalInSecs() == 1) {
                        conf.setResourceUsageTransportPublishIntervalInSecs(180);
                    } else {
                        publishAfterIntervalChange.complete(null);
                    }
                }
            });
            publishAfterIntervalChange.get(10, TimeUnit.SECONDS);
            conf.setResourceUsageTransportPublishIntervalInSecs(0);
            assertThat(sendUsageReportsAndAwaitFirstAcceptedBroker(transportManager, 121))
                    .as("After rescheduling from 1s to 180s, the reader should accept a 121-second-old report")
                    .isEqualTo("delayed-broker");
        }
    }

    /**
     * Sends a fresh report after the delayed one so the test can still get a callback if the reader
     * rejects the delayed report. If both are accepted, keeping only the first broker ID prevents
     * {@code fresh-broker} from overwriting {@code delayed-broker}.
     */
    private String sendUsageReportsAndAwaitFirstAcceptedBroker(
            ResourceUsageTopicTransportManager transportManager, int publishedSecondsAgo) throws Exception {
        CompletableFuture<String> firstAcceptedBroker = new CompletableFuture<>();
        transportManager.registerResourceUsageConsumer(new ResourceUsageConsumer() {
            @Override
            public String getID() {
                return RG_ID;
            }

            @Override
            public void acceptResourceUsage(String broker, ResourceUsage resourceUsage) {
                firstAcceptedBroker.complete(broker);
            }
        });
        try (Producer<ByteBuffer> producer = pulsarClient.newProducer(Schema.BYTEBUFFER)
                .topic(SystemTopicNames.RESOURCE_USAGE_TOPIC.toString())
                .enableBatching(false)
                .create()) {
            sendResourceUsageReport(producer, "delayed-broker", publishedSecondsAgo);
            sendResourceUsageReport(producer, "fresh-broker", 0);
            return firstAcceptedBroker.get(10, TimeUnit.SECONDS);
        }
    }

    private void sendResourceUsageReport(Producer<ByteBuffer> producer, String broker, int publishedSecondsAgo)
            throws Exception {
        ResourceUsageInfo usageReport = new ResourceUsageInfo();
        usageReport.setBroker(broker);
        ResourceUsage resourceUsage = usageReport.addUsageMap();
        resourceUsage.setOwner(RG_ID);
        resourceUsage.setPublish().setMessagesPerPeriod(1).setBytesPerPeriod(1);
        resourceUsage.setStorage().setTotalBytes(1);
        ByteBuf reportBuffer = PulsarByteBufAllocator.DEFAULT.heapBuffer(usageReport.getSerializedSize());
        try {
            usageReport.writeTo(reportBuffer);
            when(publishClock.millis()).thenAnswer(ignored ->
                    System.currentTimeMillis() - TimeUnit.SECONDS.toMillis(publishedSecondsAgo));
            producer.sendAsync(reportBuffer.nioBuffer()).get(10, TimeUnit.SECONDS);
        } finally {
            reportBuffer.release();
        }
    }
}
