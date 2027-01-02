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

import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.broker.service.ConsumerHashAssignmentsSnapshot;
import org.apache.pulsar.broker.service.ImpactedConsumersResult;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.StickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentStickyKeyDispatcherMultipleConsumers;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.stats.TopicStatsImpl;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.Test;

/**
 * Verifies that the periodic internal stats collection does not compute Key_Shared consumer details
 * (the selector hash-ring pass of {@link StickyKeyConsumerSelector#getConsumerKeyHashRanges()}) that
 * it never reads, as described in apache/pulsar#28244. The periodic caller exercised here is
 * {@link ResourceGroupService#aggregateResourceGroupLocalUsages()}, which collects stats for every
 * topic on the broker through {@link BrokerService#getTopicStats()} but only reads the bytes/messages
 * in-and-out counters of topics whose tenant or namespace belongs to a resource group.
 */
public class PeriodicStatsKeySharedDetailsTest extends SharedPulsarBaseTest {

    @Test
    public void testPeriodicResourceUsageAggregationSkipsKeySharedConsumerDetails() throws Exception {
        String topicName = newTopicName();
        String subName = "key-shared-sub";
        admin.topics().createNonPartitionedTopic(topicName);

        try (org.apache.pulsar.client.api.Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Key_Shared)
                .subscribe()) {

            // Attach a counting selector to the live Key_Shared dispatcher of the topic.
            CountingKeyHashRangeSelector countingSelector = installCountingSelector(topicName, subName);

            // Control: the same full-details request the periodic callers currently issue must compute the
            // Key_Shared consumer details. This proves the counting selector is attached to the live
            // dispatcher and that the details are real for this topic.
            Topic topic = getTopicReference(topicName).orElseThrow();
            TopicStatsImpl fullDetails = topic.getStats(false, false, false);
            Assert.assertEquals(countingSelector.consumerKeyHashRangePasses(), 1,
                    "A full-details getStats request must compute the Key_Shared consumer key-hash ranges");
            Assert.assertNotNull(fullDetails.getSubscriptions().get(subName));
            Assert.assertFalse(fullDetails.getSubscriptions().get(subName).getConsumers().isEmpty(),
                    "Full-details stats must include the Key_Shared subscription's consumers");

            // Run the periodic caller and require that it does not compute the details it never reads.
            int originalPublishInterval = getConfig().getResourceUsageTransportPublishIntervalInSecs();
            // Keep the service's own periodic aggregation from firing concurrently with this test.
            getConfig().setResourceUsageTransportPublishIntervalInSecs(3600);
            try (ResourceUsageTopicTransportManager transport = new ResourceUsageTopicTransportManager(getPulsar());
                 ResourceGroupService rgs = new ResourceGroupService(getPulsar(), TimeUnit.SECONDS,
                        transport, new ResourceQuotaCalculator() {
                            @Override
                            public boolean needToReportLocalUsage(long currentBytesUsed, long lastReportedBytes,
                                                                  long currentMessagesUsed,
                                                                  long lastReportedMessages,
                                                                  long lastReportTimeMSecsSinceEpoch) {
                                return false;
                            }

                            @Override
                            public long computeLocalQuota(long confUsage, long myUsage, long[] allUsages) {
                                return 0;
                            }
                        })) {
                String rgName = "stats-key-shared-rg";
                NamespaceName testNamespace = NamespaceName.get(getNamespace());
                try {
                    // The service reconciles its in-memory registrations with the metadata store in the
                    // background and drops the ones that are not persisted, such as this test's. Register again
                    // and retry until an aggregation that really ran (the aggregation latency was observed) is
                    // measured, so the check can neither fail spuriously nor pass without the aggregation.
                    AtomicInteger extraPasses = new AtomicInteger();
                    Awaitility.await().atMost(30, TimeUnit.SECONDS).pollInterval(10, TimeUnit.MILLISECONDS)
                            .untilAsserted(() -> {
                                registerIfMissing(rgs, rgName, testNamespace);
                                long aggregationsBefore =
                                        ResourceGroupService.getRgUsageAggregationLatency().getCount();
                                int passesBefore = countingSelector.consumerKeyHashRangePasses();
                                rgs.aggregateResourceGroupLocalUsages();
                                int passesAfter = countingSelector.consumerKeyHashRangePasses();
                                Assert.assertTrue(
                                        ResourceGroupService.getRgUsageAggregationLatency().getCount()
                                                > aggregationsBefore,
                                        "The resource-usage aggregation did not run");
                                // The aggregation skips topics of a namespace that is not registered, so a
                                // registration dropped by the reconciliation would make a zero count meaningless.
                                Assert.assertNotNull(rgs.getNamespaceResourceGroup(testNamespace),
                                        "The test namespace was unregistered while the aggregation ran");
                                extraPasses.set(passesAfter - passesBefore);
                            });
                    Assert.assertEquals(extraPasses.get(), 0,
                            "Periodic resource-usage aggregation must not compute Key_Shared consumer "
                                    + "key-hash ranges it never reads, but the selector hash-ring pass ran "
                                    + extraPasses.get() + " extra time(s) during the aggregation");
                } finally {
                    // Best-effort cleanup that must not replace the assertion failure above.
                    try {
                        rgs.unRegisterNameSpace(rgName, testNamespace);
                    } catch (PulsarAdminException ignored) {
                        // already dropped by the service's reconciliation
                    }
                    try {
                        rgs.resourceGroupDelete(rgName);
                    } catch (PulsarAdminException ignored) {
                        // already dropped by the service's reconciliation
                    }
                }
            } finally {
                getConfig().setResourceUsageTransportPublishIntervalInSecs(originalPublishInterval);
            }
        }
    }

    private static void registerIfMissing(ResourceGroupService rgs, String rgName, NamespaceName namespace)
            throws PulsarAdminException {
        try {
            rgs.resourceGroupCreate(rgName, new org.apache.pulsar.common.policies.data.ResourceGroup());
        } catch (PulsarAdminException e) {
            // the resource group already exists
        }
        if (rgs.getNamespaceResourceGroup(namespace) == null) {
            rgs.registerNameSpace(rgName, namespace);
        }
    }

    /**
     * Waits until the topic's Key_Shared dispatcher exists, wraps its consumer selector with
     * {@link CountingKeyHashRangeSelector} and swaps the wrapper into the dispatcher.
     */
    private CountingKeyHashRangeSelector installCountingSelector(String topicName, String subName)
            throws Exception {
        BrokerService brokerService = getPulsar().getBrokerService();
        return Awaitility.await().atMost(30, TimeUnit.SECONDS).pollInterval(50, TimeUnit.MILLISECONDS)
                .until(() -> {
                    Topic topic = brokerService.getTopicReference(topicName).orElse(null);
                    if (topic == null) {
                        return null;
                    }
                    if (!(topic.getSubscription(subName) instanceof PersistentSubscription subscription)) {
                        return null;
                    }
                    if (!(subscription.getDispatcher()
                            instanceof PersistentStickyKeyDispatcherMultipleConsumers dispatcher)) {
                        return null;
                    }
                    CountingKeyHashRangeSelector counting =
                            new CountingKeyHashRangeSelector(dispatcher.getSelector());
                    Field selectorField =
                            PersistentStickyKeyDispatcherMultipleConsumers.class.getDeclaredField("selector");
                    selectorField.setAccessible(true);
                    selectorField.set(dispatcher, counting);
                    return counting;
                }, Objects::nonNull);
    }

    /**
     * Delegates every method to the wrapped selector and counts calls to
     * {@link StickyKeyConsumerSelector#getConsumerKeyHashRanges()}, the hash-ring pass that
     * {@code PersistentSubscription.getStatsAsync} makes for Key_Shared subscriptions unless the
     * stats options exclude consumers.
     */
    private static final class CountingKeyHashRangeSelector implements StickyKeyConsumerSelector {

        private final StickyKeyConsumerSelector delegate;
        private final AtomicInteger consumerKeyHashRangePasses = new AtomicInteger();

        CountingKeyHashRangeSelector(StickyKeyConsumerSelector delegate) {
            this.delegate = delegate;
        }

        int consumerKeyHashRangePasses() {
            return consumerKeyHashRangePasses.get();
        }

        @Override
        public Map<Consumer, List<Range>> getConsumerKeyHashRanges() {
            consumerKeyHashRangePasses.incrementAndGet();
            return delegate.getConsumerKeyHashRanges();
        }

        @Override
        public CompletableFuture<Optional<ImpactedConsumersResult>> addConsumer(Consumer consumer) {
            return delegate.addConsumer(consumer);
        }

        @Override
        public Optional<ImpactedConsumersResult> removeConsumer(Consumer consumer) {
            return delegate.removeConsumer(consumer);
        }

        @Override
        public Consumer select(int hash) {
            return delegate.select(hash);
        }

        @Override
        public Consumer select(byte[] stickyKey) {
            return delegate.select(stickyKey);
        }

        @Override
        public int makeStickyKeyHash(byte[] stickyKey) {
            return delegate.makeStickyKeyHash(stickyKey);
        }

        @Override
        public int makeStickyKeyHashOfKeyHash(int keyHash) {
            return delegate.makeStickyKeyHashOfKeyHash(keyHash);
        }

        @Override
        public Range getKeyHashRange() {
            return delegate.getKeyHashRange();
        }

        @Override
        public ConsumerHashAssignmentsSnapshot getConsumerHashAssignmentsSnapshot() {
            return delegate.getConsumerHashAssignmentsSnapshot();
        }
    }
}