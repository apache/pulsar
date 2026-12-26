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
package org.apache.pulsar.broker.service;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup;
import org.apache.pulsar.broker.service.nonpersistent.NonPersistentTopic;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class NonPersistentTopicPublishRateLimiterTest extends BrokerTestBase {

    private static final String NAMESPACE = "prop/ns-abc";

    @BeforeMethod(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.baseSetup();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testNamespacePublishRateUpdatesOnLoadedNonPersistentTopic() throws Exception {
        String topicName = newNonPersistentTopicName("namespace-rate");
        NonPersistentTopic topic = getOrLoadTopic(topicName);

        assertTopicPublishRate(topic, 0, 0);

        admin.namespaces().setPublishRate(NAMESPACE, new PublishRate(10, 100));
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(() -> assertTopicPublishRate(topic, 10, 100));

        admin.namespaces().removePublishRate(NAMESPACE);
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(() -> assertTopicPublishRate(topic, 0, 0));
    }

    @Test
    public void testTopicPublishRateUpdatesAndLoadOnNonPersistentTopic() throws Exception {
        String topicName = newNonPersistentTopicName("topic-rate");
        NonPersistentTopic topic = getOrLoadTopic(topicName);

        assertTopicPublishRate(topic, 0, 0);

        PublishRate topicRate = new PublishRate(20, 200);
        admin.topicPolicies().setPublishRate(topicName, topicRate);
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(() -> assertTopicPublishRate(topic, 20, 200));
        assertEquals(topic.getHierarchyTopicPolicies().getPublishRate().get(), topicRate);

        admin.topicPolicies().removePublishRate(topicName);
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(() -> assertTopicPublishRate(topic, 0, 0));

        PublishRate reloadedTopicRate = new PublishRate(30, 300);
        admin.topicPolicies().setPublishRate(topicName, reloadedTopicRate);
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(() -> assertTopicPublishRate(topic, 30, 300));

        // Reload the topic and verify that the topic-level publish rate is applied during topic load.
        TopicName parsedTopicName = TopicName.get(topicName);
        pulsar.getNamespaceService().unloadNamespaceBundle(
                pulsar.getNamespaceService().getBundle(parsedTopicName)).get();
        assertFalse(pulsar.getBrokerService().getTopics().containsKey(topicName));
        admin.lookups().lookupTopic(topicName);
        assertTrue(pulsar.getBrokerService().isTopicNsOwnedByBrokerAsync(parsedTopicName).join());
        NonPersistentTopic reloadedTopic = getOrLoadTopic(topicName);
        assertTopicPublishRate(reloadedTopic, 30, 300);
    }

    @Test
    public void testNamespaceResourceGroupUpdatesOnLoadedNonPersistentTopic() throws Exception {
        String rgA = "np-topic-rg-a";
        String rgB = "np-topic-rg-b";
        createResourceGroup(rgA, 1, 100L);
        createResourceGroup(rgB, 5, 500L);

        String topicName = newNonPersistentTopicName("resource-group");
        NonPersistentTopic topic = getOrLoadTopic(topicName);
        assertFalse(topic.isResourceGroupRateLimitingEnabled());
        assertNull(topic.resourceGroupPublishLimiter);

        admin.namespaces().setNamespaceResourceGroup(NAMESPACE, rgA);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertResourceGroupLimiter(topic, rgA));

        admin.namespaces().setNamespaceResourceGroup(NAMESPACE, rgB);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertResourceGroupLimiter(topic, rgB));

        admin.namespaces().removeNamespaceResourceGroup(NAMESPACE);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertFalse(topic.isResourceGroupRateLimitingEnabled());
            assertNull(topic.resourceGroupPublishLimiter);
        });
    }

    private String newNonPersistentTopicName(String prefix) {
        return "non-persistent://" + NAMESPACE + "/" + prefix + "-" + UUID.randomUUID();
    }

    private NonPersistentTopic getOrLoadTopic(String topicName) throws Exception {
        admin.lookups().lookupTopic(topicName);
        return (NonPersistentTopic) pulsar.getBrokerService().getTopic(topicName, true).get().orElseThrow();
    }

    private static void assertTopicPublishRate(NonPersistentTopic topic,
                                               long expectedMsgRate, long expectedByteRate) {
        PublishRateLimiterImpl limiter = (PublishRateLimiterImpl) topic.getTopicPublishRateLimiter();
        if (expectedMsgRate > 0) {
            assertNotNull(limiter.getTokenBucketOnMessage());
            assertEquals(limiter.getTokenBucketOnMessage().getRate(), expectedMsgRate);
        } else {
            assertNull(limiter.getTokenBucketOnMessage());
        }
        if (expectedByteRate > 0) {
            assertNotNull(limiter.getTokenBucketOnByte());
            assertEquals(limiter.getTokenBucketOnByte().getRate(), expectedByteRate);
        } else {
            assertNull(limiter.getTokenBucketOnByte());
        }
    }

    private void createResourceGroup(String name, Integer publishRateInMsgs, Long publishRateInBytes)
            throws Exception {
        org.apache.pulsar.common.policies.data.ResourceGroup rgConfig =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        rgConfig.setPublishRateInMsgs(publishRateInMsgs);
        rgConfig.setPublishRateInBytes(publishRateInBytes);
        rgConfig.setDispatchRateInMsgs(-1);
        rgConfig.setDispatchRateInBytes(-1L);
        admin.resourcegroups().createResourceGroup(name, rgConfig);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertNotNull(pulsar.getResourceGroupServiceManager().resourceGroupGet(name)));
    }

    private void assertResourceGroupLimiter(NonPersistentTopic topic, String resourceGroupName) {
        ResourceGroup resourceGroup = pulsar.getResourceGroupServiceManager().resourceGroupGet(resourceGroupName);
        assertNotNull(resourceGroup);
        assertTrue(topic.isResourceGroupRateLimitingEnabled());
        assertSame(topic.resourceGroupPublishLimiter, resourceGroup.getResourceGroupPublishLimiter());
    }
}
