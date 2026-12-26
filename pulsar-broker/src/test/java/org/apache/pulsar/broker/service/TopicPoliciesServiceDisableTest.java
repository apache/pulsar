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

import java.util.List;
import java.util.Set;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TopicPoliciesServiceDisableTest extends MockedPulsarServiceBaseTest {

    private TopicPoliciesService systemTopicBasedTopicPoliciesService;

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        conf.setTopicLevelPoliciesEnabled(false);
        super.internalSetup();
        prepareData();
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testTopicLevelPoliciesDisabled() {
        try {
            systemTopicBasedTopicPoliciesService.updateTopicPoliciesAsync(TopicName.get("test"), false, false,
                    topicPolicies -> {
            }).get();
        } catch (Exception e) {
            Assert.assertTrue(e.getCause() instanceof UnsupportedOperationException);
        }
    }

    @DataProvider(name = "disabledConfig")
    public Object[][] disabledConfig() {
        return new Object[][] {{"topicLevelPoliciesEnabled"}, {"systemTopicEnabled"}};
    }

    @Test(dataProvider = "disabledConfig")
    public void testDeleteTopicPoliciesWhileDisabled(String disabledConfig) throws Exception {
        restartBroker(c -> {
            c.setTopicLevelPoliciesEnabled(true);
            c.setSystemTopicEnabled(true);
        });
        createTenantAndNamespace();

        String loadedTopic = "persistent://test-tenant/test-ns/loaded-topic";
        String unloadedTopic = "persistent://test-tenant/test-ns/unloaded-topic";
        String keepGlobalTopic = "persistent://test-tenant/test-ns/keep-global-topic";
        for (String topic : List.of(loadedTopic, unloadedTopic, keepGlobalTopic)) {
            admin.topics().createNonPartitionedTopic(topic);
            admin.topicPolicies(false).setMaxConsumers(topic, 2);
            admin.topicPolicies(true).setMaxConsumers(topic, 4);
        }

        restartBroker(c -> {
            if ("systemTopicEnabled".equals(disabledConfig)) {
                c.setSystemTopicEnabled(false);
            } else {
                c.setTopicLevelPoliciesEnabled(false);
            }
        });
        Assert.assertTrue(
                pulsar.getTopicPoliciesService() instanceof TopicPoliciesService.TopicPoliciesServiceDisabled);

        // Load one topic so that its deletion takes the loaded-topic path. The other topic stays unloaded so that
        // its deletion takes the unloaded-topic path.
        admin.lookups().lookupTopic(loadedTopic);
        Assert.assertTrue(pulsar.getBrokerService().getTopic(loadedTopic, true).get().isPresent());
        Assert.assertFalse(pulsar.getBrokerService().getTopicsMap().containsKey(unloadedTopic));
        admin.topics().delete(loadedTopic, true);
        admin.topics().delete(unloadedTopic, true);
        pulsar.getTopicPoliciesService().deleteTopicPoliciesAsync(TopicName.get(keepGlobalTopic), true).get();

        restartBroker(c -> {
            c.setTopicLevelPoliciesEnabled(true);
            c.setSystemTopicEnabled(true);
        });
        TopicPoliciesService service = pulsar.getTopicPoliciesService();
        for (String topic : List.of(loadedTopic, unloadedTopic)) {
            TopicName topicName = TopicName.get(topic);
            Assert.assertTrue(TopicPolicyTestUtils.getTopicPoliciesBypassCache(service, topicName, false).isEmpty());
            Assert.assertTrue(TopicPolicyTestUtils.getTopicPoliciesBypassCache(service, topicName, true).isEmpty());
            Assert.assertTrue(service.getTopicPoliciesAsync(topicName, TopicPoliciesService.GetType.LOCAL_ONLY)
                    .get().isEmpty());
            Assert.assertTrue(service.getTopicPoliciesAsync(topicName, TopicPoliciesService.GetType.GLOBAL_ONLY)
                    .get().isEmpty());
        }
        TopicName keepGlobalTopicName = TopicName.get(keepGlobalTopic);
        Assert.assertTrue(
                TopicPolicyTestUtils.getTopicPoliciesBypassCache(service, keepGlobalTopicName, false).isEmpty());
        TopicPolicies globalPolicies = TopicPolicyTestUtils.getTopicPoliciesBypassCache(service, keepGlobalTopicName,
                true).orElseThrow();
        Assert.assertEquals(globalPolicies.getMaxConsumerPerTopic(), Integer.valueOf(4));
    }

    @Test
    public void testDeleteTopicDoesNotCreateChangeEventsTopicWhileDisabled() throws Exception {
        createTenantAndNamespace();
        String topic = "persistent://test-tenant/test-ns/topic";
        TopicName changeEvents = TopicName.get("persistent://test-tenant/test-ns/__change_events");
        admin.topics().createNonPartitionedTopic(topic);
        Assert.assertFalse(pulsar.getPulsarResources().getTopicResources()
                .persistentTopicExists(changeEvents).get());
        admin.topics().delete(topic, true);
        Assert.assertFalse(pulsar.getPulsarResources().getTopicResources()
                .persistentTopicExists(changeEvents).get());
        Assert.assertFalse(pulsar.getPulsarResources().getTopicResources()
                .persistentTopicExists(changeEvents.getPartition(0)).get());
    }

    private void createTenantAndNamespace() throws Exception {
        admin.clusters().createCluster("test",
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        admin.tenants().createTenant("test-tenant",
                new TenantInfoImpl(Set.of("role1"), Set.of("test")));
        admin.namespaces().createNamespace("test-tenant/test-ns", Set.of("test"));
    }

    private void prepareData() {
        systemTopicBasedTopicPoliciesService = pulsar.getTopicPoliciesService();
    }
}
