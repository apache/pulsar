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
import static org.testng.Assert.assertNotEquals;
import java.lang.reflect.Field;
import java.util.EnumSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class DynamicConfigTopicLoadingTest extends BrokerTestBase {

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testDynamicConfigAppliedToTopicLoadedAfterUpdate() throws Exception {
        String topicName = "persistent://prop/ns-abc/topic-" + System.nanoTime();
        admin.topics().createNonPartitionedTopic(topicName);
        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();

        Field f = BrokerService.class.getDeclaredField("topics");
        f.setAccessible(true);
        Map<String, CompletableFuture<Optional<Topic>>> topics =
                (Map<String, CompletableFuture<Optional<Topic>>>) f.get(pulsar.getBrokerService());

        // Simulate a topic whose object already exists (it read the old broker config) but whose
        // load future is not yet completed.
        CompletableFuture<Optional<Topic>> loading = new CompletableFuture<>();
        topics.put(topicName, loading);
        try {
            admin.brokers().updateDynamicConfiguration("subscriptionTypesEnabled", "Exclusive");
            Awaitility.await().untilAsserted(() ->
                    assertEquals(pulsar.getConfiguration().getSubscriptionTypesEnabled(), Set.of("Exclusive")));
            // The topic is still loading, so the listener did not apply the new value to it yet.
            assertNotEquals(topic.getHierarchyTopicPolicies().getSubscriptionTypesEnabled().get(),
                    EnumSet.of(SubType.Exclusive));

            loading.complete(Optional.of(topic));

            Awaitility.await().untilAsserted(() ->
                    assertEquals(topic.getHierarchyTopicPolicies().getSubscriptionTypesEnabled().get(),
                            EnumSet.of(SubType.Exclusive)));
        } finally {
            topics.put(topicName, CompletableFuture.completedFuture(Optional.of(topic)));
            admin.brokers().deleteDynamicConfiguration("subscriptionTypesEnabled");
        }
    }
}
