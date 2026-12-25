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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.service.BrokerServiceException.ServiceUnitNotReadyException;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Uses a broker of its own rather than the shared cluster, because the tests replace the topic policies service and
 * unload the namespace.
 */
@Test(groups = "broker")
public class NonOwnerTopicLoadTest extends BrokerTestBase {

    public static class GatedTopicPoliciesService extends TopicPoliciesService.TopicPoliciesServiceDisabled {
        static volatile CompletableFuture<Void> gate = CompletableFuture.completedFuture(null);
        static final Set<String> REQUESTED_TOPICS = ConcurrentHashMap.newKeySet();

        @Override
        public CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsync(TopicName topicName, GetType type) {
            final CompletableFuture<Void> currentGate = gate;
            if (currentGate.isDone()) {
                return CompletableFuture.completedFuture(Optional.empty());
            }
            REQUESTED_TOPICS.add(topicName.toString());
            return currentGate.thenApply(__ -> Optional.empty());
        }
    }

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        conf.setSystemTopicEnabled(false);
        conf.setTopicLevelPoliciesEnabled(true);
        conf.setTopicPoliciesServiceClassName(GatedTopicPoliciesService.class.getName());
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @AfterMethod(alwaysRun = true)
    public void openPoliciesGate() {
        GatedTopicPoliciesService.gate.complete(null);
        GatedTopicPoliciesService.REQUESTED_TOPICS.clear();
    }

    @Test
    public void testNonOwnerRejectsStaleLookupLoadWithoutWaitingForTopicPolicies() throws Exception {
        final String topic = "persistent://" + newTopicName();
        pulsarClient.newProducer().topic(topic).create().close();
        admin.namespaces().unload("prop/ns-abc");
        assertThat(pulsar.getBrokerService().getTopicReference(topic)).isEmpty();

        // The topic policies never arrive, so only a load that skips the wait for them can complete.
        GatedTopicPoliciesService.gate = new CompletableFuture<>();
        assertThatThrownBy(() -> pulsar.getBrokerService().getTopic(topic, true).get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(ServiceUnitNotReadyException.class)
                .hasMessageContaining("Please redo the lookup");
        assertThat(GatedTopicPoliciesService.REQUESTED_TOPICS)
                .as("topics whose policies the non-owner requested")
                .doesNotContain(topic);
    }

    @Test
    public void testOwnerWaitsForTopicPoliciesBeforeLoading() throws Exception {
        final String topic = "persistent://" + newTopicName();
        admin.lookups().lookupTopic(topic);

        final CompletableFuture<Void> gate = new CompletableFuture<>();
        GatedTopicPoliciesService.gate = gate;
        final CompletableFuture<Optional<Topic>> load = pulsar.getBrokerService().getTopic(topic, true);
        Awaitility.await().untilAsserted(() -> assertThat(GatedTopicPoliciesService.REQUESTED_TOPICS)
                .as("topics whose policies the owner requested")
                .contains(topic));
        assertThat(load).as("load of the topic while its policies are pending").isNotDone();

        gate.complete(null);
        assertThat(load.get(30, TimeUnit.SECONDS)).isPresent();
    }
}
