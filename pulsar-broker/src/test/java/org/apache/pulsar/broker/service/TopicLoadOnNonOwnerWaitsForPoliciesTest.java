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

import static org.testng.Assert.assertTrue;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicPolicies;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * A broker that does not own the bundle of a topic must reject a load of the topic without waiting
 * for the topic policies of the namespace.
 */
@Slf4j
@Test(groups = "broker")
public class TopicLoadOnNonOwnerWaitsForPoliciesTest extends BrokerTestBase {

    private static final long POLICIES_DELAY_MS = 5000;

    /** Simulates a slow topic policies cache initialization. In production it takes 1 s to 50 s. */
    public static class SlowTopicPoliciesService extends TopicPoliciesService.TopicPoliciesServiceDisabled {
        static volatile boolean slow = false;
        static final AtomicInteger callsWhileSlow = new AtomicInteger();

        @Override
        public CompletableFuture<Optional<TopicPolicies>> getTopicPoliciesAsync(TopicName topicName, GetType type) {
            if (!slow) {
                return CompletableFuture.completedFuture(Optional.empty());
            }
            callsWhileSlow.incrementAndGet();
            return CompletableFuture.supplyAsync(Optional::empty,
                    CompletableFuture.delayedExecutor(POLICIES_DELAY_MS, TimeUnit.MILLISECONDS));
        }
    }

    @BeforeClass
    @Override
    protected void setup() throws Exception {
        conf.setSystemTopicEnabled(false);
        conf.setTopicLevelPoliciesEnabled(true);
        conf.setTopicPoliciesServiceClassName(SlowTopicPoliciesService.class.getName());
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testNonOwnerRejectsTopicLoadWithoutWaitingForTopicPolicies() throws Exception {
        final String topic = "persistent://" + newTopicName();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        producer.close();

        // The broker gives up the bundle, as in a bundle unload by the load manager.
        admin.namespaces().unload("prop/ns-abc");
        assertTrue(pulsar.getBrokerService().getTopicReference(topic).isEmpty());

        // A request for the topic still reaches this broker, for example from a stale lookup result.
        SlowTopicPoliciesService.callsWhileSlow.set(0);
        SlowTopicPoliciesService.slow = true;
        Throwable error = null;
        try {
            pulsar.getBrokerService().getTopic(topic, true).get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            error = e;
        } finally {
            SlowTopicPoliciesService.slow = false;
        }
        log.info("getTopic on the non-owner completed with {}", String.valueOf(error));

        assertTrue(error != null && String.valueOf(error).contains("Please redo the lookup"),
                "expected a redo-the-lookup error, got " + error);
        assertTrue(SlowTopicPoliciesService.callsWhileSlow.get() == 0,
                "the non-owner waited for the topic policies instead of rejecting the load at once");
    }
}
