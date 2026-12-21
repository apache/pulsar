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

import static org.testng.Assert.assertFalse;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.common.naming.TopicName;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class BrokerServiceLoadMissingTopicOnShutdownTest extends BrokerTestBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 60_000)
    public void testMissingTopicLoadCompletesWhenPulsarExecutorIsShutDown() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://prop/ns-abc/missing-topic");
        TopicName topicName = TopicName.get(topic);
        BrokerService brokerService = pulsar.getBrokerService();
        CompletableFuture<Optional<Topic>> topicFuture = new CompletableFuture<>();
        brokerService.getTopics().put(topic, topicFuture);
        // PulsarService.closeAsync shuts the executor down while the broker service may still be closing. Shut it
        // down in the last step before the managed ledger is opened, so that the open fails after the shutdown.
        TopicLoadingContext context = new TopicLoadingContext(topicName, false, topicFuture,
                brokerService.getPulsarStats()) {
            @Override
            public TracePoint startTrace(String action) {
                if (TopicLoadingTracePoints.OPEN_ML.equals(action)) {
                    pulsar.getExecutor().shutdown();
                }
                return super.startTrace(action);
            }
        };

        // Load a topic whose managed ledger does not exist, without creating it.
        brokerService.createPersistentTopic0(context);

        // Expected: the load completes with an empty Optional and the entry is removed.
        // Bug: openLedgerFailed throws RejectedExecutionException before it completes the future.
        Optional<Topic> result = topicFuture.get(15, TimeUnit.SECONDS);
        assertFalse(result.isPresent());
        assertFalse(brokerService.getTopics().containsKey(topic));
    }
}
