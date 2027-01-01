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
package org.apache.pulsar.broker.service.persistent;

import static org.assertj.core.api.Assertions.assertThat;
import lombok.Cleanup;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.service.Consumer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.SubscriptionType;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
public class PreciseDispatcherFlowControlDynamicUpdateTest extends ProducerConsumerBase {

    private static final String SUBSCRIPTION = "sub";

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider(name = "subscriptionTypes")
    public Object[][] subscriptionTypes() {
        return new Object[][]{{SubscriptionType.Shared}, {SubscriptionType.Failover}};
    }

    @Test(dataProvider = "subscriptionTypes", timeOut = 60_000)
    public void testDynamicUpdateReachesExistingConsumers(SubscriptionType subscriptionType) throws Exception {
        String topicName = BrokerTestUtil.newUniqueName(
                "persistent://public/default/precise-flow-control-dynamic-update");
        boolean originalPreciseFlowControl = conf.isPreciseDispatcherFlowControl();
        try {
            // Start from a known value so the snapshot taken when the connection is created is deterministic.
            conf.setPreciseDispatcherFlowControl(false);

            // Connect a consumer while the setting is false: this creates a ServerCnx connection and a broker-side
            // Consumer, each of which copies the value once at construction time.
            @Cleanup
            PulsarClient client = newPulsarClient(pulsar.getBrokerServiceUrl(), 0);
            @Cleanup
            org.apache.pulsar.client.api.Consumer<byte[]> consumer = client.newConsumer()
                    .topic(topicName)
                    .subscriptionName(SUBSCRIPTION)
                    .subscriptionType(subscriptionType)
                    .subscribe();

            PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName)
                    .orElseThrow();
            Consumer dispatcherConsumer = topic.getSubscription(SUBSCRIPTION).getDispatcher().getConsumers().get(0);
            // Baseline: the connected consumer starts with the value that was in effect at connection time.
            assertThat(dispatcherConsumer.isPreciseDispatcherFlowControl()).isFalse();

            // Flip the setting the same way `pulsar-admin brokers update-dynamic-config` does.
            admin.brokers().updateDynamicConfiguration("preciseDispatcherFlowControl", "true");
            Awaitility.await().untilAsserted(() ->
                    assertThat(conf.isPreciseDispatcherFlowControl()).isTrue());

            // The setting is dynamic = true, so the update must reach consumers that are already connected:
            // the dispatchers size their reads with this value (see calculateToRead in both dispatcher classes).
            assertThat(dispatcherConsumer.isPreciseDispatcherFlowControl())
                    .as("dynamic update of preciseDispatcherFlowControl must reach existing consumers")
                    .isTrue();
        } finally {
            admin.brokers().deleteDynamicConfiguration("preciseDispatcherFlowControl");
            conf.setPreciseDispatcherFlowControl(originalPreciseFlowControl);
        }
    }
}
