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
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
public class SubscriptionRedeliveryTrackerDynamicConfigTest extends ProducerConsumerBase {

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

    @Test(timeOut = 60_000)
    public void testRedeliveryTrackerEnabledDynamicUpdateAppliesToRunningSubscription() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/redelivery-tracker");
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();
             Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                     .topic(topic)
                     .enableBatching(false)
                     .create()) {

            producer.send("msg".getBytes());

            // The tracker is enabled by default, so the first redelivery is tracked.
            Message<byte[]> first = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(first).isNotNull();
            assertThat(first.getRedeliveryCount()).isEqualTo(0);

            consumer.redeliverUnacknowledgedMessages();
            Message<byte[]> redelivered = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(redelivered).isNotNull();
            assertThat(redelivered.getRedeliveryCount()).isEqualTo(1);

            // Disable the tracker dynamically, like
            // `pulsar-admin brokers update-dynamic-config
            //   --config subscriptionRedeliveryTrackerEnabled --value false`.
            admin.brokers().updateDynamicConfiguration("subscriptionRedeliveryTrackerEnabled", "false");
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getConfiguration().isSubscriptionRedeliveryTrackerEnabled()).isFalse());

            // The setting is dynamic=true, so the running subscription must stop tracking
            // redeliveries right away, without waiting for an unload or a broker restart.
            consumer.redeliverUnacknowledgedMessages();
            Message<byte[]> second = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(second).isNotNull();
            assertThat(second.getRedeliveryCount()).isEqualTo(0);
        } finally {
            // Restore the default so other tests on the shared cluster are not affected.
            admin.brokers().deleteDynamicConfiguration("subscriptionRedeliveryTrackerEnabled");
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getConfiguration().isSubscriptionRedeliveryTrackerEnabled()).isTrue());
        }
    }

    @Test(timeOut = 60_000)
    public void testRedeliveryTrackerEnabledDynamicUpdateStartsTrackingRunningSubscription() throws Exception {
        try {
            admin.brokers().updateDynamicConfiguration("subscriptionRedeliveryTrackerEnabled", "false");
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getConfiguration().isSubscriptionRedeliveryTrackerEnabled()).isFalse());
            String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/redelivery-tracker");
            try (Consumer<byte[]> consumer = pulsarClient.newConsumer(Schema.BYTES)
                    .topic(topic)
                    .subscriptionName("sub")
                    .subscriptionType(SubscriptionType.Shared)
                    .subscribe();
                 Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                         .topic(topic)
                         .enableBatching(false)
                         .create()) {

                producer.send("msg".getBytes());

                // The dispatcher was created while tracking was disabled, so redeliveries are not counted.
                Message<byte[]> first = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(first).isNotNull();
                consumer.redeliverUnacknowledgedMessages();
                Message<byte[]> redelivered = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(redelivered).isNotNull();
                assertThat(redelivered.getRedeliveryCount()).isEqualTo(0);

                // Enabling the tracker dynamically must take effect on the running subscription.
                admin.brokers().updateDynamicConfiguration("subscriptionRedeliveryTrackerEnabled", "true");
                Awaitility.await().untilAsserted(() ->
                        assertThat(pulsar.getConfiguration().isSubscriptionRedeliveryTrackerEnabled()).isTrue());

                consumer.redeliverUnacknowledgedMessages();
                Message<byte[]> second = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(second).isNotNull();
                assertThat(second.getRedeliveryCount()).isEqualTo(1);
            }
        } finally {
            admin.brokers().deleteDynamicConfiguration("subscriptionRedeliveryTrackerEnabled");
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getConfiguration().isSubscriptionRedeliveryTrackerEnabled()).isTrue());
        }
    }
}
