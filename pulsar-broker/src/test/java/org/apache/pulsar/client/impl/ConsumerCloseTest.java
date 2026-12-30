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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertTrue;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.extern.slf4j.Slf4j;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Slf4j
@Test(groups = "broker-api")
public class ConsumerCloseTest extends ProducerConsumerBase {

    @BeforeClass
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

    @Test
    public void testReceiveWillDoneAfterClosedConsumer() throws Exception {
        String tpName = BrokerTestUtil.newUniqueName("persistent://public/default/tp");
        String subName = "test-sub";
        admin.topics().createNonPartitionedTopic(tpName);
        admin.topics().createSubscription(tpName, subName, MessageId.earliest);
        ConsumerImpl<byte[]> consumer =
                (ConsumerImpl<byte[]>) pulsarClient.newConsumer().topic(tpName).subscriptionName(subName).subscribe();
        CompletableFuture<Message<byte[]>> future = consumer.receiveAsync();
        consumer.close();
        Awaitility.await().untilAsserted(() -> {
            assertTrue(future.isDone());
        });
    }

    @Test
    public void testReceiveWillDoneAfterTopicDeleted() throws Exception {
        String namespace = "public/default";
        admin.namespaces().setAutoTopicCreation(namespace, AutoTopicCreationOverride.builder()
                .allowAutoTopicCreation(false).build());
        String tpName = BrokerTestUtil.newUniqueName("persistent://public/default/tp");
        String subName = "test-sub";
        admin.topics().createNonPartitionedTopic(tpName);
        admin.topics().createSubscription(tpName, subName, MessageId.earliest);
        ConsumerImpl<byte[]> consumer =
                (ConsumerImpl<byte[]>) pulsarClient.newConsumer().topic(tpName).subscriptionName(subName).subscribe();
        CompletableFuture<Message<byte[]>> future = consumer.receiveAsync();
        admin.topics().delete(tpName, true);
        Awaitility.await().untilAsserted(() -> {
            assertTrue(future.isDone());
        });
        // cleanup.
        admin.namespaces().removeAutoTopicCreation(namespace);
    }

    @DataProvider
    public static Object[][] partitions() {
        return new Object[][]{{0}, {2}};
    }

    @Test(dataProvider = "partitions", timeOut = 60000)
    public void testCloseDuringRejectedUnsubscribe(int partitions) throws Exception {
        String topic = newTopicName();
        String subscription = "test-sub";
        if (partitions == 0) {
            admin.topics().createNonPartitionedTopic(topic);
        } else {
            admin.topics().createPartitionedTopic(topic, partitions);
        }
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).ioThreads(1).build();
        Consumer<byte[]> consumer = client.newConsumer().topic(topic).subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared).subscribe();
        // The broker rejects an unsubscribe while the subscription has another consumer
        @Cleanup
        Consumer<byte[]> otherConsumer = pulsarClient.newConsumer().topic(topic).subscriptionName(subscription)
                .subscriptionType(SubscriptionType.Shared).consumerName("other").subscribe();

        // The client can't handle the broker's answer before this returns, because it uses its only IO thread
        List<CompletableFuture<Void>> results = ((PulsarClientImpl) client).eventLoopGroup().next()
                .submit(() -> List.of(consumer.unsubscribeAsync(), consumer.closeAsync())).get();

        assertThatThrownBy(() -> results.get(0).get(10, TimeUnit.SECONDS))
                .hasStackTraceContaining("shared consumer attempting to unsubscribe");
        results.get(1).get(10, TimeUnit.SECONDS);
        for (String topicName : client.getPartitionsForTopic(topic).get()) {
            assertThat(admin.topics().getStats(topicName).getSubscriptions().get(subscription).getConsumers())
                    .as("consumers of %s on the broker", topicName)
                    .extracting(stats -> stats.getConsumerName()).containsExactly("other");
        }
    }
}
