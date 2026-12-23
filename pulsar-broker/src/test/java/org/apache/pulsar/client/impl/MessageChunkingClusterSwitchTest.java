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

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.service.NetworkErrorTestBase;
import org.apache.pulsar.broker.service.OneWayReplicatorTestBase;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Tests a consumer of chunked messages that moves to another cluster, where the topic has other ledger IDs.
 */
@Test(groups = "broker-replication")
public class MessageChunkingClusterSwitchTest extends OneWayReplicatorTestBase {

    @Override
    @BeforeClass(alwaysRun = true, timeOut = 300000)
    public void setup() throws Exception {
        super.setup();
    }

    @Override
    @AfterClass(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        super.cleanup();
    }

    /**
     * The consumer has an unread chunked message in its receiver queue when it moves to a cluster where the ledger IDs
     * are lower. The positions of the previous cluster must neither filter out the messages of the new one nor be used
     * for the next connection.
     */
    @Test
    public void testUnreadChunkedMessageOfPreviousClusterDoesNotHideMessages() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://" + nonReplicatedNamespace + "/tp");
        @Cleanup final Producer<String> producer2 = createProducer(client2, topic);
        final long ledgerId2 = ((MessageIdImpl) producer2.send("before")).getLedgerId();
        // Each topic takes at least one ledger ID, so the topic gets a higher one on the first cluster
        long ledgerId1;
        do {
            ledgerId1 = createLedger();
        } while (ledgerId1 <= ledgerId2);
        @Cleanup final Producer<String> producer1 = createProducer(client1, topic);
        @Cleanup final PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
        @Cleanup final ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .subscriptionMode(SubscriptionMode.NonDurable)
                .subscribe();
        producer1.send("first");
        assertTrue(((MessageIdImpl) producer1.send("x".repeat(350))).getLedgerId() > ledgerId2);
        assertReceived(consumer, List.of("first"));
        Awaitility.await().until(() -> consumer.numMessagesInQueue() == 1);

        client.updateServiceUrl(pulsar2.getBrokerServiceUrl());
        Awaitility.await().ignoreExceptions().until(() -> consumer.isConnected()
                && !admin2.topics().getStats(topic).getSubscriptions().get("sub").getConsumers().isEmpty());
        assertReceived(consumer, sendMessages(producer2, "connected"));

        // Publish messages while the consumer is not connected
        client.updateServiceUrl("pulsar://127.0.0.1:" + NetworkErrorTestBase.getOneFreePort());
        Awaitility.await().ignoreExceptions().until(() -> !consumer.isConnected()
                && admin2.topics().getStats(topic).getSubscriptions().isEmpty());
        final List<String> messages = sendMessages(producer2, "disconnected");
        client.updateServiceUrl(pulsar2.getBrokerServiceUrl());
        assertReceived(consumer, messages);
    }

    private long createLedger() throws PulsarClientException {
        @Cleanup final Producer<String> producer =
                createProducer(client1, BrokerTestUtil.newUniqueName("persistent://" + nonReplicatedNamespace + "/tp"));
        return ((MessageIdImpl) producer.send("message")).getLedgerId();
    }

    private static Producer<String> createProducer(PulsarClient client, String topic) throws PulsarClientException {
        return client.newProducer(Schema.STRING)
                .topic(topic)
                .enableChunking(true)
                .enableBatching(false)
                .chunkMaxMessageSize(100)
                .create();
    }

    private static List<String> sendMessages(Producer<String> producer, String prefix) throws PulsarClientException {
        final List<String> messages = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            messages.add(prefix + "-" + i);
            producer.send(prefix + "-" + i);
        }
        return messages;
    }

    private static void assertReceived(Consumer<String> consumer, List<String> expected) throws PulsarClientException {
        for (String expectedMessage : expected) {
            final Message<String> message = consumer.receive(20, TimeUnit.SECONDS);
            assertNotNull(message, "Didn't receive " + expectedMessage);
            assertEquals(message.getValue(), expectedMessage);
            consumer.acknowledge(message);
        }
    }
}
