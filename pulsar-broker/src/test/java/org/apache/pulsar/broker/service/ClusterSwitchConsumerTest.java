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

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.awaitility.Awaitility.await;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.util.FutureUtil;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A consumer that moves to another cluster with {@link PulsarClient#updateServiceUrl} must not apply the state of the
 * previous cluster to the new one. Each cluster allocates its own ledger and entry IDs. The tests give the topic the
 * same ledger ID on both clusters, so that a message of cluster A has the ID of a different message of cluster B:
 * what the consumer keeps from A then acknowledges, filters out or skips B's messages.
 */
@Test(groups = "broker-replication")
public class ClusterSwitchConsumerTest extends ReplicatorTestBase {
    private static final int MESSAGES = 20;
    private static final int ACKED = 10;
    private static final String SUBSCRIPTION = "sub";
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @Override
    @BeforeClass(timeOut = 300000)
    public void setup() throws Exception {
        super.setup();
    }

    @Override
    @AfterClass(alwaysRun = true, timeOut = 300000)
    public void cleanup() throws Exception {
        super.cleanup();
    }

    @DataProvider
    public Object[][] acks() {
        // subscription type, cumulative ack, whether A received the acks before the switch
        return new Object[][] {
                {SubscriptionType.Failover, true, true},
                {SubscriptionType.Failover, true, false},
                {SubscriptionType.Shared, false, false},
        };
    }

    /**
     * The acks of A's messages, either sent to A or still pending at the switch, neither filter out the messages of B
     * with the same IDs nor acknowledge them on B. The receipts of the pending individual acks fail.
     */
    @Test(dataProvider = "acks")
    public void testAcksOfPreviousClusterAreNotAppliedOnNewCluster(SubscriptionType type, boolean cumulative,
                                                                    boolean ackSent) throws Exception {
        String topic = newTopic();
        Map<String, MessageId> onA = produce(pulsar1, topic, "a-");
        Map<String, MessageId> onB = produce(pulsar2, topic, "b-");
        assertEquals(onA.get("a-0"), onB.get("b-0"), "the clusters must assign the same IDs");

        List<CompletableFuture<Void>> receipts = new ArrayList<>();
        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName(SUBSCRIPTION)
                     .subscriptionType(type).isAckReceiptEnabled(!ackSent)
                     // Sent: the default grouping, whose acks also filter out the duplicate deliveries.
                     // Pending: the acks wait for a flush that only comes after the switch.
                     .acknowledgmentGroupTime(ackSent ? 100 : 3600_000, MILLISECONDS).subscribe()) {
            Map<String, Message<String>> fromA = receive(consumer, onA);
            assertEquals(fromA.keySet(), onA.keySet());
            if (cumulative) {
                receipts.add(consumer.acknowledgeCumulativeAsync(fromA.get("a-" + (ACKED - 1))));
            } else {
                for (int i = 0; i < ACKED; i++) {
                    receipts.add(consumer.acknowledgeAsync(fromA.get("a-" + i)));
                }
            }
            if (ackSent) {
                FutureUtil.waitForAll(receipts).get(TIMEOUT.toMillis(), MILLISECONDS);
                await().atMost(TIMEOUT).until(() -> backlog(admin1, topic) == MESSAGES - ACKED);
            }

            client.updateServiceUrl(pulsar2.getBrokerServiceUrl());

            assertEquals(receive(consumer, onB).keySet(), onB.keySet(), "messages of B delivered after the switch");
            // Only the individual acks: a grouped cumulative ack completes its receipt as soon as it is queued
            if (!ackSent && !cumulative) {
                for (CompletableFuture<Void> receipt : receipts) {
                    ExecutionException e = expectThrows(ExecutionException.class,
                            () -> receipt.get(TIMEOUT.toMillis(), MILLISECONDS));
                    assertTrue(e.getCause() instanceof PulsarClientException.MessageAcknowledgeException,
                            e.toString());
                }
            }
        }
        assertEquals(backlog(admin2, topic), MESSAGES, "backlog of B");
    }

    /**
     * A non-durable consumer restarts on B from its configured initial position, not from the position of the last
     * message it received from A.
     */
    @Test
    public void testNonDurableConsumerDoesNotStartFromPositionOfPreviousCluster() throws Exception {
        String topic = newTopic();
        Map<String, MessageId> onA = produce(pulsar1, topic, "a-");
        Map<String, MessageId> onB = produce(pulsar2, topic, "b-");
        assertEquals(onA.get("a-0"), onB.get("b-0"), "the clusters must assign the same IDs");

        try (PulsarClient client = PulsarClient.builder().serviceUrl(pulsar1.getBrokerServiceUrl()).build();
             Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic)
                     .subscriptionName("non-durable").subscriptionMode(SubscriptionMode.NonDurable)
                     .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            assertEquals(receive(consumer, onA).keySet(), onA.keySet());

            client.updateServiceUrl(pulsar2.getBrokerServiceUrl());

            assertEquals(receive(consumer, onB).keySet(), onB.keySet(), "messages of B delivered after the switch");
        }
    }

    /**
     * Create a topic whose current ledger has the same ID on both clusters, with {@link #SUBSCRIPTION} at the
     * earliest position.
     */
    private String newTopic() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://pulsar/ns1/cluster-switch");
        admin1.topics().createSubscription(topic, SUBSCRIPTION, MessageId.earliest);
        admin2.topics().createSubscription(topic, SUBSCRIPTION, MessageId.earliest);
        // Each unload rolls the topic over to a new ledger: move the cluster that is behind forward
        for (int attempt = 0; ; attempt++) {
            long ledgerOnA = currentLedger(admin1, topic);
            long ledgerOnB = currentLedger(admin2, topic);
            if (ledgerOnA == ledgerOnB) {
                return topic;
            }
            assertTrue(attempt < 200, "could not give the topic the same ledger on both clusters");
            (ledgerOnA < ledgerOnB ? admin1 : admin2).topics().unload(topic);
        }
    }

    private static long currentLedger(PulsarAdmin admin, String topic) throws Exception {
        var ledgers = admin.topics().getInternalStats(topic).ledgers;
        return ledgers.get(ledgers.size() - 1).ledgerId;
    }

    private static long backlog(PulsarAdmin admin, String topic) throws Exception {
        return admin.topics().getStats(topic).getSubscriptions().get(SUBSCRIPTION).getMsgBacklog();
    }

    /**
     * Publish {@link #MESSAGES} messages, without batching or replication, on the cluster of {@code broker} only.
     */
    private static Map<String, MessageId> produce(PulsarService broker, String topic, String prefix)
            throws Exception {
        Map<String, MessageId> ids = new LinkedHashMap<>();
        try (Producer<String> producer = broker.getClient().newProducer(Schema.STRING).topic(topic)
                .enableBatching(false).create()) {
            for (int i = 0; i < MESSAGES; i++) {
                String value = prefix + i;
                ids.put(value, producer.newMessage().value(value).disableReplication().send());
            }
        }
        return ids;
    }

    /**
     * Receive the messages of {@code expected} until all of them arrived or {@link #TIMEOUT} elapsed, failing on any
     * other message.
     */
    private static Map<String, Message<String>> receive(Consumer<String> consumer, Map<String, MessageId> expected)
            throws Exception {
        Map<String, Message<String>> received = new LinkedHashMap<>();
        long deadline = System.currentTimeMillis() + TIMEOUT.toMillis();
        while (received.size() < expected.size()) {
            long remaining = deadline - System.currentTimeMillis();
            Message<String> message = remaining > 0 ? consumer.receive((int) remaining, MILLISECONDS) : null;
            if (message == null) {
                break;
            }
            assertTrue(expected.containsKey(message.getValue()), "unexpected message " + message.getValue());
            received.putIfAbsent(message.getValue(), message);
        }
        return received;
    }
}
