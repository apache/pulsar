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
package org.apache.pulsar.broker.admin;

import static org.apache.pulsar.compaction.Compactor.COMPACTION_SUBSCRIPTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import jakarta.ws.rs.ClientErrorException;
import jakarta.ws.rs.core.Response.Status;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.http.HttpResponse;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.HttpPut;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClientBuilder;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.LongRunningProcessStatus;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.PulsarAdminException.ConflictException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.apache.pulsar.common.policies.data.PartitionedTopicStats;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.compaction.Compactor;
import org.awaitility.Awaitility;
import org.eclipse.jetty.http.HttpStatus;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
@CustomLog
public class CreateSubscriptionTest extends SharedPulsarBaseTest {

    @Test
    public void createSubscriptionSingleTopic() throws Exception {
        String topic = newTopicName();
        admin.topics().createSubscription(topic, "sub-1", MessageId.latest);

        // Create should fail if the subscription already exists
        try {
            admin.topics().createSubscription(topic, "sub-1", MessageId.latest);
            fail("Should have failed");
        } catch (ConflictException e) {
            assertEquals(((ClientErrorException) e.getCause()).getResponse().getStatus(),
                    Status.CONFLICT.getStatusCode());
        }

        assertEquals(admin.topics().getSubscriptions(topic), List.of("sub-1"));

        @Cleanup
        Producer<byte[]> p1 = pulsarClient.newProducer().topic(topic).create();
        p1.send("test-1".getBytes());
        p1.send("test-2".getBytes());
        MessageId m3 = p1.send("test-3".getBytes());

        assertEquals(admin.topics().getStats(topic).getSubscriptions().get("sub-1").getMsgBacklog(), 3);

        admin.topics().createSubscription(topic, "sub-2", MessageId.latest);
        assertEquals(admin.topics().getStats(topic).getSubscriptions().get("sub-2").getMsgBacklog(), 0);

        admin.topics().createSubscription(topic, "sub-3", MessageId.earliest);
        assertEquals(admin.topics().getStats(topic).getSubscriptions().get("sub-3").getMsgBacklog(), 3);

        admin.topics().createSubscription(topic, "sub-5", m3);
        assertEquals(admin.topics().getStats(topic).getSubscriptions().get("sub-5").getMsgBacklog(), 1);
    }

    @Test
    public void testCompactionSubscriptionDoesNotCountTowardsLimit() throws Exception {
        String topic = newTopicName();
        admin.namespaces().setMaxSubscriptionsPerTopic(getNamespace(), 1);
        admin.topics().createSubscription(topic, "sub-1", MessageId.latest);
        admin.namespaces().setCompactionThreshold(getNamespace(), 1);
        admin.topics().unload(topic);

        assertThat(admin.topics().getSubscriptions(topic)).containsExactlyInAnyOrder("sub-1", COMPACTION_SUBSCRIPTION);
        assertThatThrownBy(() -> admin.topics().createSubscription(topic, "sub-2", MessageId.latest))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("Exceed the maximum number of subscriptions of the topic");

        admin.topics().deleteSubscription(topic, "sub-1");
        admin.topics().createSubscription(topic, "sub-2", MessageId.latest);
        assertThat(admin.topics().getSubscriptions(topic)).containsExactlyInAnyOrder("sub-2", COMPACTION_SUBSCRIPTION);
    }

    @Test
    public void createSubscriptionOnPartitionedTopic() throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 10);

        admin.topics().createSubscription(topic, "sub-1", MessageId.latest);

        // Create should fail if the subscription already exists
        try {
            admin.topics().createSubscription(topic, "sub-1", MessageId.latest);
            fail("Should have failed");
        } catch (Exception e) {
            // Expected
        }

        for (int i = 0; i < 10; i++) {
            assertEquals(admin.topics().getSubscriptions(TopicName.get(topic).getPartition(i).toString()),
                    List.of("sub-1"));
        }
    }

    @Test
    public void createSubscriptionOnPartitionedTopicWithPartialFailure() throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 10);

        // create subscription for one partition
        final String partitionedTopic0 = topic + "-partition-0";
        admin.topics().createSubscription(partitionedTopic0, "sub-1", MessageId.latest);

        admin.topics().createSubscription(topic, "sub-1", MessageId.latest);

        // Create should fail if the subscription already exists
        try {
            admin.topics().createSubscription(topic, "sub-1", MessageId.latest);
            fail("Should have failed");
        } catch (Exception e) {
            // Expected
        }

        for (int i = 0; i < 10; i++) {
            assertEquals(
                    admin.topics().getSubscriptions(TopicName.get(topic).getPartition(i).toString()),
                    List.of("sub-1"));
        }
    }

    @Test
    public void createSubscriptionOnPartitionedTopicFailsWhenPartitionRefusesIt() throws Exception {
        TopicName topic = TopicName.get(newTopicName());
        String partition0 = topic.getPartition(0).toString();
        String partition1 = topic.getPartition(1).toString();
        String partition2 = topic.getPartition(2).toString();
        admin.topics().createPartitionedTopic(topic.toString(), 3);
        // Partition 0 already has the subscription, partition 1 refuses it and partition 2 accepts it
        admin.topics().createSubscription(partition0, "sub-1", MessageId.earliest);
        admin.topics().createSubscription(partition1, "other", MessageId.earliest);
        limitSubscriptionsToOne(partition0, partition1, partition2);

        assertThatThrownBy(() -> admin.topics().createSubscription(topic.toString(), "sub-1", MessageId.earliest))
                .as("creation of a subscription that a partition refuses")
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("Exceed the maximum number of subscriptions of the topic: " + partition1);
        assertThat(admin.topics().getSubscriptions(partition1)).containsExactly("other");
        assertThat(admin.topics().getSubscriptions(partition2)).containsExactly("sub-1");

        // Every partition answers 409 now: the refusal must not be reported as an existing subscription
        assertThatThrownBy(() -> admin.topics().createSubscription(topic.toString(), "sub-1", MessageId.earliest))
                .as("repeated creation of a subscription that a partition refuses")
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("Exceed the maximum number of subscriptions of the topic: " + partition1);

        admin.topics().deleteSubscription(partition1, "other");
        admin.topics().createSubscription(topic.toString(), "sub-1", MessageId.earliest);
        assertThat(admin.topics().getSubscriptions(partition1)).containsExactly("sub-1");
    }

    @Test
    public void updatePartitionedTopicFailsWhenPartitionRefusesCopiedSubscription() throws Exception {
        TopicName topic = TopicName.get(newTopicName());
        String partition0 = topic.getPartition(0).toString();
        String partition1 = topic.getPartition(1).toString();
        admin.topics().createPartitionedTopic(topic.toString(), 2);
        admin.topics().createSubscription(partition0, "sub-1", MessageId.earliest);
        admin.topics().createSubscription(partition1, "other", MessageId.earliest);
        limitSubscriptionsToOne(partition0, partition1);

        assertThatThrownBy(() -> admin.topics().updatePartitionedTopic(topic.toString(), 2))
                .as("repair of a partition that refuses the subscription")
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("Exceed the maximum number of subscriptions of the topic: " + partition1);
        assertThat(admin.topics().getSubscriptions(partition1)).containsExactly("other");

        // The subscription exists on partition 0, so only a missing one fails the repair
        admin.topics().deleteSubscription(partition1, "other");
        admin.topics().updatePartitionedTopic(topic.toString(), 2);
        assertThat(admin.topics().getSubscriptions(partition1)).containsExactly("sub-1");
    }

    @Test
    public void createSubscriptionOnPartitionedTopicFailsWhenPartitionCannotBeCreated() throws Exception {
        TopicName topic = TopicName.get(newTopicName());
        String partition0 = topic.getPartition(0).toString();
        String partition1 = topic.getPartition(1).toString();
        // The partitions of an auto-created partitioned topic are only created when they are used
        admin.namespaces().setAutoTopicCreation(getNamespace(), AutoTopicCreationOverride.builder()
                .allowAutoTopicCreation(true)
                .topicType(TopicType.PARTITIONED.toString())
                .defaultNumPartitions(2)
                .build());
        assertThat(pulsarClient.getPartitionsForTopic(topic.toString(), true).get()).hasSize(2);
        admin.topics().createSubscription(partition0, "other", MessageId.earliest);
        admin.namespaces().setMaxTopicsPerNamespace(getNamespace(), 1);

        // The subscriptions of partition 1 can't be listed, because it doesn't exist
        assertThatThrownBy(() -> admin.topics().createSubscription(topic.toString(), "sub-1", MessageId.earliest))
                .as("creation of a subscription on a partition that can't be created")
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("Exceed maximum number of topics in namespace");

        admin.namespaces().setMaxTopicsPerNamespace(getNamespace(), 2);
        admin.topics().createSubscription(topic.toString(), "sub-1", MessageId.earliest);
        assertThat(admin.topics().getSubscriptions(partition1)).containsExactly("sub-1");
    }

    @Test
    public void updatePartitionedTopicIgnoresRefusedCompactionSubscription() throws Exception {
        TopicName topic = TopicName.get(newTopicName());
        String partition0 = topic.getPartition(0).toString();
        String partition1 = topic.getPartition(1).toString();
        admin.topics().createPartitionedTopic(topic.toString(), 2);
        admin.topics().createSubscription(topic.toString(), "sub-1", MessageId.earliest);
        admin.topics().triggerCompaction(partition0);
        Awaitility.await().untilAsserted(() -> assertThat(admin.topics().compactionStatus(partition0).status)
                .isEqualTo(LongRunningProcessStatus.Status.SUCCESS));
        assertThat(admin.topics().getSubscriptions(partition0))
                .containsExactlyInAnyOrder("sub-1", Compactor.COMPACTION_SUBSCRIPTION);
        limitSubscriptionsToOne(partition0, partition1);

        // Partition 1 refuses the compaction subscription, but no subscription of a user is missing
        admin.topics().updatePartitionedTopic(topic.toString(), 2);
        assertThat(admin.topics().getSubscriptions(partition1)).containsExactly("sub-1");
    }

    /**
     * Sets maxSubscriptionsPerTopic of the namespace to 1 and waits until the partitions apply it.
     */
    private void limitSubscriptionsToOne(String... partitions) throws Exception {
        admin.namespaces().setMaxSubscriptionsPerTopic(getNamespace(), 1);
        for (String partition : partitions) {
            PersistentTopic persistentTopic = (PersistentTopic) getTopicIfExists(partition).get().orElseThrow();
            Awaitility.await().untilAsserted(() -> assertThat(
                    persistentTopic.getHierarchyTopicPolicies().getMaxSubscriptionsPerTopic().get()).isEqualTo(1));
        }
    }

    @Test
    public void createSubscriptionConcurrently() throws Exception {
        String topic = newTopicName();
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        for (int i = 0; i < 3; i++) {
            producer.send(new byte[10]);
        }
        producer.close();
        // Both creations wait for the same topic load, so both find the subscription missing
        admin.topics().unload(topic);

        int created = countCreated(List.of(
                admin.topics().createSubscriptionAsync(topic, "sub-1", MessageId.earliest),
                admin.topics().createSubscriptionAsync(topic, "sub-1", MessageId.earliest)));

        // The other creation fails as if it had come after the subscription was created
        assertEquals(created, 1);
        assertEquals(admin.topics().getSubscriptions(topic), List.of("sub-1"));
        assertEquals(admin.topics().getStats(topic).getSubscriptions().get("sub-1").getMsgBacklog(), 3);
    }

    @Test
    public void createSubscriptionConcurrentlyOnPartitionedTopic() throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 4);

        // No partition is loaded yet, so on each partition both creations wait for the same topic load
        int created = countCreated(List.of(
                admin.topics().createSubscriptionAsync(topic, "sub-1", MessageId.earliest),
                admin.topics().createSubscriptionAsync(topic, "sub-1", MessageId.earliest)));

        // Each partition's subscription is created by one of them; a creation that created none fails with 409
        assertTrue(created >= 1);
        for (int i = 0; i < 4; i++) {
            assertEquals(admin.topics().getSubscriptions(TopicName.get(topic).getPartition(i).toString()),
                    List.of("sub-1"));
        }
    }

    /**
     * Waits for the creations and returns how many succeeded; any failure must be a 409 Conflict.
     */
    private static int countCreated(List<CompletableFuture<Void>> creations) throws Exception {
        int created = 0;
        for (CompletableFuture<Void> creation : creations) {
            try {
                creation.get(30, TimeUnit.SECONDS);
                created++;
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof ConflictException)) {
                    throw e;
                }
            }
        }
        return created;
    }

    @DataProvider(name = "subscriptionMode")
    public Object[][] subscriptionModeProvider() {
        return new Object[][] { { SubscriptionMode.Durable }, { SubscriptionMode.NonDurable } };
    }

    @Test(dataProvider = "subscriptionMode")
    public void testSubscriptionPropertiesStats(SubscriptionMode subscriptionMode) throws Exception {
        // test non-partitioned topic
        final String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        Map<String, String> map = new HashMap<>();
        map.put("test-topic", "tag1");
        String subName = "my-sub";
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().subscriptionMode(subscriptionMode).topic(topic)
                .receiverQueueSize(1).subscriptionProperties(map).subscriptionName(subName).subscribe();
        TopicStats stats = admin.topics().getStats(topic);
        Map<String, String> subProperties = stats.getSubscriptions().get(subName).getSubscriptionProperties();
        assertEquals(subProperties, map);

        // test partitioned-topic
        final String partitionedTopic = newTopicName();
        admin.topics().createPartitionedTopic(partitionedTopic, 10);
        Map<String, String> pMap = new HashMap<>();
        pMap.put("topic1", "tag1");
        pMap.put("topic2", "tag2");
        pMap.put("topic3", "tag3");
        String pSubName = "my-sub-1";
        @Cleanup
        Consumer<byte[]> partitionedConsumer = pulsarClient.newConsumer().subscriptionMode(subscriptionMode)
                .topic(partitionedTopic).receiverQueueSize(1).subscriptionProperties(pMap).subscriptionName(pSubName)
                .subscribe();

        PartitionedTopicStats pStats = admin.topics().getPartitionedStats(partitionedTopic, false);
        Map<String, String> pSubProperties = pStats.getSubscriptions().get(pSubName)
                .getSubscriptionProperties();
        assertEquals(pSubProperties, pMap);

        PartitionedTopicStats pStatsForPerPartition = admin.topics().getPartitionedStats(partitionedTopic, true);
        Map<String, String> pSubPropForPerPartition = pStatsForPerPartition.getSubscriptions().get(pSubName)
                .getSubscriptionProperties();
        assertEquals(pSubPropForPerPartition, pMap);
    }

    @Test(dataProvider = "subscriptionMode")
    public void addSubscriptionPropertiesTest(SubscriptionMode subscriptionMode) throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        Map<String, String> map = new HashMap<>();
        map.put("1", "1");
        map.put("2", "2");
        String subName = "my-sub";
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .subscriptionMode(subscriptionMode)
                .topic(topic).receiverQueueSize(1).subscriptionProperties(map).subscriptionName(subName).subscribe();
        PersistentSubscription subscription = (PersistentSubscription) getTopicReference(topic)
                .get().getSubscription(subName);
        Map<String, String> properties = subscription.getSubscriptionProperties();
        assertEquals(properties, map);

        // after updating mark delete position, the properties should still exist
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        for (int i = 0; i < 10; i++) {
            producer.send("msg".getBytes(StandardCharsets.UTF_8));
        }
        Message<?> message = consumer.receive(1, TimeUnit.SECONDS);
        assertNotNull(message);
        consumer.acknowledge(message);
        MessageIdImpl messageId = (MessageIdImpl) message.getMessageId();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(subscription.getCursor().getMarkDeletedPosition().getLedgerId(), messageId.getLedgerId());
            assertEquals(subscription.getCursor().getMarkDeletedPosition().getEntryId(), messageId.getEntryId());
        });
        properties = subscription.getSubscriptionProperties();
        assertEquals(properties, map);

        consumer.close();
        producer.close();
        // unload topic to simulate restart broker behavior
        admin.topics().unload(topic);

        Consumer<byte[]> consumer2 = pulsarClient.newConsumer().topic(topic)
                .subscriptionMode(subscriptionMode).receiverQueueSize(1)
                .subscriptionProperties(map).subscriptionName(subName).subscribe();
        PersistentSubscription subscription2 = (PersistentSubscription) getTopicReference(topic)
                .get().getSubscription(subName);
        Awaitility.await().untilAsserted(() -> {
            Map<String, String> properties2 = subscription2.getSubscriptionProperties();
            assertEquals(properties2, map);
        });
        consumer2.close();

        // create a new consumer with new properties, the new properties should be ignored
        // (for Durable subscriptions, the original properties are preserved)
        Map<String, String> map3 = new HashMap<>();
        map3.put("3", "3");
        map3.put("4", "4");
        Consumer<byte[]> consumer3 = pulsarClient.newConsumer().topic(topic).subscriptionMode(subscriptionMode)
                .receiverQueueSize(1)
                .subscriptionProperties(map3).subscriptionName(subName).subscribe();
        PersistentSubscription subscription3 = (PersistentSubscription) getTopicReference(topic)
                .get().getSubscription(subName);
        Map<String, String> properties3 = subscription3.getSubscriptionProperties();
        if (subscriptionMode == SubscriptionMode.Durable) {
            assertEquals(properties3, map);
        } else {
            assertEquals(properties3, map3);
        }
        consumer3.close();

        //unload topic and create a new consumer with new properties, the new properties must not be updated
        // for a Durable subscription, but for a NonDurable subscription we pick up the new values
        admin.topics().unload(topic);
        Consumer<byte[]> consumer4 = pulsarClient.newConsumer().subscriptionMode(subscriptionMode)
                .topic(topic).receiverQueueSize(1)
                .subscriptionProperties(map3).subscriptionName(subName).subscribe();
        PersistentSubscription subscription4 = (PersistentSubscription) getTopicReference(topic)
                .get().getSubscription(subName);
        Map<String, String> properties4 = subscription4.getSubscriptionProperties();
        if (subscriptionMode == SubscriptionMode.Durable) {
            assertEquals(properties4, map);
        } else {
            assertEquals(properties4, map3);

        }
        consumer4.close();


        //consumer subscribe without subscriptionProperties set, it will get the old one for a Durable Subscription
        // it will use the new (empty) set for a NonDurable Subscription
        // so for Non-Durable subscriptions you have always to re-connect with the same properties
        consumer4 = pulsarClient.newConsumer().topic(topic).subscriptionMode(subscriptionMode).receiverQueueSize(1)
                .subscriptionName(subName).subscribe();
        subscription4 = (PersistentSubscription) getTopicReference(topic)
                .get().getSubscription(subName);
        properties4 = subscription4.getSubscriptionProperties();
        if (subscriptionMode == SubscriptionMode.Durable) {
            assertEquals(properties4, map);
        } else {
            assertTrue(properties4.isEmpty());
        }
        consumer4.close();

        //unload topic, properties for Durable subscription are reloaded from Metadata
        admin.topics().unload(topic);
        consumer4 = pulsarClient.newConsumer().topic(topic).subscriptionMode(subscriptionMode)
                .receiverQueueSize(1)
                .subscriptionName(subName).subscribe();
        subscription4 = (PersistentSubscription) getTopicReference(topic)
                .get().getSubscription(subName);
        properties4 = subscription4.getSubscriptionProperties();
        if (subscriptionMode == SubscriptionMode.Durable) {
            assertEquals(properties4, map);
        } else {
            assertTrue(properties4.isEmpty());
        }
        consumer4.close();

        //unload topic and create a new consumer with new properties, the properties will not be updated
        admin.topics().unload(topic);
        consumer4 = pulsarClient.newConsumer().topic(topic).receiverQueueSize(1)
                .subscriptionMode(subscriptionMode)
                .subscriptionProperties(map)
                .subscriptionName(subName).subscribe();
        PersistentSubscription subscription5 = (PersistentSubscription) getTopicReference(topic)
                .get().getSubscription(subName);
        properties4 = subscription5.getSubscriptionProperties();

        // for the NonDurable subscription here we have the same properties because they
        // are sent by the Consumer
        assertEquals(properties4, map);

        consumer4.close();

        String subNameShared = "my-sub-shared";
        Map<String, String> mapShared = new HashMap<>();
        mapShared.put("6", "7");
        // open two consumers with a Shared Subscription
        Consumer<?> consumerShared1 = pulsarClient.newConsumer().topic(topic).receiverQueueSize(1)
                .subscriptionMode(subscriptionMode)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionProperties(mapShared)
                .subscriptionName(subNameShared).subscribe();
        PersistentSubscription subscriptionShared = (PersistentSubscription) getTopicReference(topic)
                .get().getSubscription(subNameShared);
        properties = subscriptionShared.getSubscriptionProperties();
        assertEquals(properties, mapShared);

        // add a new consumer, the properties are not updated
        Map<String, String> mapShared2 = new HashMap<>();
        mapShared2.put("8", "9");
        Consumer<?> consumerShared2 = pulsarClient.newConsumer().topic(topic).receiverQueueSize(1)
                .subscriptionMode(subscriptionMode)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionProperties(mapShared2)
                .subscriptionName(subNameShared).subscribe();

        properties = subscriptionShared.getSubscriptionProperties();
        assertEquals(properties, mapShared);

        // add a third consumer, the properties are NOT updated
        Map<String, String> mapShared3 = new HashMap<>();
        mapShared3.put("10", "11");
        Consumer<?> consumerShared3 = pulsarClient.newConsumer().topic(topic).receiverQueueSize(1)
                .subscriptionMode(subscriptionMode)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionProperties(mapShared3)
                .subscriptionName(subNameShared).subscribe();

        properties = subscriptionShared.getSubscriptionProperties();
        // verify that the properties are not updated
        assertEquals(properties, mapShared);

        consumerShared1.close();
        consumerShared2.close();
        consumerShared3.close();
    }

    @Test
    public void subscriptionModePersistedTest() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        Map<String, String> map = new HashMap<>();
        map.put("1", "1");
        map.put("2", "2");
        String subName = "my-sub";
        pulsarClient.newConsumer()
                .subscriptionMode(SubscriptionMode.Durable)
                .topic(topic)
                .subscriptionProperties(map)
                .subscriptionName(subName)
                .subscribe()
                .close();
        PersistentSubscription subscription = (PersistentSubscription) getTopicReference(topic)
                .get().getSubscription(subName);
        Map<String, String> properties = subscription.getSubscriptionProperties();
        assertTrue(properties.containsKey("1"));
        assertTrue(properties.containsKey("2"));
        assertEquals(properties.get("1"), "1");
        assertEquals(properties.get("2"), "2");

        Map<String, String> subscriptionPropertiesFromAdmin =
                admin.topics().getStats(topic).getSubscriptions().get(subName).getSubscriptionProperties();
        assertEquals(map, subscriptionPropertiesFromAdmin);

        // unload the topic
        admin.topics().unload(topic);

        // verify that the properties are still there
        subscriptionPropertiesFromAdmin =
                admin.topics().getStats(topic).getSubscriptions().get(subName).getSubscriptionProperties();
        assertEquals(map, subscriptionPropertiesFromAdmin);


        // create a new subscription, initially properties are empty
        String subName2 = "my-sub2";
        admin.topics().createSubscription(topic, subName2, MessageId.latest);

        subscriptionPropertiesFromAdmin =
                admin.topics().getStats(topic).getSubscriptions().get(subName2).getSubscriptionProperties();
        assertTrue(subscriptionPropertiesFromAdmin.isEmpty());

        // create a consumer, this is not allowed to update the properties
        pulsarClient.newConsumer()
                .subscriptionMode(SubscriptionMode.Durable)
                .topic(topic)
                .subscriptionProperties(map)
                .subscriptionName(subName2)
                .subscribe()
                .close();

        // verify that the properties are not changed
        subscriptionPropertiesFromAdmin =
                admin.topics().getStats(topic).getSubscriptions().get(subName2).getSubscriptionProperties();
        assertTrue(subscriptionPropertiesFromAdmin.isEmpty());
    }

    @Test
    public void createSubscriptionBySpecifyingStringPosition() throws IOException, PulsarAdminException {
        final int numberOfMessages = 5;
        String topic = newTopicName();
        TopicName topicName = TopicName.get(topic);
        RequestConfig requestConfig = RequestConfig.custom().setConnectTimeout(30 * 1000).build();
        @Cleanup
        CloseableHttpClient httpClient = HttpClientBuilder.create().setDefaultRequestConfig(requestConfig).build();

        // Produce some messages to pulsar
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        for (int i = 0; i < numberOfMessages; i++) {
            producer.send(new byte[10]);
        }

        // Create a subscription from the latest position
        String latestSubName = "sub-latest";
        HttpPut request = new HttpPut(String.format("%s/admin/v2/persistent/%s/%s/%s/subscription/%s",
                admin.getServiceUrl(), topicName.getTenant(), topicName.getNamespacePortion(),
                topicName.getLocalName(), latestSubName));
        request.setHeader("Content-Type", "application/json");
        request.setEntity(new StringEntity("\"latest\""));

        HttpResponse httpResponse = httpClient.execute(request);
        assertEquals(httpResponse.getStatusLine().getStatusCode(), HttpStatus.NO_CONTENT_204);

        long msgBacklog = admin.topics().getStats(topic).getSubscriptions().get(latestSubName).getMsgBacklog();
        assertEquals(msgBacklog, 0);

        // Create a subscription from the earliest position
        String earliestSubName = "sub-earliest";
        request = new HttpPut(String.format("%s/admin/v2/persistent/%s/%s/%s/subscription/%s",
                admin.getServiceUrl(), topicName.getTenant(), topicName.getNamespacePortion(),
                topicName.getLocalName(), earliestSubName));
        request.setHeader("Content-Type", "application/json");
        request.setEntity(new StringEntity("\"earliest\""));

        httpResponse = httpClient.execute(request);
        assertEquals(httpResponse.getStatusLine().getStatusCode(), HttpStatus.NO_CONTENT_204);

        msgBacklog = admin.topics().getStats(topic).getSubscriptions().get(earliestSubName).getMsgBacklog();
        assertEquals(msgBacklog, numberOfMessages);

        producer.close();
    }

    @Test
    public void testWaitingCurosrCausedMemoryLeak() throws Exception {
        String topic = newTopicName();
        for (int i = 0; i < 10; i++) {
            Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                    .subscriptionType(SubscriptionType.Failover).subscriptionName("test" + i).subscribe();
            Awaitility.await().untilAsserted(() -> assertTrue(consumer.isConnected()));
            consumer.close();
        }
        PersistentTopic topicRef = (PersistentTopic) getTopicReference(topic).get();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) (topicRef.getManagedLedger());
        assertEquals(ml.getWaitingCursorsCount(), 0);
    }

}
