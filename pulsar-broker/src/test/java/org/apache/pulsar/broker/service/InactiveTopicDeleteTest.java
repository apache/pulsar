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
import static org.assertj.core.api.Assertions.assertThatObject;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import com.google.common.collect.Sets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.InactiveTopicDeleteMode;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.utils.TestLogAppender;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class InactiveTopicDeleteTest extends BrokerTestBase {

    @BeforeMethod
    protected void setup() throws Exception {
        //No-op
    }

    @AfterMethod(alwaysRun = true)
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test
    public void testDeleteWhenNoSubscriptions() throws Exception {
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(1);
        super.baseSetup();

        final String topic = "persistent://prop/ns-abc/testDeleteWhenNoSubscriptions";

        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .create();

        Consumer<byte[]> consumer = pulsarClient.newConsumer()
            .topic(topic)
            .subscriptionName("sub")
            .subscribe();

        consumer.close();
        producer.close();

        Awaitility.await().untilAsserted(() -> Assert.assertTrue(admin.topics().getList("prop/ns-abc")
                .contains(topic)));

        admin.topics().deleteSubscription(topic, "sub");
        Awaitility.await().untilAsserted(() -> Assert.assertFalse(admin.topics().getList("prop/ns-abc")
                .contains(topic)));
    }

    @Test
    public void testDeleteAndCleanZkNode() throws Exception {
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        conf.setBrokerDeleteInactivePartitionedTopicMetadataEnabled(true);
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(1);
        super.baseSetup();

        final String topic = "persistent://prop/ns-abc/testDeleteWhenNoSubscriptions";
        admin.topics().createPartitionedTopic(topic, 5);
        pulsarClient.newProducer().topic(topic).create().close();
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe().close();

        Awaitility.await()
                .untilAsserted(() -> Assert.assertTrue(admin.topics().getPartitionedTopicList("prop/ns-abc")
                .contains(topic)));

        admin.topics().deleteSubscription(topic, "sub");
        Awaitility.await()
                .untilAsserted(() -> Assert.assertFalse(admin.topics().getPartitionedTopicList("prop/ns-abc")
                .contains(topic)));
    }

    @Test
    public void testWhenSubPartitionNotDelete() throws Exception {
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        conf.setBrokerDeleteInactivePartitionedTopicMetadataEnabled(true);
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(1);
        // A single admin client connection per broker: before the fix for #24879, the per-partition deletes
        // queued behind the broker's own delete-partitioned-topic request and the metadata was never deleted
        conf.getProperties().put("brokerClient_connectionsPerBroker", 1);
        super.baseSetup();

        final String topic = "persistent://prop/ns-abc/testDeleteWhenNoSubscriptions";
        final TopicName topicName = TopicName.get(topic);
        admin.topics().createPartitionedTopic(topic, 5);
        pulsarClient.newProducer().topic(topic).create().close();
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe().close();

        Thread.sleep(2000);

        // Topic should not be deleted
        Assert.assertTrue(admin.topics().getPartitionedTopicList("prop/ns-abc").contains(topic));

        admin.topics().deleteSubscription(topic, "sub");
        Awaitility.await().untilAsserted(() -> {
            // Now the topic should be deleted
            Assert.assertFalse(admin.topics().getPartitionedTopicList("prop/ns-abc").contains(topic));
        });
    }

    @Test
    public void testNotEnabledDeleteZkNode() throws Exception {
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(1);
        conf.setBrokerDeleteInactiveTopicsEnabled(true);
        super.baseSetup();
        final String namespace = "prop/ns-abc";
        final String topic = "persistent://prop/ns-abc/testNotEnabledDeleteZkNode1";
        final String topic2 = "persistent://prop/ns-abc/testNotEnabledDeleteZkNode2";

        admin.topics().createPartitionedTopic(topic, 5);
        admin.topics().createNonPartitionedTopic(topic2);
        pulsarClient.newProducer().topic(topic).create().close();
        pulsarClient.newProducer().topic(topic2).create().close();
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub").subscribe().close();
        pulsarClient.newConsumer().topic(topic2).subscriptionName("sub2").subscribe().close();

        Awaitility.await()
                .untilAsserted(() -> Assert.assertTrue(admin.topics().getList(namespace).contains(topic2)));
        Assert.assertTrue(admin.topics().getPartitionedTopicList(namespace).contains(topic));

        admin.topics().deleteSubscription(topic, "sub");
        admin.topics().deleteSubscription(topic2, "sub2");
        Awaitility.await()
                .untilAsserted(() -> Assert.assertFalse(admin.topics().getList(namespace).contains(topic2)));
        Assert.assertTrue(admin.topics().getPartitionedTopicList(namespace).contains(topic));
        // BrokerDeleteInactivePartitionedTopicMetaDataEnabled is not enabled,
        // so only NonPartitionedTopic will be cleaned
        Assert.assertFalse(admin.topics().getList(namespace).contains(topic2));
    }

    @Test(timeOut = 20000)
    public void testTopicPolicyUpdateAndClean() throws Exception {
        final String namespace = "prop/ns-abc";
        final String namespace2 = "prop/ns-abc2";
        final String namespace3 = "prop/ns-abc3";
        List<String> namespaceList = Arrays.asList(namespace2, namespace3);

        conf.setBrokerDeleteInactiveTopicsEnabled(true);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(1000);
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        InactiveTopicPolicies defaultPolicy =
                new InactiveTopicPolicies(InactiveTopicDeleteMode.delete_when_no_subscriptions
                , 1000, true);

        super.baseSetup();

        for (String ns : namespaceList) {
            admin.namespaces().createNamespace(ns);
            admin.namespaces().setNamespaceReplicationClusters(ns, Sets.newHashSet("test"), false);
        }

        final String topic = "persistent://prop/ns-abc/testDeletePolicyUpdate";
        final String topic2 = "persistent://prop/ns-abc2/testDeletePolicyUpdate";
        final String topic3 = "persistent://prop/ns-abc3/testDeletePolicyUpdate";
        List<String> topics = Arrays.asList(topic, topic2, topic3);

        for (String tp : topics) {
            admin.topics().createNonPartitionedTopic(tp);
        }

        InactiveTopicPolicies inactiveTopicPolicies =
                new InactiveTopicPolicies(InactiveTopicDeleteMode.delete_when_no_subscriptions, 1, true);
        admin.namespaces().setInactiveTopicPolicies(namespace, inactiveTopicPolicies);
        inactiveTopicPolicies.setInactiveTopicDeleteMode(InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);
        admin.namespaces().setInactiveTopicPolicies(namespace2, inactiveTopicPolicies);
        inactiveTopicPolicies.setInactiveTopicDeleteMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        admin.namespaces().setInactiveTopicPolicies(namespace3, inactiveTopicPolicies);

        InactiveTopicPolicies policies;
        //wait for zk
        Awaitility.await().until(() -> {
            InactiveTopicPolicies temp = ((PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).get()
                    .get()).getInactiveTopicPolicies();
            return temp.isDeleteWhileInactive();
        });
        policies = ((PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).get()
                .get()).getInactiveTopicPolicies();

        Assert.assertTrue(policies.isDeleteWhileInactive());
        assertEquals(policies.getInactiveTopicDeleteMode(), InactiveTopicDeleteMode.delete_when_no_subscriptions);
        assertEquals(policies.getMaxInactiveDurationSeconds(), 1);
        assertEquals(policies, admin.namespaces().getInactiveTopicPolicies(namespace));

        admin.namespaces().removeInactiveTopicPolicies(namespace);
        Awaitility.await().until(() -> {
            InactiveTopicPolicies temp = ((PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).get()
                    .get()).getInactiveTopicPolicies();
            return temp.getMaxInactiveDurationSeconds() == 1000;
        });
        assertEquals(((PersistentTopic) pulsar.getBrokerService().getTopic(topic, false)
                .get().get()).getInactiveTopicPolicies(), defaultPolicy);

        policies = ((PersistentTopic) pulsar.getBrokerService().getTopic(topic2, false).get()
                .get()).getInactiveTopicPolicies();
        Assert.assertTrue(policies.isDeleteWhileInactive());
        assertEquals(policies.getInactiveTopicDeleteMode(),
                InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);
        assertEquals(policies.getMaxInactiveDurationSeconds(), 1);
        assertEquals(policies, admin.namespaces().getInactiveTopicPolicies(namespace2));

        admin.namespaces().removeInactiveTopicPolicies(namespace2);
        Awaitility.await().until(() -> {
            InactiveTopicPolicies temp = ((PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).get()
                    .get()).getInactiveTopicPolicies();
            return temp.getMaxInactiveDurationSeconds() == 1000;
        });
        assertEquals(((PersistentTopic) pulsar.getBrokerService().getTopic(topic2, false)
                        .get().get()).getInactiveTopicPolicies()
                , defaultPolicy);
    }

    @Test(timeOut = 20000)
    public void testDeleteWhenNoSubscriptionsWithMultiConfig() throws Exception {
        final String namespace = "prop/ns-abc";
        final String namespace2 = "prop/ns-abc2";
        final String namespace3 = "prop/ns-abc3";
        List<String> namespaceList = Arrays.asList(namespace2, namespace3);
        conf.setBrokerDeleteInactiveTopicsEnabled(true);
        // The test runs the GC itself, with no max inactive duration: a run decides on the topics' subscriptions
        // and backlogs at once
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(0);
        super.baseSetup();

        for (String ns : namespaceList) {
            admin.namespaces().createNamespace(ns);
            admin.namespaces().setNamespaceReplicationClusters(ns, Sets.newHashSet("test"), false);
        }

        final String topic = "persistent://prop/ns-abc/testDeleteWhenNoSubscriptionsWithMultiConfig";
        final String topic2 = "persistent://prop/ns-abc2/testDeleteWhenNoSubscriptionsWithMultiConfig";
        final String topic3 = "persistent://prop/ns-abc3/testDeleteWhenNoSubscriptionsWithMultiConfig";
        List<String> topics = Arrays.asList(topic, topic2, topic3);
        //create producer/consumer and close
        Map<String, String> topicToSub = new HashMap<>();
        for (String tp : topics) {
            Producer<byte[]> producer = pulsarClient.newProducer().topic(tp).create();
            String subName = "sub" + System.currentTimeMillis();
            topicToSub.put(tp, subName);
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(tp).subscriptionName(subName).subscribe();
            for (int i = 0; i < 10; i++) {
                producer.send("Pulsar".getBytes());
            }
            consumer.close();
            producer.close();
            Thread.sleep(1);
        }
        // namespace use delete_when_no_subscriptions, namespace2 use delete_when_subscriptions_caught_up
        // namespace3 use default:delete_when_no_subscriptions
        InactiveTopicPolicies inactiveTopicPolicies =
                new InactiveTopicPolicies(InactiveTopicDeleteMode.delete_when_no_subscriptions, 0, true);
        admin.namespaces().setInactiveTopicPolicies(namespace, inactiveTopicPolicies);
        inactiveTopicPolicies.setInactiveTopicDeleteMode(InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);
        admin.namespaces().setInactiveTopicPolicies(namespace2, inactiveTopicPolicies);

        //wait for zk
        Awaitility.await().until(() -> {
            InactiveTopicPolicies temp = ((PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).get()
                    .get()).getInactiveTopicPolicies();
            return temp.isDeleteWhileInactive();
        });
        Awaitility.await().untilAsserted(() -> assertEquals(getPersistentTopic(topic2).getInactiveTopicPolicies()
                .getInactiveTopicDeleteMode(), InactiveTopicDeleteMode.delete_when_subscriptions_caught_up));

        // topic should still exist
        assertKeptByGC(topics);
        Assert.assertTrue(admin.topics().getList(namespace).contains(topic));
        Assert.assertTrue(admin.topics().getList(namespace2).contains(topic2));
        Assert.assertTrue(admin.topics().getList(namespace3).contains(topic3));

        // no backlog, trigger delete_when_subscriptions_caught_up
        admin.topics().skipAllMessages(topic2, topicToSub.remove(topic2));
        Awaitility.await().untilAsserted(() -> {
            pulsar.getBrokerService().checkGC();
            Assert.assertFalse(admin.topics().getList(namespace2).contains(topic2));
        });
        // delete subscription, trigger delete_when_no_subscriptions
        for (Map.Entry<String, String> entry : topicToSub.entrySet()) {
            admin.topics().deleteSubscription(entry.getKey(), entry.getValue());
        }
        Awaitility.await().untilAsserted(() -> {
            pulsar.getBrokerService().checkGC();
            Assert.assertFalse(admin.topics().getList(namespace).contains(topic));
            Assert.assertFalse(admin.topics().getList(namespace3).contains(topic3));
        });
    }

    @Test
    public void testDeleteWhenNoBacklogs() throws Exception {
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);
        // The test runs the GC itself, with no max inactive duration: a run decides on the subscriptions' backlogs at
        // once, and the consumers can't recreate a topic deleted in between
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(0);
        super.baseSetup();

        final String topic = "persistent://prop/ns-abc/testDeleteWhenNoBacklogs";
        final String topic2 = "persistent://prop/ns-abc/testDeleteWhenNoBacklogsB";
        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .create();
        Producer<byte[]> producer2 = pulsarClient.newProducer()
                .topic(topic2)
                .create();

        Consumer<byte[]> consumer = pulsarClient.newConsumer()
            .topic(topic)
            .subscriptionName("sub")
            .subscribe();

        Consumer<byte[]> consumer2 = pulsarClient.newConsumer()
                .topicsPattern("persistent://prop/ns-abc/test.*")
                .subscriptionName("sub2")
                .subscribe();

        int producedCount = 10;
        for (int i = 0; i < producedCount; i++) {
            producer.send("Pulsar".getBytes());
            producer2.send("Pulsar".getBytes());
        }

        producer.close();
        producer2.close();
        int receivedCount = 0;
        Message<byte[]> msg;
        while ((msg = consumer2.receive(1, TimeUnit.SECONDS)) != null) {
            consumer2.acknowledge(msg);
            receivedCount++;
        }
        assertEquals(producedCount * 2, receivedCount);

        assertKeptByGC(List.of(topic));
        Assert.assertTrue(admin.topics().getList("prop/ns-abc").contains(topic));

        admin.topics().skipAllMessages(topic, "sub");
        Awaitility.await().untilAsserted(() -> {
            pulsar.getBrokerService().checkGC();
            final List<String> topics = admin.topics().getList("prop/ns-abc");
            Assert.assertFalse(topics.contains(topic));
            Assert.assertFalse(topics.contains(topic2));
        });
        consumer.close();
        consumer2.close();
    }

    @Test
    public void testMaxInactiveDuration() throws Exception {
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);
        // The test runs the GC itself; a max inactive duration that isn't set would be this frequency
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(2);
        super.baseSetup();

        final String topic = "persistent://prop/ns-abc/testMaxInactiveDuration";

        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .create();

        long closeStartNanos = System.nanoTime();
        producer.close();
        assertKeptByGC(List.of(topic));
        Assert.assertTrue(admin.topics().getList("prop/ns-abc")
            .contains(topic));

        Awaitility.await().untilAsserted(() -> {
            pulsar.getBrokerService().checkGC();
            Assert.assertFalse(admin.topics().getList("prop/ns-abc")
                .contains(topic));
        });
        // Not deleted before it was inactive for the max inactive duration
        assertTrue(System.nanoTime() - closeStartNanos >= TimeUnit.SECONDS.toNanos(2));

        super.internalCleanup();
    }

    @SuppressWarnings("deprecation")
    @Test(timeOut = 20000)
    public void testTopicLevelInActiveTopicApi() throws Exception {
        super.baseSetup();
        final String topicName = "persistent://prop/ns-abc/testMaxInactiveDuration-" + UUID.randomUUID().toString();
        admin.topics().createPartitionedTopic(topicName, 3);
        pulsarClient.newConsumer().topic(topicName).subscriptionName("my-sub").subscribe().close();
        TopicName topic = TopicName.get(topicName);

        InactiveTopicPolicies inactiveTopicPolicies = admin.topics().getInactiveTopicPolicies(topicName);
        assertNull(inactiveTopicPolicies);

        InactiveTopicPolicies policies = new InactiveTopicPolicies();
        policies.setDeleteWhileInactive(true);
        policies.setInactiveTopicDeleteMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        policies.setMaxInactiveDurationSeconds(10);
        admin.topics().setInactiveTopicPolicies(topicName, policies);

        Awaitility.await().until(()
                -> admin.topics().getInactiveTopicPolicies(topicName) != null);
        assertEquals(admin.topics().getInactiveTopicPolicies(topicName), policies);
        admin.topics().removeInactiveTopicPolicies(topicName);

        Awaitility.await().untilAsserted(()
                -> assertNull(admin.topics().getInactiveTopicPolicies(topicName)));
    }

    @SuppressWarnings("deprecation")
    @Test(timeOut = 30000)
    public void testTopicLevelInactivePolicyUpdateAndClean() throws Exception {
        conf.setBrokerDeleteInactiveTopicsEnabled(true);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(1000);
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        InactiveTopicPolicies defaultPolicy =
                new InactiveTopicPolicies(InactiveTopicDeleteMode.delete_when_no_subscriptions
                , 1000, true);

        super.baseSetup();
        final String namespace = "prop/ns-abc";
        final String topic = "persistent://prop/ns-abc/testTopicLevelInactivePolicy" + UUID.randomUUID().toString();
        final String topic2 = "persistent://prop/ns-abc/testTopicLevelInactivePolicy" + UUID.randomUUID().toString();
        final String topic3 = "persistent://prop/ns-abc/testTopicLevelInactivePolicy" + UUID.randomUUID().toString();
        List<String> topics = Arrays.asList(topic, topic2, topic3);

        for (String tp : topics) {
            admin.topics().createNonPartitionedTopic(tp);
        }
        for (String tp : topics) {
            //wait for cache
            pulsarClient.newConsumer().topic(tp).subscriptionName("my-sub").subscribe().close();
            TopicName topicName = TopicName.get(tp);
        }

        InactiveTopicPolicies inactiveTopicPolicies =
                new InactiveTopicPolicies(InactiveTopicDeleteMode.delete_when_no_subscriptions, 1, true);
        admin.topics().setInactiveTopicPolicies(topic, inactiveTopicPolicies);
        inactiveTopicPolicies.setInactiveTopicDeleteMode(InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);
        admin.topics().setInactiveTopicPolicies(topic2, inactiveTopicPolicies);
        inactiveTopicPolicies.setInactiveTopicDeleteMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        admin.topics().setInactiveTopicPolicies(topic3, inactiveTopicPolicies);

        //wait for cache
        Awaitility.await().until(()
                -> admin.topics().getInactiveTopicPolicies(topic) != null);
        InactiveTopicPolicies policies = ((PersistentTopic) pulsar.getBrokerService()
                .getTopic(topic, false).get().get()).getInactiveTopicPolicies();
        Assert.assertTrue(policies.isDeleteWhileInactive());
        assertEquals(policies.getInactiveTopicDeleteMode(), InactiveTopicDeleteMode.delete_when_no_subscriptions);
        assertEquals(policies.getMaxInactiveDurationSeconds(), 1);
        assertEquals(policies, admin.topics().getInactiveTopicPolicies(topic));

        admin.topics().removeInactiveTopicPolicies(topic);
        //Only the broker-level policies is set, so after removing the topic-level policies
        //, the topic will use the broker-level policies
        Awaitility.await().untilAsserted(()
                -> assertEquals(((PersistentTopic) pulsar.getBrokerService().getTopic(topic, false)
                        .get().get()).getInactiveTopicPolicies(), defaultPolicy));

        policies = ((PersistentTopic) pulsar.getBrokerService().getTopic(topic2, false)
                .get().get()).getInactiveTopicPolicies();
        Assert.assertTrue(policies.isDeleteWhileInactive());
        assertEquals(policies.getInactiveTopicDeleteMode(),
                InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);
        assertEquals(policies.getMaxInactiveDurationSeconds(), 1);
        assertEquals(policies, admin.topics().getInactiveTopicPolicies(topic2));
        inactiveTopicPolicies.setMaxInactiveDurationSeconds(999);
        //Both broker level and namespace level policies are set, so after removing the topic level policies
        //, the topic will use the namespace level policies
        admin.namespaces().setInactiveTopicPolicies(namespace, inactiveTopicPolicies);
        //wait for zk
        Awaitility.await().until(() -> {
            InactiveTopicPolicies tempPolicies = ((PersistentTopic) pulsar.getBrokerService().getTopic(topic, false)
                    .get().get()).getInactiveTopicPolicies();
            return inactiveTopicPolicies.equals(tempPolicies);
        });
        admin.topics().removeInactiveTopicPolicies(topic2);
        // The cache has been updated, but the system-event may not be consumed yet
        // , so wait for topic-policies update event
        Awaitility.await().untilAsserted(() -> {
            InactiveTopicPolicies nsPolicies = ((PersistentTopic) pulsar.getBrokerService()
                    .getTopic(topic2, false).get().get()).getInactiveTopicPolicies();
            assertEquals(nsPolicies.getMaxInactiveDurationSeconds(), 999);
        });

    }

    @SuppressWarnings("deprecation")
    @Test(timeOut = 30000)
    public void testDeleteWhenNoSubscriptionsWithTopicLevelPolicies() throws Exception {
        final String namespace = "prop/ns-abc";
        conf.setBrokerDeleteInactiveTopicsEnabled(true);
        // The test runs the GC itself, with no max inactive duration: a run decides on the topics' subscriptions
        // and backlogs at once
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(0);
        super.baseSetup();
        final String topic = "persistent://prop/ns-abc/test-" + UUID.randomUUID();
        final String topic2 = "persistent://prop/ns-abc/test-" + UUID.randomUUID();
        final String topic3 = "persistent://prop/ns-abc/test-" + UUID.randomUUID();
        List<String> topics = Arrays.asList(topic, topic2, topic3);
        //create producer/consumer and close
        Map<String, String> topicToSub = new HashMap<>();
        for (String tp : topics) {
            Producer<byte[]> producer = pulsarClient.newProducer().topic(tp).create();
            String subName = "sub" + System.currentTimeMillis();
            topicToSub.put(tp, subName);
            Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(tp).subscriptionName(subName).subscribe();
            for (int i = 0; i < 10; i++) {
                producer.send("Pulsar".getBytes());
            }
            consumer.close();
            producer.close();
            Thread.sleep(1);
        }
        // "topic" use delete_when_no_subscriptions, "topic2" use delete_when_subscriptions_caught_up
        // "topic3" use default:delete_when_no_subscriptions
        InactiveTopicPolicies inactiveTopicPolicies =
                new InactiveTopicPolicies(InactiveTopicDeleteMode.delete_when_no_subscriptions, 0, true);
        admin.topics().setInactiveTopicPolicies(topic, inactiveTopicPolicies);
        inactiveTopicPolicies.setInactiveTopicDeleteMode(InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);
        admin.topics().setInactiveTopicPolicies(topic2, inactiveTopicPolicies);

        //wait for update
        Awaitility.await().until(()
                -> admin.topics().getInactiveTopicPolicies(topic2) != null);
        Awaitility.await().untilAsserted(() -> assertEquals(getPersistentTopic(topic2).getInactiveTopicPolicies()
                .getInactiveTopicDeleteMode(), InactiveTopicDeleteMode.delete_when_subscriptions_caught_up));
        // topic should still exist
        assertKeptByGC(topics);
        Assert.assertTrue(admin.topics().getList(namespace).contains(topic));
        Assert.assertTrue(admin.topics().getList(namespace).contains(topic2));
        Assert.assertTrue(admin.topics().getList(namespace).contains(topic3));

        // no backlog, trigger delete_when_subscriptions_caught_up
        admin.topics().skipAllMessages(topic2, topicToSub.remove(topic2));
        Awaitility.await().untilAsserted(() -> {
            pulsar.getBrokerService().checkGC();
            Assert.assertFalse(admin.topics().getList(namespace).contains(topic2));
        });
        // delete subscription, trigger delete_when_no_subscriptions
        for (Map.Entry<String, String> entry : topicToSub.entrySet()) {
            admin.topics().deleteSubscription(entry.getKey(), entry.getValue());
        }
        Awaitility.await().untilAsserted(() -> {
            pulsar.getBrokerService().checkGC();
            Assert.assertFalse(admin.topics().getList(namespace).contains(topic3));
            Assert.assertFalse(admin.topics().getList(namespace).contains(topic));
        });
    }

    @SuppressWarnings("deprecation")
    @Test(timeOut = 30000)
    public void testInactiveTopicApplied() throws Exception {
        super.baseSetup();

        final String namespace = "prop/ns-abc";
        final String topic = "persistent://prop/ns-abc/test-" + UUID.randomUUID();
        pulsarClient.newProducer().topic(topic).create().close();
        //namespace-level default value is null
        assertNull(admin.namespaces().getInactiveTopicPolicies(namespace));
        //topic-level default value is null
        assertNull(admin.topics().getInactiveTopicPolicies(topic));
        //use broker-level by default
        InactiveTopicPolicies brokerLevelPolicy =
                new InactiveTopicPolicies(conf.getBrokerDeleteInactiveTopicsMode(),
                        conf.getBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(),
                        conf.isBrokerDeleteInactiveTopicsEnabled());
        Assert.assertEquals(admin.topics().getInactiveTopicPolicies(topic, true), brokerLevelPolicy);
        //set namespace-level policy
        InactiveTopicPolicies namespaceLevelPolicy =
                new InactiveTopicPolicies(InactiveTopicDeleteMode.delete_when_no_subscriptions,
                20, false);
        admin.namespaces().setInactiveTopicPolicies(namespace, namespaceLevelPolicy);
        Awaitility.await().untilAsserted(()
                -> assertNotNull(admin.namespaces().getInactiveTopicPolicies(namespace)));
        InactiveTopicPolicies policyFromBroker = admin.topics().getInactiveTopicPolicies(topic, true);
        assertEquals(policyFromBroker.getMaxInactiveDurationSeconds(), 20);
        assertFalse(policyFromBroker.isDeleteWhileInactive());
        assertEquals(policyFromBroker.getInactiveTopicDeleteMode(),
                InactiveTopicDeleteMode.delete_when_no_subscriptions);
        // set topic-level policy
        InactiveTopicPolicies topicLevelPolicy =
                new InactiveTopicPolicies(InactiveTopicDeleteMode.delete_when_subscriptions_caught_up,
                        30, false);
        admin.topics().setInactiveTopicPolicies(topic, topicLevelPolicy);
        Awaitility.await().untilAsserted(()
                -> assertNotNull(admin.topics().getInactiveTopicPolicies(topic)));
        policyFromBroker = admin.topics().getInactiveTopicPolicies(topic, true);
        assertEquals(policyFromBroker.getMaxInactiveDurationSeconds(), 30);
        assertFalse(policyFromBroker.isDeleteWhileInactive());
        assertEquals(policyFromBroker.getInactiveTopicDeleteMode(),
                InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);
        //remove topic-level policy
        admin.topics().removeInactiveTopicPolicies(topic);
        Awaitility.await().untilAsserted(()
                -> assertEquals(admin.topics().getInactiveTopicPolicies(topic, true), namespaceLevelPolicy));
        //remove namespace-level policy
        admin.namespaces().removeInactiveTopicPolicies(namespace);
        Awaitility.await().untilAsserted(()
                -> assertEquals(admin.topics().getInactiveTopicPolicies(topic, true), brokerLevelPolicy));
    }

    @Test(timeOut = 30000)
    public void testHealthTopicInactiveNotClean() throws Exception {
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(1);
        super.baseSetup();
        // init topic
        NamespaceName heartbeatNamespace = NamespaceService
                .getHeartbeatNamespace(pulsar.getBrokerId(), pulsar.getConfig());
        final String healthCheckTopic = "persistent://" + heartbeatNamespace + "/healthcheck";

        admin.brokers().healthcheck();

        List<String> partitions = pulsar
                .getPulsarResources()
                .getTopicResources()
                .getExistingPartitions(TopicName.get(healthCheckTopic))
                .get(10, TimeUnit.SECONDS);
        Assert.assertTrue(partitions.contains(healthCheckTopic));
    }

    @Test
    public void testDynamicConfigurationBrokerDeleteInactiveTopicsEnabled() throws Exception {
        conf.setBrokerDeleteInactiveTopicsEnabled(true);
        super.baseSetup();
        admin.brokers().updateDynamicConfiguration("brokerDeleteInactiveTopicsEnabled", "false");
        Awaitility.await().atMost(2, TimeUnit.SECONDS).untilAsserted(()->{
            assertFalse(conf.isBrokerDeleteInactiveTopicsEnabled());
        });
    }

    @Test
    public void testEnableBrokerDeleteInactiveTopicsDynamically() throws Exception {
        conf.setBrokerDeleteInactiveTopicsEnabled(false);
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(1);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(1);
        super.baseSetup();

        // Loaded while deletion is disabled, so the topic itself must pick up the change.
        final String topic = "persistent://prop/ns-abc/testEnableBrokerDeleteInactiveTopicsDynamically";
        pulsarClient.newProducer().topic(topic).create().close();
        assertTrue(pulsar.getBrokerService().getTopicReference(topic).isPresent());

        admin.brokers().updateDynamicConfiguration("brokerDeleteInactiveTopicsEnabled", "true");
        Awaitility.await().untilAsserted(() -> assertFalse(admin.topics().getList("prop/ns-abc").contains(topic)));
    }

    @Test
    public void testDynamicConfigurationBrokerDeleteInactiveTopicsFrequencySeconds() throws Exception {
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(30);
        super.baseSetup();
        admin.brokers()
                .updateDynamicConfiguration("brokerDeleteInactiveTopicsFrequencySeconds", "60");
        Awaitility.await().atMost(2, TimeUnit.SECONDS).untilAsserted(()->{
            assertEquals(conf.getBrokerDeleteInactiveTopicsFrequencySeconds(), 60);
        });
    }

    @Test
    public void testDynamicConfigurationBrokerDeleteInactiveTopicsFrequencyRefreshesLoadedTopic() throws Exception {
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(null);
        super.baseSetup();
        String topic = "persistent://prop/ns-abc/dynamic-frequency";
        pulsarClient.newProducer().topic(topic).create().close();
        AbstractTopic loadedTopic = (AbstractTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        assertThat(loadedTopic.getInactiveTopicPolicies().getMaxInactiveDurationSeconds()).isEqualTo(3600);

        admin.brokers().updateDynamicConfiguration("brokerDeleteInactiveTopicsFrequencySeconds", "1");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(conf.getBrokerDeleteInactiveTopicsFrequencySeconds()).isEqualTo(1);
            assertThat(loadedTopic.getInactiveTopicPolicies().getMaxInactiveDurationSeconds()).isEqualTo(1);
        });
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(admin.topics().getList("prop/ns-abc")).doesNotContain(topic));
    }

    @Test
    public void testDynamicReplicationInactiveThresholdUpdatesScheduledCheck() throws Exception {
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerReplicationInactiveThresholdSeconds(0);
        super.baseSetup();
        BrokerService brokerService = pulsar.getBrokerService();
        assertThat(brokerService.isInactiveReplicationTaskScheduled()).isFalse();

        admin.brokers().updateDynamicConfiguration("brokerReplicationInactiveThresholdSeconds", "1");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(conf.getBrokerReplicationInactiveThresholdSeconds()).isEqualTo(1);
            assertThat(brokerService.isInactiveReplicationTaskScheduled()).isTrue();
        });

        admin.brokers().updateDynamicConfiguration("brokerReplicationInactiveThresholdSeconds", "0");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(conf.getBrokerReplicationInactiveThresholdSeconds()).isZero();
            assertThat(brokerService.isInactiveReplicationTaskScheduled()).isFalse();
        });
    }

    @DataProvider
    public Object[][] nonPositiveInactiveTopicFrequencies() {
        return new Object[][] {{0}, {-1}};
    }

    @Test(dataProvider = "nonPositiveInactiveTopicFrequencies")
    public void testFailedGCReschedulePreservesExistingTask(int frequency) throws Exception {
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(1);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(1);
        super.baseSetup();
        BrokerService brokerService = pulsar.getBrokerService();
        ScheduledFuture<?> originalTask = brokerService.getInactiveTopicGCTask();
        String topic = "persistent://prop/ns-abc/failed-gc-reschedule";
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create()) {
            writeDynamicConfigurationAndAwaitFailure("brokerDeleteInactiveTopicsFrequencySeconds", frequency);
            assertThatObject(brokerService.getInactiveTopicGCTask()).isSameAs(originalTask);
            assertThat(originalTask.isDone()).as("The original GC task must remain active").isFalse();
        }
        // The old schedule must still perform GC while the invalid dynamic value remains in memory.
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(admin.topics().getList("prop/ns-abc")).doesNotContain(topic));

        admin.brokers().updateDynamicConfiguration("brokerDeleteInactiveTopicsFrequencySeconds", "3600");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThatObject(brokerService.getInactiveTopicGCTask()).isNotSameAs(originalTask);
            assertThat(originalTask.isCancelled()).isTrue();
            assertThat(brokerService.getInactiveTopicGCTask().isDone()).isFalse();
        });
    }

    @Test(dataProvider = "nonPositiveInactiveTopicFrequencies")
    public void testFailedReplicationReschedulePreservesExistingTask(int frequency) throws Exception {
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerReplicationInactiveThresholdSeconds(1);
        super.baseSetup();
        BrokerService brokerService = pulsar.getBrokerService();
        ScheduledFuture<?> originalTask = brokerService.getInactiveReplicationTask();
        writeDynamicConfigurationAndAwaitFailure("brokerDeleteInactiveTopicsFrequencySeconds", frequency);
        // The frequency listener fails on GC first. Updating the threshold separately reaches replication scheduling.
        writeDynamicConfigurationAndAwaitFailure("brokerReplicationInactiveThresholdSeconds", 2);
        assertThatObject(brokerService.getInactiveReplicationTask()).isSameAs(originalTask);
        assertThat(originalTask.isDone()).as("The original replication task must remain active").isFalse();

        admin.brokers().updateDynamicConfiguration("brokerDeleteInactiveTopicsFrequencySeconds", "1");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThatObject(brokerService.getInactiveReplicationTask()).isNotSameAs(originalTask);
            assertThat(originalTask.isCancelled()).isTrue();
            assertThat(brokerService.isInactiveReplicationTaskScheduled()).isTrue();
        });

        // Disabling replication checks must still cancel the replacement task.
        ScheduledFuture<?> replacementTask = brokerService.getInactiveReplicationTask();
        admin.brokers().updateDynamicConfiguration("brokerReplicationInactiveThresholdSeconds", "0");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(brokerService.isInactiveReplicationTaskScheduled()).isFalse();
            assertThat(replacementTask.isCancelled()).isTrue();
        });
    }

    private void writeDynamicConfigurationAndAwaitFailure(String key, int value) throws Exception {
        try (TestLogAppender logs = TestLogAppender.create(BrokerService.class)) {
            // Bypass Admin API validation to exercise invalid values received from the configuration store.
            pulsar.getPulsarResources().getDynamicConfigResources().setDynamicConfigurationWithCreate(optMap -> {
                Map<String, String> map = new HashMap<>(optMap.orElseGet(HashMap::new));
                map.put(key, Integer.toString(value));
                return map;
            });
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(logs.getEvents()).anySatisfy(event -> {
                        assertThat(event.getMessage().getFormattedMessage()).contains("Failed to update config");
                        assertThat(event.getThrown()).isInstanceOf(IllegalArgumentException.class);
                    }));
        }
    }

    @Test
    public void testDynamicConfigurationBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds() throws Exception {
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(30);
        super.baseSetup();
        String persistent = "persistent://prop/ns-abc/dynamic-duration";
        String nonPersistent = "non-persistent://prop/ns-abc/dynamic-duration";
        pulsarClient.newProducer().topic(persistent).create().close();
        pulsarClient.newProducer().topic(nonPersistent).create().close();
        AbstractTopic persistentTopic = (AbstractTopic) pulsar.getBrokerService()
                .getTopicReference(persistent).orElseThrow();
        AbstractTopic nonPersistentTopic = (AbstractTopic) pulsar.getBrokerService()
                .getTopicReference(nonPersistent).orElseThrow();
        assertThat(persistentTopic.getInactiveTopicPolicies().getMaxInactiveDurationSeconds()).isEqualTo(30);
        assertThat(nonPersistentTopic.getInactiveTopicPolicies().getMaxInactiveDurationSeconds()).isEqualTo(30);

        admin.brokers().updateDynamicConfiguration("brokerDeleteInactiveTopicsMaxInactiveDurationSeconds", "60");
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(conf.getBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds()).isEqualTo(60);
            assertThat(persistentTopic.getInactiveTopicPolicies().getMaxInactiveDurationSeconds()).isEqualTo(60);
            assertThat(nonPersistentTopic.getInactiveTopicPolicies().getMaxInactiveDurationSeconds()).isEqualTo(60);
        });
    }

    @Test
    public void testDynamicConfigurationBrokerDeleteInactiveTopicsMode() throws Exception {
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        super.baseSetup();
        String persistent = "persistent://prop/ns-abc/dynamic-mode";
        String nonPersistent = "non-persistent://prop/ns-abc/dynamic-mode";
        pulsarClient.newProducer().topic(persistent).create().close();
        pulsarClient.newProducer().topic(nonPersistent).create().close();
        AbstractTopic persistentTopic = (AbstractTopic) pulsar.getBrokerService()
                .getTopicReference(persistent).orElseThrow();
        AbstractTopic nonPersistentTopic = (AbstractTopic) pulsar.getBrokerService()
                .getTopicReference(nonPersistent).orElseThrow();
        InactiveTopicDeleteMode expected = InactiveTopicDeleteMode.delete_when_subscriptions_caught_up;
        assertThat(persistentTopic.getInactiveTopicPolicies().getInactiveTopicDeleteMode())
                .isEqualTo(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        assertThat(nonPersistentTopic.getInactiveTopicPolicies().getInactiveTopicDeleteMode())
                .isEqualTo(InactiveTopicDeleteMode.delete_when_no_subscriptions);

        admin.brokers().updateDynamicConfiguration("brokerDeleteInactiveTopicsMode", expected.toString());
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(conf.getBrokerDeleteInactiveTopicsMode()).isEqualTo(expected);
            assertThat(persistentTopic.getInactiveTopicPolicies().getInactiveTopicDeleteMode()).isEqualTo(expected);
            assertThat(nonPersistentTopic.getInactiveTopicPolicies().getInactiveTopicDeleteMode()).isEqualTo(expected);
        });
    }

    @Test
    public void testDynamicInactiveTopicPoliciesPreserveNamespaceOverride() throws Exception {
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(30);
        super.baseSetup();
        InactiveTopicPolicies override = new InactiveTopicPolicies(
                InactiveTopicDeleteMode.delete_when_no_subscriptions, 120, false);
        admin.namespaces().setInactiveTopicPolicies("prop/ns-abc", override);
        String topic = "persistent://prop/ns-abc/dynamic-override";
        pulsarClient.newProducer().topic(topic).create().close();
        AbstractTopic loadedTopic = (AbstractTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        Awaitility.await().untilAsserted(() -> assertThat(loadedTopic.getInactiveTopicPolicies()).isEqualTo(override));

        admin.brokers().updateDynamicConfiguration("brokerDeleteInactiveTopicsMode",
                InactiveTopicDeleteMode.delete_when_subscriptions_caught_up.toString());
        admin.brokers().updateDynamicConfiguration("brokerDeleteInactiveTopicsMaxInactiveDurationSeconds", "60");
        Awaitility.await().untilAsserted(() -> {
            assertThat(conf.getBrokerDeleteInactiveTopicsMode())
                    .isEqualTo(InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);
            assertThat(conf.getBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds()).isEqualTo(60);
            assertThat(loadedTopic.getHierarchyTopicPolicies().getInactiveTopicPolicies().getBrokerValue())
                    .isEqualTo(new InactiveTopicPolicies(
                            InactiveTopicDeleteMode.delete_when_subscriptions_caught_up, 60, true));
            assertThat(loadedTopic.getInactiveTopicPolicies()).isEqualTo(override);
        });
        admin.namespaces().removeInactiveTopicPolicies("prop/ns-abc");
        Awaitility.await().untilAsserted(() -> assertThat(loadedTopic.getInactiveTopicPolicies())
                .isEqualTo(new InactiveTopicPolicies(
                        InactiveTopicDeleteMode.delete_when_subscriptions_caught_up, 60, true)));
    }

    @Test
    public void testBrokerDeleteInactivePartitionedTopicMetadataEnabled() throws Exception {
        conf.setBrokerDeleteInactivePartitionedTopicMetadataEnabled(false);
        super.baseSetup();
        admin.brokers()
                .updateDynamicConfiguration("brokerDeleteInactivePartitionedTopicMetadataEnabled",
                        "true");
        Awaitility.await().atMost(2, TimeUnit.SECONDS).untilAsserted(()->{
            assertTrue(conf.isBrokerDeleteInactivePartitionedTopicMetadataEnabled());
        });
    }

    @Test(timeOut = 30000)
    public void testDeleteEmptyTopicWithRetentionPolicy() throws Exception {
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(1);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(1);
        super.baseSetup();
        final String namespace = "prop/ns-abc";
        final String topic = "persistent://" + namespace + "/testDeleteEmptyTopicWithRetention-" + UUID.randomUUID();
        admin.namespaces().setRetention(namespace, new RetentionPolicies(60, 1024));
        pulsarClient.newProducer().topic(topic).create().close();
        Awaitility.await().untilAsserted(() ->
            Assert.assertTrue(admin.topics().getList(namespace).contains(topic)));
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
            Assert.assertFalse(admin.topics().getList(namespace).contains(topic)));
    }

    @Test(timeOut = 30000)
    public void testRetainTopicWithDataAndRetentionPolicy() throws Exception {
        conf.setBrokerDeleteInactiveTopicsMode(InactiveTopicDeleteMode.delete_when_no_subscriptions);
        // The test runs the GC itself, with no max inactive duration: once the producer is closed, a run decides on
        // the retention at once
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(3600);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(0);
        super.baseSetup();
        final String namespace = "prop/ns-abc";
        final String topic = "persistent://" + namespace + "/testRetainTopicWithData-" + UUID.randomUUID();
        admin.namespaces().setRetention(namespace, new RetentionPolicies(60, 1024));
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        producer.send("test message".getBytes());
        producer.close();
        assertKeptByGC(List.of(topic));
        Assert.assertTrue(admin.topics().getList(namespace).contains(topic));
    }

    private PersistentTopic getPersistentTopic(String topic) {
        return (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
    }

    // Runs the GC, which starts deleting a topic it doesn't keep before it returns
    private void assertKeptByGC(List<String> topics) {
        pulsar.getBrokerService().checkGC();
        for (String topic : topics) {
            assertFalse(getPersistentTopic(topic).isClosingOrDeleting(), topic);
        }
    }

}
