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
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.service.persistent.PersistentReplicator;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.common.policies.data.DispatchRate;
import org.apache.pulsar.common.policies.data.InactiveTopicDeleteMode;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class ShadowTopicInactiveDeleteTest extends BrokerTestBase {

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        conf.setEnableShadowTopics(true);
        conf.setBrokerDeleteInactiveTopicsEnabled(true);
        // Tests drive GC explicitly after the source and its shadow have been configured.
        conf.setBrokerDeleteInactiveTopicsFrequencySeconds(600);
        conf.setBrokerDeleteInactiveTopicsMaxInactiveDurationSeconds(1);
        super.baseSetup();
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    private PersistentTopic createSourceAndShadow(String source, String shadow) throws Exception {
        admin.topics().createNonPartitionedTopic(source);
        admin.topics().createShadowTopic(shadow, source);
        admin.topics().setShadowTopics(source, List.of(shadow));
        PersistentTopic sourceTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(source).get().orElseThrow();
        Awaitility.await().untilAsserted(() ->
                assertThat(sourceTopic.getShadowReplicators()).containsKey(shadow));
        return sourceTopic;
    }

    private void setInactivePolicy(PersistentTopic topic, String topicName, InactiveTopicDeleteMode mode)
            throws Exception {
        admin.topicPolicies().setInactiveTopicPolicies(topicName, new InactiveTopicPolicies(mode, 1, true));
        Awaitility.await().untilAsserted(() -> assertThat(topic.getInactiveTopicPolicies()
                .getInactiveTopicDeleteMode()).isEqualTo(mode));
    }

    @Test(timeOut = 60000)
    public void testReloadedSourceProtectedWhenShadowTopicsDisabled() throws Exception {
        String source = BrokerTestUtil.newUniqueName("persistent://prop/ns-abc/source");
        String shadow = source + "-shadow";
        createSourceAndShadow(source, shadow);
        admin.topics().unload(source);
        conf.setEnableShadowTopics(false);
        try {
            PersistentTopic reloaded = (PersistentTopic) pulsar.getBrokerService()
                    .getTopicIfExists(source).get().orElseThrow();
            assertThat(reloaded.getShadowReplicators()).isEmpty();
            assertThat(reloaded.isActive(InactiveTopicDeleteMode.delete_when_no_subscriptions)).isTrue();
            assertThat(reloaded.isActive(InactiveTopicDeleteMode.delete_when_subscriptions_caught_up)).isTrue();
            admin.topics().removeShadowTopics(source);
            Awaitility.await().untilAsserted(() ->
                    assertThat(reloaded.isActive(InactiveTopicDeleteMode.delete_when_no_subscriptions)).isFalse());
        } finally {
            conf.setEnableShadowTopics(true);
        }
    }

    @Test(timeOut = 60000)
    public void testCloseInactiveSourceAfterShadowCatchesUp() throws Exception {
        String source = BrokerTestUtil.newUniqueName("persistent://prop/ns-abc/source");
        PersistentTopic sourceTopic = createSourceAndShadow(source, source + "-shadow");
        conf.setBrokerCloseInactiveTopicsEnabled(true);
        try {
            sourceTopic.getInactiveTopicPolicies().setMaxInactiveDurationSeconds(0);
            sourceTopic.checkGC();
            Awaitility.await().untilAsserted(() ->
                    assertThat(pulsar.getBrokerService().getTopicReference(source)).isEmpty());
            assertThat(admin.topics().getList("prop/ns-abc")).contains(source);
        } finally {
            conf.setBrokerCloseInactiveTopicsEnabled(false);
        }
    }

    @Test(timeOut = 60000)
    public void testDeleteWhenNoSubscriptionsKeepsSourceWithShadowTopics() throws Exception {
        String source = BrokerTestUtil.newUniqueName("persistent://prop/ns-abc/source");
        String shadow = source + "-shadow";
        PersistentTopic sourceTopic = createSourceAndShadow(source, shadow);
        setInactivePolicy(sourceTopic, source, InactiveTopicDeleteMode.delete_when_no_subscriptions);

        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(source).create()) {
            for (int i = 0; i < 10; i++) {
                producer.send("m" + i);
            }
        }

        runGC();
        Thread.sleep(200);
        assertThat(pulsar.getBrokerService().getTopicReference(source))
                .as("source topic must not be deleted while shadow topics are configured").isPresent();

        // Reload the shadow topic so it reads the source ledgers again, then consume the preserved messages.
        admin.topics().unload(shadow);
        try (Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(shadow)
                .subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe()) {
            for (int i = 0; i < 10; i++) {
                Message<String> message = consumer.receive(5, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                assertThat(message.getValue()).isEqualTo("m" + i);
            }
        }
    }

    @Test(timeOut = 60000)
    public void testDeleteWhenSubscriptionsCaughtUpKeepsSourceWithShadowReplicatorBacklog() throws Exception {
        String source = BrokerTestUtil.newUniqueName("persistent://prop/ns-abc/source");
        String shadow = source + "-shadow";
        PersistentTopic sourceTopic = createSourceAndShadow(source, shadow);
        String subscription = "source-sub";
        admin.topics().createSubscription(source, subscription, MessageId.earliest);
        setInactivePolicy(sourceTopic, source, InactiveTopicDeleteMode.delete_when_subscriptions_caught_up);

        // Keep the shadow replicator behind after the subscription catches up.
        admin.topicPolicies().setReplicatorDispatchRate(source, DispatchRate.builder()
                .dispatchThrottlingRateInMsg(1).ratePeriodInSecond(3600).build());
        PersistentReplicator shadowReplicator =
                (PersistentReplicator) sourceTopic.getShadowReplicators().get(shadow);
        Awaitility.await().untilAsserted(() -> {
            assertThat(shadowReplicator.getRateLimiter()).isPresent();
            assertThat(shadowReplicator.getRateLimiter().orElseThrow().getDispatchRateOnMsg()).isEqualTo(1);
        });

        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(source).create()) {
            for (int i = 0; i < 10; i++) {
                producer.send("m" + i);
            }
        }
        Awaitility.await().untilAsserted(() ->
                assertThat(shadowReplicator.getNumberOfEntriesInBacklog()).isPositive());
        admin.topics().skipAllMessages(source, subscription);
        Awaitility.await().untilAsserted(() -> assertThat(
                sourceTopic.getSubscription(subscription).hasBacklog(false)).isFalse());

        runGC();
        Thread.sleep(200);
        assertThat(pulsar.getBrokerService().getTopicReference(source))
                .as("source topic must not be deleted while the shadow replicator has a backlog").isPresent();

        admin.topics().deleteSubscription(source, subscription);
        conf.setBrokerCloseInactiveTopicsEnabled(true);
        try {
            assertThat(shadowReplicator.hasBacklog()).isTrue();
            assertThat(sourceTopic.isActive(InactiveTopicDeleteMode.delete_when_no_subscriptions)).isTrue();
        } finally {
            conf.setBrokerCloseInactiveTopicsEnabled(false);
        }
    }

    @Test(timeOut = 60000)
    public void testGcDeletesSourceAfterShadowTopicsAreRemoved() throws Exception {
        String source = BrokerTestUtil.newUniqueName("persistent://prop/ns-abc/source");
        String shadow = source + "-shadow";
        PersistentTopic sourceTopic = createSourceAndShadow(source, shadow);
        setInactivePolicy(sourceTopic, source, InactiveTopicDeleteMode.delete_when_no_subscriptions);

        admin.topics().removeShadowTopics(source);
        Awaitility.await().untilAsserted(() -> assertThat(sourceTopic.getShadowReplicators()).isEmpty());

        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(source).create()) {
            producer.send("m");
        }
        runGC();
        Awaitility.await().untilAsserted(() -> assertThat(
                pulsar.getBrokerService().getTopicReference(source)).isEmpty());
    }
}
