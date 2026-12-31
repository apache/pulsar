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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.policies.data.PublishRate;
import org.apache.pulsar.common.policies.data.ResourceGroup;
import org.apache.zookeeper.MockZooKeeper;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TopicPublishRateThrottleTest extends BrokerTestBase{
    @BeforeMethod(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        // no-op, each test will call baseSetup
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    private Runnable createDelayedGroup(String name) throws Exception {
        var read = new CompletableFuture<Void>();
        var delayReads = new AtomicBoolean(true);
        // Each delay is one-shot. Hold all reads of the group until the topic has applied the assignment.
        String groupPath = "/admin/resourcegroups/" + name;
        for (int i = 0; i < 128; i++) {
            mockZooKeeperGlobal.delayMulti(250, (op, path) -> {
                if (delayReads.get() && op == MockZooKeeper.Op.GET && path.equals(groupPath)) {
                    read.complete(null);
                    return true;
                }
                return false;
            });
        }
        ResourceGroup config = new ResourceGroup();
        config.setPublishRateInMsgs(1);
        var created = admin.resourcegroups().createResourceGroupAsync(name, config);
        read.get(10, TimeUnit.SECONDS);
        return () -> {
            delayReads.set(false);
            created.orTimeout(10, TimeUnit.SECONDS).join();
        };
    }

    @Test
    public void testDelayedResourceGroupOnTopicLoad() throws Exception {
        super.baseSetup();
        var service = pulsar.getResourceGroupServiceManager();
        var release = createDelayedGroup("delayed");
        admin.namespaces().setNamespaceResourceGroup("prop/ns-abc", "delayed");
        try (var p = pulsarClient.newProducer().topic("persistent://" + newTopicName()).create();
             var np = pulsarClient.newProducer().topic("non-persistent://" + newTopicName()).create()) {
            var broker = pulsar.getBrokerService();
            var persistent = (AbstractTopic) broker.getTopicReference(p.getTopic()).orElseThrow();
            var nonPersistent = (AbstractTopic) broker.getTopicReference(np.getTopic()).orElseThrow();
            assertThat(service.resourceGroupGet("delayed")).isNull();
            release.run();
            Awaitility.await().until(() -> service.resourceGroupGet("delayed") != null);
            var limiter = service.resourceGroupGet("delayed").getResourceGroupPublishLimiter();
            Awaitility.await().untilAsserted(() -> {
                assertThat(persistent.resourceGroupPublishLimiter).isSameAs(limiter);
                assertThat(nonPersistent.resourceGroupPublishLimiter).isSameAs(limiter);
            });
        }
    }

    @Test
    public void testDelayedResourceGroupOnMove() throws Exception {
        super.baseSetup();
        var service = pulsar.getResourceGroupServiceManager();
        admin.resourcegroups().createResourceGroup("first", new ResourceGroup());
        Awaitility.await().until(() -> service.resourceGroupGet("first") != null);
        admin.namespaces().setNamespaceResourceGroup("prop/ns-abc", "first");
        try (var producer = pulsarClient.newProducer().topic("persistent://" + newTopicName()).create()) {
            var topic = (AbstractTopic) pulsar.getBrokerService().getTopicReference(producer.getTopic()).orElseThrow();
            assertThat(topic.resourceGroupPublishLimiter)
                    .isSameAs(service.resourceGroupGet("first").getResourceGroupPublishLimiter());
            var release = createDelayedGroup("second");
            changeResourceGroup(topic, "second");
            assertThat(service.resourceGroupGet("second")).isNull();
            release.run();
            Awaitility.await().until(() -> service.resourceGroupGet("second") != null);
            var limiter = service.resourceGroupGet("second").getResourceGroupPublishLimiter();
            Awaitility.await().untilAsserted(() -> assertThat(topic.resourceGroupPublishLimiter).isSameAs(limiter));
        }
    }

    @Test
    public void testDelayedResourceGroupAfterRemovalOrClose() throws Exception {
        super.baseSetup();
        var release = createDelayedGroup("delayed");
        admin.namespaces().setNamespaceResourceGroup("prop/ns-abc", "delayed");
        AbstractTopic closed;
        try (var producer = pulsarClient.newProducer().topic("persistent://" + newTopicName()).create()) {
            closed = (AbstractTopic) pulsar.getBrokerService().getTopicReference(producer.getTopic()).orElseThrow();
        }
        closed.close(false).get(10, TimeUnit.SECONDS);
        try (var producer = pulsarClient.newProducer().topic("non-persistent://" + newTopicName()).create()) {
            var topic = (AbstractTopic) pulsar.getBrokerService().getTopicReference(producer.getTopic()).orElseThrow();
            changeResourceGroup(topic, null);
            release.run();
            Awaitility.await().until(() -> pulsar.getResourceGroupServiceManager().resourceGroupGet("delayed") != null);
            closed.getPoliciesNotifyThread().submit(() -> { }).get(10, TimeUnit.SECONDS);
            topic.getPoliciesNotifyThread().submit(() -> { }).get(10, TimeUnit.SECONDS);
            assertThat(closed.resourceGroupPublishLimiter).isNull();
            assertThat(topic.resourceGroupPublishLimiter).isNull();
        }
    }

    private void changeResourceGroup(AbstractTopic topic, String name) throws Exception {
        // Change the TTL in the same notification to observe when the topic has processed the assignment.
        pulsar.getPulsarResources().getNamespaceResources().setPolicies(NamespaceName.get("prop/ns-abc"), p -> {
            p.resource_group_name = name;
            p.message_ttl_in_seconds = 123;
            return p;
        });
        Awaitility.await().untilAsserted(() ->
                assertThat(topic.getHierarchyTopicPolicies().getMessageTTLInSeconds().get()).isEqualTo(123));
        topic.getPoliciesNotifyThread().submit(() -> { }).get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testProducerBlockedByPrecisTopicPublishRateLimiting() throws Exception {
        PublishRate publishRate = new PublishRate(1, 10);
        conf.setMaxPendingPublishRequestsPerConnection(0);
        super.baseSetup();
        admin.namespaces().setPublishRate("prop/ns-abc", publishRate);
        final String topic = "persistent://prop/ns-abc/testPrecisTopicPublishRateLimiting";
        org.apache.pulsar.client.api.Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .producerName("producer-name")
                .create();

        Topic topicRef = pulsar.getBrokerService().getTopicReference(topic).get();
        Assert.assertNotNull(topicRef);
        MessageId messageId = null;
        try {
            // first will be success, and will set auto read to false
            messageId = producer.sendAsync(new byte[10]).get(500, TimeUnit.MILLISECONDS);
            Assert.assertNotNull(messageId);
            // second will be blocked
            producer.sendAsync(new byte[10]).get(500, TimeUnit.MILLISECONDS);
            Assert.fail("should failed, because producer blocked by topic publish rate limiting");
        } catch (TimeoutException e) {
            // No-op
        }
        removePublishRateAndCloseClient();
    }

    @Test
    public void testResumeEvenProducerClosed() throws Exception {
        PublishRate publishRate = new PublishRate(1, 10);
        conf.setMaxPendingPublishRequestsPerConnection(0);
        super.baseSetup();
        admin.namespaces().setPublishRate("prop/ns-abc", publishRate);
        final String topic = BrokerTestUtil.newUniqueName("persistent://prop/ns-abc/tp");
        org.apache.pulsar.client.api.Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic).create();

        Topic topicRef = pulsar.getBrokerService().getTopicReference(topic).get();
        Assert.assertNotNull(topicRef);
        TransportCnx cnx = topicRef.getProducers().values().iterator().next().getCnx();
        MessageId messageId = null;
        // first will be success, and the second will fail, will set auto read to false.
        messageId = producer.sendAsync(new byte[10]).get(500, TimeUnit.MILLISECONDS);
        Assert.assertNotNull(messageId);
        // second will be blocked
        producer.sendAsync(new byte[10]);

        // Verify: even through the producer was closed before the unblock, the state should be unblocked at the next
        // period of rate limiter.
        producer.close();
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(getThrottledCount(cnx), 0));
        org.apache.pulsar.client.api.Producer<byte[]> producer2 = pulsarClient.newProducer()
                .topic(topic).create();
        producer2.sendAsync(new byte[2]).get(500, TimeUnit.MILLISECONDS);

        removePublishRateAndCloseClient();
    }

    @Test
    public void testSystemTopicPublishNonBlock() throws Exception {
        super.baseSetup();
        PublishRate publishRate = new PublishRate(1, 10);
        admin.namespaces().setPublishRate("prop/ns-abc", publishRate);
        final String topic = BrokerTestUtil.newUniqueName("persistent://prop/ns-abc/tp");
        PulsarAdmin admin1 = PulsarAdmin.builder().serviceHttpUrl(brokerUrl != null
            ? brokerUrl.toString() : brokerUrlTls.toString()).readTimeout(5, TimeUnit.SECONDS).build();
        admin1.topics().createNonPartitionedTopic(topic);
        admin1.topicPolicies().setDeduplicationStatus(topic, true);
        admin1.topicPolicies().setDeduplicationStatus(topic, false);
        // cleanup.
        admin.namespaces().removePublishRate("prop/ns-abc");
        admin1.close();
    }

    @Test
    public void testPrecisTopicPublishRateLimitingProduceRefresh() throws Exception {
        PublishRate publishRate = new PublishRate(1, 10);
        conf.setMaxPendingPublishRequestsPerConnection(0);
        super.baseSetup();
        admin.namespaces().setPublishRate("prop/ns-abc", publishRate);
        final String topic = "persistent://prop/ns-abc/testPrecisTopicPublishRateLimiting";
        org.apache.pulsar.client.api.Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .producerName("producer-name")
                .create();

        Topic topicRef = pulsar.getBrokerService().getTopicReference(topic).get();
        Assert.assertNotNull(topicRef);
        MessageId messageId = null;
        CompletableFuture<MessageId> blockedSend = null;
        try {
            // first will be success, and will set auto read to false
            messageId = producer.sendAsync(new byte[10]).get(500, TimeUnit.MILLISECONDS);
            Assert.assertNotNull(messageId);
            // second will be blocked
            blockedSend = producer.sendAsync(new byte[10]);
            blockedSend.get(500, TimeUnit.MILLISECONDS);
            Assert.fail("should failed, because producer blocked by topic publish rate limiting");
        } catch (TimeoutException e) {
            // No-op
        }
        // The blocked message is published once the rate limiter has tokens again
        Assert.assertNotNull(blockedSend.get(10, TimeUnit.SECONDS));
        removePublishRateAndCloseClient();
    }

    @Test
    public void testBrokerLevelPublishRateDynamicUpdate() throws Exception{
        conf.setMaxPendingPublishRequestsPerConnection(0);
        super.baseSetup();
        final String topic = "persistent://prop/ns-abc/testMultiLevelPublishRate";
        org.apache.pulsar.client.api.Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .producerName("producer-name")
            .create();

        final int rateInMsg = 10;
        final long rateInByte = 20;

        // maxPublishRatePerTopicInMessages
        admin.brokers().updateDynamicConfiguration("maxPublishRatePerTopicInMessages", "" + rateInMsg);
        Awaitility.await()
            .untilAsserted(() ->
                Assert.assertEquals(admin.brokers()
                                .getAllDynamicConfigurations().get("maxPublishRatePerTopicInMessages"),
                    "" + rateInMsg));
        Topic topicRef = pulsar.getBrokerService().getTopicReference(topic).get();
        Assert.assertNotNull(topicRef);
        PublishRateLimiterImpl limiter = ((PublishRateLimiterImpl) ((AbstractTopic) topicRef).topicPublishRateLimiter);
        Awaitility.await()
                .untilAsserted(() -> Assert.assertEquals(limiter.getTokenBucketOnMessage().getRate(), rateInMsg));
        Assert.assertNull(limiter.getTokenBucketOnByte());

        // maxPublishRatePerTopicInBytes
        admin.brokers().updateDynamicConfiguration("maxPublishRatePerTopicInBytes", "" + rateInByte);
        Awaitility.await()
            .untilAsserted(() ->
                Assert.assertEquals(admin.brokers().getAllDynamicConfigurations().get("maxPublishRatePerTopicInBytes"),
                    "" + rateInByte));
        Awaitility.await()
                .untilAsserted(() -> Assert.assertEquals(limiter.getTokenBucketOnByte().getRate(), rateInByte));
        Assert.assertEquals(limiter.getTokenBucketOnMessage().getRate(), rateInMsg);

        producer.close();
    }

    // The throttle tracker belongs to the connection's I/O thread: read it there
    private static int getThrottledCount(TransportCnx cnx) throws Exception {
        CompletableFuture<Integer> throttledCount = new CompletableFuture<>();
        cnx.execute(() -> throttledCount.complete(cnx.getThrottleTracker().throttledCount()));
        return throttledCount.get(5, TimeUnit.SECONDS);
    }

    // A throttled connection reads the producers' close requests only once the pending messages' publish rate debt
    // is paid, a few seconds per message: remove the publish rate first
    private void removePublishRateAndCloseClient() throws Exception {
        admin.namespaces().removePublishRate("prop/ns-abc");
        // Close the PulsarClient gracefully to avoid ByteBuf leak
        pulsarClient.close();
    }
}
