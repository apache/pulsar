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
package org.apache.pulsar.client.api;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.pulsar.common.naming.TopicName.PARTITIONED_TOPIC_SUFFIX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeType;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.Timeout;
import java.io.ByteArrayInputStream;
import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import lombok.Cleanup;
import lombok.CustomLog;
import lombok.Data;
import lombok.EqualsAndHashCode;
import org.apache.avro.Schema.Parser;
import org.apache.bookkeeper.common.concurrent.FutureUtils;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.impl.cache.RangeEntryCacheManagerImpl;
import org.apache.commons.lang3.RandomUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.PulsarVersion;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.schema.GenericRecord;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.ClientBuilderImpl;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ConsumerBase;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.impl.MultiTopicsConsumerImpl;
import org.apache.pulsar.client.impl.PartitionedProducerImpl;
import org.apache.pulsar.client.impl.ProducerBase;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.TopicMessageImpl;
import org.apache.pulsar.client.impl.TypedMessageBuilderImpl;
import org.apache.pulsar.client.impl.crypto.MessageCryptoBc;
import org.apache.pulsar.client.impl.metrics.InstrumentProvider;
import org.apache.pulsar.client.impl.schema.writer.AvroWriter;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.EncryptionContext;
import org.apache.pulsar.common.api.EncryptionContext.EncryptionKey;
import org.apache.pulsar.common.api.proto.CommandError;
import org.apache.pulsar.common.api.proto.CommandProducerSuccess;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.compression.CompressionCodec;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats.CursorStats;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.PublisherStats;
import org.apache.pulsar.common.policies.data.TenantInfo;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.schema.SchemaType;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.tests.ThreadDumpUtil;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-api")
@CustomLog
public class SimpleProducerConsumerTest extends ProducerConsumerBase {
    private static final int TIMEOUT_MULTIPLIER =
            Integer.getInteger("SimpleProducerConsumerTest.receive.timeout.multiplier", 1);
    private static final int RECEIVE_TIMEOUT_SECONDS = 5 * TIMEOUT_MULTIPLIER;
    private static final int RECEIVE_TIMEOUT_SHORT_MILLIS = 200 * TIMEOUT_MULTIPLIER;
    private static final int RECEIVE_TIMEOUT_MEDIUM_MILLIS = 1000 * TIMEOUT_MULTIPLIER;

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
    }

    @Override
    protected ServiceConfiguration getDefaultConf() {
        ServiceConfiguration defaultConf = super.getDefaultConf();
        configureDefaults(defaultConf);
        return defaultConf;
    }

    private void configureDefaults(ServiceConfiguration defaultConf) {
        // Set the default managed ledger cache eviction time threshold to 60 seconds
        defaultConf.setManagedLedgerCacheEvictionTimeThresholdMillis(60000L);
    }

    @AfterMethod(alwaysRun = true)
    public void cleanupAfterMethod() throws Exception {
        try {
            pulsarTestContext.getMockBookKeeper().setReadHandleInterceptor(null);
            pulsar.getConfiguration().setForceDeleteTenantAllowed(true);
            pulsar.getConfiguration().setForceDeleteNamespaceAllowed(true);
            // A producer or a consumer that the test method left open would reconnect to the recreated namespaces and
            // create its topic again: close them with the client
            pulsarClient.shutdown();
            pulsarClient = newPulsarClient(lookupUrl.toString(), 0);

            if (!recreateBaseNamespacesIfNothingElseChanged()) {
                for (String tenant : admin.tenants().getTenants()) {
                    for (String namespace : admin.namespaces().getNamespaces(tenant)) {
                        deleteNamespaceWithRetry(namespace, true);
                    }
                    admin.tenants().deleteTenant(tenant, true);
                }

                for (String cluster : admin.clusters().getClusters()) {
                    admin.clusters().deleteCluster(cluster);
                }
                super.producerBaseSetup();
            }

            pulsar.getConfiguration().setForceDeleteTenantAllowed(false);
            pulsar.getConfiguration().setForceDeleteNamespaceAllowed(false);
            configureDefaults(pulsar.getConfiguration());
        } catch (Exception | AssertionError e) {
            log.warn().exception(e).log("Failed to clean up state. Restarting broker");
            log.warn().attr("dump", ThreadDumpUtil.buildThreadDiagnosticString()).log("Thread dump:\n");
            cleanup();
            setup();
        }
    }

    /**
     * Deletes and recreates the two namespaces of {@link #producerBaseSetup()}, which drops the topics the test method
     * created in them, if the test method left the cluster and the tenants as producerBaseSetup() created them: the
     * test methods of this class only create topics. Every metadata update waits for the next batch of the metadata
     * store, so deleting and recreating the cluster and the tenants as well would take longer than the namespaces.
     *
     * @return false, without changing anything, if the test method changed the cluster or the tenants
     */
    private boolean recreateBaseNamespacesIfNothingElseChanged() throws Exception {
        // As producerBaseSetup() creates them
        ClusterData clusterData = ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build();
        TenantInfo tenantInfo = new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Sets.newHashSet("test"));
        Map<String, String> namespaceOfTenant = Map.of("my-property", "my-property/my-ns", "public", "public/default");

        List<CompletableFuture<Boolean>> checks = new ArrayList<>();
        checks.add(admin.clusters().getClustersAsync().thenApply(List.of("test")::equals));
        checks.add(admin.clusters().getClusterAsync("test").thenApply(clusterData::equals));
        checks.add(admin.clusters().getFailureDomainsAsync("test").thenApply(Map::isEmpty));
        checks.add(admin.clusters().getNamespaceIsolationPoliciesAsync("test").thenApply(Map::isEmpty)
                // the cluster has no isolation policies
                .exceptionally(e -> FutureUtil.unwrapCompletionException(e)
                        instanceof PulsarAdminException.NotFoundException));
        checks.add(admin.tenants().getTenantsAsync()
                .thenApply(tenants -> new HashSet<>(tenants).equals(namespaceOfTenant.keySet())));
        namespaceOfTenant.forEach((tenant, namespace) -> {
            checks.add(admin.tenants().getTenantInfoAsync(tenant).thenApply(tenantInfo::equals));
            checks.add(admin.namespaces().getNamespacesAsync(tenant).thenApply(List.of(namespace)::equals));
        });
        boolean nothingElseChanged = true;
        for (CompletableFuture<Boolean> check : checks) {
            // a check fails when, for example, the test method deleted a tenant
            nothingElseChanged &= check.exceptionally(e -> false).get();
        }
        if (!nothingElseChanged) {
            return false;
        }
        // The recreations block, so they don't run on the common pool, which can have a single worker and which the
        // broker also uses
        @Cleanup("shutdownNow")
        ExecutorService namespaceRecreationExecutor = Executors.newCachedThreadPool();
        FutureUtil.waitForAll(namespaceOfTenant.values().stream()
                .map(namespace -> CompletableFuture.runAsync(() -> {
                    try {
                        deleteNamespaceWithRetry(namespace, true);
                        admin.namespaces().createNamespace(namespace, Set.of("test"));
                    } catch (Exception e) {
                        throw new CompletionException(e);
                    }
                }, namespaceRecreationExecutor))
                .toList())
                .get();
        return true;
    }

    @DataProvider
    public static Object[][] variationsForExpectedPos() {
        return new Object[][] {
                // batching / start-inclusive / num-of-messages
                {true, true, 10 },
                {true, false, 10 },
                {false, true, 10 },
                {false, false, 10 },

                {true, true, 100 },
                {true, false, 100 },
                {false, true, 100 },
                {false, false, 100 },
        };
    }

    @DataProvider(name = "ackReceiptEnabled")
    public Object[][] ackReceiptEnabled() {
        return new Object[][] { { true }, { false } };
    }

    @DataProvider(name = "ackReceiptEnabledAndSubscriptionTypes")
    public Object[][] ackReceiptEnabledAndSubscriptionTypes() {
        return new Object[][] {
                {true, SubscriptionType.Shared},
                {true, SubscriptionType.Key_Shared},
                {false, SubscriptionType.Shared},
                {false, SubscriptionType.Key_Shared},
        };
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 100000)
    public void testPublishTimestampBatchDisabled() throws Exception {

        log.info().attr("method", methodName).log("Starting test");

        AtomicLong ticker = new AtomicLong(0);

        Clock clock = new Clock() {
            @Override
            public ZoneId getZone() {
                return ZoneId.systemDefault();
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                return Instant.ofEpochMilli(millis());
            }

            @Override
            public long millis() {
                return ticker.incrementAndGet();
            }
        };

        @Cleanup
        PulsarClient newPulsarClient = PulsarClient.builder()
            .serviceUrl(lookupUrl.toString())
            .clock(clock)
            .build();

        final String topic = "persistent://my-property/my-ns/test-publish-timestamp";

        @Cleanup
        Consumer<byte[]> consumer = newPulsarClient.newConsumer()
            .topic(topic)
            .subscriptionName("my-sub")
            .subscribe();

        @Cleanup
        Producer<byte[]> producer = newPulsarClient.newProducer()
                .topic(topic)
                .enableBatching(false)
                .create();

        final int numMessages = 5;
        for (int i = 0; i < numMessages; i++) {
            producer.newMessage()
                .value(("value-" + i).getBytes(UTF_8))
                .eventTime((i + 1) * 100L)
                .sendAsync();
        }
        producer.flush();

        for (int i = 0; i < numMessages; i++) {
            Message<byte[]> msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info().attr("message", new String(msg.getValue(), UTF_8)).log("Received message ' '");
            assertEquals(1L + i, msg.getPublishTime());
            assertEquals(100L * (i + 1), msg.getEventTime());
        }
    }

    @Test(timeOut = 30000)
    public void testSlashSubscriptionName() throws Exception {
        // Enable strictlyVerifySubscriptionName.
        admin.brokers().updateDynamicConfiguration("strictlyVerifySubscriptionName", "true");
        Awaitility.await().untilAsserted(() -> {
            assertTrue(pulsar.getConfiguration().isStrictlyVerifySubscriptionName());
        });

        final String topic = BrokerTestUtil.newUniqueName("my-property/my-ns/tp");
        admin.topics().createNonPartitionedTopic(topic);
        try {
            admin.topics().createSubscription(topic, "a/b", MessageId.earliest);
            fail("The creation for the subscription that contains '/' should fail");
        } catch (PulsarAdminException ex) {
            assertTrue(ex.getMessage().contains("Please let the subscription only contains"));
            // Expected.
        }
        try {
            pulsarClient.newConsumer().topic(topic).subscriptionName("b/c").subscribe();
            fail("The creation for the subscription that contains '/' should fail");
        } catch (PulsarClientException ex) {
            assertTrue(ex.getMessage().contains("Please let the subscription only contains"));
            // Expected.
        }
        assertEquals(admin.topics().getStats(topic).getSubscriptions().size(), 0);

        // cleanup.
        admin.topics().delete(topic);
        admin.brokers().updateDynamicConfiguration("strictlyVerifySubscriptionName", "false");
        Awaitility.await().untilAsserted(() -> {
            assertFalse(pulsar.getConfiguration().isStrictlyVerifySubscriptionName());
        });
    }

    @Test(timeOut = 5000)
    public void pulsarClientClockCheckTest() {
        assertThatThrownBy(
                () -> PulsarClient.builder()
                    .serviceUrl(lookupUrl.toString())
                    .clock(null)
                    .build()
        ).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("clock must not be null");
    }

    @Test(timeOut = 100000)
    public void testPublishTimestampBatchEnabled() throws Exception {

        log.info().attr("method", methodName).log("Starting test");

        AtomicLong ticker = new AtomicLong(0);

        Clock clock = new Clock() {
            @Override
            public ZoneId getZone() {
                return ZoneId.systemDefault();
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                return Instant.ofEpochMilli(millis());
            }

            @Override
            public long millis() {
                return ticker.incrementAndGet();
            }
        };

        @Cleanup
        PulsarClient newPulsarClient = PulsarClient.builder()
            .serviceUrl(lookupUrl.toString())
            .clock(clock)
            .build();

        final String topic = "persistent://my-property/my-ns/test-publish-timestamp";

        @Cleanup
        Consumer<byte[]> consumer = newPulsarClient.newConsumer()
            .topic(topic)
            .subscriptionName("my-sub")
            .subscribe();

        final int numMessages = 5;

        @Cleanup
        Producer<byte[]> producer = newPulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxMessages(10 * numMessages)
                .create();

        for (int i = 0; i < numMessages; i++) {
            producer.newMessage()
                .value(("value-" + i).getBytes(UTF_8))
                .eventTime((i + 1) * 100L)
                .sendAsync();
        }
        producer.flush();

        for (int i = 0; i < numMessages; i++) {
            Message<byte[]> msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info().attr("message", new String(msg.getValue(), UTF_8)).log("Received message ' '");
            assertEquals(1L, msg.getPublishTime());
            assertEquals(100L * (i + 1), msg.getEventTime());
        }
    }

    @DataProvider(name = "batchAndAckReceipt")
    public Object[][] codecProviderWithAckReceipt() {
        return new Object[][] { { 0, true}, { 1000, false }, { 0, true }, { 1000, false }};
    }

    @DataProvider(name = "batch")
    public Object[][] codecProvider() {
        return new Object[][] { { 0 }, { 1000 } };
    }

    @Test(timeOut = 100000, dataProvider = "batch")
    public void testSyncProducerAndConsumer(int batchMessageDelayMs) throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("my-subscriber-name").subscribe();

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic1");

        if (batchMessageDelayMs != 0) {
            producerBuilder.enableBatching(true);
            producerBuilder.batchingMaxPublishDelay(batchMessageDelayMs, TimeUnit.MILLISECONDS);
            producerBuilder.batchingMaxMessages(5);
        }

        Producer<byte[]> producer = producerBuilder.create();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        Message<byte[]> msg = null;
        Set<String> messageSet = new HashSet<>();
        for (int i = 0; i < 10; i++) {
            msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            String receivedMessage = new String(msg.getData());
            log.debug().attr("message", receivedMessage).log("Received message");
            String expectedMessage = "my-message-" + i;
            testMessageOrderAndDuplicates(messageSet, receivedMessage, expectedMessage);
        }
        // Acknowledge the consumption of all messages at once
        consumer.acknowledgeCumulative(msg);
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000, dataProvider = "batchAndAckReceipt")
    public void testAsyncProducerAndAsyncAck(int batchMessageDelayMs, boolean ackReceiptEnabled) throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/my-topic2")
                .isAckReceiptEnabled(ackReceiptEnabled)
                .subscriptionName("my-subscriber-name").subscribe();

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic2");

        if (batchMessageDelayMs != 0) {
            producerBuilder.enableBatching(true);
            producerBuilder.batchingMaxPublishDelay(batchMessageDelayMs, TimeUnit.MILLISECONDS);
            producerBuilder.batchingMaxMessages(5);
        }
        Producer<byte[]> producer = producerBuilder.create();
        List<Future<MessageId>> futures = new ArrayList<>();

        // Asynchronously produce messages
        for (int i = 0; i < 10; i++) {
            final String message = "my-message-" + i;
            Future<MessageId> future = producer.sendAsync(message.getBytes());
            futures.add(future);
        }

        log.info("Waiting for async publish to complete");
        for (Future<MessageId> future : futures) {
            future.get();
        }

        Message<byte[]> msg = null;
        Set<String> messageSet = new HashSet<>();
        for (int i = 0; i < 10; i++) {
            msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            String receivedMessage = new String(msg.getData());
            log.info().attr("message", receivedMessage).log("Received message");
            String expectedMessage = "my-message-" + i;
            testMessageOrderAndDuplicates(messageSet, receivedMessage, expectedMessage);
        }

        // Asynchronously acknowledge upto and including the last message
        Future<Void> ackFuture = consumer.acknowledgeCumulativeAsync(msg);
        log.info("Waiting for async ack to complete");
        ackFuture.get();
        consumer.close();
        producer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(dataProvider = "batch", timeOut = 100000)
    public void testMessageListener(int batchMessageDelayMs) throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        int numMessages = 100;
        final CountDownLatch latch = new CountDownLatch(numMessages);

        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/my-topic3")
                .subscriptionName("my-subscriber-name").messageListener((c1, msg) -> {
                    Assert.assertNotNull(msg, "Message cannot be null");
                    String receivedMessage = new String(msg.getData());
                    log.debug().attr("message", receivedMessage).log("Received message in the listener");
                    c1.acknowledgeAsync(msg);
                    latch.countDown();
                }).subscribe();

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic3");

        if (batchMessageDelayMs != 0) {
            producerBuilder.enableBatching(true);
            producerBuilder.batchingMaxPublishDelay(batchMessageDelayMs, TimeUnit.MILLISECONDS);
            producerBuilder.batchingMaxMessages(5);
        }
        Producer<byte[]> producer = producerBuilder.create();
        List<Future<MessageId>> futures = new ArrayList<>();

        // Asynchronously produce messages
        for (int i = 0; i < numMessages; i++) {
            final String message = "my-message-" + i;
            Future<MessageId> future = producer.sendAsync(message.getBytes());
            futures.add(future);
        }

        log.info("Waiting for async publish to complete");
        for (Future<MessageId> future : futures) {
            future.get();
        }

        log.info("Waiting for message listener to ack all messages");
        assertTrue(latch.await(numMessages, TimeUnit.SECONDS), "Timed out waiting for message listener acks");
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testPauseAndResume() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        int receiverQueueSize = 20;     // number of permits broker has when consumer initially subscribes

        AtomicReference<CountDownLatch> latch = new AtomicReference<>(new CountDownLatch(receiverQueueSize));
        AtomicInteger received = new AtomicInteger();

        Consumer<byte[]> consumer = pulsarClient.newConsumer().receiverQueueSize(receiverQueueSize)
                .topic("persistent://my-property/my-ns/my-topic-pr")
                .subscriptionName("my-subscriber-name").messageListener((c1, msg) -> {
                    Assert.assertNotNull(msg, "Message cannot be null");
                    String receivedMessage = new String(msg.getData());
                    log.debug().attr("message", receivedMessage).log("Received message in the listener");
                    c1.acknowledgeAsync(msg);
                    received.incrementAndGet();
                    latch.get().countDown();
                }).subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic-pr").create();

        awaitInitialPermitsAtBroker(consumer, receiverQueueSize);
        consumer.pause();

        for (int i = 0; i < receiverQueueSize * 2; i++) {
            producer.send(("my-message-" + i).getBytes());
        }

        log.info("Waiting for message listener to ack " + receiverQueueSize + " messages");
        assertTrue(latch.get().await(receiverQueueSize, TimeUnit.SECONDS),
                "Timed out waiting for message listener acks");

        log.info("Giving message listener an opportunity to receive messages while paused");
        Awaitility.await().untilAsserted(
                () -> assertEquals(received.intValue(), receiverQueueSize,
                        "Consumer received messages while paused"));

        latch.set(new CountDownLatch(receiverQueueSize));

        consumer.resume();

        log.info("Waiting for message listener to ack all messages");
        assertTrue(latch.get().await(receiverQueueSize, TimeUnit.SECONDS),
                "Timed out waiting for message listener acks");

        consumer.close();
        producer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 30000)
    public void testPauseAndResumeWithUnloading() throws Exception {
        final String topicName = "persistent://my-property/my-ns/pause-and-resume-with-unloading";
        final String subName = "sub";
        final int receiverQueueSize = 20;

        AtomicReference<CountDownLatch> latch = new AtomicReference<>(new CountDownLatch(receiverQueueSize));
        AtomicInteger received = new AtomicInteger();

        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
                .receiverQueueSize(receiverQueueSize).messageListener((c1, msg) -> {
                    assertNotNull(msg, "Message cannot be null");
                    c1.acknowledgeAsync(msg);
                    received.incrementAndGet();
                    latch.get().countDown();
                }).subscribe();
        awaitInitialPermitsAtBroker(consumer, receiverQueueSize);
        consumer.pause();

        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).enableBatching(false).create();

        for (int i = 0; i < receiverQueueSize * 2; i++) {
            producer.send(("my-message-" + i).getBytes());
        }

        // Paused consumer receives only `receiverQueueSize` messages
        assertTrue(latch.get().await(receiverQueueSize, TimeUnit.SECONDS),
                "Timed out waiting for message listener acks");

        // Make sure no flow permits are sent when the consumer reconnects to the topic
        admin.topics().unload(topicName);
        Awaitility.await().untilAsserted(
                () -> assertEquals(received.intValue(), receiverQueueSize, "Consumer received messages while paused"));


        latch.set(new CountDownLatch(receiverQueueSize));
        consumer.resume();
        assertTrue(latch.get().await(receiverQueueSize, TimeUnit.SECONDS),
                "Timed out waiting for message listener acks");

        consumer.unsubscribe();
        producer.close();
    }

    @Test(timeOut = 100000, dataProvider = "batch")
    public void testBackoffAndReconnect(int batchMessageDelayMs) throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        // Create consumer and producer
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic4")
                .subscriptionName("my-subscriber-name")
                .startMessageIdInclusive()
                .subscribe();
        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic4");

        if (batchMessageDelayMs != 0) {
            producerBuilder.enableBatching(true);
            producerBuilder.batchingMaxPublishDelay(batchMessageDelayMs, TimeUnit.MILLISECONDS);
            producerBuilder.batchingMaxMessages(5);
        } else {
            producerBuilder.enableBatching(false);
        }
        Producer<byte[]> producer = producerBuilder.create();

        // Produce messages
        for (int i = 0; i < 10; i++) {
            producer.sendAsync(("my-message-" + i).getBytes()).thenApply(msgId -> {
                log.info().attr("id", msgId).log("Published message id");
                return msgId;
            });
        }

        producer.flush();

        Message<byte[]> msg;
        for (int i = 0; i < 10; i++) {
            msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info().attr("data", new String(msg.getData())).log("Received");
        }

        // Restart the broker and wait for the backoff to kick in. The client library will try to reconnect, and once
        // the broker is up, the consumer should receive the duplicate messages.
        log.info("-- Restarting broker --");
        restartBroker();

        msg = null;
        log.info("Receiving duplicate messages..");
        for (int i = 0; i < 10; i++) {
            msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.info().attr("data", new String(msg.getData())).log("Received");
            Assert.assertNotNull(msg, "Message cannot be null");
        }
        consumer.acknowledgeCumulative(msg);
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000, dataProvider = "batch")
    public void testSendTimeout(int batchMessageDelayMs) throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/my-topic5")
                .subscriptionName("my-subscriber-name").subscribe();
        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic5").sendTimeout(1, TimeUnit.SECONDS);

        if (batchMessageDelayMs != 0) {
            producerBuilder.enableBatching(true);
            producerBuilder.batchingMaxPublishDelay(batchMessageDelayMs, TimeUnit.MILLISECONDS);
            producerBuilder.batchingMaxMessages(5);
        }
        Producer<byte[]> producer = producerBuilder.create();
        final String message = "my-message";

        // Trigger the send timeout
        stopBroker();

        Future<MessageId> future = producer.sendAsync(message.getBytes());

        try {
            future.get();
            Assert.fail("Send operation should have failed");
        } catch (ExecutionException e) {
            // Expected
        }

        startBroker();

        // We should not have received any message. A producer resends its pending messages before it is connected
        // again, so wait for the reconnections first.
        Awaitility.await().until(() -> producer.isConnected() && consumer.isConnected());
        Message<byte[]> msg = consumer.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS);
        Assert.assertNull(msg);
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000, dataProvider = "batch")
    public void testSendTimeoutAndRecover(int batchMessageDelayMs) throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        int numPartitions = 6;
        TopicName topicName = TopicName.get("persistent://my-property/my-ns/sendTimeoutAndRecover-1");
        admin.topics().createPartitionedTopic(topicName.toString(), numPartitions);

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName.toString())
                .subscriptionName("my-subscriber-name").subscribe();
        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .topic(topicName.toString()).sendTimeout(1, TimeUnit.SECONDS);

        if (batchMessageDelayMs != 0) {
            producerBuilder.enableBatching(true);
            producerBuilder.batchingMaxPublishDelay(batchMessageDelayMs, TimeUnit.MILLISECONDS);
            producerBuilder.batchingMaxMessages(5);
        }

        @Cleanup
        PartitionedProducerImpl<byte[]> partitionedProducer =
                (PartitionedProducerImpl<byte[]>) producerBuilder.create();
        final String message = "my-message";
        // 1. Trigger the send timeout
        stopBroker();

        partitionedProducer.sendAsync(message.getBytes());

        String exceptionMessage = "";
        try {
            // 2. execute flush to get results,
            // it should be failed because step 1
            partitionedProducer.flush();
            Assert.fail("Send operation should have failed");
        } catch (PulsarClientException e) {
            exceptionMessage = e.getMessage();
        }

        // 3. execute flush to get results,
        // it shouldn't fail because we already handled the exception in the step 2, unless we keep sending data.
        partitionedProducer.flush();
        // 4. execute flushAsync, we only catch the exception once,
        // but by getting the original lastSendFuture twice below,
        // the same exception information must be caught twice to verify that our handleOnce works as expected.
        try {
            partitionedProducer.getOriginalLastSendFuture().get();
            Assert.fail("Send operation should have failed");
        } catch (Exception e) {
            Assert.assertEquals(PulsarClientException.unwrap(e).getMessage(), exceptionMessage);
        }
        try {
            partitionedProducer.getOriginalLastSendFuture().get();
            Assert.fail("Send operation should have failed");
        } catch (Exception e) {
            Assert.assertEquals(PulsarClientException.unwrap(e).getMessage(), exceptionMessage);
        }

        startBroker();

        // 5. We should not have received any message. A producer resends its pending messages before it is connected
        // again, so wait for the reconnections first.
        Awaitility.await().until(() -> partitionedProducer.isConnected() && consumer.isConnected());
        Message<byte[]> msg = consumer.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS);
        Assert.assertNull(msg);

        // 6. We keep sending data after connection reconnected.
        partitionedProducer.sendAsync(message.getBytes());
        // 7. This flush operation must succeed.
        partitionedProducer.flush();

        // 8. We should have received message
        msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        Assert.assertNotNull(msg);
        Assert.assertEquals(new String(msg.getData()), message);

        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testInvalidSequence() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        PulsarClient client1 = PulsarClient.builder().serviceUrl(pulsar.getWebServiceAddress()).build();
        client1.close();

        try {
            @Cleanup
            Consumer<byte[]> consumer = client1.newConsumer().topic("persistent://my-property/my-ns/my-topic6")
                    .subscriptionName("my-subscriber-name").subscribe();
            Assert.fail("Should fail");
        } catch (PulsarClientException e) {
            Assert.assertTrue(e instanceof PulsarClientException.AlreadyClosedException);
        }

        try {
            @Cleanup
            Producer<byte[]> producer = client1.newProducer()
                    .topic("persistent://my-property/my-ns/my-topic6").create();
            Assert.fail("Should fail");
        } catch (PulsarClientException e) {
            Assert.assertTrue(e instanceof PulsarClientException.AlreadyClosedException);
        }

        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic6")
                    .create();

        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/my-topic6")
                .subscriptionName("my-subscriber-name").subscribe();

        try {
            TypedMessageBuilder<byte[]> builder = producer.newMessage().value("InvalidMessage".getBytes());
            Message<byte[]> msg = ((TypedMessageBuilderImpl<byte[]>) builder).getMessage();
            consumer.acknowledge(msg);
        } catch (PulsarClientException.InvalidMessageException e) {
            // ok
        }

        consumer.close();

        try {
            consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            Assert.fail("Should fail");
        } catch (PulsarClientException.AlreadyClosedException e) {
            // ok
        }

        try {
            consumer.unsubscribe();
            Assert.fail("Should fail");
        } catch (PulsarClientException.AlreadyClosedException e) {
            // ok
        }

        producer.close();

        try {
            producer.send("message".getBytes());
            Assert.fail("Should fail");
        } catch (PulsarClientException.AlreadyClosedException e) {
            // ok
        }
    }

    @Test(timeOut = 100000)
    public void testSillyUser() {
        try {
            @Cleanup
            PulsarClient client = PulsarClient.builder().serviceUrl("invalid://url").build();
            Assert.fail("should fail");
        } catch (PulsarClientException e) {
            Assert.assertTrue(e instanceof PulsarClientException.InvalidServiceURL);
        }

        try {
            pulsarClient.newProducer().sendTimeout(-1, TimeUnit.SECONDS);
            Assert.fail("should fail");
        } catch (IllegalArgumentException e) {
            // ok
        }

        try {
            @Cleanup
            Producer<byte[]> producer =
                    pulsarClient.newProducer().topic("invalid://topic").create();
            Assert.fail("should fail");
        } catch (PulsarClientException e) {
            Assert.assertTrue(e instanceof PulsarClientException.InvalidTopicNameException);
        }

        try {
            pulsarClient.newConsumer().messageListener(null);
            Assert.fail("should fail");
        } catch (NullPointerException e) {
            // ok
        }

        try {
            pulsarClient.newConsumer().subscriptionType(null);
            Assert.fail("should fail");
        } catch (NullPointerException e) {
            // ok
        }

        try {
            pulsarClient.newConsumer().receiverQueueSize(-1);
            Assert.fail("should fail");
        } catch (IllegalArgumentException e) {
            // ok
        }

        try {
            @Cleanup
            Consumer<byte[]> subscribe =
                    pulsarClient.newConsumer().topic("persistent://my-property/my-ns/my-topic7").subscriptionName(null)
                            .subscribe();
            Assert.fail("Should fail");
        } catch (PulsarClientException | IllegalArgumentException e) {
            assertEquals(e.getClass(), IllegalArgumentException.class);
        }

        try {
            @Cleanup
            Consumer<byte[]> subscribe =
                    pulsarClient.newConsumer().topic("persistent://my-property/my-ns/my-topic7").subscriptionName("")
                            .subscribe();
            Assert.fail("Should fail");
        } catch (PulsarClientException | IllegalArgumentException e) {
            Assert.assertTrue(e instanceof IllegalArgumentException);
        }

        try {
            @Cleanup
            Consumer<byte[]> subscribe =
                    pulsarClient.newConsumer().topic("invalid://topic7").subscriptionName("my-subscriber-name")
                            .subscribe();
            Assert.fail("Should fail");
        } catch (PulsarClientException e) {
            Assert.assertTrue(e instanceof PulsarClientException.InvalidTopicNameException);
        }

    }

    // This is to test that the flow control counter doesn't get corrupted while concurrent receives during
    // reconnections
    @Test(timeOut = 100_000, dataProvider = "batch", groups = "quarantine")
    public void testConcurrentConsumerReceiveWhileReconnect(int batchMessageDelayMs) throws Exception {
        final int recvQueueSize = 100;
        final int numConsumersThreads = 10;
        final int receiveTimeoutSeconds = 100;

        String subName = UUID.randomUUID().toString();
        final Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic7").subscriptionName(subName)
                .startMessageIdInclusive()
                .receiverQueueSize(recvQueueSize).subscribe();
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newCachedThreadPool();

        final CyclicBarrier barrier = new CyclicBarrier(numConsumersThreads + 1);
        for (int i = 0; i < numConsumersThreads; i++) {
            executor.submit((Callable<Void>) () -> {
                barrier.await();
                consumer.receive(receiveTimeoutSeconds, TimeUnit.SECONDS);
                return null;
            });
        }
        barrier.await(); // the last thread reach barrier, start consume messages

        // we restart the broker to reconnect
        restartBroker();

        // publish 100 messages so that the consumers blocked on receive() will now get the messages
        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic7");

        if (batchMessageDelayMs != 0) {
            producerBuilder.batchingMaxPublishDelay(batchMessageDelayMs, TimeUnit.MILLISECONDS);
            producerBuilder.batchingMaxMessages(5);
            producerBuilder.enableBatching(true);
        }
        Producer<byte[]> producer = producerBuilder.create();
        for (int i = 0; i < recvQueueSize; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        ConsumerImpl<byte[]> consumerImpl = (ConsumerImpl<byte[]>) consumer;

        Awaitility.await().untilAsserted(() -> {
            // The available permits should be 10 and num messages in the queue should be 90
            Assert.assertEquals(consumerImpl.getAvailablePermits(), numConsumersThreads);
            Assert.assertEquals(consumerImpl.numMessagesInQueue(), recvQueueSize - numConsumersThreads);
        });

        barrier.reset();
        for (int i = 0; i < numConsumersThreads; i++) {
            executor.submit((Callable<Void>) () -> {
                barrier.await();
                consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                return null;
            });
        }
        barrier.await(); // the last thread reach barrier, start consume messages

        Awaitility.await().untilAsserted(() -> {
            // The available permits should be 20 and num messages in the queue should be 80
            Assert.assertEquals(consumerImpl.getAvailablePermits(), numConsumersThreads * 2);
            Assert.assertEquals(consumerImpl.numMessagesInQueue(), recvQueueSize - (numConsumersThreads * 2));
        });

        // clear the queue
        while (true) {
            Message<byte[]> msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
        }

        Awaitility.await().untilAsserted(() -> {
            // The available permits should be 0 and num messages in the queue should be 0
            Assert.assertEquals(consumerImpl.getAvailablePermits(), 0);
            Assert.assertEquals(consumerImpl.numMessagesInQueue(), 0);
        });

        barrier.reset();
        for (int i = 0; i < numConsumersThreads; i++) {
            executor.submit((Callable<Void>) () -> {
                barrier.await();
                consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                return null;
            });
        }
        barrier.await(); // the last thread reach barrier, start consume messages

        restartBroker();

        Awaitility.await().untilAsserted(() -> {
            // The available permits should be 10 and num messages in the queue should be 90
            Assert.assertEquals(consumerImpl.getAvailablePermits(), numConsumersThreads);
            Assert.assertEquals(consumerImpl.numMessagesInQueue(), recvQueueSize - numConsumersThreads);
        });
        consumer.close();
        producer.close();
    }

    @Test(timeOut = 100000)
    public void testSendBigMessageSize() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final String topic = "persistent://my-property/my-ns/bigMsg";
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();


        // Messages are allowed up to MaxMessageSize
        producer.newMessage().value(new byte[Commands.DEFAULT_MAX_MESSAGE_SIZE]);

        try {
            producer.send(new byte[Commands.DEFAULT_MAX_MESSAGE_SIZE + 1]);
            fail("Should have thrown exception");
        } catch (PulsarClientException.InvalidMessageException e) {
            // OK
        }
    }

    /**
     * Verifies non-batch message size being validated after performing compression while batch-messaging validates
     * before compression of message.
     *
     * <pre>
     * send msg with size > MAX_SIZE (5 MB)
     * a. non-batch with compression: pass
     * b. batch-msg with compression: pass
     * c. non-batch w/o  compression: fail
     * d. non-batch with compression, consumer consume: pass
     * e. batch-msg w/o compression: fail
     * </pre>
     *
     * @throws Exception
     */
    @Test(timeOut = 100000)
    public void testSendBigMessageSizeButCompressed() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final String topic = "persistent://my-property/my-ns/bigMsg";

        // (a) non-batch msg with compression
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .compressionType(CompressionType.LZ4)
            .create();
        producer.send(new byte[Commands.DEFAULT_MAX_MESSAGE_SIZE + 1]);
        producer.close();

        // (b) batch-msg with compression
        producer = pulsarClient.newProducer().topic(topic)
            .enableBatching(true)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .compressionType(CompressionType.LZ4)
            .create();
        producer.send(new byte[Commands.DEFAULT_MAX_MESSAGE_SIZE + 1]);
        producer.close();

        // (c) non-batch msg without compression
        producer = pulsarClient.newProducer().topic(topic)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .compressionType(CompressionType.NONE)
            .create();
        try {
            producer.send(new byte[Commands.DEFAULT_MAX_MESSAGE_SIZE + 1]);
            fail("Should have thrown exception");
        } catch (PulsarClientException.InvalidMessageException e) {
            // OK
        }
        producer.close();

        // (d) non-batch msg with compression and try to consume message
        producer = pulsarClient.newProducer()
            .topic(topic)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .compressionType(CompressionType.LZ4).create();
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1").subscribe();
        byte[] content = new byte[Commands.DEFAULT_MAX_MESSAGE_SIZE + 10];
        producer.send(content);
        assertEquals(consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getData(), content);
        producer.close();

        // (e) batch-msg w/o compression
        producer = pulsarClient.newProducer().topic(topic)
            .enableBatching(true)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .compressionType(CompressionType.NONE)
            .create();
        try {
            producer.send(new byte[Commands.DEFAULT_MAX_MESSAGE_SIZE + 1]);
            fail("Should have thrown exception");
        } catch (PulsarClientException.InvalidMessageException e) {
            // OK
        }
        producer.close();

        consumer.close();

    }


    /**
     * Usecase 1: Only 1 Active Subscription - 1 subscriber - Produce Messages - EntryCache should be used -
     * entries should be eligible for eviction : Once active subscription consumes messages.
     *
     * Usecase 2: 2 Active Subscriptions (faster and slower) - 2 subscribers - Produce Messages -
     * 1 faster-subscriber consumes all messages and another slower-subscriber none - cache should have cached
     * messages as slower-subscriber has not consumed messages yet - consume messages in slower-subscriber -
     * entries should be eligible for eviction
     *
     * @throws Exception
     */
    @Test(timeOut = 100000)
    public void testActiveAndInActiveConsumerEntryCacheBehavior() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final long batchMessageDelayMs = 100;
        final int receiverSize = 10;
        final String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/cache-topic");
        final String sub1 = "faster-sub1";
        final String sub2 = "slower-sub2";

        // Make the test fail if there's a cache miss
        pulsarTestContext.getMockBookKeeper().setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            log.error()
                    .attr("ledgerId", ledgerId)
                    .attr("firstEntry", firstEntry)
                    .attr("lastEntry", lastEntry)
                    .log("Attempting to read from BK when cache should be used");
            return CompletableFuture.failedFuture(
                    new ManagedLedgerException.NonRecoverableLedgerException(
                            "Should not read from BK since cache should be used."));
        });

        /************ usecase-1: *************/
        // 1. Subscriber Faster subscriber
        Consumer<byte[]> subscriber1 = pulsarClient.newConsumer()
                .topic(topic).subscriptionName(sub1)
                .subscriptionType(SubscriptionType.Shared).receiverQueueSize(receiverSize).subscribe();
        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer().topic(topic);

        producerBuilder.batchingMaxPublishDelay(batchMessageDelayMs, TimeUnit.MILLISECONDS);
        producerBuilder.batchingMaxMessages(5);
        producerBuilder.enableBatching(true);
        Producer<byte[]> producer = producerBuilder.create();

        PersistentTopic topicRef = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) topicRef.getManagedLedger();

        RangeEntryCacheManagerImpl entryCacheManager =
                (RangeEntryCacheManagerImpl) ledger.getFactory().getEntryCacheManager();

        Message<byte[]> msg;
        // 2. Produce messages
        for (int i = 0; i < 30; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }
        // 3. Consume messages
        for (int i = 0; i < 30; i++) {
            msg = subscriber1.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            subscriber1.acknowledge(msg);
        }

        // Verify: entry cache should have been cleared as subscriber1 has consumed all messages
        Awaitility.await().untilAsserted(() -> assertEquals(entryCacheManager.getNonEvictableSize(), Pair.of(0, 0L)));

        // sleep for a second: as ledger.updateCursorRateLimit RateLimiter will allow to invoke cursor-update after a
        // second
        Thread.sleep(1000); //
        // produce-consume one more message to trigger : ledger.internalReadFromLedger(..) which updates cursor and
        // EntryCache
        producer.send("message".getBytes());
        msg = subscriber1.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        /************ usecase-2: *************/
        // 1.b Subscriber slower-subscriber
        Consumer<byte[]> subscriber2 = pulsarClient.newConsumer()
                .topic(topic).receiverQueueSize(5).subscriptionName(sub2).subscribe();
        // Produce messages
        final int moreMessages = 10;
        for (int i = 0; i < receiverSize + moreMessages; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }
        // Consume messages
        for (int i = 0; i < receiverSize + moreMessages; i++) {
            msg = subscriber1.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            subscriber1.acknowledge(msg);
        }

        // sleep for a second: as ledger.updateCursorRateLimit RateLimiter will allow to invoke cursor-update after a
        // second
        Thread.sleep(1000); //
        // produce-consume one more message to trigger : ledger.internalReadFromLedger(..) which updates cursor and
        // EntryCache
        producer.send("message".getBytes());
        msg = subscriber1.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        // Verify: as active-subscriber2 has not consumed messages: EntryCache must have those entries in cache
        assertNotEquals(entryCacheManager.getNonEvictableSize(), Pair.of(0, 0L));

        // Consume messages for subscriber2
        for (int i = 0; i < receiverSize + moreMessages; i++) {
            msg = subscriber2.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            subscriber2.acknowledge(msg);
        }

        // Verify: EntryCache should be cleared
        Awaitility.await().untilAsserted(() -> assertEquals(entryCacheManager.getNonEvictableSize(), Pair.of(0, 0L)));

        subscriber2.close();
        subscriber1.close();

        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 5000)
    public void testAsyncProducerAndConsumer() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final int totalMsg = 100;
        final Set<String> produceMsgs = new HashSet<>();
        final Set<String> consumeMsgs = new HashSet<>();

        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("my-subscriber-name").subscribe();

        // produce message
        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic1")
                .create();
        for (int i = 0; i < totalMsg; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
            produceMsgs.add(message);
        }

        log.info(" start receiving messages :");
        CountDownLatch latch = new CountDownLatch(totalMsg);
        // receive messages
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(1);
        receiveAsync(consumer, totalMsg, 0, latch, consumeMsgs, executor);

        latch.await();

        // verify message produced correctly
        assertEquals(produceMsgs.size(), totalMsg);
        // verify produced and consumed messages must be exactly same
        produceMsgs.removeAll(consumeMsgs);
        assertTrue(produceMsgs.isEmpty());

        producer.close();
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 5000)
    public void testAsyncProducerAndConsumerWithZeroQueueSize() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final int totalMsg = 100;
        final Set<String> produceMsgs = new HashSet<>();
        final Set<String> consumeMsgs = new HashSet<>();
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("my-subscriber-name").subscribe();

        // produce message
        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic1")
                .create();
        for (int i = 0; i < totalMsg; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
            produceMsgs.add(message);
        }

        log.info(" start receiving messages :");
        CountDownLatch latch = new CountDownLatch(totalMsg);
        // receive messages
        @Cleanup("shutdownNow")
        ExecutorService executor = Executors.newFixedThreadPool(1);
        receiveAsync(consumer, totalMsg, 0, latch, consumeMsgs, executor);

        latch.await();

        // verify message produced correctly
        assertEquals(produceMsgs.size(), totalMsg);
        // verify produced and consumed messages must be exactly same
        produceMsgs.removeAll(consumeMsgs);
        assertTrue(produceMsgs.isEmpty());

        producer.close();
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testSendCallBackReturnSequenceId() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .enableBatching(false)
                .topic("persistent://my-property/my-ns/my-topic5")
                .sendTimeout(1, TimeUnit.SECONDS);

        @Cleanup
        Producer<byte[]> producer = producerBuilder.create();
        final String message = "my-message";

        // Trigger the send timeout
        stopBroker();
        List<CompletableFuture<MessageId>> futures = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
             CompletableFuture<MessageId> future =
                     producer.newMessage().sequenceId(i).value(message.getBytes()).sendAsync();
             futures.add(future);
        }
        Awaitility.await().until(() -> {
            futures.get(0).exceptionally(ex -> {
                long sequenceId = ((PulsarClientException) ex.getCause()).getSequenceId();
                Assert.assertEquals(sequenceId, 0L);
                return null;
            });
            futures.get(1).exceptionally(ex -> {
                long sequenceId = ((PulsarClientException) ex.getCause()).getSequenceId();
                Assert.assertEquals(sequenceId, 1L);
                return null;
            });
            futures.get(2).exceptionally(ex -> {
                long sequenceId = ((PulsarClientException) ex.getCause()).getSequenceId();
                Assert.assertEquals(sequenceId, 2L);
                return null;
            });

            return true;
        });


        startBroker();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testSendCallBack() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final int totalMsg = 100;
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic1")
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();
        for (int i = 0; i < totalMsg; i++) {
            final String message = "my-message-" + i;
            int len = message.getBytes().length;
            final AtomicInteger msgLength = new AtomicInteger();
            CompletableFuture<MessageId> future = producer.sendAsync(message.getBytes()).handle((r, ex) -> {
                if (ex != null) {
                    log.error().exception(ex).log("Message send failed");
                } else {
                    msgLength.set(len);
                }
                return null;
            });
            future.get();
            assertEquals(message.getBytes().length, msgLength.get());
        }
    }

    /**
     * consume message from consumer1 and send acknowledgement from different consumer subscribed under same
     * subscription-name.
     *
     * @throws Exception
     */
    @Test(dataProvider = "ackReceiptEnabled", timeOut = 30000)
    public void testSharedConsumerAckDifferentConsumer(boolean ackReceiptEnabled) throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        ConsumerBuilder<byte[]> consumerBuilder = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic1").subscriptionName("my-subscriber-name")
                .receiverQueueSize(1).subscriptionType(SubscriptionType.Shared)
                .isAckReceiptEnabled(ackReceiptEnabled)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS);
        Consumer<byte[]> consumer1 = consumerBuilder.subscribe();
        Consumer<byte[]> consumer2 = consumerBuilder.subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic1")
                .create();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        Message<byte[]> msg;
        Set<Message<byte[]>> consumerMsgSet1 = new HashSet<>();
        Set<Message<byte[]>> consumerMsgSet2 = new HashSet<>();
        for (int i = 0; i < 5; i++) {
            msg = consumer1.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            consumerMsgSet1.add(msg);

            msg = consumer2.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            consumerMsgSet2.add(msg);
        }

        consumerMsgSet1.forEach(m -> {
            try {
                consumer2.acknowledge(m);
            } catch (PulsarClientException e) {
                fail();
            }
        });
        consumerMsgSet2.forEach(m -> {
            try {
                consumer1.acknowledge(m);
            } catch (PulsarClientException e) {
                fail();
            }
        });

        // the acks reach the consumer each message was dispatched to, so the broker has nothing to redeliver
        Awaitility.await().untilAsserted(() -> {
            assertEquals(getBrokerConsumer(consumer1).getUnackedMessages(), 0);
            assertEquals(getBrokerConsumer(consumer2).getUnackedMessages(), 0);
        });
        consumer1.redeliverUnacknowledgedMessages();
        consumer2.redeliverUnacknowledgedMessages();

        try {
            if (consumer1.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS) != null
                    || consumer2.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS) != null) {
                fail();
            }
        } finally {
            consumer1.close();
            consumer2.close();
        }

        log.info().attr("method", methodName).log("Exiting test");
    }

    private void receiveAsync(Consumer<byte[]> consumer, int totalMessage, int currentMessage, CountDownLatch latch,
            final Set<String> consumeMsg, ExecutorService executor) throws PulsarClientException {
        if (currentMessage < totalMessage) {
            CompletableFuture<Message<byte[]>> future = consumer.receiveAsync();
            future.handle((msg, exception) -> {
                if (exception == null) {
                    // add message to consumer-queue to verify with produced messages
                    consumeMsg.add(new String(msg.getData()));
                    try {
                        consumer.acknowledge(msg);
                    } catch (PulsarClientException e1) {
                        fail("message acknowledge failed", e1);
                    }
                    // consume next message
                    executor.execute(() -> {
                        try {
                            receiveAsync(consumer, totalMessage, currentMessage + 1, latch, consumeMsg, executor);
                        } catch (PulsarClientException e) {
                            fail("message receive failed", e);
                        }
                    });
                    latch.countDown();
                }
                return null;
            });
        }
    }

    /**
     * Receives messages until the broker has blocked the consumer on its unacked messages limit and the consumer has
     * received every message dispatched to it. The broker dispatches nothing more to a blocked consumer, so a short
     * receive is enough to check that the consumer stops receiving.
     *
     * <p>The blocked flag and the unacked count are read separately, and the broker can process pending acks or a
     * redelivery in between, clearing the flag. A consumer that is still blocked holds at least its limit of unacked
     * messages, so the loop checks that too.
     */
    private <T> List<Message<T>> receiveUntilBlockedOnUnackedMessages(Consumer<T> consumer) throws Exception {
        org.apache.pulsar.broker.service.Consumer brokerConsumer = getBrokerConsumer(consumer);
        List<Message<T>> messages = new ArrayList<>();
        while (!brokerConsumer.isBlocked() || brokerConsumer.getUnackedMessages() != messages.size()
                || messages.size() < brokerConsumer.getMaxUnackedMessages()) {
            Message<T> msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (msg == null) {
                fail("Consumer not blocked after " + messages.size() + " messages: blocked="
                        + brokerConsumer.isBlocked() + ", unacked=" + brokerConsumer.getUnackedMessages()
                        + ", limit=" + brokerConsumer.getMaxUnackedMessages());
            }
            messages.add(msg);
        }
        assertNull(consumer.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS));
        return messages;
    }

    private org.apache.pulsar.broker.service.Consumer getBrokerConsumer(Consumer<?> consumer) throws Exception {
        PersistentTopic topic =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(consumer.getTopic()).get();
        return topic.getSubscription(consumer.getSubscription()).getConsumers().stream()
                .filter(c -> c.consumerName().equals(consumer.getConsumerName()))
                .findFirst().get();
    }

    private long getMsgBacklog(Consumer<?> consumer) throws Exception {
        return admin.topics().getStats(consumer.getTopic()).getSubscriptions().get(consumer.getSubscription())
                .getMsgBacklog();
    }

    /**
     * Waits until the broker has the initial permits of a consumer whose topic has no messages yet. The subscribe
     * future completes before the consumer sends them, and a paused consumer doesn't send them, so a consumer paused
     * right after subscribe() can get no messages at all instead of its receiver queue size.
     */
    private void awaitInitialPermitsAtBroker(Consumer<?> consumer, int receiverQueueSize) {
        Awaitility.await().untilAsserted(
                () -> assertEquals(getBrokerConsumer(consumer).getAvailablePermits(), receiverQueueSize));
    }

    /**
     * Waits until none of the consumers of the multi-topics consumer has permits left at the broker, so the broker
     * dispatches nothing more to it.
     */
    private void awaitNoPermitsAtBroker(MultiTopicsConsumerImpl<?> consumer) {
        Awaitility.await().untilAsserted(() -> {
            for (ConsumerImpl<?> topicConsumer : consumer.getConsumers()) {
                assertEquals(getBrokerConsumer(topicConsumer).getAvailablePermits(), 0, topicConsumer.getTopic());
            }
        });
    }

    /**
     * Waits until the broker has dispatched every message published to the topics of the consumer exactly once, so
     * none is in flight or left to dispatch.
     */
    private void awaitAllMessagesDispatched(Consumer<?> consumer) {
        List<String> topics = consumer instanceof MultiTopicsConsumerImpl<?> multiTopicsConsumer
                ? multiTopicsConsumer.getConsumers().stream().map(ConsumerImpl::getTopic).toList()
                : List.of(consumer.getTopic());
        Awaitility.await().untilAsserted(() -> {
            for (String topic : topics) {
                TopicStats stats = admin.topics().getStats(topic);
                assertEquals(stats.getMsgOutCounter(), stats.getMsgInCounter(), topic);
            }
        });
    }

    /**
     * Verify: Consumer stops receiving msg when reach unack-msg limit and starts receiving once acks messages 1.
     * Produce X (600) messages 2. Consumer has receive size (10) and receive message without acknowledging 3. Consumer
     * will stop receiving message after unAckThreshold = 500 4. Consumer acks messages and starts consuming remaining
     * messages This test case enables checksum sending while producing message and broker verifies the checksum for the
     * message.
     *
     */
    @Test(timeOut = 100000, dataProvider = "ackReceiptEnabled")
    public void testConsumerBlockingWithUnAckedMessages(boolean ackReceiptEnabled) {
        log.info().attr("method", methodName).log("Starting test");

        int unAckedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerConsumer();
        try {
            final int unAckedMessagesBufferSize = 500;
            final int receiverQueueSize = 10;
            final int totalProducedMsgs = 600;

            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessagesBufferSize);
            Consumer<byte[]> consumer = pulsarClient.newConsumer()
                    .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                    .isAckReceiptEnabled(ackReceiptEnabled)
                    .receiverQueueSize(receiverQueueSize).subscriptionType(SubscriptionType.Shared).subscribe();

            Producer<byte[]> producer = pulsarClient.newProducer()
                    .topic("persistent://my-property/my-ns/unacked-topic").create();

            // (1) Produced Messages
            for (int i = 0; i < totalProducedMsgs; i++) {
                String message = "my-message-" + i;
                producer.send(message.getBytes());
            }

            // (2) try to consume messages: but will be able to consume number of messages = unAckedMessagesBufferSize
            List<Message<byte[]>> messages = receiveUntilBlockedOnUnackedMessages(consumer);
            // client must receive number of messages = unAckedMessagesBufferSize rather all produced messages
            assertEquals(messages.size(), unAckedMessagesBufferSize);

            // start acknowledging messages
            messages.forEach(consumer::acknowledgeAsync);

            // try to consume remaining messages
            int remainingMessages = totalProducedMsgs - messages.size();
            for (int i = 0; i < remainingMessages; i++) {
                Message<byte[]> msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (msg != null) {
                    messages.add(msg);
                    log.info("Received message: " + new String(msg.getData()));
                }
            }

            // total received-messages should match to produced messages
            assertEquals(totalProducedMsgs, messages.size());
            producer.close();
            consumer.close();
            log.info().attr("method", methodName).log("Exiting test");
        } catch (Exception e) {
            fail();
        } finally {
            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessages);
        }
    }

    /**
     * Verify: iteration of a. message receive w/o acking b. stop receiving msg c. ack msgs d. started receiving msgs
     *
     * 1. Produce total X (1500) messages 2. Consumer consumes messages without acking until stop receiving from broker
     * due to reaching ack-threshold (500) 3. Consumer acks messages after stop getting messages 4. Consumer again tries
     * to consume messages 5. Consumer should be able to complete consuming all 1500 messages in 3 iteration (1500/500)
     *
     */
    @Test(timeOut = 100000, dataProvider = "ackReceiptEnabled")
    public void testConsumerBlockingWithUnAckedMessagesMultipleIteration(boolean ackReceiptEnabled) {
        log.info().attr("method", methodName).log("Starting test");

        int unAckedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerConsumer();
        try {
            final int unAckedMessagesBufferSize = 500;
            final int receiverQueueSize = 10;
            final int totalProducedMsgs = 1500;

            // receiver consumes messages in iteration after acknowledging broker
            final int totalReceiveIteration = totalProducedMsgs / unAckedMessagesBufferSize;
            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessagesBufferSize);
            Consumer<byte[]> consumer = pulsarClient.newConsumer()
                    .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                    .receiverQueueSize(receiverQueueSize).subscriptionType(SubscriptionType.Shared)
                    .isAckReceiptEnabled(ackReceiptEnabled)
                    .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();

            Producer<byte[]> producer = pulsarClient.newProducer()
                    .topic("persistent://my-property/my-ns/unacked-topic").create();

            // (1) Produced Messages
            for (int i = 0; i < totalProducedMsgs; i++) {
                String message = "my-message-" + i;
                producer.send(message.getBytes());
            }

            int totalReceivedMessages = 0;
            // (2) Receive Messages
            for (int j = 0; j < totalReceiveIteration; j++) {

                List<Message<byte[]>> messages = receiveUntilBlockedOnUnackedMessages(consumer);
                // client must receive number of messages = unAckedMessagesBufferSize rather all produced messages
                assertEquals(messages.size(), unAckedMessagesBufferSize);

                // start acknowledging messages
                messages.forEach(m -> {
                    try {
                        consumer.acknowledge(m);
                    } catch (PulsarClientException e) {
                        fail("ack failed", e);
                    }
                });
                totalReceivedMessages += messages.size();
            }

            // total received-messages should match to produced messages
            assertEquals(totalReceivedMessages, totalProducedMsgs);
            producer.close();
            consumer.close();
            log.info().attr("method", methodName).log("Exiting test");
        } catch (Exception e) {
            fail();
        } finally {
            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessages);
        }
    }

    @Test(dataProvider = "ackReceiptEnabledAndSubscriptionTypes")
    public void testMaxUnAckMessagesLowerThanPermits(boolean ackReceiptEnabled, SubscriptionType subType)
            throws Exception {
        final int maxUnacks = 10;
        int unAckedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerConsumer();
        pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(maxUnacks);
        @Cleanup
        Closeable restoreMaxUnackedMessages =
                () -> pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessages);
        final String topic = "persistent://my-property/my-ns/testMaxUnAckMessagesLowerThanPermits";

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic).subscriptionName("sub")
                .subscriptionType(subType)
                .isAckReceiptEnabled(ackReceiptEnabled)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS)
                .subscribe();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false)
                .topic(topic)
                .create();

        final int messages = 1000;
        for (int i = 0; i < messages; i++) {
            producer.sendAsync("Message - " + i);
        }
        producer.flush();
        List<MessageId> receives = new ArrayList<>();
        for (Message<String> received : receiveUntilBlockedOnUnackedMessages(consumer)) {
            log.info()
                    .attr("message", received.getValue())
                    .attr("iD", received.getMessageId())
                    .log("Received message with message ID");
            receives.add(received.getMessageId());
        }
        assertEquals(receives.size(), maxUnacks);
        consumer.acknowledge(receives);
        for (int i = 0; i < messages - maxUnacks; i++) {
            Message<String> received =  consumer.receive();
            log.info()
                    .attr("message", received.getValue())
                    .attr("iD", received.getMessageId())
                    .log("Received message with message ID");
            consumer.acknowledge(received);
        }
    }

    /**
     * Verify: Consumer1 which doesn't send ack will not impact Consumer2 which sends ack for consumed message.
     *
     *
     */
    @Test(timeOut = 100000, dataProvider = "ackReceiptEnabled")
    public void testMultipleSharedConsumerBlockingWithUnActedMessages(boolean ackReceiptEnabled) {
        log.info().attr("method", methodName).log("Starting test");

        int unAckedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerConsumer();
        try {
            final int maxUnackedMessages = 20;
            final int receiverQueueSize = 10;
            final int totalProducedMsgs = 100;
            int totalReceiveMessages = 0;

            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(maxUnackedMessages);
            Consumer<byte[]> consumer1 = pulsarClient.newConsumer()
                    .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                    .isAckReceiptEnabled(ackReceiptEnabled)
                    .receiverQueueSize(receiverQueueSize).subscriptionType(SubscriptionType.Shared).subscribe();

            @Cleanup
            PulsarClient newPulsarClient = newPulsarClient(lookupUrl.toString(), 0); // Creates new client connection
            Consumer<byte[]> consumer2 = newPulsarClient.newConsumer()
                    .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                    .isAckReceiptEnabled(ackReceiptEnabled)
                    .receiverQueueSize(receiverQueueSize).subscriptionType(SubscriptionType.Shared).subscribe();

            Producer<byte[]> producer = pulsarClient.newProducer()
                    .topic("persistent://my-property/my-ns/unacked-topic").create();

            // (1) Produced Messages
            for (int i = 0; i < totalProducedMsgs; i++) {
                String message = "my-message-" + i;
                producer.send(message.getBytes());
            }

            // (2) Consumer1: consume without ack:
            // try to consume messages: but will be able to consume number of messages = maxUnackedMessages
            List<Message<byte[]>> messages = receiveUntilBlockedOnUnackedMessages(consumer1);
            totalReceiveMessages += messages.size();
            // client must receive number of messages = unAckedMessagesBufferSize rather all produced messages
            assertEquals(messages.size(), maxUnackedMessages);

            // (3.1) Consumer2 will start consuming messages without ack: it should stop after maxUnackedMessages
            messages = receiveUntilBlockedOnUnackedMessages(consumer2);
            totalReceiveMessages += messages.size();
            assertEquals(messages.size(), maxUnackedMessages);
            // (3.2) ack for all maxUnackedMessages
            FutureUtil.waitForAll(messages.stream().map(consumer2::acknowledgeAsync).toList()).get();

            // (4) Consumer2 consumer and ack: so it should consume all remaining messages
            messages.clear();
            List<CompletableFuture<Void>> ackFutures = new ArrayList<>();
            for (int i = 0; i < totalProducedMsgs - (2 * maxUnackedMessages); i++) {
                Message<byte[]> msg = consumer2.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (msg != null) {
                    messages.add(msg);
                    totalReceiveMessages++;
                    ackFutures.add(consumer2.acknowledgeAsync(msg));
                    log.info("Received message: " + new String(msg.getData()));
                } else {
                    break;
                }
            }
            FutureUtil.waitForAll(ackFutures).get();

            // verify total-consumer messages = total-produce messages
            assertEquals(totalProducedMsgs, totalReceiveMessages);
            producer.close();
            consumer1.close();
            consumer2.close();
            log.info().attr("method", methodName).log("Exiting test");
        } catch (Exception e) {
            fail();
        } finally {
            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessages);
        }
    }

    @Test(timeOut = 100000)
    public void testShouldNotBlockConsumerIfRedeliverBeforeReceive() {
        log.info().attr("method", methodName).log("Starting test");

        int unAckedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerConsumer();
        int totalReceiveMsg = 0;
        try {
            final int receiverQueueSize = 20;
            final int totalProducedMsgs = 100;

            ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                    .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                    .receiverQueueSize(receiverQueueSize).ackTimeout(1, TimeUnit.SECONDS)
                    .subscriptionType(SubscriptionType.Shared).acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();

            Producer<byte[]> producer = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/unacked-topic")
                .enableBatching(false)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();

            // (1) Produced Messages
            for (int i = 0; i < totalProducedMsgs; i++) {
                String message = "my-message-" + i;
                producer.send(message.getBytes());
            }

            // (2) wait for consumer to receive messages
            Awaitility.await().untilAsserted(() -> assertEquals(consumer.numMessagesInQueue(), receiverQueueSize));

            // (3) wait for messages to expire, we should've received more
            Awaitility.await().untilAsserted(() -> assertEquals(consumer.numMessagesInQueue(), receiverQueueSize));

            for (int i = 0; i < totalProducedMsgs; i++) {
                Message<byte[]> msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (msg != null) {
                    consumer.acknowledge(msg);
                    totalReceiveMsg++;
                    log.info("Received message: " + new String(msg.getData()));
                } else {
                    break;
                }
            }

            // total received-messages should match to produced messages
            assertEquals(totalProducedMsgs, totalReceiveMsg);
            producer.close();
            consumer.close();
            log.info().attr("method", methodName).log("Exiting test");
        } catch (Exception e) {
            fail();
        } finally {
            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessages);
        }
    }

    @Test(timeOut = 100000, dataProvider = "ackReceiptEnabled")
    public void testUnackBlockRedeliverMessages(boolean ackReceiptEnabled) {
        log.info().attr("method", methodName).log("Starting test");

        int unAckedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerConsumer();
        int totalReceiveMsg = 0;
        try {
            final int unAckedMessagesBufferSize = 20;
            final int receiverQueueSize = 10;
            final int totalProducedMsgs = 100;

            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessagesBufferSize);
            ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                    .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                    .isAckReceiptEnabled(ackReceiptEnabled)
                    .receiverQueueSize(receiverQueueSize).subscriptionType(SubscriptionType.Shared).subscribe();

            Producer<byte[]> producer = pulsarClient.newProducer()
                    .topic("persistent://my-property/my-ns/unacked-topic").create();

            // (1) Produced Messages
            for (int i = 0; i < totalProducedMsgs; i++) {
                String message = "my-message-" + i;
                producer.send(message.getBytes());
            }

            // (2) try to consume messages: but will be able to consume number of messages = unAckedMessagesBufferSize
            List<Message<byte[]>> messages = receiveUntilBlockedOnUnackedMessages(consumer);
            totalReceiveMsg += messages.size();

            consumer.redeliverUnacknowledgedMessages();

            int alreadyConsumedMessages = messages.size();
            messages.clear();
            List<CompletableFuture<Void>> ackFutures = new ArrayList<>();
            for (int i = 0; i < totalProducedMsgs; i++) {
                Message<byte[]> msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (msg != null) {
                    ackFutures.add(consumer.acknowledgeAsync(msg));
                    totalReceiveMsg++;
                    log.info("Received message: " + new String(msg.getData()));
                } else {
                    break;
                }
            }
            FutureUtil.waitForAll(ackFutures).get();

            // total received-messages should match to produced messages
            assertEquals(totalProducedMsgs + alreadyConsumedMessages, totalReceiveMsg);
            producer.close();
            consumer.close();
            log.info().attr("method", methodName).log("Exiting test");
        } catch (Exception e) {
            fail();
        } finally {
            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessages);
        }
    }

    @Test(timeOut = 100000, dataProvider = "batchAndAckReceipt")
    public void testUnackedBlockAtBatch(int batchMessageDelayMs, boolean ackReceiptEnabled) {
        log.info().attr("method", methodName).log("Starting test");

        int unAckedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerConsumer();
        try {
            final int maxUnackedMessages = 20;
            final int receiverQueueSize = 10;
            final int totalProducedMsgs = 100;
            int totalReceiveMessages = 0;

            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(maxUnackedMessages);
            Consumer<byte[]> consumer1 = pulsarClient.newConsumer()
                    .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                    .isAckReceiptEnabled(ackReceiptEnabled)
                    .receiverQueueSize(receiverQueueSize).subscriptionType(SubscriptionType.Shared).subscribe();

            ProducerBuilder<byte[]> producerBuidler = pulsarClient.newProducer()
                    .topic("persistent://my-property/my-ns/unacked-topic");

            if (batchMessageDelayMs != 0) {
                producerBuidler.enableBatching(true);
                producerBuidler.batchingMaxPublishDelay(batchMessageDelayMs, TimeUnit.MILLISECONDS);
                producerBuidler.batchingMaxMessages(5);
            } else {
                producerBuidler.enableBatching(false);
            }

            Producer<byte[]> producer = producerBuidler.create();

            List<CompletableFuture<MessageId>> futures = new ArrayList<>();
            // (1) Produced Messages
            for (int i = 0; i < totalProducedMsgs; i++) {
                String message = "my-message-" + i;
                futures.add(producer.sendAsync(message.getBytes()));
            }

            FutureUtil.waitForAll(futures).get();

            // (2) Consumer1: consume without ack:
            // try to consume messages: but will be able to consume number of messages = maxUnackedMessages
            List<Message<byte[]>> messages = receiveUntilBlockedOnUnackedMessages(consumer1);
            totalReceiveMessages += messages.size();
            // should be blocked due to unack-msgs and should not consume all msgs
            assertNotEquals(messages.size(), totalProducedMsgs);
            // ack for all maxUnackedMessages
            FutureUtil.waitForAll(messages.stream().map(consumer1::acknowledgeAsync).toList()).get();

            // (3) Consumer consumes and ack: so it should consume all remaining messages
            messages.clear();
            while (totalReceiveMessages < totalProducedMsgs) {
                Message<byte[]> msg = consumer1.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (msg != null) {
                    messages.add(msg);
                    totalReceiveMessages++;
                    consumer1.acknowledgeAsync(msg);
                    log.info("Received message: " + new String(msg.getData()));
                } else {
                    break;
                }
            }
            // verify total-consumer messages = total-produce messages
            assertEquals(totalProducedMsgs, totalReceiveMessages);
            // every message is acked, so the broker has nothing left to dispatch: no more messages arrive
            Awaitility.await().untilAsserted(() -> assertEquals(getMsgBacklog(consumer1), 0));
            assertNull(consumer1.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS));
            producer.close();
            consumer1.close();
            log.info().attr("method", methodName).log("Exiting test");
        } catch (Exception e) {
            fail();
        } finally {
            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessages);
        }
    }

    /**
     * Verify: Consumer2 sends ack of Consumer1 and consumer1 should be unblock if it is blocked due to unack-messages.
     *
     *
     */
    @Test(timeOut = 100000)
    public void testBlockUnackConsumerAckByDifferentConsumer() {
        log.info().attr("method", methodName).log("Starting test");

        int unAckedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerConsumer();
        try {
            final int maxUnackedMessages = 20;
            final int receiverQueueSize = 10;
            final int totalProducedMsgs = 100;
            int totalReceiveMessages = 0;

            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(maxUnackedMessages);
            ConsumerBuilder<byte[]> consumerBuilder = pulsarClient.newConsumer()
                    .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                    .receiverQueueSize(receiverQueueSize).subscriptionType(SubscriptionType.Shared);
            Consumer<byte[]> consumer1 = consumerBuilder.subscribe();
            Consumer<byte[]> consumer2 = consumerBuilder.subscribe();

            Producer<byte[]> producer = pulsarClient.newProducer()
                    .topic("persistent://my-property/my-ns/unacked-topic").create();

            // (1) Produced Messages
            for (int i = 0; i < totalProducedMsgs; i++) {
                String message = "my-message-" + i;
                producer.send(message.getBytes());
            }

            // (2) Consumer1: consume without ack:
            // try to consume messages: but will be able to consume number of messages = maxUnackedMessages
            List<Message<byte[]>> messages = receiveUntilBlockedOnUnackedMessages(consumer1);
            totalReceiveMessages += messages.size();

            assertEquals(messages.size(), maxUnackedMessages); // consumer1

            // (3) ack for all UnackedMessages from consumer2
            messages.forEach(m -> {
                try {
                    consumer2.acknowledge(m);
                } catch (PulsarClientException e) {
                    fail("shouldn't have failed ", e);
                }
            });

            // (4) consumer1 will consumer remaining msgs and consumer2 will ack those messages. The messages the
            // broker dispatched to consumer2 fill its receiver queue, so the broker dispatches it no more.
            int dispatchedToConsumer2 = getBrokerConsumer(consumer2).getUnackedMessages();
            while (totalReceiveMessages < totalProducedMsgs - dispatchedToConsumer2) {
                Message<byte[]> msg = consumer1.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (msg != null) {
                    totalReceiveMessages++;
                    consumer2.acknowledge(msg);
                    log.info("Received message: " + new String(msg.getData()));
                } else {
                    break;
                }
            }

            while (totalReceiveMessages < totalProducedMsgs) {
                Message<byte[]> msg = consumer2.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                if (msg != null) {
                    totalReceiveMessages++;
                    log.info("Received message: " + new String(msg.getData()));
                } else {
                    break;
                }
            }

            // verify total-consumer messages = total-produce messages
            assertEquals(totalProducedMsgs, totalReceiveMessages);
            // only the messages consumer2 received are left unacked, so the broker has nothing left to dispatch: no
            // more messages arrive
            Awaitility.await().untilAsserted(() -> assertEquals(getMsgBacklog(consumer1), dispatchedToConsumer2));
            assertNull(consumer1.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS));
            assertNull(consumer2.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS));
            producer.close();
            consumer1.close();
            consumer2.close();
            log.info().attr("method", methodName).log("Exiting test");
        } catch (Exception e) {
            fail();
        } finally {
            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessages);
        }
    }

    @Test(timeOut = 100000)
    public void testEnabledChecksumClient() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final int totalMsg = 10;
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/my-topic1")
                .subscriptionName("my-subscriber-name").subscribe();

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/my-topic1");
        final int batchMessageDelayMs = 300;
        producerBuilder.enableBatching(true).batchingMaxPublishDelay(batchMessageDelayMs, TimeUnit.MILLISECONDS)
                .batchingMaxMessages(5);

        Producer<byte[]> producer = producerBuilder.create();
        for (int i = 0; i < totalMsg; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        Message<byte[]> msg = null;
        Set<String> messageSet = new HashSet<>();
        for (int i = 0; i < totalMsg; i++) {
            msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            String receivedMessage = new String(msg.getData());
            log.debug().attr("message", receivedMessage).log("Received message");
            String expectedMessage = "my-message-" + i;
            testMessageOrderAndDuplicates(messageSet, receivedMessage, expectedMessage);
        }
        // Acknowledge the consumption of all messages at once
        consumer.acknowledgeCumulative(msg);
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    /**
     * It verifies that redelivery-of-specific messages: that redelivers all those messages even when consumer gets
     * blocked due to unacked messages.
     *
     * Usecase: produce message with 10ms interval: so, consumer can consume only 10 messages without acking
     *
     */
    @Test(timeOut = 100000)
    public void testBlockUnackedConsumerRedeliverySpecificMessagesProduceWithPause() {
        log.info().attr("method", methodName).log("Starting test");

        int unAckedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerConsumer();
        try {
            final int unAckedMessagesBufferSize = 10;
            final int receiverQueueSize = 20;
            final int totalProducedMsgs = 20;

            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessagesBufferSize);
            ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                    .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                    .receiverQueueSize(receiverQueueSize).subscriptionType(SubscriptionType.Shared).subscribe();

            Producer<byte[]> producer = pulsarClient.newProducer()
                    .topic("persistent://my-property/my-ns/unacked-topic").create();

            // (1) Produced Messages
            for (int i = 0; i < totalProducedMsgs; i++) {
                String message = "my-message-" + i;
                producer.send(message.getBytes());
                Thread.sleep(10);
            }

            // (2) try to consume messages: but will be able to consume number of messages = unAckedMessagesBufferSize
            List<Message<byte[]>> messages1 = receiveUntilBlockedOnUnackedMessages(consumer);

            // client should not receive all produced messages and should be blocked due to unack-messages
            assertEquals(messages1.size(), unAckedMessagesBufferSize);
            Set<MessageIdImpl> redeliveryMessages = messages1.stream().map(m ->
                    (MessageIdImpl) m.getMessageId()).collect(Collectors.toSet());

            // (3) redeliver all consumed messages
            consumer.redeliverUnacknowledgedMessages(Sets.newHashSet(redeliveryMessages));

            Set<MessageIdImpl> messages2 = receiveUntilBlockedOnUnackedMessages(consumer).stream().map(m ->
                    (MessageIdImpl) m.getMessageId()).collect(Collectors.toCollection(HashSet::new));

            assertEquals(messages1.size(), messages2.size());
            // (4) Verify: redelivered all previous unacked-consumed messages
            messages2.removeAll(redeliveryMessages);
            assertEquals(messages2.size(), 0);
            producer.close();
            consumer.close();
            log.info().attr("method", methodName).log("Exiting test");
        } catch (Exception e) {
            fail();
        } finally {
            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessages);
        }
    }

    /**
     * It verifies that redelivery-of-specific messages: that redelivers all those messages even when consumer gets
     * blocked due to unacked messages
     *
     * Usecase: Consumer starts consuming only after all messages have been produced. So, consumer consumes total
     * receiver-queue-size number messages => ask for redelivery and receives all messages again.
     *
     */
    @Test(timeOut = 100000)
    public void testBlockUnackedConsumerRedeliverySpecificMessagesCloseConsumerWhileProduce() {
        log.info().attr("method", methodName).log("Starting test");

        int unAckedMessages = pulsar.getConfiguration().getMaxUnackedMessagesPerConsumer();
        try {
            final int unAckedMessagesBufferSize = 10;
            final int receiverQueueSize = 20;
            final int totalProducedMsgs = 50;

            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessagesBufferSize);
            // Only subscribe consumer
            ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                    .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                    .receiverQueueSize(receiverQueueSize).subscriptionType(SubscriptionType.Shared).subscribe();
            consumer.close();

            Producer<byte[]> producer = pulsarClient.newProducer()
                    .topic("persistent://my-property/my-ns/unacked-topic").create();

            // (1) Produced Messages
            for (int i = 0; i < totalProducedMsgs; i++) {
                String message = "my-message-" + i;
                producer.send(message.getBytes());
            }
            producer.flush();

            // (1.a) start consumer again
            consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                    .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                    .receiverQueueSize(receiverQueueSize).subscriptionType(SubscriptionType.Shared).subscribe();

            // (2) try to consume messages: but will be able to consume number of messages = unAckedMessagesBufferSize
            List<Message<byte[]>> messages1 = receiveUntilBlockedOnUnackedMessages(consumer);

            // client should not receive all produced messages and should be blocked due to unack-messages
            Set<MessageIdImpl> redeliveryMessages = messages1.stream().map(m ->
                    (MessageIdImpl) m.getMessageId()).collect(Collectors.toSet());

            // (3) redeliver all consumed messages
            consumer.redeliverUnacknowledgedMessages(Sets.newHashSet(redeliveryMessages));

            Set<MessageIdImpl> messages2 = receiveUntilBlockedOnUnackedMessages(consumer).stream().map(m ->
                    (MessageIdImpl) m.getMessageId()).collect(Collectors.toCollection(HashSet::new));

            assertEquals(messages1.size(), messages2.size());
            // (4) Verify: redelivered all previous unacked-consumed messages
            messages2.removeAll(redeliveryMessages);
            assertEquals(messages2.size(), 0);
            producer.close();
            consumer.close();
            log.info().attr("method", methodName).log("Exiting test");
        } catch (Exception e) {
            fail();
        } finally {
            pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(unAckedMessages);
        }
    }

    @Test(timeOut = 100000)
    public void testPriorityConsumer() throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        Consumer<byte[]> consumer1 = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2").subscriptionName("my-subscriber-name")
                .subscriptionType(SubscriptionType.Shared).receiverQueueSize(5).priorityLevel(1).subscribe();

        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient(lookupUrl.toString(), 0); // Creates new client connection
        Consumer<byte[]> consumer2 = newPulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2").subscriptionName("my-subscriber-name")
                .subscriptionType(SubscriptionType.Shared).receiverQueueSize(5).priorityLevel(1).subscribe();

        @Cleanup
        PulsarClient newPulsarClient1 = newPulsarClient(lookupUrl.toString(), 0); // Creates new client connection
        Consumer<byte[]> consumer3 = newPulsarClient1.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2").subscriptionName("my-subscriber-name")
                .subscriptionType(SubscriptionType.Shared).receiverQueueSize(5).priorityLevel(1).subscribe();

        @Cleanup
        PulsarClient newPulsarClient2 = newPulsarClient(lookupUrl.toString(), 0); // Creates new client connection
        Consumer<byte[]> consumer4 = newPulsarClient2.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2").subscriptionName("my-subscriber-name")
                .subscriptionType(SubscriptionType.Shared).receiverQueueSize(5).priorityLevel(2).subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic2")
                .create();
        List<Future<MessageId>> futures = new ArrayList<>();

        // Asynchronously produce messages
        for (int i = 0; i < 15; i++) {
            final String message = "my-message-" + i;
            Future<MessageId> future = producer.sendAsync(message.getBytes());
            futures.add(future);
        }

        log.info("Waiting for async publish to complete");
        for (Future<MessageId> future : futures) {
            future.get();
        }

        for (int i = 0; i < 20; i++) {
            consumer1.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS);
            consumer2.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS);
        }

        /**
         * a. consumer1 and consumer2 now has more permits (as received and sent more permits) b. try to produce more
         * messages: which will again distribute among consumer1 and consumer2 and should not dispatch to consumer4
         *
         */
        for (int i = 0; i < 5; i++) {
            final String message = "my-message-" + i;
            Future<MessageId> future = producer.sendAsync(message.getBytes());
            futures.add(future);
        }

        Assert.assertNull(consumer4.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS));

        // Asynchronously acknowledge upto and including the last message
        producer.close();
        consumer1.close();
        consumer2.close();
        consumer3.close();
        consumer4.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    /**
     * <pre>
     * Verifies Dispatcher dispatches messages properly with shared-subscription consumers with combination of blocked
     * and unblocked consumers.
     *
     * 1. Dispatcher will have 5 consumers : c1, c2, c3, c4, c5.
     *      Out of which : c1,c2,c4,c5 will be blocked due to MaxUnackedMessages limit.
     * 2. So, dispatcher should moves round-robin and make sure it delivers unblocked consumer : c3
     * </pre>
     *
     * @throws Exception
     */
    @Test(timeOut = 30000)
    public void testSharedSamePriorityConsumer() throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        final int queueSize = 5;
        int maxUnAckMsgs = pulsar.getConfiguration().getMaxConcurrentLookupRequest();
        pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(queueSize);

        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://my-property/my-ns/my-topic2")
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        // Close the clients together: closing a client waits for its event loop to shut down
        List<PulsarClient> clients = new ArrayList<>();
        @Cleanup
        Closeable closeClients = () ->
                FutureUtil.waitForAll(clients.stream().map(PulsarClient::closeAsync).toList()).join();
        PulsarClient newPulsarClient = newPulsarClient(lookupUrl.toString(), 0); // Creates new client connection
        clients.add(newPulsarClient);
        Consumer<byte[]> c1 = newPulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2").subscriptionName("my-subscriber-name")
                .subscriptionType(SubscriptionType.Shared).receiverQueueSize(queueSize)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();

        PulsarClient newPulsarClient1 = newPulsarClient(lookupUrl.toString(), 0); // Creates new client connection
        clients.add(newPulsarClient1);
        Consumer<byte[]> c2 = newPulsarClient1.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2").subscriptionName("my-subscriber-name")
                .subscriptionType(SubscriptionType.Shared).receiverQueueSize(queueSize)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();
        List<Future<MessageId>> futures = new ArrayList<>();

        // Asynchronously produce messages
        final int totalPublishMessages = 500;
        for (int i = 0; i < totalPublishMessages; i++) {
            final String message = "my-message-" + i;
            Future<MessageId> future = producer.sendAsync(message.getBytes());
            futures.add(future);
        }

        log.info("Waiting for async publish to complete");
        for (Future<MessageId> future : futures) {
            future.get();
        }

        // let consumer1 and consumer2 consume messages up to the queue will be full
        List<Message<byte[]>> messages = receiveUntilBlockedOnUnackedMessages(c1);
        messages.addAll(receiveUntilBlockedOnUnackedMessages(c2));

        Assert.assertEquals(queueSize * 2, messages.size());

        // create new consumers with the same priority
        PulsarClient newPulsarClient2 = newPulsarClient(lookupUrl.toString(), 0); // Creates new client connection
        clients.add(newPulsarClient2);
        Consumer<byte[]> c3 = newPulsarClient2.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2").subscriptionName("my-subscriber-name")
                .subscriptionType(SubscriptionType.Shared).receiverQueueSize(queueSize)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();

        PulsarClient newPulsarClient3 = newPulsarClient(lookupUrl.toString(), 0); // Creates new client connection
        clients.add(newPulsarClient3);
        Consumer<byte[]> c4 = newPulsarClient3.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2").subscriptionName("my-subscriber-name")
                .subscriptionType(SubscriptionType.Shared).receiverQueueSize(queueSize)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();

        PulsarClient newPulsarClient4 = newPulsarClient(lookupUrl.toString(), 0); // Creates new client connection
        clients.add(newPulsarClient4);
        Consumer<byte[]> c5 = newPulsarClient4.newConsumer()
                .topic("persistent://my-property/my-ns/my-topic2").subscriptionName("my-subscriber-name")
                .subscriptionType(SubscriptionType.Shared).receiverQueueSize(queueSize)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();

        // c1 and c2 are blocked: so, let c3, c4 and c5 consume rest of the messages

        messages.addAll(receiveUntilBlockedOnUnackedMessages(c4));
        messages.addAll(receiveUntilBlockedOnUnackedMessages(c5));

        while (messages.size() < totalPublishMessages) {
            Message<byte[]> msg = c3.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS);
            if (msg != null) {
                messages.add(msg);
                c3.acknowledge(msg);
            } else {
                break;
            }
        }
        assertNull(c3.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS));

        // total messages must be consumed by all consumers
        Assert.assertEquals(messages.size(), totalPublishMessages);

        // Asynchronously acknowledge upto and including the last message
        producer.close();
        c1.close();
        c2.close();
        c3.close();
        c4.close();
        c5.close();
        pulsar.getConfiguration().setMaxUnackedMessagesPerConsumer(maxUnAckMsgs);
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000, dataProvider = "ackReceiptEnabled", groups = "quarantine")
    public void testRedeliveryFailOverConsumer(boolean ackReceiptEnabled) throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final int receiverQueueSize = 10;

        // Only subscribe consumer
        ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/unacked-topic").subscriptionName("subscriber-1")
                .receiverQueueSize(receiverQueueSize).subscriptionType(SubscriptionType.Failover)
                .isAckReceiptEnabled(ackReceiptEnabled)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://my-property/my-ns/unacked-topic")
                .create();

        // (1) send all message at once
        int consumeMsgInParts = 4;
        for (int i = 0; i < receiverQueueSize * 2; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }
        producer.flush();
        // (1.a) consume first consumeMsgInParts msgs and trigger redeliver
        Message<byte[]> msg;
        List<Message<byte[]>> messages1 = new ArrayList<>();
        for (int i = 0; i < consumeMsgInParts; i++) {
            //There is some detailed info about this case.
            //https://github.com/apache/pulsar/pull/15088#issuecomment-1113521990
            msg = consumer.receive();
            if (msg != null) {
                messages1.add(msg);
                consumer.acknowledge(msg);
                log.info("Received message: " + new String(msg.getData()));
            } else {
                break;
            }
        }
        assertEquals(messages1.size(), consumeMsgInParts);
        consumer.redeliverUnacknowledgedMessages();
        Thread.sleep(1000L);

        // (1.b) consume second consumeMsgInParts msgs and trigger redeliver
        messages1.clear();
        for (int i = 0; i < consumeMsgInParts; i++) {
            msg = consumer.receive();
            if (msg != null) {
                messages1.add(msg);
                consumer.acknowledge(msg);
                log.info("Received message: " + new String(msg.getData()));
            } else {
                break;
            }
        }
        assertEquals(messages1.size(), consumeMsgInParts);
        consumer.redeliverUnacknowledgedMessages();
        Thread.sleep(1000L);

        int remainingMsgs = (2 * receiverQueueSize) - (2 * consumeMsgInParts);
        messages1.clear();
        for (int i = 0; i < remainingMsgs; i++) {
            msg = consumer.receive();
            if (msg != null) {
                messages1.add(msg);
                consumer.acknowledge(msg);
                log.info("Received message: " + new String(msg.getData()));
            } else {
                break;
            }
        }
        assertEquals(messages1.size(), remainingMsgs);

        producer.close();
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");

    }

    @Test(timeOut = 10000)
    public void testFailReceiveAsyncOnConsumerClose() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        // (1) simple consumers
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/failAsyncReceive-1").subscriptionName("my-subscriber-name")
                .subscribe();
        consumer.close();
        // receive messages
        try {
            consumer.receiveAsync().get(1, TimeUnit.SECONDS);
            fail("it should have failed because consumer is already closed");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof PulsarClientException.AlreadyClosedException);
        }

        // (2) Partitioned-consumer
        int numPartitions = 4;
        TopicName topicName = TopicName.get("persistent://my-property/my-ns/failAsyncReceive-2");
        admin.topics().createPartitionedTopic(topicName.toString(), numPartitions);
        Consumer<byte[]> partitionedConsumer = pulsarClient.newConsumer().topic(topicName.toString())
                .subscriptionName("my-partitioned-subscriber").subscribe();
        partitionedConsumer.close();
        // receive messages
        try {
            partitionedConsumer.receiveAsync().get(1, TimeUnit.SECONDS);
            fail("it should have failed because consumer is already closed");
        } catch (ExecutionException e) {
            assertTrue(e.getCause() instanceof PulsarClientException.AlreadyClosedException);
        }

        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testECDSAEncryption() throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        String topicName = "persistent://my-property/my-ns/myecdsa-topic1-" + System.currentTimeMillis();

        class EncKeyReader implements CryptoKeyReader {

            final EncryptionKeyInfo keyInfo = new EncryptionKeyInfo();

            @Override
            public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> keyMeta) {
                String certFilePath = "./src/test/resources/certificate/public-key." + keyName;
                if (Files.isReadable(Paths.get(certFilePath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                        return keyInfo;
                    } catch (IOException e) {
                        Assert.fail("Failed to read certificate from " + certFilePath);
                    }
                } else {
                    Assert.fail("Certificate file " + certFilePath + " is not present or not readable.");
                }
                return null;
            }

            @Override
            public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> keyMeta) {
                String certFilePath = "./src/test/resources/certificate/private-key." + keyName;
                if (Files.isReadable(Paths.get(certFilePath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                        return keyInfo;
                    } catch (IOException e) {
                        Assert.fail("Failed to read certificate from " + certFilePath);
                    }
                } else {
                    Assert.fail("Certificate file " + certFilePath + " is not present or not readable.");
                }
                return null;
            }
        }

        final int totalMsg = 10;

        Set<String> messageSet = new HashSet<>();

        Consumer<byte[]> cryptoConsumer = pulsarClient.newConsumer()
                .topic(topicName).subscriptionName("my-subscriber-name")
                .cryptoKeyReader(new EncKeyReader()).subscribe();

        Consumer<byte[]> normalConsumer = pulsarClient.newConsumer()
                .topic(topicName).subscriptionName("my-subscriber-name-normal")
                .subscribe();

        Producer<byte[]> cryptoProducer = pulsarClient.newProducer()
                .topic(topicName).addEncryptionKey("client-ecdsa.pem")
                .compressionType(CompressionType.LZ4)
                .cryptoKeyReader(new EncKeyReader()).create();
        for (int i = 0; i < totalMsg; i++) {
            String message = "my-message-" + i;
            cryptoProducer.send(message.getBytes());
        }

        // admin api should be able to fetch compressed and encrypted message
        List<Message<byte[]>> msgs = admin.topics().peekMessages(topicName, "my-subscriber-name", 1);
        assertNotNull(msgs);

        Message<byte[]> msg;

        msg = normalConsumer.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS);
        // should not able to read message using normal message.
        assertNull(msg);

        for (int i = 0; i < totalMsg; i++) {
            msg = cryptoConsumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            String receivedMessage = new String(msg.getData());
            log.debug().attr("message", receivedMessage).log("Received message");
            String expectedMessage = "my-message-" + i;
            testMessageOrderAndDuplicates(messageSet, receivedMessage, expectedMessage);
        }

        // Acknowledge the consumption of all messages at once
        cryptoConsumer.acknowledgeCumulative(msg);
        cryptoConsumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testRSAEncryption() throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        String topicName = "persistent://my-property/my-ns/myrsa-topic1-" + System.currentTimeMillis();

        class EncKeyReader implements CryptoKeyReader {

            final EncryptionKeyInfo keyInfo = new EncryptionKeyInfo();

            @Override
            public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> keyMeta) {
                String certFilePath = "./src/test/resources/certificate/public-key." + keyName;
                if (Files.isReadable(Paths.get(certFilePath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                        return keyInfo;
                    } catch (IOException e) {
                        Assert.fail("Failed to read certificate from " + certFilePath);
                    }
                } else {
                    Assert.fail("Certificate file " + certFilePath + " is not present or not readable.");
                }
                return null;
            }

            @Override
            public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> keyMeta) {
                String certFilePath = "./src/test/resources/certificate/private-key." + keyName;
                if (Files.isReadable(Paths.get(certFilePath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                        return keyInfo;
                    } catch (IOException e) {
                        Assert.fail("Failed to read certificate from " + certFilePath);
                    }
                } else {
                    Assert.fail("Certificate file " + certFilePath + " is not present or not readable.");
                }
                return null;
            }
        }

        final int totalMsg = 10;

        Set<String> messageSet = new HashSet<>();
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/myrsa-topic1")
                .subscriptionName("my-subscriber-name").cryptoKeyReader(new EncKeyReader()).subscribe();
        Consumer<byte[]> normalConsumer = pulsarClient.newConsumer()
                .topic(topicName).subscriptionName("my-subscriber-name-normal")
                .subscribe();

        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://my-property/my-ns/myrsa-topic1")
                .addEncryptionKey("client-rsa.pem").cryptoKeyReader(new EncKeyReader()).create();
        Producer<byte[]> producer2 = pulsarClient.newProducer().topic("persistent://my-property/my-ns/myrsa-topic1")
                .addEncryptionKey("client-rsa.pem").cryptoKeyReader(new EncKeyReader()).create();
        Producer<byte[]> producer3 = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/myrsa-topic1")
                .addEncryptionKey("client-rsa-pkcs8.pem")
                .cryptoKeyReader(new EncKeyReader())
                .create();

        for (int i = 0; i < totalMsg; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }
        for (int i = totalMsg; i < totalMsg * 2; i++) {
            String message = "my-message-" + i;
            producer2.send(message.getBytes());
        }
        for (int i = totalMsg * 2; i < totalMsg * 3; i++) {
            String message = "my-message-" + i;
            producer3.send(message.getBytes());
        }

        MessageImpl<byte[]> msg;

        msg = (MessageImpl<byte[]>) normalConsumer.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS);
        // should not able to read message using normal message.
        assertNull(msg);

        for (int i = 0; i < totalMsg * 3; i++) {
            msg = (MessageImpl<byte[]>) consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            // verify that encrypted message contains encryption-context
            msg.getEncryptionCtx()
                    .orElseThrow(() -> new IllegalStateException("encryption-ctx not present for encrypted message"));
            String receivedMessage = new String(msg.getData());
            log.info().attr("message", receivedMessage).log("Received message");
            String expectedMessage = "my-message-" + i;
            testMessageOrderAndDuplicates(messageSet, receivedMessage, expectedMessage);
        }
        // Acknowledge the consumption of all messages at once
        consumer.acknowledgeCumulative(msg);
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }
    @SuppressWarnings("deprecation")

    @Test(timeOut = 100000)
    public void testCryptoWithChunking() throws Exception {
        final String topic = "persistent://my-property/my-ns/testCryptoWithChunking" + System.currentTimeMillis();
        final String ecdsaPublicKeyFile = "file:./src/test/resources/certificate/public-key.client-ecdsa.pem";
        final String ecdsaPrivateKeyFile = "file:./src/test/resources/certificate/private-key.client-ecdsa.pem";

        this.conf.setMaxMessageSize(1000);

        @Cleanup
        PulsarClient pulsarClient = newPulsarClient(lookupUrl.toString(), 0);

        @Cleanup
        Consumer<byte[]> consumer1 = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .defaultCryptoKeyReader(ecdsaPrivateKeyFile).subscribe();
        @Cleanup
        Producer<byte[]> producer1 = pulsarClient.newProducer().topic(topic)
                .enableChunking(true)
                .enableBatching(false)
                .addEncryptionKey("client-ecdsa.pem")
                .defaultCryptoKeyReader(ecdsaPublicKeyFile)
                .create();

        byte[] data = RandomUtils.nextBytes(5100);
        MessageId id = producer1.send(data);
        log.info().attr("id", id).log("Message Id");

        MessageImpl<byte[]> message;
        message = (MessageImpl<byte[]>) consumer1.receive();
        Assert.assertEquals(message.getData(), data);
        Assert.assertEquals(message.getEncryptionCtx().get().getKeys().size(), 1);

        this.conf.setMaxMessageSize(Commands.DEFAULT_MAX_MESSAGE_SIZE);
    }

    @Test(timeOut = 100000)
    public void testDefaultCryptoKeyReader() throws Exception {
        final String topic = "persistent://my-property/my-ns/default-crypto-key-reader" + System.currentTimeMillis();
        final String ecdsaPublicKeyFile = "file:./src/test/resources/certificate/public-key.client-ecdsa.pem";
        final String ecdsaPrivateKeyFile = "file:./src/test/resources/certificate/private-key.client-ecdsa.pem";
        final String ecdsaPublicKeyData = "data:application/x-pem-file;base64,LS0tLS1CRUdJTiBQVUJMSUMgS0VZLS0tLS0KTUlI"
                + "S01JR2pCZ2NxaGtqT1BRSUJNSUdYQWdFQk1Cd0dCeXFHU000OUFRRUNFUUQvLy8vOS8vLy8vLy8vLy8vLwovLy8vTURzRUVQLy8v"
                + "LzMvLy8vLy8vLy8vLy8vLy93RUVPaDFlY0VRZWZROTJDU1pQQ3p1WHRNREZRQUFEZzFOCmFXNW5hSFZoVVhVTXdEcEVjOUEyZVF"
                + "RaEJCWWY5MUtMaVpzdERDaGdmS1VzVzRiUFdzZzVXNi9yRThBdG9wTGQKN1hxREFoRUEvLy8vL2dBQUFBQjFvdzBia0RpaEZRSU"
                + "JBUU1pQUFUcktqNlJQSEdQTktjWktJT2NjTjR0Z0VOTQpuMWR6S2pMck1aVGtKNG9BYVE9PQotLS0tLUVORCBQVUJMSUMgS0VZ"
                + "LS0tLS0K";
        final String ecdsaPrivateKeyData = "data:application/x-pem-file;base64,LS0tLS1CRUdJTiBFQyBQQVJBTUVURVJTLS0tLS"
                + "0KTUlHWEFnRUJNQndHQnlxR1NNNDlBUUVDRVFELy8vLzkvLy8vLy8vLy8vLy8vLy8vTURzRUVQLy8vLzMvLy8vLwovLy8vLy8vL"
                + "y8vd0VFT2gxZWNFUWVmUTkyQ1NaUEN6dVh0TURGUUFBRGcxTmFXNW5hSFZoVVhVTXdEcEVjOUEyCmVRUWhCQllmOTFLTGlac3"
                + "REQ2hnZktVc1c0YlBXc2c1VzYvckU4QXRvcExkN1hxREFoRUEvLy8vL2dBQUFBQjEKb3cwYmtEaWhGUUlCQVE9PQotLS0tLUV"
                + "ORCBFQyBQQVJBTUVURVJTLS0tLS0KLS0tLS1CRUdJTiBFQyBQUklWQVRFIEtFWS0tLS0tCk1JSFlBZ0VCQkJEZXU5aGM4a092"
                + "TDNwbCtMWVNqTHE5b0lHYU1JR1hBZ0VCTUJ3R0J5cUdTTTQ5QVFFQ0VRRC8KLy8vOS8vLy8vLy8vLy8vLy8vLy9NRHNFRVAvL"
                + "y8vMy8vLy8vLy8vLy8vLy8vL3dFRU9oMWVjRVFlZlE5MkNTWgpQQ3p1WHRNREZRQUFEZzFOYVc1bmFIVmhVWFVNd0RwRWM5QT"
                + "JlUVFoQkJZZjkxS0xpWnN0RENoZ2ZLVXNXNGJQCldzZzVXNi9yRThBdG9wTGQ3WHFEQWhFQS8vLy8vZ0FBQUFCMW93MGJrRGl"
                + "oRlFJQkFhRWtBeUlBQk9zcVBwRTgKY1k4MHB4a29nNXh3M2kyQVEweWZWM01xTXVzeGxPUW5pZ0JwCi0tLS0tRU5EIEVDIFBSS"
                + "VZBVEUgS0VZLS0tLS0K";
        final String rsaPublicKeyFile = "file:./src/test/resources/certificate/public-key.client-rsa.pem";
        final String rsaPrivateKeyFile = "file:./src/test/resources/certificate/private-key.client-rsa.pem";
        final String rsaPublicKeyData = "data:application/x-pem-file;base64,LS0tLS1CRUdJTiBQVUJMSUMgS0VZLS0tLS0KTUlJQ"
                + "klqQU5CZ2txaGtpRzl3MEJBUUVGQUFPQ0FROEFNSUlCQ2dLQ0FRRUF0S1d3Z3FkblRZck9DditqMU1rVApXZlNIMHdDc0haWmNh"
                + "OXdBVzNxUDR1dWhsQnZuYjEwSmNGZjVaanpQOUJTWEsrdEhtSTh1b04zNjh2RXY2eWhVClJITTR5dVhxekN4enVBd2tRU28zOXJ"
                + "6WDhQR0M3cWRqQ043TERKM01ucWlCSXJVc1NhRVAxd3JOc0Ixa0krbzkKRVIxZTVPL3VFUEFvdFA5MzNoSFEwSjJoTUVla0hxTD"
                + "dzQmxKOThoNk5tc2ljRWFVa2FyZGswVE9YcmxrakMrYwpNZDhaYkdTY1BxSTlNMzhibW4zT0x4RlRuMXZ0aHB2blhMdkNtRzRNKz"
                + "Z4dFl0RCtucGNWUFp3MWkxUjkwZk1zCjdwcFpuUmJ2OEhjL0RGZE9LVlFJZ2FtNkNEZG5OS2dXN2M3SUJNclAwQUVtMzdIVHUw"
                + "TFNPalAyT0hYbHZ2bFEKR1FJREFRQUIKLS0tLS1FTkQgUFVCTElDIEtFWS0tLS0tCg==";
        final String rsaPrivateKeyData = "data:application/x-pem-file;base64,LS0tLS1CRUdJTiBSU0EgUFJJVkFURSBLRVktLS0tL"
                + "QpNSUlFb3dJQkFBS0NBUUVBdEtXd2dxZG5UWXJPQ3YrajFNa1RXZlNIMHdDc0haWmNhOXdBVzNxUDR1dWhsQnZuCmIxMEpjRmY1"
                + "Wmp6UDlCU1hLK3RIbUk4dW9OMzY4dkV2NnloVVJITTR5dVhxekN4enVBd2tRU28zOXJ6WDhQR0MKN3FkakNON0xESjNNbnFpQkl"
                + "yVXNTYUVQMXdyTnNCMWtJK285RVIxZTVPL3VFUEFvdFA5MzNoSFEwSjJoTUVlawpIcUw3c0JsSjk4aDZObXNpY0VhVWthcmRrMF"
                + "RPWHJsa2pDK2NNZDhaYkdTY1BxSTlNMzhibW4zT0x4RlRuMXZ0Cmhwdm5YTHZDbUc0TSs2eHRZdEQrbnBjVlBadzFpMVI5MGZNc"
                + "zdwcFpuUmJ2OEhjL0RGZE9LVlFJZ2FtNkNEZG4KTktnVzdjN0lCTXJQMEFFbTM3SFR1MExTT2pQMk9IWGx2dmxRR1FJREFRQUJB"
                + "b0lCQUFhSkZBaTJDN3UzY05yZgpBc3RZOXZWRExvTEl2SEZabGtCa3RqS1pEWW1WSXNSYitoU0NWaXdWVXJXTEw2N1I2K0l2NGV"
                + "nNERlVE9BeDAwCjhwbmNYS2daVHcyd0liMS9RalIvWS9SamxhQzhsa2RtUldsaTd1ZE1RQ1pWc3lodVNqVzZQajd2cjhZRTR3b2"
                + "oKRmhOaWp4RUdjZjl3V3JtTUpyemRuVFdRaVhCeW8rZVR2VVE5QlBnUEdyUmpzTVptVGtMeUFWSmZmMkRmeE81YgpJV0ZEWURKY"
                + "3lZQU1DSU1RdTd2eXMvSTUwb3U2aWxiMUNPNlFNNlo3S3BQZU9vVkZQd3R6Ymg4Y2Y5eE04VU5TCmo2Si9KbWRXaGdJMzRHUzNO"
                + "QTY4eFRRNlBWN3pqbmhDYytpY2NtM0pLeXpHWHdhQXBBWitFb2NlLzlqNFdLbXUKNUI0emlSMENnWUVBM2wvOU9IYmwxem15Vit"
                + "yUnhXT0lqL2kyclR2SHp3Qm5iblBKeXVlbUw1Vk1GZHBHb2RRMwp2d0h2eVFtY0VDUlZSeG1Yb2pRNFF1UFBIczNxcDZ3RUVGUE"
                + "NXeENoTFNUeGxVYzg1U09GSFdVMk85OWpWN3pJCjcrSk9wREsvTXN0c3g5bkhnWGR1SkYrZ2xURnRBM0xIOE9xeWx6dTJhRlBzc"
                + "HJ3S3VaZjk0UThDZ1lFQXovWngKYWtFRytQRU10UDVZUzI4Y1g1WGZqc0lYL1YyNkZzNi9zSDE2UWpVSUVkZEU1VDRmQ3Vva3hD"
                + "alNpd1VjV2htbApwSEVKNVM1eHAzVllSZklTVzNqUlczcXN0SUgxdHBaaXBCNitTMHpUdUptTEpiQTNJaVdFZzJydE10N1gxdUp"
                + "2CkEvYllPcWUwaE9QVHVYdVpkdFZaMG5NVEtrN0dHOE82VmtCSTdGY0NnWUVBa0RmQ21zY0pnczdKYWhsQldIbVgKekg5cHdlbS"
                + "tTUEtqSWMvNE5CNk4rZGdpa3gyUHAwNWhwUC9WaWhVd1lJdWZ2cy9MTm9nVllOUXJ0SGVwVW5yTgoyK1RtYkhiWmdOU3YxTGR4d"
                + "DgyVWZCN3kwRnV0S3U2bGhtWEh5TmVjaG8zRmk4c2loMFYwYWlTV21ZdUhmckFICkdhaXNrRVpLbzFpaVp2UVhKSXg5TzJNQ2dZ"
                + "QVRCZjByOWhUWU10eXh0YzZIMy9zZGQwMUM5dGhROGdEeTB5alAKMFRxYzBkTVNKcm9EcW1JV2tvS1lldzkvYmhGQTRMVzVUQ25"
                + "Xa0NBUGJIbU50RzRmZGZiWXdta0gvaGRuQTJ5MApqS2RscGZwOEdYZVVGQUdIR3gxN0ZBM3NxRnZnS1VoMGVXRWdSSFVMN3ZkUU"
                + "1WRkJnSlM5M283elFNOTRmTGdQCjZjT0I4d0tCZ0ZjR1Y0R2pJMld3OWNpbGxhQzU1NE12b1NqZjhCLyswNGtYekRPaDhpWUlJe"
                + "k85RVVpbDFqaksKSnZ4cDRobkx6VEtXYnV4M01FV3F1ckxrWWFzNkdwS0JqdytpTk9DYXI2WWRxV0dWcU0zUlV4N1BUVWFad2tL"
                + "eApVZFA2M0lmWTdpWkNJVC9RYnlIUXZJVWUyTWFpVm5IK3VseGRrSzZZNWU3Z3hjYmNrSUg0Ci0tLS0tRU5EIFJTQSBQUklWQVR"
                + "FIEtFWS0tLS0tCg==";
        final int numMsg = 10;

        Map<String, String> privateKeyFileMap = new HashMap<>();
        privateKeyFileMap.put("client-ecdsa.pem", ecdsaPrivateKeyFile);
        privateKeyFileMap.put("client-rsa.pem", rsaPrivateKeyFile);
        Map<String, String> privateKeyDataMap = new HashMap<>();
        privateKeyDataMap.put("client-ecdsa.pem", ecdsaPrivateKeyData);
        privateKeyDataMap.put("client-rsa.pem", rsaPrivateKeyData);

        Consumer<byte[]> consumer1 = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .defaultCryptoKeyReader(ecdsaPrivateKeyFile).subscribe();
        Consumer<byte[]> consumer2 = pulsarClient.newConsumer().topic(topic).subscriptionName("sub2")
                .defaultCryptoKeyReader(ecdsaPrivateKeyData).subscribe();
        Consumer<byte[]> consumer3 = pulsarClient.newConsumer().topic(topic).subscriptionName("sub3")
                .defaultCryptoKeyReader(privateKeyFileMap).subscribe();
        Consumer<byte[]> consumer4 = pulsarClient.newConsumer().topic(topic).subscriptionName("sub4")
                .defaultCryptoKeyReader(privateKeyDataMap).subscribe();

        Producer<byte[]> producer1 = pulsarClient.newProducer().topic(topic).addEncryptionKey("client-ecdsa.pem")
                .defaultCryptoKeyReader(ecdsaPublicKeyFile).create();
        Producer<byte[]> producer2 = pulsarClient.newProducer().topic(topic).addEncryptionKey("client-ecdsa.pem")
                .defaultCryptoKeyReader(ecdsaPublicKeyData).create();

        for (int i = 0; i < numMsg; i++) {
            producer1.send(("my-message-" + i).getBytes());
        }
        for (int i = numMsg; i < numMsg * 2; i++) {
            producer2.send(("my-message-" + i).getBytes());
        }

        producer1.close();
        producer2.close();

        for (Consumer<byte[]> consumer : Lists.newArrayList(consumer1, consumer2)) {
            MessageImpl<byte[]> msg = null;

            for (int i = 0; i < numMsg * 2; i++) {
                msg = (MessageImpl<byte[]>) consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                // verify that encrypted message contains encryption-context
                msg.getEncryptionCtx().orElseThrow(
                        () -> new IllegalStateException("encryption-ctx not present for encrypted message"));
                assertEquals(new String(msg.getData()), "my-message-" + i);
            }

            // Acknowledge the consumption of all messages at once
            consumer.acknowledgeCumulative(msg);
        }

        consumer1.unsubscribe();
        consumer2.unsubscribe();

        Producer<byte[]> producer3 = pulsarClient.newProducer().topic(topic).addEncryptionKey("client-rsa.pem")
                .defaultCryptoKeyReader(rsaPublicKeyFile).create();
        Producer<byte[]> producer4 = pulsarClient.newProducer().topic(topic).addEncryptionKey("client-rsa.pem")
                .defaultCryptoKeyReader(rsaPublicKeyData).create();

        for (int i = numMsg * 2; i < numMsg * 3; i++) {
            producer3.send(("my-message-" + i).getBytes());
        }
        for (int i = numMsg * 3; i < numMsg * 4; i++) {
            producer4.send(("my-message-" + i).getBytes());
        }

        producer3.close();
        producer4.close();

        for (Consumer<byte[]> consumer : Lists.newArrayList(consumer3, consumer4)) {
            MessageImpl<byte[]> msg = null;

            for (int i = 0; i < numMsg * 4; i++) {
                msg = (MessageImpl<byte[]>) consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                // verify that encrypted message contains encryption-context
                msg.getEncryptionCtx().orElseThrow(
                        () -> new IllegalStateException("encryption-ctx not present for encrypted message"));
                assertEquals(new String(msg.getData()), "my-message-" + i);
            }

            // Acknowledge the consumption of all messages at once
            consumer.acknowledgeCumulative(msg);
        }

        consumer3.unsubscribe();
        consumer4.unsubscribe();
    }

    @Test(timeOut = 100000, groups = "quarantine")
    public void testRedeliveryOfFailedMessages() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final String encryptionKeyName = "client-rsa.pem";
        final String encryptionKeyVersion = "1.0";
        Map<String, String> metadata = new HashMap<>();
        metadata.put("version", encryptionKeyVersion);
        class EncKeyReader implements CryptoKeyReader {
            final EncryptionKeyInfo keyInfo = new EncryptionKeyInfo();

            @Override
            public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> keyMeta) {
                String certFilePath = "./src/test/resources/certificate/public-key." + keyName;
                if (Files.isReadable(Paths.get(certFilePath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                        keyInfo.setMetadata(metadata);
                        return keyInfo;
                    } catch (IOException e) {
                        Assert.fail("Failed to read certificate from " + certFilePath);
                    }
                } else {
                    Assert.fail("Certificate file " + certFilePath + " is not present or not readable.");
                }
                return null;
            }

            @Override
            public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> keyMeta) {
                String certFilePath = "./src/test/resources/certificate/private-key." + keyName;
                if (Files.isReadable(Paths.get(certFilePath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                        keyInfo.setMetadata(metadata);
                        return keyInfo;
                    } catch (IOException e) {
                        Assert.fail("Failed to read certificate from " + certFilePath);
                    }
                } else {
                    Assert.fail("Certificate file " + certFilePath + " is not present or not readable.");
                }
                return null;
            }
        }

        class InvalidKeyReader implements CryptoKeyReader {

            @Override
            public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> keyMeta) {
                return null;
            }

            @Override
            public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> metadata) {
                return null;
            }
        }

        /*
         * Redelivery functionality guarantees that customer will get a chance to process the message again.
         * In case of shared subscription eventually every client will get a chance to process the message,
         * till one of them acks it.
         *
         * For client with Encryption enabled where in cases like a new production rollout or
         * a buggy client configuration, we might have a mismatch of consumers
         * - few which can decrypt, few which can't (due to errors or cryptoReader not configured).
         *
         * In that case eventually all messages should be acked as long as there is a single consumer
         * who can decrypt the message.
         *
         * Consumer 1 - Can decrypt message
         * Consumer 2 - Has invalid Reader configured.
         * Consumer 3 - Has no reader configured.
         *
         */

        String topicName = "persistent://my-property/my-ns/myrsa-topic1";

        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName)
                .addEncryptionKey(encryptionKeyName).compressionType(CompressionType.LZ4)
                .enableBatching(false)
                .cryptoKeyReader(new EncKeyReader()).create();

        // Creates new client connection
        @Cleanup
        PulsarClient newPulsarClient = newPulsarClient(lookupUrl.toString(), 0);
        Consumer<byte[]> consumer1 = newPulsarClient.newConsumer().topicsPattern(topicName)
                .subscriptionName("my-subscriber-name").cryptoKeyReader(new EncKeyReader())
                .subscriptionType(SubscriptionType.Shared).ackTimeout(1, TimeUnit.SECONDS).subscribe();

        // Creates new client connection
        @Cleanup
        PulsarClient newPulsarClient1 = newPulsarClient(lookupUrl.toString(), 0);
        Consumer<byte[]> consumer2 = newPulsarClient1.newConsumer().topicsPattern(topicName)
                .subscriptionName("my-subscriber-name").cryptoKeyReader(new InvalidKeyReader())
                .subscriptionType(SubscriptionType.Shared).ackTimeout(1, TimeUnit.SECONDS).subscribe();

        // Creates new client connection
        @Cleanup
        PulsarClient newPulsarClient2 = newPulsarClient(lookupUrl.toString(), 0);
        Consumer<byte[]> consumer3 = newPulsarClient2.newConsumer().topicsPattern(topicName)
                .subscriptionName("my-subscriber-name")
                .subscriptionType(SubscriptionType.Shared).ackTimeout(1, TimeUnit.SECONDS).subscribe();

        int numberOfMessages = 100;
        String message = "my-message";
        Set<String> messages = new HashSet<>(); // Since messages are in random order
        for (int i = 0; i < numberOfMessages; i++) {
            producer.send((message + i).getBytes());
        }

        // Consuming from consumer 2 and 3
        // no message should be returned since they can't decrypt the message
        Message m = consumer2.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertNull(m);
        m = consumer3.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertNull(m);

        // delay to reduce flakiness
        Thread.sleep(1000L);

        for (int i = 0; i < numberOfMessages; i++) {
            // All messages would be received by consumer 1
            m = consumer1.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertNotNull(m, "reading message index #" + i + " failed");
            messages.add(new String(m.getData()));
            consumer1.acknowledge(m);
        }

        // Consuming from consumer 2 and 3 again just to be sure
        // no message should be returned since they can't decrypt the message
        m = consumer2.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertNull(m);
        m = consumer3.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertNull(m);

        // checking if all messages were received
        for (int i = 0; i < numberOfMessages; i++) {
            assertTrue(messages.contains((message + i)));
        }

        consumer1.close();
        consumer2.close();
        consumer3.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testEncryptionFailure() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        class EncKeyReader implements CryptoKeyReader {

            final EncryptionKeyInfo keyInfo = new EncryptionKeyInfo();

            @Override
            public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> keyMeta) {
                String certFilePath = "./src/test/resources/certificate/public-key." + keyName;
                if (Files.isReadable(Paths.get(certFilePath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                        return keyInfo;
                    } catch (IOException e) {
                        log.error().attr("certificate", certFilePath).log("Failed to read certificate from");
                    }
                }
                return null;
            }

            @Override
            public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> keyMeta) {
                String certFilePath = "./src/test/resources/certificate/private-key." + keyName;
                if (Files.isReadable(Paths.get(certFilePath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                        return keyInfo;
                    } catch (IOException e) {
                        log.error().attr("certificate", certFilePath).log("Failed to read certificate from");
                    }
                }
                return null;
            }
        }

        final int totalMsg = 10;

        MessageImpl<byte[]> msg;
        Set<String> messageSet = new HashSet<>();
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic("persistent://my-property/my-ns/myenc-topic1").subscriptionName("my-subscriber-name")
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();

        // 1. Invalid key name
        try {
            @Cleanup
            Producer<byte[]> producer =
                    pulsarClient.newProducer().topic("persistent://my-property/my-ns/myenc-topic1")
                            .addEncryptionKey("client-non-existant-rsa.pem").cryptoKeyReader(new EncKeyReader())
                            .create();
            Assert.fail("Producer creation should not succeed if failing to read key");
        } catch (Exception e) {
            // ok
        }

        // 2. Producer with valid key name
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic("persistent://my-property/my-ns/myenc-topic1")
            .addEncryptionKey("client-rsa.pem")
            .cryptoKeyReader(new EncKeyReader())
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        for (int i = 0; i < totalMsg; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        // 3. KeyReder is not set by consumer
        // Receive should fail since key reader is not setup: the consumer drops every message the broker dispatches
        awaitAllMessagesDispatched(consumer);
        msg = (MessageImpl<byte[]>) consumer.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS);
        Assert.assertNull(msg, "Receive should have failed with no keyreader");

        // 4. Set consumer config to consume even if decryption fails
        consumer.close();
        consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/myenc-topic1")
                .subscriptionName("my-subscriber-name").cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();

        int msgNum = 0;
        try {
            // Receive should proceed and deliver encrypted message
            msg = (MessageImpl<byte[]>) consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            String receivedMessage = new String(msg.getData());
            String expectedMessage = "my-message-" + msgNum++;
            Assert.assertNotEquals(receivedMessage, expectedMessage, "Received encrypted message " + receivedMessage
                    + " should not match the expected message " + expectedMessage);
            // Verify that decryption failed since no CryptoKeyReader is configured
            Optional<EncryptionContext> encryptionCtx = msg.getEncryptionCtx();
            Assert.assertTrue(encryptionCtx.isPresent(), "EncryptionContext should be present for encrypted message");
            Assert.assertTrue(encryptionCtx.get().isEncrypted(),
                "isEncrypted should be true when no CryptoKeyReader is configured");
            consumer.acknowledgeCumulative(msg);
        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail("Failed to receive message even aftet ConsumerCryptoFailureAction.CONSUME is set.");
        }

        // 5. Set keyreader and failure action
        consumer.close();
        // Set keyreader
        consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/myenc-topic1")
                .subscriptionName("my-subscriber-name").cryptoFailureAction(ConsumerCryptoFailureAction.FAIL)
                .cryptoKeyReader(new EncKeyReader()).acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();

        for (int i = msgNum; i < totalMsg - 1; i++) {
            msg = (MessageImpl<byte[]>) consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            // verify that encrypted message contains encryption-context
            Optional<EncryptionContext> encryptionCtx = msg.getEncryptionCtx();
            EncryptionContext ctx = encryptionCtx
                    .orElseThrow(() -> new IllegalStateException("encryption-ctx not present for encrypted message"));
            // Verify that decryption succeeded since CryptoKeyReader is properly configured
            Assert.assertFalse(ctx.isEncrypted(),
                "isEncrypted should be false when CryptoKeyReader is properly configured and decryption succeeds");
            String receivedMessage = new String(msg.getData());
            log.debug().attr("message", receivedMessage).log("Received message");
            String expectedMessage = "my-message-" + i;
            testMessageOrderAndDuplicates(messageSet, receivedMessage, expectedMessage);
        }
        // Acknowledge the consumption of all messages at once
        consumer.acknowledgeCumulative(msg);
        consumer.close();

        // 6. Set consumer config to discard if decryption fails
        consumer = pulsarClient.newConsumer().topic("persistent://my-property/my-ns/myenc-topic1")
                .subscriptionName("my-subscriber-name").cryptoFailureAction(ConsumerCryptoFailureAction.DISCARD)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscribe();

        // Receive should proceed and discard encrypted messages: the consumer acks the messages it discards
        Consumer<byte[]> discardingConsumer = consumer;
        Awaitility.await().untilAsserted(() -> assertEquals(getMsgBacklog(discardingConsumer), 0));
        msg = (MessageImpl<byte[]>) consumer.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS);
        Assert.assertNull(msg, "Message received even aftet ConsumerCryptoFailureAction.DISCARD is set.");

        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testEncryptionConsumerWithoutCryptoReader() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final String encryptionKeyName = "client-rsa.pem";
        final String encryptionKeyVersion = "1.0";
        Map<String, String> metadata = new HashMap<>();
        metadata.put("version", encryptionKeyVersion);
        class EncKeyReader implements CryptoKeyReader {
            final EncryptionKeyInfo keyInfo = new EncryptionKeyInfo();

            @Override
            public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> keyMeta) {
                String certFilePath = "./src/test/resources/certificate/public-key." + keyName;
                if (Files.isReadable(Paths.get(certFilePath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                        keyInfo.setMetadata(metadata);
                        return keyInfo;
                    } catch (IOException e) {
                        Assert.fail("Failed to read certificate from " + certFilePath);
                    }
                } else {
                    Assert.fail("Certificate file " + certFilePath + " is not present or not readable.");
                }
                return null;
            }

            @Override
            public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> keyMeta) {
                String certFilePath = "./src/test/resources/certificate/private-key." + keyName;
                if (Files.isReadable(Paths.get(certFilePath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                        keyInfo.setMetadata(metadata);
                        return keyInfo;
                    } catch (IOException e) {
                        Assert.fail("Failed to read certificate from " + certFilePath);
                    }
                } else {
                    Assert.fail("Certificate file " + certFilePath + " is not present or not readable.");
                }
                return null;
            }
        }

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic("persistent://my-property/my-ns/myrsa-topic1")
                .addEncryptionKey(encryptionKeyName).compressionType(CompressionType.LZ4)
                .cryptoKeyReader(new EncKeyReader()).create();

        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topicsPattern("persistent://my-property/my-ns/myrsa-topic1")
                .subscriptionName("my-subscriber-name").cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME)
                .subscribe();

        String message = "my-message";
        producer.send(message.getBytes());

        TopicMessageImpl<byte[]> msg =
                (TopicMessageImpl<byte[]>) consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        // Verify that decryption failed since no CryptoKeyReader is configured for the consumer
        Optional<EncryptionContext> encryptionCtx = msg.getEncryptionCtx();
        Assert.assertTrue(encryptionCtx.isPresent(), "EncryptionContext should be present for encrypted message");
        Assert.assertTrue(encryptionCtx.get().isEncrypted(),
            "isEncrypted should be true when consumer has no CryptoKeyReader configured");

        String receivedMessage = decryptMessage(msg, encryptionKeyName, new EncKeyReader());
        assertEquals(message, receivedMessage);

        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    private String decryptMessage(TopicMessageImpl<byte[]> msg,
                                  String encryptionKeyName,
                                  CryptoKeyReader reader) throws Exception {
        Optional<EncryptionContext> ctx = msg.getEncryptionCtx();
        Assert.assertTrue(ctx.isPresent());
        EncryptionContext encryptionCtx = ctx
                .orElseThrow(() -> new IllegalStateException("encryption-ctx not present for encrypted message"));

        Map<String, EncryptionKey> keys = encryptionCtx.getKeys();
        assertEquals(keys.size(), 1);
        EncryptionKey encryptionKey = keys.get(encryptionKeyName);
        byte[] dataKey = encryptionKey.getKeyValue();
        Map<String, String> metadata = encryptionKey.getMetadata();
        String version = metadata.get("version");
        assertEquals(version, "1.0");

        CompressionType compressionType = encryptionCtx.getCompressionType();
        int uncompressedSize = encryptionCtx.getUncompressedMessageSize();
        byte[] encrParam = encryptionCtx.getParam();
        String encAlgo = encryptionCtx.getAlgorithm();
        int batchSize = encryptionCtx.getBatchSize().orElse(0);

        ByteBuffer payloadBuf = ByteBuffer.wrap(msg.getData());
        // try to decrypt use default MessageCryptoBc
        MessageCrypto<MessageMetadata, MessageMetadata> crypto =
                new MessageCryptoBc("test", false);

        MessageMetadata messageMetadata = new MessageMetadata()
                .setEncryptionParam(encrParam)
                .setProducerName("test")
                .setSequenceId(123)
                .setPublishTime(12333453454L)
                .setCompression(CompressionCodecProvider.convertToWireProtocol(compressionType))
                .setUncompressedSize(uncompressedSize);
        messageMetadata.addEncryptionKey()
                .setKey(encryptionKeyName)
                .setValue(dataKey);
        if (encAlgo != null) {
            messageMetadata.setEncryptionAlgo(encAlgo);
        }

        ByteBuffer decryptedPayload = ByteBuffer.allocate(crypto.getMaxOutputSize(payloadBuf.remaining()));
        crypto.decrypt(() -> messageMetadata, payloadBuf, decryptedPayload, reader);

        // try to uncompress
        CompressionCodec codec = CompressionCodecProvider.getCompressionCodec(compressionType);
        ByteBuf uncompressedPayload = codec.decode(Unpooled.wrappedBuffer(decryptedPayload), uncompressedSize);

        if (batchSize > 0) {
            SingleMessageMetadata singleMessageMetadata = new SingleMessageMetadata();
            uncompressedPayload = Commands.deSerializeSingleMessageInBatch(uncompressedPayload,
                    singleMessageMetadata, 0, batchSize);
        }

        byte[] data = new byte[uncompressedPayload.readableBytes()];
        uncompressedPayload.readBytes(data);
        uncompressedPayload.release();
        return new String(data);
    }

    @Test(timeOut = 100000)
    public void testConsumerSubscriptionInitialize() throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        String topicName = "persistent://my-property/my-ns/test-subscription-initialize-topic";

        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topicName)
            .create();

        // 1, produce 5 messages
        for (int i = 0; i < 5; i++) {
            final String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        // 2, create consumer
        Consumer<byte[]> defaultConsumer = pulsarClient.newConsumer().topic(topicName)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscriptionName("test-subscription-default").subscribe();
        Consumer<byte[]> latestConsumer = pulsarClient.newConsumer().topic(topicName)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscriptionName("test-subscription-latest")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Latest).subscribe();
        Consumer<byte[]> earliestConsumer = pulsarClient.newConsumer().topic(topicName)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).subscriptionName("test-subscription-earliest")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();

        // 3, produce 5 messages more
        for (int i = 5; i < 10; i++) {
            final String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        // 4, verify consumer get right message.
        assertEquals(defaultConsumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getData(),
                "my-message-5".getBytes());
        assertEquals(latestConsumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getData(),
                "my-message-5".getBytes());
        assertEquals(earliestConsumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getData(),
                "my-message-0".getBytes());

        defaultConsumer.close();
        latestConsumer.close();
        earliestConsumer.close();
        producer.close();

        admin.topics().delete(topicName, true);

        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testConsumerImplHasMessageAvailableDoesNotThrowBeforeReceive() throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        String topicName = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/has-message-available");

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .enableBatching(false)
                .create();
        producer.send("existing-message".getBytes(UTF_8));

        // hasMessageAvailable is exposed by ConsumerImpl, not the Consumer public API.
        @Cleanup
        ConsumerImpl<byte[]> latestConsumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName("test-has-message-available-latest")
                .receiverQueueSize(0)
                .subscribe();
        assertThat(latestConsumer.hasMessageAvailableAsync())
                .succeedsWithin(Duration.ofSeconds(10))
                .isEqualTo(false);
        assertThatCode(latestConsumer::hasMessageAvailable)
                .doesNotThrowAnyException();
        assertFalse(latestConsumer.hasMessageAvailable());

        @Cleanup
        ConsumerImpl<byte[]> earliestConsumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName("test-has-message-available-earliest")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .receiverQueueSize(0)
                .subscribe();
        assertThat(earliestConsumer.hasMessageAvailableAsync())
                .succeedsWithin(Duration.ofSeconds(10))
                .isEqualTo(true);
        assertThatCode(earliestConsumer::hasMessageAvailable)
                .doesNotThrowAnyException();
        assertTrue(earliestConsumer.hasMessageAvailable());

        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testReaderHasMessageAvailableDoesNotThrowBeforeRead() throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        String topicName = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/reader-has-message-available");

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .enableBatching(false)
                .create();
        producer.send("existing-message".getBytes(UTF_8));

        @Cleanup
        Reader<byte[]> latestReader = pulsarClient.newReader()
                .topic(topicName)
                .startMessageId(MessageId.latest)
                .receiverQueueSize(0)
                .create();
        assertThat(latestReader.hasMessageAvailableAsync())
                .succeedsWithin(Duration.ofSeconds(10))
                .isEqualTo(false);
        assertThatCode(latestReader::hasMessageAvailable)
                .doesNotThrowAnyException();
        assertFalse(latestReader.hasMessageAvailable());

        @Cleanup
        Reader<byte[]> earliestReader = pulsarClient.newReader()
                .topic(topicName)
                .startMessageId(MessageId.earliest)
                .receiverQueueSize(0)
                .create();
        assertThat(earliestReader.hasMessageAvailableAsync())
                .succeedsWithin(Duration.ofSeconds(10))
                .isEqualTo(true);
        assertThatCode(earliestReader::hasMessageAvailable)
                .doesNotThrowAnyException();
        assertTrue(earliestReader.hasMessageAvailable());

        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testHasMessageAvailableDoesNotThrowOnEmptyTopic() throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        String topicName = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/empty-has-message-available");

        @Cleanup
        ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName("test-empty-has-message-available")
                .receiverQueueSize(0)
                .subscribe();
        assertThat(consumer.hasMessageAvailableAsync())
                .succeedsWithin(Duration.ofSeconds(10))
                .isEqualTo(false);
        assertThatCode(consumer::hasMessageAvailable)
                .doesNotThrowAnyException();
        assertFalse(consumer.hasMessageAvailable());

        @Cleanup
        Reader<byte[]> latestReader = pulsarClient.newReader()
                .topic(topicName)
                .startMessageId(MessageId.latest)
                .receiverQueueSize(0)
                .create();
        assertThat(latestReader.hasMessageAvailableAsync())
                .succeedsWithin(Duration.ofSeconds(10))
                .isEqualTo(false);
        assertThatCode(latestReader::hasMessageAvailable)
                .doesNotThrowAnyException();
        assertFalse(latestReader.hasMessageAvailable());

        @Cleanup
        Reader<byte[]> earliestReader = pulsarClient.newReader()
                .topic(topicName)
                .startMessageId(MessageId.earliest)
                .receiverQueueSize(0)
                .create();
        assertThat(earliestReader.hasMessageAvailableAsync())
                .succeedsWithin(Duration.ofSeconds(10))
                .isEqualTo(false);
        assertThatCode(earliestReader::hasMessageAvailable)
                .doesNotThrowAnyException();
        assertFalse(earliestReader.hasMessageAvailable());

        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testMultiTopicsConsumerImplPauseForPartitionNumberChange() throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        String topicName = "persistent://my-property/my-ns/partition-topic";

        admin.topics().createPartitionedTopic(topicName, 1);


        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .enableBatching(false)
                .autoUpdatePartitionsInterval(2, TimeUnit.SECONDS)
                .create();

        // 1. produce 5 messages
        for (int i = 0; i < 5; i++) {
            final String message = "my-message-" + i;
            producer.send(message.getBytes(UTF_8));
        }

        final int receiverQueueSize = 1;
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .receiverQueueSize(receiverQueueSize)
                .autoUpdatePartitionsInterval(2, TimeUnit.SECONDS)
                .subscriptionName("test-multi-topic-consumer").subscribe();

        int counter = 0;
        for (; counter < 5 - receiverQueueSize; counter++) {
            assertEquals(consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getData(),
                    ("my-message-" + counter).getBytes());
        }

        // 2. pause multi-topic consumer. The last receive made room for message 4, and the internal consumer of
        // partition 0 gives the broker a permit back when it hands message 4 over, unless it is already paused. A
        // pause doesn't take back the permits the broker has, so wait for that permit: the pause then always comes
        // after the hand-over
        ConsumerImpl<?> partition0Consumer = ((MultiTopicsConsumerImpl<?>) consumer).getConsumers().get(0);
        Awaitility.await().untilAsserted(
                () -> assertEquals(getBrokerConsumer(partition0Consumer).getAvailablePermits(), 1));
        consumer.pause();

        // 3. update partition
        admin.topics().updatePartitionedTopic(topicName, 3);

        // 4. wait for client to update partitions
        Awaitility.await().until(() -> ((MultiTopicsConsumerImpl) consumer).getConsumers().size() == 3);

        // 5. produce 5 more messages: partition 0 gets at least one of them, whether or not the producer has seen the
        // new partitions yet
        for (int i = 5; i < 10; i++) {
            final String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        // 6. empty receiver queue
        for (int i = 0; i < receiverQueueSize; i++) {
            assertEquals(consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getData(),
                ("my-message-" + counter++).getBytes());
        }
        // and receive the message that the permit of partition 0 lets the broker dispatch
        Message<byte[]> permittedMessage = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertNotNull(permittedMessage);
        assertEquals(permittedMessage.getTopicName(), partition0Consumer.getTopic());
        counter++;

        // 7. should not consume any more messages: the paused consumers, including the ones for the new partitions,
        // give the broker no permits
        awaitNoPermitsAtBroker((MultiTopicsConsumerImpl<?>) consumer);
        assertNull(consumer.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS));


        // 8. resume multi-topic consumer
        consumer.resume();

        // 9. continue to consume
        while (counter < 10) {
            assertNotNull(consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            counter++;
        }
        // every message was dispatched once, so no more arrive
        awaitAllMessagesDispatched(consumer);
        assertNull(consumer.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS));
        assertEquals(counter, 10);

        producer.close();
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testMultiTopicsConsumerImplPauseForManualSubscription() throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        String topicNameBase = "persistent://my-property/my-ns/my-topic-";


        Producer<byte[]> producer1 = pulsarClient.newProducer()
            .topic(topicNameBase + "1")
            .enableBatching(false)
            .create();
        Producer<byte[]> producer2 = pulsarClient.newProducer()
            .topic(topicNameBase + "2")
            .enableBatching(false)
            .create();
        Producer<byte[]> producer3 = pulsarClient.newProducer()
            .topic(topicNameBase + "3")
            .enableBatching(false)
            .create();

        int receiverQueueSize = 6;
        // 1. produce fewer messages per topic than half the receiver queue. An internal consumer asks the broker for
        // more messages once it has handed half its receiver queue over to the multi-topics consumer, so none asks
        // for more before the pause, whether the pause lands before or after the hand-overs
        int messagesBeforePause = receiverQueueSize / 2 - 1;
        for (int i = 0; i < messagesBeforePause; i++) {
            final String message = "my-message-" + i;
            producer1.send(message.getBytes(UTF_8));
            producer2.send(message.getBytes(UTF_8));
            producer3.send(message.getBytes(UTF_8));
        }

        Consumer<byte[]> consumer = pulsarClient
            .newConsumer()
            .topics(Lists.newArrayList(topicNameBase + "1", topicNameBase + "2"))
            .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
            .receiverQueueSize(receiverQueueSize)
            .subscriptionName("test-multi-topic-consumer")
            .subscribe();

        // 2. pause multi-topic consumer
        consumer.pause();

        // 3. manually add the third consumer
        ((MultiTopicsConsumerImpl) consumer).subscribeAsync(topicNameBase + "3", true).join();

        // 4. produce 5 more messages per topic
        for (int i = messagesBeforePause; i < messagesBeforePause + 5; i++) {
            final String message = "my-message-" + i;
            producer1.send(message.getBytes(UTF_8));
            producer2.send(message.getBytes(UTF_8));
            producer3.send(message.getBytes(UTF_8));
        }

        // 5. empty receiver queues: the initial permits of each of the first two consumers let the broker dispatch
        // a receiver queue of messages to it
        int counter = 0;
        for (int i = 0; i < 2 * receiverQueueSize; i++) {
            assertThat(new String(consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getData(), UTF_8))
                .startsWith("my-message-");
            counter++;
        }

        // 6. should not consume any messages: the paused consumers, including the one added manually, give the broker
        // no permits
        awaitNoPermitsAtBroker((MultiTopicsConsumerImpl<?>) consumer);
        assertNull(consumer.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS));

        // 7. resume multi-topic consumer
        consumer.resume();

        // 8. continue to consume
        int totalMessages = 3 * (messagesBeforePause + 5);
        while (counter < totalMessages) {
            assertNotNull(consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
            counter++;
        }
        // every message was dispatched once, so no more arrive
        awaitAllMessagesDispatched(consumer);
        assertNull(consumer.receive(RECEIVE_TIMEOUT_SHORT_MILLIS, TimeUnit.MILLISECONDS));
        assertEquals(counter, totalMessages);

        producer1.close();
        producer2.close();
        producer3.close();
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testFlushBatchEnabled() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        Consumer<byte[]> consumer = pulsarClient.newConsumer()
            .topic("persistent://my-property/my-ns/test-flush-enabled")
            .subscriptionName("my-subscriber-name").subscribe();

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/test-flush-enabled")
                .enableBatching(true)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .batchingMaxMessages(10000);

        try (Producer<byte[]> producer = producerBuilder.create()) {
            for (int i = 0; i < 10; i++) {
                String message = "my-message-" + i;
                producer.sendAsync(message.getBytes());
            }
            producer.flush();
        }

        Message<byte[]> msg = null;
        Set<String> messageSet = new HashSet<>();
        for (int i = 0; i < 10; i++) {
            msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            String receivedMessage = new String(msg.getData());
            log.debug().attr("message", receivedMessage).log("Received message");
            String expectedMessage = "my-message-" + i;
            testMessageOrderAndDuplicates(messageSet, receivedMessage, expectedMessage);
        }
        // Acknowledge the consumption of all messages at once
        consumer.acknowledgeCumulative(msg);
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000)
    public void testFlushBatchDisabled() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        Consumer<byte[]> consumer = pulsarClient.newConsumer()
            .topic("persistent://my-property/my-ns/test-flush-disabled")
                .startMessageIdInclusive()
            .subscriptionName("my-subscriber-name").subscribe();

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .topic("persistent://my-property/my-ns/test-flush-disabled")
                .enableBatching(false);

        try (Producer<byte[]> producer = producerBuilder.create()) {
            for (int i = 0; i < 10; i++) {
                String message = "my-message-" + i;
                producer.sendAsync(message.getBytes());
            }
            producer.flush();
        }

        Message<byte[]> msg = null;
        Set<String> messageSet = new HashSet<>();
        for (int i = 0; i < 10; i++) {
            msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            String receivedMessage = new String(msg.getData());
            log.debug().attr("message", receivedMessage).log("Received message");
            String expectedMessage = "my-message-" + i;
            testMessageOrderAndDuplicates(messageSet, receivedMessage, expectedMessage);
        }
        // Acknowledge the consumption of all messages at once
        consumer.acknowledgeCumulative(msg);
        consumer.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    // Issue 1452: https://github.com/apache/pulsar/issues/1452
    // reachedEndOfTopic should be called only once if a topic has been terminated before subscription
    @SuppressWarnings("rawtypes")
    @Test(timeOut = 100000)
    public void testReachedEndOfTopic() throws Exception {
        String topicName = "persistent://my-property/my-ns/testReachedEndOfTopic";
        Producer producer = pulsarClient.newProducer()
            .topic(topicName)
            .enableBatching(false).create();
        producer.close();

        admin.topics().terminateTopicAsync(topicName).get();

        CountDownLatch latch = new CountDownLatch(2);
        @SuppressWarnings("unchecked") Consumer consumer = pulsarClient.newConsumer()
            .topic(topicName)
            .subscriptionName("my-subscriber-name")
            .messageListener(new MessageListener() {
                @Override
                public void reachedEndOfTopic(Consumer consumer) {
                    log.info().attr("reachedEndOfTopic", methodName).log("called reachedEndOfTopic");
                    latch.countDown();
                }

                @Override
                public void received(Consumer consumer, Message message) {
                    // do nothing
                }
            })
            .subscribe();

        assertFalse(latch.await(1, TimeUnit.SECONDS));
        assertEquals(latch.getCount(), 1);
        consumer.close();
    }

    /**
     * This test verifies that broker activates fail-over consumer by considering priority-level as well.
     *
     * <pre>
     * 1. Start two failover consumer with same priority level,
     * broker selects consumer based on name-sorting (consumer1).
     * 2. Switch non-active consumer to active (consumer2): by giving it higher priority
     * Partitioned-topic with 9 partitions:
     * 1. C1 (priority=1)
     * 2. C2,C3,C4 (priority=0)
     * So, broker should evenly distribute C2,C3,C4 active consumers among 9 partitions.
     * </pre>
     *
     * @throws Exception
     */
    @Test(timeOut = 100000)
    public void testFailOverConsumerPriority() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final String topicName = "persistent://my-property/my-ns/priority-topic";
        final String subscriptionName = "my-sub";
        final int noOfPartitions = 9;

        // create partitioned topic
        admin.topics().createPartitionedTopic(topicName, noOfPartitions);

        // Only subscribe consumer
        Consumer<byte[]> consumer1 = pulsarClient.newConsumer().topic(topicName).subscriptionName(subscriptionName)
                .consumerName("aaa").subscriptionType(SubscriptionType.Failover)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).priorityLevel(1).subscribe();

        ConsumerBuilder<byte[]> consumerBuilder = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName(subscriptionName).consumerName("bbb1").subscriptionType(SubscriptionType.Failover)
                .acknowledgmentGroupTime(0, TimeUnit.SECONDS).priorityLevel(1);

        Consumer<byte[]> consumer2 = consumerBuilder.subscribe();

        AtomicInteger consumer1Count = new AtomicInteger(0);
        admin.topics().getPartitionedStats(topicName, true).getPartitions().forEach((p, stats) -> {
            String activeConsumerName = stats.getSubscriptions().entrySet().iterator()
                    .next().getValue().getActiveConsumerName();
            if (activeConsumerName.equals("aaa")) {
                consumer1Count.incrementAndGet();
            }
        });

        // validate even distribution among two consumers
        assertNotEquals(consumer1Count, noOfPartitions);

        consumer2.close();
        consumer2 = consumerBuilder.priorityLevel(0).subscribe();
        Consumer<byte[]> consumer3 = consumerBuilder.consumerName("bbb2").priorityLevel(0).subscribe();
        Consumer<byte[]> consumer4 = consumerBuilder.consumerName("bbb3").priorityLevel(0).subscribe();
        Consumer<byte[]> consumer5 = consumerBuilder.consumerName("bbb4").priorityLevel(1).subscribe();

        Integer evenDistributionCount = noOfPartitions / 3;
        retryStrategically((test) -> {
            try {
                Map<String, Integer> subsCount = new HashMap<>();
                admin.topics().getPartitionedStats(topicName, true).getPartitions().forEach((p, stats) -> {
                    String activeConsumerName = stats.getSubscriptions().entrySet().iterator().next()
                            .getValue().getActiveConsumerName();
                    subsCount.compute(activeConsumerName, (k, v) -> v != null ? v + 1 : 1);
                });
                return subsCount.size() == 3 && subsCount.get("bbb1").equals(evenDistributionCount)
                        && subsCount.get("bbb2").equals(evenDistributionCount)
                        && subsCount.get("bbb3").equals(evenDistributionCount);

            } catch (PulsarAdminException e) {
                // Ok
            }
            return false;
        }, 5, 100);

        Map<String, Integer> subsCount = new HashMap<>();
        admin.topics().getPartitionedStats(topicName, true).getPartitions().forEach((p, stats) -> {
            String activeConsumerName = stats.getSubscriptions().entrySet().iterator()
                    .next().getValue().getActiveConsumerName();
            subsCount.compute(activeConsumerName, (k, v) -> v != null ? v + 1 : 1);
        });
        assertEquals(subsCount.size(), 3);
        assertEquals(subsCount.get("bbb1"), evenDistributionCount);
        assertEquals(subsCount.get("bbb2"), evenDistributionCount);
        assertEquals(subsCount.get("bbb3"), evenDistributionCount);

        consumer1.close();
        consumer2.close();
        consumer3.close();
        consumer4.close();
        consumer5.close();
        log.info().attr("method", methodName).log("Exiting test");
    }

    /**
     * This test verifies Producer and Consumer of PartitionedTopic with 1 partition works well.
     *
     * <pre>
     * 1. create producer/consumer with both original name and PARTITIONED_TOPIC_SUFFIX.
     * 2. verify producer/consumer could produce/consume messages from same underline persistent topic.
     * </pre>
     *
     * @throws Exception
     */
    @Test(timeOut = 100000)
    public void testPartitionedTopicWithOnePartition() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final String topicName = "persistent://my-property/my-ns/one-partitioned-topic";
        final String subscriptionName = "my-sub-";

        // create partitioned topic
        admin.topics().createPartitionedTopic(topicName, 1);
        assertEquals(admin.topics().getPartitionedTopicMetadata(topicName).partitions, 1);

        @Cleanup
        Consumer<byte[]> consumer1 = pulsarClient.newConsumer()
            .topic(topicName)
            .subscriptionName(subscriptionName + 1)
            .consumerName("aaa")
            .subscribe();
        log.info().attr("topic", consumer1.getTopic()).log("Consumer1 created. topic");

        @Cleanup
        Consumer<byte[]> consumer2 = pulsarClient.newConsumer()
            .topic(topicName + PARTITIONED_TOPIC_SUFFIX + 0)
            .subscriptionName(subscriptionName + 2)
            .consumerName("bbb")
            .subscribe();
        log.info().attr("topic", consumer2.getTopic()).log("Consumer2 created. topic");

        @Cleanup
        Producer<byte[]> producer1 = pulsarClient.newProducer()
            .topic(topicName)
            .enableBatching(false)
            .create();
        log.info().attr("topic", producer1.getTopic()).log("Producer1 created. topic");

        @Cleanup
        Producer<byte[]> producer2 = pulsarClient.newProducer()
            .topic(topicName + PARTITIONED_TOPIC_SUFFIX + 0)
            .enableBatching(false)
            .create();
        log.info().attr("topic", producer2.getTopic()).log("Producer2 created. topic");

        final int numMessages = 10;
        for (int i = 0; i < numMessages; i++) {
            producer1.newMessage()
                .value(("one-partitioned-topic-value-producer1-" + i).getBytes(UTF_8))
                .send();

            producer2.newMessage()
                .value(("one-partitioned-topic-value-producer2-" + i).getBytes(UTF_8))
                .send();
        }

        for (int i = 0; i < numMessages * 2; i++) {
            Message<byte[]> msg = consumer1.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS);
            assertNotNull(msg);
            log.info().attr("message", new String(msg.getValue(), UTF_8)).log("Consumer1 Received message ' '");

            msg = consumer2.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS);
            assertNotNull(msg);
            log.info().attr("message", new String(msg.getValue(), UTF_8)).log("Consumer2 Received message ' '");
        }

        assertNull(consumer1.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS));
        assertNull(consumer2.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS));

        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000, dataProvider = "variationsForExpectedPos")
    public void testConsumerStartMessageIdAtExpectedPos(boolean batching, boolean startInclusive, int numOfMessages)
            throws Exception {
        final String topicName = "persistent://my-property/my-ns/ConsumerStartMessageIdAtExpectedPos";
        final int resetIndex = new Random().nextInt(numOfMessages); // Choose some random index to reset
        final int firstMessage = startInclusive ? resetIndex : resetIndex + 1; // First message of reset

        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .enableBatching(batching)
                .create();

        CountDownLatch latch = new CountDownLatch(numOfMessages);

        final AtomicReference<MessageId> resetPos = new AtomicReference<>();

        for (int i = 0; i < numOfMessages; i++) {

            final int j = i;

            producer.sendAsync(String.format("msg num %d", i).getBytes())
                    .thenCompose(messageId -> FutureUtils.value(Pair.of(j, messageId)))
                    .whenComplete((p, e) -> {
                        if (e != null) {
                            fail("send msg failed due to " + e.getMessage());
                        } else {
                            log.info().attr("id", p.getRight()).log("send msg with id");
                            if (p.getLeft() == resetIndex) {
                                resetPos.set(p.getRight());
                            }
                        }
                        latch.countDown();
                    });
        }

        latch.await();

        ConsumerBuilder<byte[]> consumerBuilder = pulsarClient.newConsumer()
                .topic(topicName);

        if (startInclusive) {
            consumerBuilder.startMessageIdInclusive();
        }

        Consumer<byte[]> consumer = consumerBuilder.subscriptionName("my-subscriber-name").subscribe();
        consumer.seek(resetPos.get());
        log.info().attr("cursor", resetPos.get()).log("reset cursor to");
        Set<String> messageSet = new HashSet<>();
        for (int i = firstMessage; i < numOfMessages; i++) {
            Message<byte[]> message = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            String receivedMessage = new String(message.getData());
            String expectedMessage = String.format("msg num %d", i);
            testMessageOrderAndDuplicates(messageSet, receivedMessage, expectedMessage);
        }

        assertEquals(((ConsumerImpl) consumer).numMessagesInQueue(), 0);

        // Processed messages should be the number of messages in the range: [FirstResetMessage..TotalNumOfMessages]
        assertEquals(messageSet.size(), numOfMessages - firstMessage);

        consumer.close();
        producer.close();
    }

    /**
     * It verifies that message failure successfully releases semaphore and client successfully receives
     * InvalidMessageException.
     *
     * @throws Exception
     */
    @Test(timeOut = 100000)
    public void testReleaseSemaphoreOnFailMessages() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        int maxPendingMessages = 10;
        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer().enableBatching(false)
                .blockIfQueueFull(true).maxPendingMessages(maxPendingMessages)
                .topic("persistent://my-property/my-ns/my-topic2");

        @Cleanup
        ProducerImpl<byte[]> producer = (ProducerImpl<byte[]>) producerBuilder.create();
        List<Future<MessageId>> futures = new ArrayList<>();

        // Asynchronously produce messages
        byte[] message = new byte[producer.getConnectionHandler().getMaxMessageSize() + 1];
        for (int i = 0; i < maxPendingMessages + 10; i++) {
            Future<MessageId> future = producer.sendAsync(message);
            try {
                future.get();
                fail("should fail with InvalidMessageException");
            } catch (Exception e) {
                assertTrue(e.getCause() instanceof PulsarClientException.InvalidMessageException);
            }
        }
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 10000)
    public void testReceiveAsyncCompletedWhenClosing() throws Exception {
        final String topic = "persistent://my-property/my-ns/testCompletedWhenClosing";
        final String partitionedTopic = "persistent://my-property/my-ns/testCompletedWhenClosing-partitioned";
        final String errorMsg = "cleaning and closing the consumers";
        BatchReceivePolicy batchReceivePolicy =
                BatchReceivePolicy.builder().maxNumBytes(10 * 1024).maxNumMessages(10)
                .timeout(-1, TimeUnit.SECONDS).build();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic).subscriptionName("my-subscriber-name")
                .batchReceivePolicy(batchReceivePolicy).subscribe();
        // 1) Test receiveAsync is interrupted
        CountDownLatch countDownLatch = new CountDownLatch(1);
        new Thread(() -> {
            CountDownLatch subCountDownLatch = new CountDownLatch(1);
            try {
                new Thread(() -> {
                    try {
                        subCountDownLatch.await();
                        consumer.close();
                    } catch (PulsarClientException | InterruptedException ignore) {
                    }
                }).start();
                CompletableFuture<Message<String>> futhre = consumer.receiveAsync();
                subCountDownLatch.countDown();
                futhre.get();
                Assert.fail("should be interrupted");
            } catch (Exception e) {
                Assert.assertTrue(e.getMessage().contains(errorMsg));
                countDownLatch.countDown();
            }
        }).start();
        countDownLatch.await();

        // 2) Test batchReceiveAsync is interrupted
        CountDownLatch countDownLatch2 = new CountDownLatch(1);
        @Cleanup
        Consumer<String> consumer2 = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic).subscriptionName("my-subscriber-name")
                .batchReceivePolicy(batchReceivePolicy).subscribe();
        new Thread(() -> {
            try {
                CountDownLatch subCountDownLatch = new CountDownLatch(1);
                new Thread(() -> {
                    try {
                        subCountDownLatch.await();
                        consumer2.close();
                    } catch (PulsarClientException | InterruptedException ignore) {
                    }
                }).start();
                CompletableFuture<Messages<String>> future = consumer2.batchReceiveAsync();
                subCountDownLatch.countDown();
                future.get();
                Assert.fail("should be interrupted");
            } catch (Exception e) {
                Assert.assertTrue(e.getMessage().contains(errorMsg));
                countDownLatch2.countDown();
            }
        }).start();
        countDownLatch2.await();
        // 3) Test partitioned topic batchReceiveAsync is interrupted
        CountDownLatch countDownLatch3 = new CountDownLatch(1);
        admin.topics().createPartitionedTopic(partitionedTopic, 3);
        @Cleanup
        Consumer<String> partitionedTopicConsumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(partitionedTopic).subscriptionName("my-subscriber-name-partitionedTopic")
                .batchReceivePolicy(batchReceivePolicy).subscribe();
        new Thread(() -> {
            try {
                CountDownLatch subCountDownLatch = new CountDownLatch(1);
                new Thread(() -> {
                    try {
                        subCountDownLatch.await();
                        partitionedTopicConsumer.close();
                    } catch (PulsarClientException | InterruptedException ignore) {
                    }
                }).start();
                CompletableFuture<Messages<String>> future =
                        partitionedTopicConsumer.batchReceiveAsync();
                subCountDownLatch.countDown();
                future.get();
                Assert.fail("should be interrupted");
            } catch (Exception e) {
                Assert.assertTrue(e.getMessage().contains(errorMsg));
                countDownLatch3.countDown();
            }
        }).start();
        countDownLatch3.await();
    }

    @Test(timeOut = 100000)
    public void consumerReceiveThrowExceptionWhenConsumerClose() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/my-topic-");
        Consumer<byte[]> consumer = pulsarClient
                .newConsumer()
                .topic(topic)
                .receiverQueueSize(10)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName("my-sub")
                .subscribe();

        Thread thread = new Thread(() -> {
            try {
                // sleep 0.1 second to close consumer to ensure consumer.receive() is triggerd
                Thread.sleep(1000);
                consumer.close();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        thread.start();

        assertThatThrownBy(
                () -> consumer.receive()
        )
                .isInstanceOf(PulsarClientException.class)
                .hasMessage("java.lang.InterruptedException: Queue is terminated")
                .hasCauseInstanceOf(InterruptedException.class);
    }


    @Test(timeOut = 100000)
    public void multiThreadConsumerReceiveThrowExceptionWhenConsumerClose() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/my-topic-");
        Consumer<byte[]> consumer = pulsarClient
                .newConsumer()
                .topic(topic)
                .receiverQueueSize(10)
                .subscriptionType(SubscriptionType.Shared)
                .subscriptionName("my-sub")
                .subscribe();
        int threadCount = 10;

        CountDownLatch terminateCompletedLatch = new CountDownLatch(threadCount);
        CountDownLatch allThreadReadyLatch = new CountDownLatch(threadCount);
        AtomicInteger interruptedThreadCount = new AtomicInteger(0);
        for (int i = 0; i < threadCount; i++) {
            new Thread(() -> {
                allThreadReadyLatch.countDown();
                try {
                    consumer.receive();
                    fail("thread should have been interrupted");
                } catch (PulsarClientException e) {
                    interruptedThreadCount.incrementAndGet();
                    terminateCompletedLatch.countDown();
                }
            }).start();
        }
        // all threads should be ready in at most 3 seconds
        assertTrue(allThreadReadyLatch.await(3, TimeUnit.SECONDS));
        // close consumer, and all threads should be interrupted by thrown PulsarClientException
        consumer.close();
        // all threads should be terminated in at most 3 seconds
        assertTrue(terminateCompletedLatch.await(3, TimeUnit.SECONDS));
        // Verify all threads were properly terminated
        assertEquals(interruptedThreadCount.get(), threadCount);
    }


    @Test(timeOut = 20000)
    public void testResetPosition() throws Exception {
        final String topicName = "persistent://my-property/my-ns/testResetPosition";
        final String subName = "my-sub";
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName).subscriptionName(subName).subscribe();
        for (int i = 0; i < 50; i++) {
            producer.send("msg" + i);
        }
        Message<String> lastMsg = null;
        for (int i = 0; i < 10; i++) {
            lastMsg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertNotNull(lastMsg);
            consumer.acknowledge(lastMsg);
        }
        MessageIdImpl lastMessageId = (MessageIdImpl) lastMsg.getMessageId();
        consumer.close();
        producer.close();

        admin.topics().resetCursor(topicName, subName, lastMsg.getMessageId());
        Consumer<String> consumer2 = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionName(subName).subscribe();
        Message<String> message = consumer2.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals(message.getMessageId(), lastMsg.getMessageId());
        consumer2.close();

        admin.topics().resetCursor(topicName, subName, lastMsg.getMessageId(), true);
        Consumer<String> consumer3 = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionName(subName).subscribe();
        message = consumer3.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertNotEquals(message.getMessageId(), lastMsg.getMessageId());
        MessageIdImpl messageId = (MessageIdImpl) message.getMessageId();
        assertEquals(messageId.getEntryId() - 1, lastMessageId.getEntryId());
        consumer3.close();

        admin.topics().resetCursorAsync(topicName, subName, lastMsg.getMessageId(), true).get(3, TimeUnit.SECONDS);
        Consumer<String> consumer4 = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionName(subName).subscribe();
        message = consumer4.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertNotEquals(message.getMessageId(), lastMsg.getMessageId());
        messageId = (MessageIdImpl) message.getMessageId();
        assertEquals(messageId.getEntryId() - 1, lastMessageId.getEntryId());
        consumer4.close();

        admin.topics().resetCursorAsync(topicName, subName, lastMsg.getMessageId()).get(3, TimeUnit.SECONDS);
        Consumer<String> consumer5 = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionName(subName).subscribe();
        message = consumer5.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertEquals(message.getMessageId(), lastMsg.getMessageId());
        consumer5.close();
    }

    @Test(timeOut = 100000)
    public void testGetLastDisconnectedTimestamp() throws Exception {
        final String topicName = "persistent://my-property/my-ns/testGetLastDisconnectedTimestamp";
        final String subName = "my-sub";
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName).subscriptionName(subName).subscribe();
        Assert.assertEquals(producer.getLastDisconnectedTimestamp(), 0L);
        Assert.assertEquals(consumer.getLastDisconnectedTimestamp(), 0L);

        stopBroker();

        Assert.assertTrue(producer.getLastDisconnectedTimestamp() > 0);
        Assert.assertTrue(consumer.getLastDisconnectedTimestamp() > 0);

        startBroker();
    }

    @Test(timeOut = 100000)
    public void testGetLastDisconnectedTimestampForPartitionedTopic() throws Exception {
        final String topicName = "persistent://my-property/my-ns/testGetLastDisconnectedTimestampForPartitionedTopic";
        final String subName = "my-sub";

        admin.topics().createPartitionedTopic(topicName, 3);
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName).subscriptionName(subName).subscribe();
        Assert.assertEquals(producer.getLastDisconnectedTimestamp(), 0L);
        Assert.assertEquals(consumer.getLastDisconnectedTimestamp(), 0L);

        stopBroker();

        Assert.assertTrue(producer.getLastDisconnectedTimestamp() > 0);
        Assert.assertTrue(consumer.getLastDisconnectedTimestamp() > 0);

        startBroker();
    }

    @Test(timeOut = 100000)
    public void testGetStats() throws Exception {
        final String topicName = "persistent://my-property/my-ns/testGetStats" + UUID.randomUUID();
        final String subName = "my-sub";
        final int receiveQueueSize = 100;
        @Cleanup
        PulsarClient client = newPulsarClient(lookupUrl.toString(), 100);
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                .topic(topicName).receiverQueueSize(receiveQueueSize).subscriptionName(subName).subscribe();
        Assert.assertNull(consumer.getStats().getMsgNumInSubReceiverQueue());
        Assert.assertEquals(consumer.getStats().getMsgNumInReceiverQueue().intValue(), 0);

        for (int i = 0; i < receiveQueueSize; i++) {
            producer.sendAsync("msg" + i);
        }
        //Give some time to consume
        Awaitility.await()
                .untilAsserted(() -> Assert.assertEquals(consumer.getStats()
                        .getMsgNumInReceiverQueue().intValue(), receiveQueueSize));
        consumer.close();
        producer.close();
    }
    @Test(timeOut = 100000)
    public void testMessageListenerGetStats() throws Exception {
        final String topicName = "persistent://my-property/my-ns/testGetStats" + UUID.randomUUID();
        final String subName = "my-sub";
        final int receiveQueueSize = 100;
        @Cleanup
        PulsarClient client = newPulsarClient(lookupUrl.toString(), 100);
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                .messageListener((MessageListener<String>) (consumer1, msg) -> {
                    try {
                        TimeUnit.SECONDS.sleep(10);
                    } catch (InterruptedException igr) {
                    }
                })
                .topic(topicName).receiverQueueSize(receiveQueueSize).subscriptionName(subName).subscribe();
        Assert.assertNull(consumer.getStats().getMsgNumInSubReceiverQueue());
        Assert.assertEquals(consumer.getStats().getMsgNumInReceiverQueue().intValue(), 0);

        for (int i = 0; i < receiveQueueSize; i++) {
            producer.sendAsync("msg" + i);
        }
        //Give some time to consume
        Awaitility.await()
                .untilAsserted(() -> Assert.assertEquals(consumer.getStats()
                        .getMsgNumInReceiverQueue().intValue(), receiveQueueSize));
        consumer.close();
        producer.close();
    }

    @Test(timeOut = 100000)
    public void testGetStatsForPartitionedTopic() throws Exception {
        final String topicName = "persistent://my-property/my-ns/testGetStatsForPartitionedTopic";
        final String subName = "my-sub";
        final int receiveQueueSize = 100;

        admin.topics().createPartitionedTopic(topicName, 3);
        @Cleanup
        PulsarClient client = newPulsarClient(lookupUrl.toString(), 100);
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();
        MultiTopicsConsumerImpl<String> consumer = (MultiTopicsConsumerImpl<String>) client.newConsumer(Schema.STRING)
                .topic(topicName).receiverQueueSize(receiveQueueSize).subscriptionName(subName).subscribe();
        Assert.assertEquals(consumer.getStats().getMsgNumInSubReceiverQueue().size(), 3);
        Assert.assertEquals(consumer.getStats().getMsgNumInReceiverQueue().intValue(), 0);

        consumer.getStats().getMsgNumInSubReceiverQueue()
                .forEach((key, value) -> Assert.assertEquals((int) value, 0));

        for (int i = 0; i < receiveQueueSize; i++) {
            producer.sendAsync("msg" + i);
        }
        //Give some time to consume
        Awaitility.await()
                .untilAsserted(() -> Assert.assertEquals(consumer.getStats()
                        .getMsgNumInReceiverQueue().intValue(), receiveQueueSize));
        consumer.close();
        producer.close();
    }

    @DataProvider(name = "partitioned")
    public static Object[] isPartitioned() {
        return new Object[] {false, true};
    }

    @Test(timeOut = 100000, dataProvider = "partitioned")
    public void testIncomingMessageSize(boolean isPartitioned) throws Exception {
        final String topicName = "persistent://my-property/my-ns/testIncomingMessageSize-"
                + UUID.randomUUID().toString();
        final String subName = "my-sub";

        if (isPartitioned) {
            admin.topics().createPartitionedTopic(topicName, 3);
        }

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName(subName)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .create();

        final int messages = 100;
        List<CompletableFuture<MessageId>> messageIds = new ArrayList<>(messages);
        for (int i = 0; i < messages; i++) {
            messageIds.add(producer.newMessage().key(i + "").value(("Message-" + i).getBytes()).sendAsync());
        }
        FutureUtil.waitForAll(messageIds).get();

        Awaitility.await().untilAsserted(() -> {
            long size = ((ConsumerBase<byte[]>) consumer).getIncomingMessageSize();
            log.info().attr("size", size).log("Check the incoming message size should greater that 0, current size is");
            Assert.assertTrue(size > 0);
        });

        for (int i = 0; i < messages; i++) {
            consumer.acknowledge(consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }

        Awaitility.await().untilAsserted(() -> {
            long size = ((ConsumerBase<byte[]>) consumer).getIncomingMessageSize();
            log.info().attr("size", size).log("Check the incoming message size should be 0, current size is");
            Assert.assertEquals(size, 0);
        });
    }

    @Test(timeOut = 100000)
    @SuppressWarnings("unchecked")
    public void testNegativeIncomingMessageSize() throws Exception {
        final String topicName = "persistent://my-property/my-ns/testIncomingMessageSize-"
                + UUID.randomUUID().toString();
        final String subName = "my-sub";

        admin.topics().createPartitionedTopic(topicName, 3);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topicName)
                .enableBatching(false)
                .create();

        final int messages = 1000;
        List<CompletableFuture<MessageId>> messageIds = new ArrayList<>(messages);
        for (int i = 0; i < messages; i++) {
            messageIds.add(producer.newMessage().key(i + "").value(("Message-" + i).getBytes()).sendAsync());
        }
        FutureUtil.waitForAll(messageIds).get();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topicName)
                .subscriptionName(subName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();


        Awaitility.await().untilAsserted(() -> {
            long size = ((ConsumerBase<byte[]>) consumer).getIncomingMessageSize();
            log.info().attr("size", size).log("Check the incoming message size should greater that 0, current size is");
            Assert.assertTrue(size > 0);
        });


        for (int i = 0; i < messages; i++) {
            consumer.receive();
        }


        Awaitility.await().untilAsserted(() -> {
            long size = ((ConsumerBase<byte[]>) consumer).getIncomingMessageSize();
            log.info().attr("size", size).log("Check the incoming message size should be 0, current size is");
            Assert.assertEquals(size, 0);
        });


        MultiTopicsConsumerImpl multiTopicsConsumer = (MultiTopicsConsumerImpl) consumer;
        List<ConsumerImpl<byte[]>> list = multiTopicsConsumer.getConsumers();
        for (ConsumerImpl<byte[]> subConsumer : list) {
            long size = subConsumer.getIncomingMessageSize();
            log.info()
                    .attr("size", size)
                    .log("Check the sub consumer incoming message size should be 0, current size is");
            Assert.assertEquals(size, 0);
        }
    }

    @Data
    @EqualsAndHashCode
    public static class MyBean {
        private String field;
    }

    @DataProvider(name = "enableBatching")
    public static Object[] isEnableBatching() {
        return new Object[]{false, true};
    }

    @Test(timeOut = 100000, dataProvider = "enableBatching")
    public void testSendCompressedWithDeferredSchemaSetup(boolean enableBatching) throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final String topic = "persistent://my-property/my-ns/deferredSchemaCompressed";
        Consumer<GenericRecord> consumer = pulsarClient.newConsumer(Schema.AUTO_CONSUME())
                .topic(topic)
                .subscriptionName("testsub")
                .subscribe();

        // initially we are not setting a Schema in the producer
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .enableBatching(enableBatching)
                .compressionType(CompressionType.LZ4)
                .create();
        MyBean payload = new MyBean();
        payload.setField("aaaaaaaaaaaaaaaaaaaaaaaaa");

        // now we send with a schema, but we have enabled compression and batching
        // the producer will have to setup the schema and resume the send
        producer.newMessage(Schema.AVRO(MyBean.class)).value(payload).send();
        producer.close();

        GenericRecord res = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getValue();
        consumer.close();
        assertEquals(SchemaType.AVRO, res.getSchemaType());
        org.apache.avro.generic.GenericRecord nativeRecord =
                (org.apache.avro.generic.GenericRecord) res.getNativeObject();
        org.apache.avro.Schema schema = nativeRecord.getSchema();
        for (org.apache.pulsar.client.api.schema.Field f : res.getFields()) {
            log.info().attr("field", f.getName()).attr("res", res.getField(f)).log("field");
            assertEquals("field", f.getName());
            assertEquals("aaaaaaaaaaaaaaaaaaaaaaaaa", res.getField(f));
            assertEquals("aaaaaaaaaaaaaaaaaaaaaaaaa", nativeRecord.get(f.getName()).toString());
        }

        assertEquals(1, res.getFields().size());
    }

    @Test(timeOut = 100000, dataProvider = "enableBatching")
    public void testNativeAvroSendCompressedWithDeferredSchemaSetup(boolean enableBatching) throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final String topic = "persistent://my-property/my-ns/deferredSchemaCompressed";
        Consumer<GenericRecord> consumer = pulsarClient.newConsumer(Schema.AUTO_CONSUME())
                .topic(topic)
                .subscriptionName("testsub")
                .subscribe();

        // initially we are not setting a Schema in the producer
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .enableBatching(enableBatching)
                .compressionType(CompressionType.LZ4)
                .create();
        MyBean payload = new MyBean();
        payload.setField("aaaaaaaaaaaaaaaaaaaaaaaaa");

        // now we send with a schema, but we have enabled compression and batching
        // the producer will have to setup the schema and resume the send
        Schema<MyBean> myBeanSchema = Schema.AVRO(MyBean.class);
        byte[] schemaBytes = myBeanSchema.getSchemaInfo().getSchema();
        org.apache.avro.Schema schemaAvroNative = new Parser().parse(new ByteArrayInputStream(schemaBytes));
        AvroWriter<MyBean> writer = new AvroWriter<>(schemaAvroNative);
        byte[] content = writer.write(payload);
        producer.newMessage(Schema.NATIVE_AVRO(schemaAvroNative)).value(content).send();
        producer.close();

        GenericRecord res = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getValue();
        consumer.close();
        assertEquals(SchemaType.AVRO, res.getSchemaType());
        org.apache.avro.generic.GenericRecord nativeRecord =
                (org.apache.avro.generic.GenericRecord) res.getNativeObject();
        org.apache.avro.Schema schema = nativeRecord.getSchema();
        for (org.apache.pulsar.client.api.schema.Field f : res.getFields()) {
            log.info().attr("field", f.getName()).attr("res", res.getField(f)).log("field");
            assertEquals("field", f.getName());
            assertEquals("aaaaaaaaaaaaaaaaaaaaaaaaa", res.getField(f));
            assertEquals("aaaaaaaaaaaaaaaaaaaaaaaaa", nativeRecord.get(f.getName()).toString());
        }

        assertEquals(1, res.getFields().size());
    }

    @DataProvider(name = "avroSchemaProvider")
    public static Object[] avroSchemaProvider() {
        return new Object[]{Schema.AVRO(MyBean.class), Schema.JSON(MyBean.class)};
    }

    @Test(timeOut = 100000, dataProvider = "avroSchemaProvider")
    public void testAccessAvroSchemaMetadata(Schema<MyBean> schema) throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final String topic = "persistent://my-property/my-ns/accessSchema";
        Consumer<GenericRecord> consumer = pulsarClient.newConsumer(Schema.AUTO_CONSUME())
                .topic(topic)
                .subscriptionName("testsub")
                .subscribe();

        Producer<MyBean> producer = pulsarClient
                .newProducer(schema)
                .topic(topic)
                .create();
        MyBean payload = new MyBean();
        payload.setField("aaaaaaaaaaaaaaaaaaaaaaaaa");
        producer.send(payload);
        producer.close();

        try {
            GenericRecord res = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS).getValue();
            consumer.close();
            assertEquals(schema.getSchemaInfo().getType(), res.getSchemaType());
            org.apache.avro.generic.GenericRecord nativeAvroRecord = null;
            JsonNode nativeJsonRecord = null;
            if (schema.getSchemaInfo().getType() == SchemaType.AVRO) {
                nativeAvroRecord = (org.apache.avro.generic.GenericRecord) res.getNativeObject();
                assertNotNull(nativeAvroRecord);
            } else {
                nativeJsonRecord = (JsonNode) res.getNativeObject();
                assertNotNull(nativeJsonRecord);
            }
            for (org.apache.pulsar.client.api.schema.Field f : res.getFields()) {
                log.info().attr("field", f.getName()).attr("res", res.getField(f)).log("field");
                assertEquals("field", f.getName());
                assertEquals("aaaaaaaaaaaaaaaaaaaaaaaaa", res.getField(f));

                if (nativeAvroRecord != null) {
                    // test that the native schema is accessible
                    org.apache.avro.Schema.Field fieldDetails = nativeAvroRecord.getSchema().getField(f.getName());
                    // a nullable string is an UNION
                    assertEquals(org.apache.avro.Schema.Type.UNION, fieldDetails.schema().getType());
                    assertTrue(fieldDetails.schema().getTypes().stream().anyMatch(s -> s.getType()
                            == org.apache.avro.Schema.Type.STRING));
                    assertTrue(fieldDetails.schema().getTypes().stream().anyMatch(s -> s.getType()
                            == org.apache.avro.Schema.Type.NULL));
                } else {
                    assertEquals(JsonNodeType.STRING, nativeJsonRecord.get("field").getNodeType());
                }
            }
            assertEquals(1, res.getFields().size());
        } catch (Exception e) {
            fail();
        } finally {
            pulsarClient.shutdown();
            pulsarClient = newPulsarClient(lookupUrl.toString(), 0);
            admin.schemas().deleteSchema(topic);
        }
    }

    @Test(timeOut = 100000)
    public void testTopicDoesNotExists() throws Exception {
        pulsar.getConfiguration().setAllowAutoTopicCreation(false);

        String topic = "persistent://my-property/my-ns/none" + UUID.randomUUID();
        admin.topics().createPartitionedTopic(topic, 3);
        try {
            @Cleanup
            Consumer<byte[]> consumer = pulsarClient.newConsumer()
                    .enableRetry(true)
                    .topic(topic).subscriptionName("sub").subscribe();
            fail("should fail");
        } catch (Exception e) {
            assertTrue(e instanceof PulsarClientException.NotFoundException);
        } finally {
            conf.setAllowAutoTopicCreation(true);
        }
    }

    /**
     * Test validates that consumer of partitioned-topic utilizes threads of all partitioned-consumers and slow-listener
     * of one of the partition doesn't impact listener-processing of other partition.
     * <p>
     * Test starts consumer with 10 partitions where one of the partition listener gets blocked but that will not impact
     * processing of other 9 partitions and they will be processed successfully.
     * As of involved #11455(Fix Consumer listener does not respect receiver queue size),
     * This test has changed the purpose that different thread run the messageListener. Because messageListener has to
     * be called one by one, it's possible to run by the same one thread.
     *
     * @throws Exception
     */
    @Test(timeOut = 20000)
    public void testPartitionTopicsOnSeparateListener() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final String topicName = "persistent://my-property/my-ns/one-partitioned-topic";
        final String subscriptionName = "my-sub-";

        @Cleanup
        PulsarClient pulsarClient = PulsarClient.builder().listenerThreads(10).serviceUrl(lookupUrl.toString()).build();

        // create partitioned topic
        int partitions = 10;
        admin.topics().createPartitionedTopic(topicName, partitions);
        assertEquals(admin.topics().getPartitionedTopicMetadata(topicName).partitions, partitions);

        // each partition
        int totalMessages = partitions * 2;
        CountDownLatch latch = new CountDownLatch(1);
        AtomicInteger count = new AtomicInteger();

        Set<String> listenerThreads = Sets.newConcurrentHashSet();
        MessageListener<byte[]> messageListener = (c, m) -> {
            if (count.incrementAndGet() == totalMessages) {
                latch.countDown();
            }
            listenerThreads.add(Thread.currentThread().getName());
        };
        @Cleanup
        Consumer<byte[]> consumer1 = pulsarClient.newConsumer().topic(topicName).messageListener(messageListener)
                .subscriptionName(subscriptionName + 1).consumerName("aaa").subscribe();
        log.info().attr("topic", consumer1.getTopic()).log("Consumer1 created. topic");

        @Cleanup
        Producer<byte[]> producer1 = pulsarClient.newProducer().topic(topicName)
                .messageRoutingMode(MessageRoutingMode.RoundRobinPartition).enableBatching(false).create();
        log.info().attr("topic", producer1.getTopic()).log("Producer1 created. topic");

        for (int i = 0; i < totalMessages; i++) {
            producer1.newMessage().value(("one-partitioned-topic-value-producer1-" + i).getBytes(UTF_8)).send();
        }
        latch.await();
        assertTrue(listenerThreads.size() >= 1);
        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 30000)
    public void testShareConsumerWithMessageListener() throws Exception {
        String topic = "testReadAheadWhenAddingConsumers-" + UUID.randomUUID();
        int total = 200;
        Set<Integer> resultSet = Sets.newConcurrentHashSet();
        AtomicInteger r1 = new AtomicInteger(0);
        AtomicInteger r2 = new AtomicInteger(0);

        @Cleanup
        Producer<Integer> producer = pulsarClient.newProducer(Schema.INT32)
                .topic(topic)
                .maxPendingMessages(500)
                .enableBatching(false)
                .create();

        @Cleanup
        Consumer<Integer> c1 = pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("shared")
                .subscriptionType(SubscriptionType.Shared)
                .receiverQueueSize(10)
                .consumerName("c1")
                .messageListener((MessageListener<Integer>) (consumer, msg) -> {
                    log.info().attr("value", msg.getValue()).log("c1 received");
                    try {
                        resultSet.add(msg.getValue());
                        r1.incrementAndGet();
                        consumer.acknowledge(msg);
                        Thread.sleep(10);
                    } catch (InterruptedException ignore) {
                        //
                    } catch (PulsarClientException ex) {
                        log.error().exception(ex).log("c1 acknowledge error");
                    }
                })
                .subscribe();

        for (int i = 0; i < total; i++) {
            producer.newMessage()
                    .value(i)
                    .send();
        }

        @Cleanup
        Consumer<Integer> c2 = pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("shared")
                .subscriptionType(SubscriptionType.Shared)
                .receiverQueueSize(10)
                .consumerName("c2")
                .messageListener((MessageListener<Integer>) (consumer, msg) -> {
                    log.info().attr("value", msg.getValue()).log("c2 received");
                    try {
                        resultSet.add(msg.getValue());
                        r2.incrementAndGet();
                        consumer.acknowledge(msg);
                        Thread.sleep(10);
                    } catch (InterruptedException ignore) {
                        //
                    } catch (PulsarClientException ex) {
                        log.error().exception(ex).log("c2 acknowledge error");
                    }
                })
                .subscribe();

        Awaitility.await().untilAsserted(() -> {
            assertTrue(r1.get() >= 1);
            assertTrue(r2.get() >= 1);
            assertEquals(resultSet.size(), total);
        });
    }

    @Test(timeOut = 100000)
    public void testPartitionsAutoUpdate() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        int numPartitions = 3;
        TopicName topicName = TopicName.get("persistent://my-property/my-ns/partitionsAutoUpdate-1");
        admin.topics().createPartitionedTopic(topicName.toString(), numPartitions);

        int operationTimeout = 2000; // MILLISECONDS
        @Cleanup final PulsarClient client = PulsarClient.builder()
                .serviceUrl(lookupUrl.toString())
                .operationTimeout(operationTimeout, TimeUnit.MILLISECONDS)
                .build();

        ProducerBuilder<byte[]> producerBuilder = client.newProducer()
                .topic(topicName.toString()).sendTimeout(1, TimeUnit.SECONDS);

        @Cleanup
        PartitionedProducerImpl<byte[]> partitionedProducer =
                (PartitionedProducerImpl<byte[]>) producerBuilder.autoUpdatePartitions(true).create();

        // Trigger the Connection refused exception
        stopBroker();

        log.info("trigger partitionsAutoUpdateTimerTask run failed for producer");
        Timeout timeout = partitionedProducer.getPartitionsAutoUpdateTimeout();
        timeout.task().run(timeout);
        Awaitility.await().untilAsserted(() -> {
            assertNotNull(partitionedProducer.getPartitionsAutoUpdateFuture());
            assertTrue(partitionedProducer.getPartitionsAutoUpdateFuture().isCompletedExceptionally());
            assertTrue(FutureUtil.getException(partitionedProducer.getPartitionsAutoUpdateFuture()).get().getMessage()
                    .contains("Connection refused:"));
        });

        startBroker();

        log.info("trigger partitionsAutoUpdateTimerTask run successful for producer");
        timeout = partitionedProducer.getPartitionsAutoUpdateTimeout();
        timeout.task().run(timeout);
        Awaitility.await().untilAsserted(() -> {
            assertNotNull(partitionedProducer.getPartitionsAutoUpdateFuture());
            assertTrue(partitionedProducer.getPartitionsAutoUpdateFuture().isDone());
            assertFalse(partitionedProducer.getPartitionsAutoUpdateFuture().isCompletedExceptionally());
        });

        log.info().attr("method", methodName).log("Exiting test");
    }

    @Test(timeOut = 100000, invocationCount = 5)
    public void testListenerOrdering() throws Exception {
        final String topic = "persistent://my-property/my-ns/test-listener-ordering-" + System.currentTimeMillis();
        final int numMessages = 1000;
        final CountDownLatch latch = new CountDownLatch(numMessages);
        final List<String> values = new CopyOnWriteArrayList<>();
        final Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("sub")
                .messageListener((MessageListener<String>) (consumer1, msg) -> {
                    values.add(msg.getValue());
                    latch.countDown();
                })
                .subscribe();
        final Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();
        for (int i = 0; i < numMessages; i++) {
            producer.send("msg-" + i);
        }
        latch.await(3, TimeUnit.SECONDS);
        producer.close();
        consumer.close();
        assertEquals(values.size(), numMessages);
        for (int i = 0; i < numMessages; i++) {
            assertEquals(values.get(i), "msg-" + i);
        }
    }

    @Test(timeOut = 30000)
    public void testSendMsgGreaterThanBatchingMaxBytes() throws Exception {
        final String topic = "persistent://my-property/my-ns/testSendMsgGreaterThanBatchingMaxBytes";
        final int batchingMaxBytes = 1024;
        final int timeoutSec = 10;
        final byte[] msg = new byte[batchingMaxBytes * 2];
        new Random().nextBytes(msg);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxPublishDelay(1, TimeUnit.MILLISECONDS)
                .batchingMaxBytes(batchingMaxBytes)
                .batchingMaxMessages(1000)
                .sendTimeout(timeoutSec, TimeUnit.SECONDS)
                .create();

        // sendAsync should complete in time
        assertNotNull(producer.sendAsync(msg).get(timeoutSec, TimeUnit.SECONDS));
    }

    @Test
    public void testClientVersion() throws Exception {
        String defaultClientVersion = "Pulsar-Java-v" + PulsarVersion.getVersion();
        String topic = "persistent://my-property/my-ns/test-client-version";

        Producer<byte[]> producer1 = pulsarClient.newProducer()
                .topic(topic)
                .create();
        TopicStats stats = admin.topics().getStats(topic);
        assertEquals(stats.getPublishers().size(), 1);
        assertEquals(stats.getPublishers().get(0).getClientVersion(), defaultClientVersion);

        PulsarClient client = PulsarClient.builder()
                .description("my-java-client")
                .serviceUrl(lookupUrl.toString())
                .build();
        Producer<byte[]> producer2 = client.newProducer().topic(topic).create();
        stats = admin.topics().getStats(topic);
        assertEquals(stats.getPublishers().size(), 2);

        assertEquals(stats.getPublishers().stream().map(PublisherStats::getClientVersion).collect(Collectors.toSet()),
                Sets.newHashSet(defaultClientVersion, defaultClientVersion + "-my-java-client"));

        producer1.close();
        producer2.close();
        client.close();
    }

    @Test
    public void testConsumeWhenDeliveryFailedByIOException() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/tp_");
        final String subscriptionName = "subscription1";
        final int messagesCount = 100;
        final int receiverQueueSize = 1;
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName(subscriptionName).receiverQueueSize(receiverQueueSize).subscribe();
        for (int i = 0; i < messagesCount; i++) {
            producer.send(i + "");
        }
        // Wait incoming queue of the consumer is full.
        Awaitility.await().untilAsserted(() -> {
            assertEquals(consumer.getIncomingMessageSize(), receiverQueueSize);
        });

        // Mock an io error for sending messages out.
        ServerCnx serverCnx = (ServerCnx) pulsar.getBrokerService().getTopic(topic, false).join().get()
                .getSubscription(subscriptionName).getDispatcher().getConsumers().iterator().next().cnx();
        serverCnx.ctx().channel().pipeline().addFirst(new ChannelDuplexHandler() {

            @Override
            public void flush(ChannelHandlerContext ctx) throws Exception {
                throw new IOException("Mocked error");
            }
        });

        // Verify all messages will be consumed.
        Set<String> receivedMessages = new HashSet<>();
        while (receivedMessages.size() < messagesCount) {
            Message<String> msg = consumer.receive(2, TimeUnit.SECONDS);
            if (msg != null) {
                receivedMessages.add(msg.getValue());
                consumer.acknowledge(msg);
            } else {
                break;
            }
        }
        Assert.assertEquals(receivedMessages.size(), messagesCount);

        producer.close();
        consumer.close();
        admin.topics().delete(topic, false);
    }

    @DataProvider(name = "enableBatchSend")
    public Object[][] enableBatchSend() {
        return new Object[][]{
                {true},
                {false}
        };
    }
    @Test(dataProvider = "enableBatchSend")
    @SuppressWarnings({"deprecation", "unchecked"})
    public void testPublishWithCreateMessageManually(boolean enableBatchSend) throws Exception {
        final int messageCount = 10;
        final List<MessageImpl> messageArrayBeforeSend = Collections.synchronizedList(new ArrayList<>());
        final List<MessageImpl> messageArrayOnSendAcknowledgement = Collections.synchronizedList(new ArrayList<>());
        // Create an interceptor to verify the ref count of Message.payload is as expected.
        AtomicBoolean payloadWasReleasedWhenIntercept = new AtomicBoolean(false);
        ProducerInterceptor interceptor = new ProducerInterceptor(){

            @Override
            public void close() {

            }
            @Override
            public Message beforeSend(Producer producer, Message message) {
                MessageImpl msgImpl = (MessageImpl) message;
                log.info().attr("refCnt", msgImpl.getDataBuffer().refCnt()).log("payload.refCnt before send");
                if (msgImpl.getDataBuffer().refCnt() < 1) {
                    payloadWasReleasedWhenIntercept.set(true);
                }
                messageArrayBeforeSend.add(msgImpl);
                return message;
            }

            @Override
            @SuppressWarnings("unchecked")
            public void onSendAcknowledgement(Producer producer, Message message, MessageId msgId,
                                              Throwable exception) {
                MessageImpl msgImpl = (MessageImpl) message;
                log.info()
                        .attr("refCount", msgImpl.getDataBuffer().refCnt())
                        .log("payload.refCnf on send acknowledgement");
                if (msgImpl.getDataBuffer().refCnt() < 1) {
                    payloadWasReleasedWhenIntercept.set(true);
                }
                messageArrayOnSendAcknowledgement.add(msgImpl);
            }
        };

        final String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/tp");
        admin.topics().createNonPartitionedTopic(topic);
        ProducerBase producerBase = (ProducerBase) pulsarClient.newProducer().topic(topic).intercept(interceptor)
                .enableBatching(enableBatchSend).create();

        // Publish message.
        // Note: "ProducerBase.sendAsync" is not equals to "Producer.sendAsync".
        final MessageImpl[] messageArraySent = new MessageImpl[messageCount];
        final ByteBuf[] payloads = new ByteBuf[messageCount];
        List<CompletableFuture<MessageId>> sendFutureList = new ArrayList<>();
        List<CompletableFuture> releaseFutureList = new ArrayList<>();
        for (int i = 0; i < messageCount; i++) {
            // Create message payload, refCnf = 1 now.
            ByteBuf payload = PulsarByteBufAllocator.DEFAULT.heapBuffer(1);
            payloads[i] = payload;
            log.info().attr("payload", i).attr("refCnt", payload.refCnt()).log("Payload refCnt (1st)");
            payload.writeByte(i);
            // refCnf = 2 now.
            payload.retain();
            log.info().attr("payload", i).attr("refCnt", payload.refCnt()).log("Payload refCnt (2nd)");
            MessageMetadata messageMetadata = new MessageMetadata();
            messageMetadata.setUncompressedSize(1);
            MessageImpl<byte[]> message1 = MessageImpl.create(topic, null, messageMetadata, payload, Optional.empty(),
                    null, Schema.BYTES, 0, true, 0);
            messageArraySent[i] = message1;
            // Release ByteBuf the first time, refCnf = 1 now.
            CompletableFuture<MessageId> future = producerBase.sendAsync(message1);
            sendFutureList.add(future);
            final int indexForLog = i;
            future.whenComplete((v, ex) -> {
                message1.release();
                log.info()
                        .attr("payload", indexForLog)
                        .attr("refCnf", payload.refCnt())
                        .attr("ex", ex == null ? "null" : ex.getMessage())
                        .log("Payload refCnt (3rd)");
            });
        }
        sendFutureList.get(messageCount - 1).join();

        // Verify: payload's refCnf, once the producer released its reference in the finally-block that runs after the
        // send completes.
        Awaitility.await().untilAsserted(() -> {
            for (int i = 0; i < messageCount; i++) {
                log.info().attr("payload", i).attr("th", payloads[i].refCnt()).log("Payload refCnt (4th)");
                assertEquals(payloads[i].refCnt(), 1);
            }
        });

        // Verify: the messages has not been released when calling interceptor.
        assertFalse(payloadWasReleasedWhenIntercept.get());

        // Verify: the order of send complete event.
        MessageIdImpl messageIdPreviousOne = null;
        for (int i = 0; i < messageCount; i++) {
            MessageIdImpl messageId = (MessageIdImpl) sendFutureList.get(i).get();
            if (messageIdPreviousOne != null) {
                assertTrue(compareMessageIds(messageIdPreviousOne, messageId) > 0);
            }
            messageIdPreviousOne = messageId;
        }

        // Verify: the order of interceptor events.
        for (int i = 0; i < messageCount; i++) {
            assertTrue(messageArraySent[i] == messageArrayBeforeSend.get(i));
            assertTrue(messageArraySent[i] == messageArrayOnSendAcknowledgement.get(i));
        }

        // cleanup.
        for (int i = 0; i < messageCount; i++) {
            payloads[i].release();
        }
        producerBase.close();
        admin.topics().delete(topic, false);
    }

    /**
     * It verifies that consumer receives configured number of messages into the batch.
     * @throws Exception
     */
    @Test
    public void testBatchReceiveWithMaxBatchSize() throws Exception {
        int maxBatchSize = 100;
        final int internalQueueSize = 10;
        final int maxBytes = 2000000;
        final int timeOutInSeconds = 900;
        final String topic = "persistent://my-property/my-ns/testBatchReceive";
        BatchReceivePolicy batchReceivePolicy = BatchReceivePolicy.builder().maxNumBytes(maxBytes)
                .maxNumMessages(maxBatchSize).timeout(timeOutInSeconds, TimeUnit.SECONDS).build();
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("my-subscriber-name")
                .receiverQueueSize(internalQueueSize)
                .batchReceivePolicy(batchReceivePolicy).subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();

        final int numMessages = 100;
        for (int i = 0; i < numMessages; i++) {
            producer.newMessage().value(("value-" + i).getBytes(UTF_8)).eventTime((i + 1) * 100L).send();
        }

        assertEquals(consumer.batchReceive().size(), maxBatchSize);
    }

    /**
    *
    * This test validates that consumer correctly sends permits for batch message that should be discarded.
    * @throws Exception
    */
   @Test
   public void testEncryptionFailureWithBatchPublish() throws Exception {
       log.info().attr("method", methodName).log("Starting test");
       String topicName = "persistent://my-property/my-ns/batchFailureTest-" + System.currentTimeMillis();

       class EncKeyReader implements CryptoKeyReader {

           final EncryptionKeyInfo keyInfo = new EncryptionKeyInfo();

           @Override
           public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> keyMeta) {
               String certFilePath = "./src/test/resources/certificate/public-key." + keyName;
               if (Files.isReadable(Paths.get(certFilePath))) {
                   try {
                       keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                       return keyInfo;
                   } catch (IOException e) {
                       Assert.fail("Failed to read certificate from " + certFilePath);
                   }
               } else {
                   Assert.fail("Certificate file " + certFilePath + " is not present or not readable.");
               }
               return null;
           }

           @Override
           public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> keyMeta) {
               String certFilePath = "./src/test/resources/certificate/private-key." + keyName;
               if (Files.isReadable(Paths.get(certFilePath))) {
                   try {
                       keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                       return keyInfo;
                   } catch (IOException e) {
                       Assert.fail("Failed to read certificate from " + certFilePath);
                   }
               } else {
                   Assert.fail("Certificate file " + certFilePath + " is not present or not readable.");
               }
               return null;
           }
       }

       final int totalMsg = 2000;

       String subName = "without-cryptoreader";
       @Cleanup
       Consumer<byte[]> normalConsumer = pulsarClient.newConsumer().topic(topicName).subscriptionName(subName)
               .messageListener((c, msg) -> {
                   log.info().attr("messageId", msg.getMessageId()).log("Failed to consume message");
                   c.acknowledgeAsync(msg);
               }).cryptoFailureAction(ConsumerCryptoFailureAction.DISCARD).ackTimeout(1, TimeUnit.SECONDS)
               .receiverQueueSize(totalMsg / 20).subscribe();

       @Cleanup
       Producer<byte[]> cryptoProducer = pulsarClient.newProducer().topic(topicName)
               .addEncryptionKey("client-ecdsa.pem").enableBatching(true).batchingMaxMessages(5)
               .batchingMaxPublishDelay(1, TimeUnit.SECONDS).cryptoKeyReader(new EncKeyReader()).create();
       for (int i = 0; i < totalMsg; i++) {
           String message = "my-message-" + i;
           cryptoProducer.sendAsync(message.getBytes());
       }
       cryptoProducer.flush();

       Awaitility.await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
           PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topicName);
           CursorStats stats = internalStats.cursors.get(subName);
           String readPosition = stats.readPosition;
           assertEquals(getMessageId(readPosition, 0, 1), (getMessageId(internalStats.lastConfirmedEntry, 0, 0)));
       });

       log.info().attr("method", methodName).log("Exiting test");
   }

   private MessageId getMessageId(String messageId, long subLedgerId, long subEntryId) {
       String[] ids = messageId.split(":");
       return new MessageIdImpl(Long.parseLong(ids[0]) - subLedgerId, Long.parseLong(ids[1]) - subEntryId, -1);
   }

    private int compareMessageIds(MessageIdImpl messageId1, MessageIdImpl messageId2) {
        if (messageId2.getLedgerId() < messageId1.getLedgerId()) {
            return -1;
        }
        if (messageId2.getLedgerId() > messageId1.getLedgerId()) {
            return 1;
        }
        if (messageId2.getEntryId() < messageId1.getEntryId()) {
            return -1;
        }
        if (messageId2.getEntryId() > messageId1.getEntryId()) {
            return 1;
        }
        if (messageId2 instanceof BatchMessageIdImpl && messageId1 instanceof BatchMessageIdImpl) {
            BatchMessageIdImpl batchMessageId1 = (BatchMessageIdImpl) messageId1;
            BatchMessageIdImpl batchMessageId2 = (BatchMessageIdImpl) messageId2;
            return batchMessageId2.getBatchIndex() - batchMessageId1.getBatchIndex();
        } else {
            return 0;
        }
    }

    @Test
    public void testFencedLedger() throws Exception {
        log.info().attr("method", methodName).log("Starting test");

        final String topic = "persistent://my-property/my-ns/fencedLedger";

        @Cleanup
        PulsarClient newPulsarClient = PulsarClient.builder().serviceUrl(lookupUrl.toString()).build();

        @Cleanup
        Producer<byte[]> producer = newPulsarClient.newProducer().topic(topic).enableBatching(false).create();

        final int numMessages = 5;
        for (int i = 0; i < numMessages; i++) {
            producer.newMessage().value(("value-" + i).getBytes(UTF_8)).eventTime((i + 1) * 100L).sendAsync();
        }
        producer.flush();

        PersistentTopic pTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) pTopic.getManagedLedger();
        ml.setFenced();

        Reader<byte[]> reader = newPulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .createAsync().get(5, TimeUnit.SECONDS);
        assertNotNull(reader);
    }

    /**
     * Creates a CryptoKeyReader that always returns keys from specified file paths,
     * regardless of the key name provided.
     *
     * <p>This method creates a CryptoKeyReader instance that reads the public and
     * private keys from fixed file paths. The key name and metadata provided to
     * the getPublicKey and getPrivateKey methods are ignored, and the keys are
     * always read from the specified paths.</p>
     *
     * @param publicKeyPath  the file path to the public key
     * @param privateKeyPath the file path to the private key
     * @return a CryptoKeyReader that reads keys from the specified file paths
     * @throws AssertionError if the key files are not present or not readable
     */
    private static CryptoKeyReader createFixedFileCryptoKeyReader(String publicKeyPath, String privateKeyPath) {
        return new CryptoKeyReader() {
            final EncryptionKeyInfo keyInfo = new EncryptionKeyInfo();

            @Override
            public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> keyMeta) {
                if (Files.isReadable(Paths.get(publicKeyPath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(publicKeyPath)));
                        return keyInfo;
                    } catch (IOException e) {
                        Assert.fail("Failed to read certificate from " + publicKeyPath);
                    }
                } else {
                    Assert.fail("Certificate file " + publicKeyPath + " is not present or not readable.");
                }
                return null;
            }

            @Override
            public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> keyMeta) {
                if (Files.isReadable(Paths.get(privateKeyPath))) {
                    try {
                        keyInfo.setKey(Files.readAllBytes(Paths.get(privateKeyPath)));
                        return keyInfo;
                    } catch (IOException e) {
                        Assert.fail("Failed to read certificate from " + privateKeyPath);
                    }
                } else {
                    Assert.fail("Certificate file " + privateKeyPath + " is not present or not readable.");
                }
                return null;
            }
        };
    }

    @Test(dataProvider = "trueFalse")
    public void testConsumeUndecryptableBatchesReturnsPermits(boolean zeroQueue) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/encrypted-batches");
        int queueSize = zeroQueue ? 0 : 10;
        int batchSize = zeroQueue ? 3 : 10;
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared).receiverQueueSize(queueSize)
                .defaultCryptoKeyReader("file:./src/test/resources/certificate/private-key.client-mismatch-rsa.pem")
                .cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME).subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).addEncryptionKey("client-rsa.pem")
                .defaultCryptoKeyReader("file:./src/test/resources/certificate/public-key.client-rsa.pem")
                .enableBatching(true).batchingMaxMessages(batchSize)
                .batchingMaxPublishDelay(10, TimeUnit.SECONDS).create();

        for (int i = 0; i < 2 * batchSize; i++) {
            producer.sendAsync(new byte[]{1});
        }
        producer.flush();
        for (int i = 0; i < 2; i++) {
            Message<byte[]> message = consumer.receiveAsync().get(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            EncryptionContext context = message.getEncryptionCtx().orElseThrow();
            assertThat(context.isEncrypted()).isTrue();
            assertThat(context.getBatchSize()).contains(batchSize);
            consumer.acknowledge(message);
        }
        Awaitility.await().untilAsserted(() -> assertThat(getBrokerConsumer(consumer).getAvailablePermits()
                + ((ConsumerImpl<?>) consumer).getAvailablePermits()).isEqualTo(queueSize));
    }

    @Test(dataProvider = "trueFalse")
    public void testAckedUndecryptableBatchIsNotRedelivered(boolean usePayloadProcessor) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/acked-undecryptable-batch");
        int batchSize = 3;
        ConsumerBuilder<byte[]> consumerBuilder = pulsarClient.newConsumer().topic(topic).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared)
                .cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME)
                .acknowledgmentGroupTime(1, TimeUnit.MINUTES);
        if (usePayloadProcessor) {
            consumerBuilder.messagePayloadProcessor(MessagePayloadProcessor.DEFAULT);
        }
        @Cleanup Consumer<byte[]> consumer = consumerBuilder.subscribe();
        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .addEncryptionKey("client-rsa.pem")
                .defaultCryptoKeyReader("file:./src/test/resources/certificate/public-key.client-rsa.pem")
                .enableBatching(true).batchingMaxMessages(batchSize)
                .batchingMaxPublishDelay(10, TimeUnit.SECONDS).create();

        for (int i = 0; i < batchSize; i++) {
            producer.sendAsync(new byte[]{1});
        }
        producer.flush();

        Message<byte[]> message = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        assertNotNull(message);
        EncryptionContext context = message.getEncryptionCtx().orElseThrow();
        assertThat(context.getBatchSize()).contains(batchSize);
        consumer.acknowledge(message);

        consumer.redeliverUnacknowledgedMessages();

        assertNull(consumer.receive(RECEIVE_TIMEOUT_MEDIUM_MILLIS, TimeUnit.MILLISECONDS));
    }

    @Test
    public void testE2EEncryptionWithCompression() throws Exception {
        final String topic = "persistent://my-property/my-ns/testE2EEncryptionWithCompression-" + UUID.randomUUID();

        final var producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .addEncryptionKey("client-rsa.pem")
                .cryptoKeyReader(createFixedFileCryptoKeyReader(
                        "./src/test/resources/certificate/public-key.client-rsa.pem",
                        "./src/test/resources/certificate/private-key.client-rsa.pem"
                ))
                .compressionMinMsgBodySize(1) // enforce compression
                .compressionType(CompressionType.LZ4)
                .create();

        final var consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(topic)
                .subscriptionName("test")
                .cryptoKeyReader(createFixedFileCryptoKeyReader(
                        "./src/test/resources/certificate/public-key.client-mismatch-rsa.pem",
                        "./src/test/resources/certificate/private-key.client-mismatch-rsa.pem"
                ))
                .cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME)
                .subscribe();

        for (int i = 0; i < 10; i++) {
            producer.send("message-" + i);
        }

        for (int i = 0; i < 10; i++) {
            final var msg = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(msg);
            // Verify that decryption failed due to mismatched keys
            if (msg instanceof MessageImpl) {
                MessageImpl<String> msgImpl = (MessageImpl<String>) msg;
                Optional<EncryptionContext> encryptionCtx = msgImpl.getEncryptionCtx();
                Assert.assertTrue(encryptionCtx.isPresent(),
                        "EncryptionContext should be present for encrypted message");
                Assert.assertTrue(encryptionCtx.get().isEncrypted(),
                    "isEncrypted should be true when using mismatched keys for decryption");
            }
            consumer.acknowledge(msg);
        }

        producer.close();
        consumer.close();
    }

    @Test(dataProvider = "trueFalse")
    public void testResourceSharingEndToEnd(boolean usePulsarBinaryProtocol) throws Exception {
        log.info().attr("method", methodName).log("Starting test");
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/my-topic");
        int numberOfClients = 50;
        List<PulsarClient> clients = new ArrayList<>();
        @Cleanup
        Closeable closeClients = () -> {
            for (PulsarClient client : clients) {
                try {
                    client.close();
                } catch (PulsarClientException e) {
                    log.error().attr("client", client).exception(e).log("Failed to close client");
                }
            }
        };
        @Cleanup
        PulsarClientSharedResources sharedResources = PulsarClientSharedResources.builder().build();
        List<Consumer<byte[]>> consumers = new ArrayList<>();

        for (int i = 0; i < numberOfClients; i++) {
            PulsarClient client = PulsarClient.builder()
                    .serviceUrl(brokerServiceUrl(usePulsarBinaryProtocol))
                    .sharedResources(sharedResources)
                    .build();
            clients.add(client);
            consumers.add(client.newConsumer().topic(topic)
                    .subscriptionName("my-subscriber-name" + i).subscribe());
        }

        ProducerBuilder<byte[]> producerBuilder = pulsarClient.newProducer()
                .topic(topic);

        Producer<byte[]> producer = producerBuilder.create();
        for (int i = 0; i < 10; i++) {
            String message = "my-message-" + i;
            producer.send(message.getBytes());
        }

        for (Consumer<byte[]> consumer : consumers) {
            Message<byte[]> msg = null;
            Set<String> messageSet = new HashSet<>();
            for (int i = 0; i < 10; i++) {
                msg = consumer.receive(RECEIVE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                String receivedMessage = new String(msg.getData());
                log.debug().attr("message", receivedMessage).log("Received message");
                String expectedMessage = "my-message-" + i;
                testMessageOrderAndDuplicates(messageSet, receivedMessage, expectedMessage);
            }
            // Acknowledge the consumption of all messages at once
            consumer.acknowledgeCumulative(msg);
            consumer.close();
        }

        log.info().attr("method", methodName).log("Exiting test");
    }

    @DataProvider
    public Object[][] trimLedgerBeforeGetStats() {
        return new Object[][] {
                {true},
                {false}
        };
    }

    @Test(dataProvider = "trimLedgerBeforeGetStats")
    public void testBacklogAfterCreatedSubscription(boolean trimLegderBeforeGetStats) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/tp");
        String mlName = TopicName.get(topic).getPersistenceNamingEncoding();
        ManagedLedgerConfig config = new ManagedLedgerConfig();
        config.setMaxEntriesPerLedger(2);
        config.setMinimumRolloverTime(100, TimeUnit.MILLISECONDS);
        if (!trimLegderBeforeGetStats) {
            config.setRetentionTime(3600, TimeUnit.SECONDS);
        }
        ManagedLedgerFactory factory = pulsar.getDefaultManagedLedgerFactory();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) factory.open(mlName, config);
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .create();
        for (int i = 0; i < 4; i++) {
            producer.send("message-" + i);
            // outlast the minimum rollover time, so that every second message rolls the ledger over
            Thread.sleep(200);
        }
        // the last message rolled the ledger over to an empty one
        Awaitility.await().untilAsserted(() -> assertEquals(ml.getCurrentLedgerEntries(), 0));
        producer.close();
        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();
        assertEquals(persistentTopic.getManagedLedger(), ml);

        if (trimLegderBeforeGetStats) {
            CompletableFuture<Void> trimLedgerFuture = new CompletableFuture<>();
            ml.trimConsumedLedgersInBackground(trimLedgerFuture);
            trimLedgerFuture.join();
            assertEquals(ml.getLedgersInfo().size(), 1);
            assertEquals(ml.getCurrentLedgerEntries(), 0);
        }

        admin.topics().createSubscription(topic, "sub1", MessageId.latest);
        assertEquals(admin.topics().getStats(topic).getSubscriptions().get("sub1").getMsgBacklog(), 0);

        // cleanup
        admin.topics().delete(topic, false);
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testTopicPartitionCannotBeCreatedAfterTopicDeleted() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://public/default/tp");
        admin.topics().createPartitionedTopic(topic, 1);

        // Inject an delay: delay to handle channel inactive event, to let the producer delay to reconnect.
        ClientBuilderImpl clientBuilder = (ClientBuilderImpl) PulsarClient.builder()
                .serviceUrl(lookupUrl.toString())
                .statsInterval(0, TimeUnit.SECONDS)
                .connectionsPerBroker(1);
        CountDownLatch countDownLatch = new CountDownLatch(1);
        List<String> serverErrors = new CopyOnWriteArrayList<>();
        PulsarClientImpl pulsarClient = InjectedClientCnxClientBuilder.create(clientBuilder, (conf, eventLoopGroup) -> {

            return new ClientCnx(InstrumentProvider.NOOP, conf, eventLoopGroup) {

                @Override
                public void channelInactive(ChannelHandlerContext ctx) throws Exception {
                    // Delay receiving the event, let producer will not reconnect immediately.
                    log.info("channel inactive");
                    countDownLatch.await();
                    super.channelInactive(ctx);
                }

                @Override
                protected void handleError(CommandError error) {
                    serverErrors.add(error.getMessage());
                    super.handleError(error);
                }
            };
        });

        // Producer connected.
        Producer producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topic)
                .create();
        PersistentTopic persistentTopic1 = (PersistentTopic) pulsar.getBrokerService()
                .getTopic(topic + "-partition-0", false)
                .get(5, TimeUnit.SECONDS).get();
        Awaitility.await().untilAsserted(() -> {
            Assert.assertEquals(persistentTopic1.getProducers().values().size(), 1);
        });

        // Make a network issue which leads to the connection breaks.
        org.apache.pulsar.broker.service.Producer serviceProducer = persistentTopic1.getProducers().values()
                .iterator().next();
        ServerCnx servercnx = (ServerCnx) serviceProducer.getCnx();
        servercnx.ctx().close();
        // After the connection is break, and before the producer reconnects, the partitioned topic can be deleted
        // without "--force".
        admin.topics().deletePartitionedTopic(topic);
        Awaitility.await().untilAsserted(() -> {
            assertTrue(persistentTopic1.isClosingOrDeleting());
        });

        // Verify: the partition can not be loaded up once the partitioned topic was deleted, so the broker rejects the
        // reconnecting producer.
        countDownLatch.countDown();
        Awaitility.await().untilAsserted(() -> assertThat(serverErrors)
                .anyMatch(error -> error.contains("Partition metadata not found")));
        assertFalse(producer.isConnected());
        assertFalse(pulsar.getBrokerService().getTopics().containsKey(topic + "-partition-0"));

        // cleanup.
        producer.close();
        pulsarClient.close();
    }

    /**
     * The internal producer of replicator will resend messages after reconnected. This test guarantees that the
     * internal producer will continuously resent messages even though the client side encounters the following bugs.
     * - The client side issue causes `message.metadata.numMessagesInBatch` being `0`, such as
     *   https://github.com/streamnative/pulsar-rs/issues/376.
     * - Before the fix, the resend mechanism relies on `message.metadata.numMessagesInBatch`, after the fix, the
     *   producer only care about whether there are pending messages.
     * see also https://github.com/apache/pulsar/pull/25106.
     */
    @Test
    public void testResendMessagesWhichNumMessagesInBatchIsZero() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/tp");
        final String subscriptionName = "s1";
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().createSubscription(topic, subscriptionName, MessageId.earliest);

        // Create a producer which can be paused to publish.
        AtomicBoolean stuckProducerReconnection = new AtomicBoolean(false);
        ClientBuilderImpl clientBuilder = (ClientBuilderImpl) PulsarClient.builder().serviceUrl(lookupUrl.toString());
        PulsarClient client = InjectedClientCnxClientBuilder.create(clientBuilder, (conf, eventLoopGroup) ->
            new ClientCnx(InstrumentProvider.NOOP, conf, eventLoopGroup) {
                protected void handleProducerSuccess(CommandProducerSuccess success) {
                    if (stuckProducerReconnection.get()) {
                        synchronized (stuckProducerReconnection) {
                            super.handleProducerSuccess(success);
                        }
                    } else {
                        super.handleProducerSuccess(success);
                    }
                }
            });
        ProducerImpl<byte[]> producer1 = (ProducerImpl<byte[]>) client.newProducer().topic(topic)
                .sendTimeout(0, TimeUnit.SECONDS)
                .enableBatching(false).create();

        // Trigger a resending by unloading topics.
        AtomicReference<CompletableFuture<MessageId>> latestPublishing = new AtomicReference<>();
        synchronized (stuckProducerReconnection) {
            stuckProducerReconnection.set(true);
            admin.topics().unload(topic);
            for (int i = 0; i < 10; i++) {
                ByteBuf payload = PulsarByteBufAllocator.DEFAULT.heapBuffer(1);
                MessageMetadata messageMetadata = new MessageMetadata();
                messageMetadata.setUncompressedSize(1);
                MessageImpl<byte[]> message1 = MessageImpl.create(topic, null, messageMetadata, payload,
                        Optional.empty(), null, Schema.BYTES, 0, true, 0);
                // Mock bugs, which publish messages with 0 numMessagesInBatch.
                message1.getMessageBuilder().setNumMessagesInBatch(0);
                latestPublishing.set(producer1.sendAsync(message1));
            }
            stuckProducerReconnection.set(false);
        }

        // Verify: no messages being stuck.
        latestPublishing.get().get(10, TimeUnit.SECONDS);

        // cleanup.
        producer1.close();
        client.close();
        admin.topics().delete(topic, false);
    }
}
