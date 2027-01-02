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
package org.apache.pulsar.compaction;

import static org.apache.pulsar.broker.BrokerTestUtil.newUniqueName;
import static org.apache.pulsar.broker.BrokerTestUtil.spyWithoutRecordingInvocations;
import static org.apache.pulsar.compaction.Compactor.COMPACTION_SUBSCRIPTION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import lombok.Cleanup;
import lombok.CustomLog;
import lombok.SneakyThrows;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.client.api.OpenBuilder;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.ManagedLedgerInfo;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerFactoryImpl;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.impl.MetaStore;
import org.apache.bookkeeper.mledger.impl.MetaStore.MetaStoreCallback;
import org.apache.bookkeeper.mledger.proto.ManagedCursorInfo;
import org.apache.commons.lang3.mutable.MutableLong;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.intercept.MockBrokerInterceptor;
import org.apache.pulsar.broker.namespace.NamespaceService;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.broker.service.StickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.service.persistent.SystemTopic;
import org.apache.pulsar.broker.service.plugin.EntryFilter;
import org.apache.pulsar.client.admin.LongRunningProcessStatus;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerBuilder;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.EncryptionKeyInfo;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Range;
import org.apache.pulsar.client.api.RawMessage;
import org.apache.pulsar.client.api.RawReader;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderBuilder;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.RawMessageImpl;
import org.apache.pulsar.client.impl.ReaderImpl;
import org.apache.pulsar.common.allocator.PulsarByteBufAllocator;
import org.apache.pulsar.common.api.proto.CommandAck;
import org.apache.pulsar.common.api.proto.MessageIdData;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.apache.pulsar.common.api.proto.SingleMessageMetadata;
import org.apache.pulsar.common.compression.CompressionCodecProvider;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.BacklogQuota;
import org.apache.pulsar.common.policies.data.BacklogQuota.BacklogQuotaType;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.DispatchRate;
import org.apache.pulsar.common.policies.data.InactiveTopicDeleteMode;
import org.apache.pulsar.common.policies.data.InactiveTopicPolicies;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.SubscribeRate;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.Markers;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.common.util.Murmur3_32Hash;
import org.apache.pulsar.compaction.TopicCompactionService.MessagePosition;
import org.apache.pulsar.metadata.api.Stat;
import org.awaitility.Awaitility;
import org.mockito.Mockito;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker-impl")
@CustomLog
public class CompactionTest extends MockedPulsarServiceBaseTest {
    protected ScheduledExecutorService compactionScheduler;
    protected BookKeeper bk;
    private PublishingOrderCompactor compactor;
    private volatile java.util.function.Consumer<org.apache.pulsar.broker.service.Consumer> consumerCreated = __ -> {};
    private int defaultCursorMaxEntriesPerLedger;

    @Override
    protected void doInitConf() throws Exception {
        super.doInitConf();
        conf.setDispatcherMaxReadBatchSize(1);
        conf.setForceDeleteNamespaceAllowed(true);
    }

    @BeforeClass
    @Override
    public void setup() throws Exception {
        super.internalSetup();
        defaultCursorMaxEntriesPerLedger = conf.getManagedLedgerCursorMaxEntriesPerLedger();
        pulsar.getBrokerService().setInterceptor(new MockBrokerInterceptor() {

            @Override
            public void consumerCreated(ServerCnx cnx, org.apache.pulsar.broker.service.Consumer consumer,
                                        Map<String, String> metadata) {
                consumerCreated.accept(consumer);
            }
        });

        admin.clusters().createCluster(configClusterName,
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());

        admin.tenants().createTenant("my-tenant",
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Set.of(configClusterName)));
        admin.namespaces().createNamespace("my-tenant/my-ns");

        compactionScheduler = Executors.newSingleThreadScheduledExecutor(
                new ThreadFactoryBuilder().setNameFormat("compaction-%d").setDaemon(true).build());
        bk = pulsar.getBookKeeperClientFactory().create(this.conf, null, null, Optional.empty(), null).get();
        compactor = new PublishingOrderCompactor(conf, pulsarClient, bk, compactionScheduler);
    }

    @AfterClass(alwaysRun = true)
    @Override
    public void cleanup() throws Exception {
        super.internalCleanup();
        bk.close();
        if (compactionScheduler != null) {
            compactionScheduler.shutdownNow();
        }
    }

    @BeforeMethod(alwaysRun = true)
    public void beforeMethod() throws Exception {
        admin.namespaces().removeRetention("my-tenant/my-ns");
        conf.setManagedLedgerCursorMaxEntriesPerLedger(defaultCursorMaxEntriesPerLedger);
        AbstractTwoPhaseCompactor.injectionBeforePhaseOne = () -> {};
        AbstractTwoPhaseCompactor.injectionAfterSeekInPhaseTwo = () -> {};
        AbstractTwoPhaseCompactor.injectionPhaseTwoSeek = RawReader::seekAsync;
        consumerCreated = __ -> {};
        pulsarTestContext.getMockBookKeeper().setDefaultReadEntriesDelayMillis(1);
    }

    protected long compact(String topic) throws ExecutionException, InterruptedException {
        return compactor.compact(topic).get();
    }


    protected long compact(String topic, CryptoKeyReader cryptoKeyReader)
            throws ExecutionException, InterruptedException {
        return compactor.compact(topic).get();
    }

    protected PublishingOrderCompactor getCompactor() {
        return compactor;
    }

    private static final String MARKER_KEY = "__marker";

    /**
     * Receives the rest of what the consumer would get, without waiting for a receive timeout: publishes a marker
     * after everything the test wrote and returns the messages received before it. A consumer gets the messages of
     * a topic in order, so anything else still to come for it arrives before the marker. The marker stays on the
     * topic, so only use this when the test doesn't read the topic again with another subscription.
     */
    private <T> List<Message<T>> receiveUntilMarker(Consumer<T> consumer, Schema<T> schema, T markerValue)
            throws PulsarClientException {
        try (Producer<T> producer = pulsarClient.newProducer(schema).topic(consumer.getTopic())
                .enableBatching(false).create()) {
            producer.newMessage().key(MARKER_KEY).value(markerValue).send();
        }
        List<Message<T>> received = new ArrayList<>();
        while (true) {
            Message<T> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message, "The marker message did not arrive");
            if (MARKER_KEY.equals(message.getKey())) {
                consumer.acknowledge(message);
                return received;
            }
            received.add(message);
        }
    }

    private List<Message<byte[]>> receiveUntilMarker(Consumer<byte[]> consumer) throws PulsarClientException {
        return receiveUntilMarker(consumer, Schema.BYTES, "marker".getBytes());
    }

    @DataProvider
    public Object[][] automaticCompactionSettings() {
        return new Object[][]{{0L}, {1_000_000L}};
    }

    @Test(dataProvider = "automaticCompactionSettings", timeOut = 30000)
    public void testBacklogQuotaEvictionWhenOnlyCompactionExceedsLimit(long threshold) throws Exception {
        String topic = "persistent://my-tenant/my-ns/quota-" + UUID.randomUUID();
        @Cleanup Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(false).create();
        producer.newMessage().key("key").value("old").send();
        triggerAndWaitCompaction(topic);
        var original = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        admin.topicPolicies().setCompactionThreshold(topic, threshold);
        Awaitility.await().until(() -> original.isCompactionEnabled() == (threshold > 0));
        var cursor = original.getSubscription(COMPACTION_SUBSCRIPTION).getCursor();
        var before = cursor.getMarkDeletedPosition();
        for (int i = 0; i < 8; i++) {
            producer.newMessage().key("key").value("x".repeat(1024)).send();
        }
        admin.topics().createSubscription(topic, "regular", MessageId.latest);
        var regular = original.getSubscription("regular").getCursor();
        var start = regular.getMarkDeletedPosition();
        producer.newMessage().key("one").value("1").send();
        var last = (MessageIdAdv) producer.newMessage().key("two").value("2").send();
        var lastPosition = PositionFactory.create(last.getLedgerId(), last.getEntryId());

        var quota = BacklogQuota.builder().limitSize(3000)
                .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction).build();
        var persistentTopic = Mockito.spy(original);
        Mockito.doReturn(quota).when(persistentTopic).getBacklogQuota(BacklogQuotaType.destination_storage);
        pulsar.getBrokerService().getBacklogQuotaManager().handleExceededBacklogQuota(
                persistentTopic, BacklogQuotaType.destination_storage, false);
        if (threshold > 0) {
            Awaitility.await().untilAsserted(() -> {
                Position horizon = original.getTopicCompactionService().getLastCompactedPosition().get();
                assertNotNull(horizon);
                assertTrue(horizon.compareTo(lastPosition) >= 0);
            });
        } else {
            Mockito.verify(persistentTopic, Mockito.never()).triggerCompactionWithCheckHasMoreMessages();
            assertEquals(cursor.getMarkDeletedPosition(), before);
        }
        assertEquals(regular.getMarkDeletedPosition(), start);
    }

    @DataProvider
    public Object[][] quotaChecks() {
        return new Object[][]{
                {BacklogQuotaType.destination_storage, false},
                {BacklogQuotaType.message_age, false},
                {BacklogQuotaType.message_age, true}
        };
    }

    @Test(dataProvider = "quotaChecks", timeOut = 30000)
    public void testBacklogQuotaEviction(BacklogQuotaType type, boolean precise) throws Exception {
        String topic = "persistent://my-tenant/my-ns/quota-" + UUID.randomUUID();
        @Cleanup Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(false).create();
        var original = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        var ml = original.getManagedLedger();
        ml.getConfig().setMaxEntriesPerLedger(2);
        ml.getConfig().setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        producer.newMessage().key("updated").value("old").send();
        producer.newMessage().key("deleted").value("old").send();
        triggerAndWaitCompaction(topic);
        var cursor = original.getSubscription(COMPACTION_SUBSCRIPTION).getCursor();
        var before = cursor.getMarkDeletedPosition();
        admin.topics().createSubscription(topic, "regular", MessageId.latest);
        var regular = original.getSubscription("regular").getCursor();
        var start = regular.getMarkDeletedPosition();
        producer.newMessage().key("updated").value("new").send();
        producer.newMessage().key("deleted").value(null).send();
        String value = "x".repeat(1024);
        for (int i = 0; i < 6; i++) {
            producer.newMessage().key("other").value(value).send();
        }
        if (type == BacklogQuotaType.message_age) {
            TimeUnit.SECONDS.sleep(3);
        }
        producer.newMessage().key("fresh").value("fresh").send();

        var quota = BacklogQuota.builder().limitSize(2000).limitTime(2)
                .retentionPolicy(BacklogQuota.RetentionPolicy.consumer_backlog_eviction).build();
        var persistentTopic = Mockito.spy(original);
        Mockito.doReturn(quota).when(persistentTopic).getBacklogQuota(type);
        // Delay compaction so we can inspect both cursors after eviction.
        Mockito.doReturn(true).when(persistentTopic).isCompactionEnabled();
        Mockito.doReturn(CompletableFuture.completedFuture(null)).when(persistentTopic)
                .triggerCompactionWithCheckHasMoreMessages();
        pulsar.getBrokerService().getBacklogQuotaManager().handleExceededBacklogQuota(persistentTopic, type, precise);
        Awaitility.await().until(() -> regular.getMarkDeletedPosition().compareTo(start) > 0);
        var after = cursor.getMarkDeletedPosition();

        var trimmed = new CompletableFuture<Void>();
        ml.trimConsumedLedgersInBackground(trimmed);
        trimmed.get();
        triggerAndWaitCompaction(topic);
        @Cleanup Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topic)
                .startMessageId(MessageId.earliest).readCompacted(true).create();
        Map<String, String> actual = new HashMap<>();
        while (reader.hasMessageAvailable()) {
            var message = reader.readNext(5, TimeUnit.SECONDS);
            actual.put(message.getKey(), message.getValue());
        }
        assertEquals(actual, Map.of("updated", "new", "other", value, "fresh", "fresh"));
        assertEquals(after, before);
        assertTrue(regular.hasMoreEntries());
        Mockito.verify(persistentTopic).triggerCompactionWithCheckHasMoreMessages();
    }

    @Test
    public void testCompactionNotBlockedBySubscribeRateLimit() throws Exception {
        String namespace = "my-tenant/my-ns";
        String topic = "persistent://" + namespace + "/compaction-with-subscribe-rate-limit";

        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
            for (int i = 0; i < 10; i++) {
                producer.newMessage().key("key" + (i % 2)).value(("my-message-" + i).getBytes()).send();
            }
        }

        // Allow a single subscribe per consumer within a long period. The compactor's reader consumes the only
        // token when it first subscribes, so the re-subscribe triggered by the phase-two seek would be throttled
        // if the limit applied to the compaction subscription, stalling the compaction.
        admin.namespaces().setSubscribeRate(namespace, new SubscribeRate(1, 3600));
        Awaitility.await().untilAsserted(() -> {
            PersistentTopic persistentTopic =
                    (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get();
            assertTrue(persistentTopic.getSubscribeRateLimiter().isPresent());
        });

        try {
            compactor.compact(topic).get(30, TimeUnit.SECONDS);
        } finally {
            admin.namespaces().removeSubscribeRate(namespace);
        }
    }

    @Test
    public void testCompaction() throws Exception {
        String topic = "persistent://my-tenant/my-ns/compaction";
        final int numMessages = 20;
        final int maxKeys = 10;

        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        Map<String, byte[]> expected = new HashMap<>();
        List<Pair<String, byte[]>> all = new ArrayList<>();
        Random r = new Random(0);

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1").readCompacted(true).subscribe().close();

        for (int j = 0; j < numMessages; j++) {
            int keyIndex = r.nextInt(maxKeys);
            String key = "key" + keyIndex;
            byte[] data = ("my-message-" + key + "-" + j).getBytes();
            producer.newMessage().key(key).value(data).send();
            expected.put(key, data);
            all.add(Pair.of(key, data));
        }

        compact(topic);

        PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topic, false);
        // Compacted topic ledger should have same number of entry equals to number of unique key.
        assertEquals(expected.size(), internalStats.compactedLedger.entries);
        assertTrue(internalStats.compactedLedger.ledgerId > -1);
        assertFalse(internalStats.compactedLedger.offloaded);

        // consumer with readCompacted enabled only get compacted entries
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            while (true) {
                Message<byte[]> m = consumer.receive(2, TimeUnit.SECONDS);
                assertEquals(expected.remove(m.getKey()), m.getData());
                if (expected.isEmpty()) {
                    break;
                }
            }
            assertTrue(expected.isEmpty());
        }

        // can get full backlog if read compacted disabled
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(false).subscribe()) {
            while (true) {
                Message<byte[]> m = consumer.receive(2, TimeUnit.SECONDS);
                Pair<String, byte[]> expectedMessage = all.remove(0);
                assertEquals(expectedMessage.getLeft(), m.getKey());
                assertEquals(expectedMessage.getRight(), m.getData());
                if (all.isEmpty()) {
                    break;
                }
            }
            assertTrue(all.isEmpty());
        }
    }

    @Test
    public void testCompactionWithReader() throws Exception {
        String topic = "persistent://my-tenant/my-ns/compaction-with-reader";
        final int numMessages = 20;
        final int maxKeys = 10;

        // Configure retention to ensue data is retained for reader
        admin.namespaces().setRetention("my-tenant/my-ns", new RetentionPolicies(-1, -1));

        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        Map<String, String> expected = new HashMap<>();
        List<Pair<String, String>> all = new ArrayList<>();
        Random r = new Random(0);

        for (int j = 0; j < numMessages; j++) {
            int keyIndex = r.nextInt(maxKeys);
            String key = "key" + keyIndex;
            String value = "my-message-" + key + "-" + j;
            producer.newMessage().key(key).value(value.getBytes()).send();
            expected.put(key, value);
            all.add(Pair.of(key, value));
        }

        compact(topic);


        // consumer with readCompacted enabled only get compacted entries
        try (Reader<byte[]> reader = pulsarClient.newReader().topic(topic).readCompacted(true)
                .startMessageId(MessageId.earliest).create()) {
            while (true) {
                Message<byte[]> m = reader.readNext(2, TimeUnit.SECONDS);
                assertEquals(expected.remove(m.getKey()), new String(m.getData()));
                if (expected.isEmpty()) {
                    break;
                }
            }
            assertTrue(expected.isEmpty());
        }

        // can get full backlog if read compacted disabled
        try (Reader<byte[]> reader = pulsarClient.newReader().topic(topic).readCompacted(false)
                .startMessageId(MessageId.earliest).create()) {
            while (true) {
                Message<byte[]> m = reader.readNext(2, TimeUnit.SECONDS);
                Pair<String, String> expectedMessage = all.remove(0);
                assertEquals(expectedMessage.getLeft(), m.getKey());
                assertEquals(expectedMessage.getRight(), new String(m.getData()));
                if (all.isEmpty()) {
                    break;
                }
            }
            assertTrue(all.isEmpty());
        }
    }


    @Test
    public void testReadCompactedBeforeCompaction() throws Exception {
        String topic = "persistent://my-tenant/my-ns/read-compacted-before-compaction";

        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .enableBatching(false)
            .create();

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1").readCompacted(true).subscribe().close();

        producer.newMessage().key("key0").value("content0".getBytes()).send();
        producer.newMessage().key("key0").value("content1".getBytes()).send();
        producer.newMessage().key("key0").value("content2".getBytes()).send();

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            Message<byte[]> m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content0".getBytes());

            m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content1".getBytes());

            m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content2".getBytes());
        }

        compact(topic);

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            Message<byte[]> m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content2".getBytes());
        }
    }

    @Test
    public void testReadEntriesAfterCompaction() throws Exception {
        String topic = "persistent://my-tenant/my-ns/read-entries-after-compaction";

        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .enableBatching(false)
            .create();

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1").readCompacted(true).subscribe().close();

        producer.newMessage().key("key0").value("content0".getBytes()).send();
        producer.newMessage().key("key0").value("content1".getBytes()).send();
        producer.newMessage().key("key0").value("content2".getBytes()).send();

        compact(topic);

        producer.newMessage().key("key0").value("content3".getBytes()).send();

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            Message<byte[]> m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content2".getBytes());

            m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content3".getBytes());
        }
    }

    @Test
    public void testSeekEarliestAfterCompaction() throws Exception {
        String topic = "persistent://my-tenant/my-ns/seek-earliest-after-compaction";

        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .enableBatching(false)
            .create();

        producer.newMessage().key("key0").value("content0".getBytes()).send();
        producer.newMessage().key("key0").value("content1".getBytes()).send();
        producer.newMessage().key("key0").value("content2".getBytes()).send();

        compact(topic);

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            consumer.seek(MessageId.earliest);
            Message<byte[]> m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content2".getBytes());
        }

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(false).subscribe()) {
            consumer.seek(MessageId.earliest);

            Message<byte[]> m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content0".getBytes());

            m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content1".getBytes());

            m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content2".getBytes());
        }
    }

    @Test
    public void testBrokerRestartAfterCompaction() throws Exception {
        String topic = "persistent://my-tenant/my-ns/test-restart-after-compaction";

        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .enableBatching(false)
            .create();

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1").readCompacted(true).subscribe().close();

        producer.newMessage().key("key0").value("content0".getBytes()).send();
        producer.newMessage().key("key0").value("content1".getBytes()).send();
        producer.newMessage().key("key0").value("content2".getBytes()).send();

        compact(topic);

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            Message<byte[]> m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content2".getBytes());
        }

        // The subscribe below retries until the operation timeout, which is 30 s by default
        @Cleanup
        PulsarClient shortTimeoutClient = PulsarClient.builder().serviceUrl(lookupUrl.toString())
                .operationTimeout(2, TimeUnit.SECONDS).build();
        stopBroker();
        try (Consumer<byte[]> consumer = shortTimeoutClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            consumer.receive();
            fail("Shouldn't have been able to receive anything");
        } catch (PulsarClientException e) {
            // correct behaviour
        }
        startBroker();

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            Message<byte[]> m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content2".getBytes());
        }
    }

    @Test
    public void testCompactEmptyTopic() throws Exception {
        String topic = "persistent://my-tenant/my-ns/compact-empty-topic";

        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .enableBatching(false)
            .create();

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1").readCompacted(true).subscribe().close();

        compact(topic);

        producer.newMessage().key("key0").value("content0".getBytes()).send();

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            Message<byte[]> m = consumer.receive();
            assertEquals(m.getKey(), "key0");
            assertEquals(m.getData(), "content0".getBytes());
        }
    }

    @Test
    public void testFirstMessageRetained() throws Exception {
        String topic = "persistent://my-tenant/my-ns/first-message-retained";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
            producer.newMessage().key("key1").value("my-message-1".getBytes()).sendAsync();
            producer.newMessage().key("key2").value("my-message-2".getBytes()).sendAsync();
            producer.newMessage().key("key2").value("my-message-3".getBytes()).send();
        }

        // Read messages before compaction to get ids
        List<Message<byte[]>> messages = new ArrayList<>();
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").readCompacted(true).subscribe()) {
            messages.add(consumer.receive());
            messages.add(consumer.receive());
            messages.add(consumer.receive());
        }

        // compact the topic
        compact(topic);

        // Check that messages after compaction have same ids
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").readCompacted(true).subscribe()){
            Message<byte[]> message1 = consumer.receive();
            assertEquals(message1.getKey(), "key1");
            assertEquals(new String(message1.getData()), "my-message-1");
            assertEquals(message1.getMessageId(), messages.get(0).getMessageId());

            Message<byte[]> message2 = consumer.receive();
            assertEquals(message2.getKey(), "key2");
            assertEquals(new String(message2.getData()), "my-message-3");
            assertEquals(message2.getMessageId(), messages.get(2).getMessageId());
        }
    }

    @Test
    public void testBatchMessageIdsDontChange() throws Exception {
        String topic = "persistent://my-tenant/my-ns/batch-message-ids-dont-change";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
            .maxPendingMessages(3)
            .enableBatching(true)
            .batchingMaxMessages(3)
            .batchingMaxPublishDelay(1, TimeUnit.HOURS)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create()
        ) {
            producer.newMessage().key("key1").value("my-message-1".getBytes()).sendAsync();
            producer.newMessage().key("key2").value("my-message-2".getBytes()).sendAsync();
            producer.newMessage().key("key2").value("my-message-3".getBytes()).send();
        }

        // Read messages before compaction to get ids
        List<Message<byte[]>> messages = new ArrayList<>();
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
             .subscriptionName("sub1").readCompacted(true).subscribe()) {
            messages.add(consumer.receive());
            messages.add(consumer.receive());
            messages.add(consumer.receive());
        }

        // Ensure all messages are in same batch
        assertEquals(((BatchMessageIdImpl) messages.get(0).getMessageId()).getLedgerId(),
                            ((BatchMessageIdImpl) messages.get(1).getMessageId()).getLedgerId());
        assertEquals(((BatchMessageIdImpl) messages.get(0).getMessageId()).getLedgerId(),
                            ((BatchMessageIdImpl) messages.get(2).getMessageId()).getLedgerId());
        assertEquals(((BatchMessageIdImpl) messages.get(0).getMessageId()).getEntryId(),
                            ((BatchMessageIdImpl) messages.get(1).getMessageId()).getEntryId());
        assertEquals(((BatchMessageIdImpl) messages.get(0).getMessageId()).getEntryId(),
                            ((BatchMessageIdImpl) messages.get(2).getMessageId()).getEntryId());

        // compact the topic
        compact(topic);

        // Check that messages after compaction have same ids
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").readCompacted(true).subscribe()){
            Message<byte[]> message1 = consumer.receive();
            assertEquals(message1.getKey(), "key1");
            assertEquals(new String(message1.getData()), "my-message-1");

            Message<byte[]> message2 = consumer.receive();
            assertEquals(message2.getKey(), "key2");
            assertEquals(new String(message2.getData()), "my-message-3");
            if (getCompactor() instanceof StrategicTwoPhaseCompactor) {
                assertEquals(message1.getMessageId(), messages.get(0).getMessageId());
                assertEquals(message2.getMessageId(), messages.get(1).getMessageId());
            } else {
                assertEquals(message1.getMessageId(), messages.get(0).getMessageId());
                assertEquals(message2.getMessageId(), messages.get(2).getMessageId());
            }
        }
    }

    @Test
    public void testBatchMessageWithNullValue() throws Exception {
        String topic = "persistent://my-tenant/my-ns/batch-message-with-null-value";

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .receiverQueueSize(1).readCompacted(true).subscribe().close();

        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
            .maxPendingMessages(3)
            .enableBatching(true)
            .batchingMaxMessages(3)
            .batchingMaxPublishDelay(1, TimeUnit.HOURS)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create()
        ) {
            // batch 1
            producer.newMessage().key("key1").value("my-message-1".getBytes()).sendAsync();
            producer.newMessage().key("key1").value(null).sendAsync();
            producer.newMessage().key("key2").value("my-message-3".getBytes()).send();

            // batch 2
            producer.newMessage().key("key3").value("my-message-4".getBytes()).sendAsync();
            producer.newMessage().key("key3").value("my-message-5".getBytes()).sendAsync();
            producer.newMessage().key("key3").value("my-message-6".getBytes()).send();

            // batch 3
            producer.newMessage().key("key4").value("my-message-7".getBytes()).sendAsync();
            producer.newMessage().key("key4").value(null).sendAsync();
            producer.newMessage().key("key5").value("my-message-9".getBytes()).send();
        }


        // compact the topic
        compact(topic);

        // Read messages before compaction to get ids
        List<Message<byte[]>> messages;
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
             .subscriptionName("sub1").receiverQueueSize(1).readCompacted(true).subscribe()) {
            messages = receiveUntilMarker(consumer);
        }

        assertEquals(messages.size(), 3);
        assertEquals(messages.get(0).getKey(), "key2");
        assertEquals(messages.get(1).getKey(), "key3");
        assertEquals(messages.get(2).getKey(), "key5");
    }

    /**
     * Write raw non-batch entries directly to the managed ledger without
     * uncompressedSize, as seen with some non-Java clients. Verifies that
     * null-value tombstones remove keys during compaction.
     */
    @Test
    public void testNonBatchedMessageWithNullValue() throws Exception {
        String topic = "persistent://my-tenant/my-ns/non-batched-message-with-null-value";

        admin.topics().createNonPartitionedTopic(topic);
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .receiverQueueSize(1).readCompacted(true).subscribe().close();

        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topic, false).join().get();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) persistentTopic.getManagedLedger();

        long seqId = 0;

        // key1: value then null-value tombstone
        ml.addEntry(buildNonBatchEntry("key1", "my-message-1".getBytes(), seqId++));
        ml.addEntry(buildNonBatchEntry("key1", null, seqId++));

        // key2: value only (should survive)
        ml.addEntry(buildNonBatchEntry("key2", "my-message-3".getBytes(), seqId++));

        // key3: value then null-value tombstone
        ml.addEntry(buildNonBatchEntry("key3", "my-message-4".getBytes(), seqId++));
        ml.addEntry(buildNonBatchEntry("key3", null, seqId++));

        // key4: value only (should survive)
        ml.addEntry(buildNonBatchEntry("key4", "my-message-6".getBytes(), seqId++));

        compact(topic);

        List<Message<byte[]>> messages;
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
             .subscriptionName("sub1").receiverQueueSize(1).readCompacted(true).subscribe()) {
            messages = receiveUntilMarker(consumer);
        }

        assertEquals(messages.size(), 2);
        assertEquals(messages.get(0).getKey(), "key2");
        assertEquals(messages.get(1).getKey(), "key4");
    }

    private byte[] buildNonBatchEntry(String key, byte[] payload, long sequenceId) {
        org.apache.pulsar.common.api.proto.MessageMetadata metadata =
                new org.apache.pulsar.common.api.proto.MessageMetadata();
        metadata.setPartitionKey(key);
        metadata.setPublishTime(System.currentTimeMillis());
        metadata.setProducerName("test-non-batch");
        metadata.setSequenceId(sequenceId);
        if (payload == null) {
            metadata.setNullValue(true);
        }
        ByteBuf payloadBuf = io.netty.buffer.Unpooled.wrappedBuffer(
                payload != null ? payload : new byte[0]);
        ByteBuf entry = org.apache.pulsar.common.protocol.Commands.serializeMetadataAndPayload(
                org.apache.pulsar.common.protocol.Commands.ChecksumType.Crc32c,
                metadata, payloadBuf);
        byte[] bytes = new byte[entry.readableBytes()];
        entry.readBytes(bytes);
        entry.release();
        payloadBuf.release();
        return bytes;
    }

    @Test
    public void testWholeBatchCompactedOut() throws Exception {
        String topic = "persistent://my-tenant/my-ns/whole-batch-compacted-out";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producerNormal = pulsarClient.newProducer().topic(topic)
                 .enableBatching(false)
                 .messageRoutingMode(MessageRoutingMode.SinglePartition)
                 .create();
             Producer<byte[]> producerBatch = pulsarClient.newProducer().topic(topic)
                 .maxPendingMessages(3)
                 .enableBatching(true)
                 .batchingMaxMessages(3)
                 .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                 .messageRoutingMode(MessageRoutingMode.SinglePartition)
                 .create()) {
            producerBatch.newMessage().key("key1").value("my-message-1".getBytes()).sendAsync();
            producerBatch.newMessage().key("key1").value("my-message-2".getBytes()).sendAsync();
            producerBatch.newMessage().key("key1").value("my-message-3".getBytes()).sendAsync();
            producerNormal.newMessage().key("key1").value("my-message-4".getBytes()).send();
        }

        // compact the topic
        compact(topic);

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").readCompacted(true).subscribe()){
            Message<byte[]> message = consumer.receive();
            assertEquals(message.getKey(), "key1");
            assertEquals(new String(message.getData()), "my-message-4");
        }
    }

    @Test
    public void testKeyedChunkCompaction() throws Exception {
        for (var order : List.of(compactor, new EventTimeOrderCompactor(conf, pulsarClient, bk, compactionScheduler))) {
            String topic = newUniqueName("persistent://my-tenant/my-ns/chunked");
            String value = "a value spanning several chunks";
            try (var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                    .enableChunking(true).chunkMaxMessageSize(10).create()) {
                producer.newMessage().key("k").value("old").send();
                producer.newMessage().key("other").value("plain").send();
                producer.newMessage().key("k").value(value).send();
                order.compact(topic).get(30, TimeUnit.SECONDS);
                try (var reader = pulsarClient.newReader(Schema.STRING).topic(topic)
                        .startMessageId(MessageId.earliest).readCompacted(true).create()) {
                    assertEquals(reader.readNext(5, TimeUnit.SECONDS).getValue(), "plain");
                    var message = reader.readNext(5, TimeUnit.SECONDS);
                    assertNotNull(message);
                    assertEquals(message.getValue(), value);
                    assertFalse(reader.hasMessageAvailable());
                }
                try (var view = pulsarClient.newTableViewBuilder(Schema.STRING).topic(topic)
                        .createAsync().get(10, TimeUnit.SECONDS)) {
                    assertEquals(view.get("k"), value);
                }
            }
        }
    }

    @Test
    public void testKeyedChunksAcrossCompactions() throws Exception {
        String topic = newUniqueName("persistent://my-tenant/my-ns/interleaved");
        admin.lookups().lookupTopic(topic);
        var persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopic(topic, true).join().orElseThrow();
        var ledger = persistentTopic.getManagedLedger();
        ledger.addEntry(buildNonBatchEntry("k", new byte[]{1}, 0));
        ledger.addEntry(chunk("a", 0, 2));
        ledger.addEntry(chunk("b", 0, 3));
        ledger.addEntry(chunk("b", 2, 3)); // Missing the middle chunk.
        // No deliverable entry follows the pending prefix. Leave it available for the next pass.
        assertEquals(compactor.compact(topic).get(30, TimeUnit.SECONDS).longValue(), -1L);
        try (var reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .readCompacted(true).create()) {
            assertEquals(reader.readNext(5, TimeUnit.SECONDS).getData(), new byte[]{1});
        }

        ledger.addEntry(chunk("c", 0, 2));
        ledger.addEntry(chunk("c", 1, 2));
        ledger.addEntry(chunk("a", 1, 2));
        persistentTopic.updateLastDispatchablePosition(ledger.getLastConfirmedEntry());
        compactor.compact(topic).get(30, TimeUnit.SECONDS);
        try (var reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .readCompacted(true).create()) {
            assertEquals(reader.readNext(5, TimeUnit.SECONDS).getData(), new byte[]{'a', 'a'});
            assertFalse(reader.hasMessageAvailable());
        }

        ledger.addEntry(buildNonBatchEntry("k", null, 1));
        ledger.addEntry(buildNonBatchEntry("other", new byte[]{2}, 2));
        persistentTopic.updateLastDispatchablePosition(ledger.getLastConfirmedEntry());
        compactor.compact(topic).get(30, TimeUnit.SECONDS);
        try (var reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .readCompacted(true).create()) {
            assertEquals(reader.readNext(5, TimeUnit.SECONDS).getKey(), "other");
        }
    }

    @Test
    public void testKeyedChunkCompactionIgnoresRetriedMiddleChunk() throws Exception {
        String topic = newUniqueName("persistent://my-tenant/my-ns/retried-chunk");
        admin.lookups().lookupTopic(topic);
        var persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopic(topic, true).join().orElseThrow();
        var ledger = persistentTopic.getManagedLedger();
        ledger.addEntry(buildNonBatchEntry("k", new byte[]{1}, 0));
        ledger.addEntry(chunk("a", 0, 3));
        ledger.addEntry(chunk("a", 1, 3));
        ledger.addEntry(chunk("a", 1, 3));
        ledger.addEntry(chunk("a", 2, 3));
        persistentTopic.updateLastDispatchablePosition(ledger.getLastConfirmedEntry());
        compactor.compact(topic).get(30, TimeUnit.SECONDS);
        try (var reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .readCompacted(true).create()) {
            var message = reader.readNext(5, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(message.getData(), new byte[]{'a', 'a', 'a'});
            assertFalse(reader.hasMessageAvailable());
        }
    }

    @Test
    public void testKeyedChunkBeforeTombstone() throws Exception {
        String topic = newUniqueName("persistent://my-tenant/my-ns/pending");
        admin.lookups().lookupTopic(topic);
        var persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopic(topic, true).join().orElseThrow();
        var ledger = persistentTopic.getManagedLedger();
        ledger.addEntry(buildNonBatchEntry("other", new byte[]{1}, 0));
        ledger.addEntry(chunk("a", 0, 2));
        ledger.addEntry(buildNonBatchEntry("k", null, 1));
        persistentTopic.updateLastDispatchablePosition(ledger.getLastConfirmedEntry());
        compactor.compact(topic).get(30, TimeUnit.SECONDS);
        assertEquals(admin.topics().getInternalStats(topic, false).compactedLedger.entries, 3L);
        try (var view = pulsarClient.newTableViewBuilder(Schema.BYTES).topic(topic)
                .createAsync().get(10, TimeUnit.SECONDS)) {
            assertEquals(view.get("other"), new byte[]{1});
            assertNull(view.get("k"));
        }

        ledger.addEntry(chunk("a", 1, 2));
        persistentTopic.updateLastDispatchablePosition(ledger.getLastConfirmedEntry());
        compactor.compact(topic).get(30, TimeUnit.SECONDS);
        assertEquals(admin.topics().getInternalStats(topic, false).compactedLedger.entries, 3L);
        try (var view = pulsarClient.newTableViewBuilder(Schema.BYTES).topic(topic)
                .createAsync().get(10, TimeUnit.SECONDS)) {
            assertEquals(view.get("k"), new byte[]{'a', 'a'});
        }
    }

    @Test
    public void testKeyedChunkExpiry() throws Exception {
        String topic = newUniqueName("persistent://my-tenant/my-ns/expired");
        admin.lookups().lookupTopic(topic);
        var persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopic(topic, true).join().orElseThrow();
        var ledger = persistentTopic.getManagedLedger();
        ledger.addEntry(chunk("a", 0, 2, 1));
        ledger.addEntry(chunk("b", 0, 2, 1));
        ledger.addEntry(chunk("b", 1, 2, 1));
        persistentTopic.updateLastDispatchablePosition(ledger.getLastConfirmedEntry());
        compactor.compact(topic).get(30, TimeUnit.SECONDS);
        assertEquals(admin.topics().getInternalStats(topic, false).compactedLedger.entries, 2L);
    }

    @Test
    public void testKeyedChunkExpiryUsesPhaseOneStartCutoff() throws Exception {
        String topic = newUniqueName("persistent://my-tenant/my-ns/expiry-cutoff");
        admin.lookups().lookupTopic(topic);
        var persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopic(topic, true).join().orElseThrow();
        var ledger = persistentTopic.getManagedLedger();
        ledger.addEntry(buildNonBatchEntry("k", new byte[]{1}, 0));
        var injected = new AtomicBoolean();
        AbstractTwoPhaseCompactor.injectionBeforePhaseOne = () -> {
            if (injected.compareAndSet(false, true)) {
                long publishTime = System.currentTimeMillis()
                        - AbstractTwoPhaseCompactor.CHUNK_EXPIRY_MILLIS + 200;
                try {
                    ledger.addEntry(chunk("a", 0, 2, publishTime));
                    ledger.addEntry(buildNonBatchEntry("other", new byte[]{2}, 2));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                } catch (ManagedLedgerException e) {
                    throw new RuntimeException(e);
                }
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
                persistentTopic.updateLastDispatchablePosition(ledger.getLastConfirmedEntry());
            }
        };
        try {
            compactor.compact(topic).get(30, TimeUnit.SECONDS);
        } finally {
            AbstractTwoPhaseCompactor.injectionBeforePhaseOne = () -> {};
        }
        ledger.addEntry(chunk("a", 1, 2));
        persistentTopic.updateLastDispatchablePosition(ledger.getLastConfirmedEntry());
        compactor.compact(topic).get(30, TimeUnit.SECONDS);
        try (var reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .readCompacted(true).create()) {
            var other = reader.readNext(5, TimeUnit.SECONDS);
            assertNotNull(other);
            assertEquals(other.getKey(), "other");
            assertEquals(other.getData(), new byte[]{2});
            var message = reader.readNext(5, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(message.getKey(), "k");
            assertEquals(message.getData(), new byte[]{'a', 'a'});
            assertFalse(reader.hasMessageAvailable());
        }
    }

    private static byte[] chunk(String uuid, int index, int count) {
        return chunk(uuid, index, count, System.currentTimeMillis());
    }

    private static byte[] chunk(String uuid, int index, int count, long publishTime) {
        MessageMetadata metadata = new MessageMetadata().setPartitionKey("k").setProducerName(uuid)
                .setSequenceId(0).setPublishTime(publishTime).setUuid(uuid)
                .setChunkId(index).setNumChunksFromMsg(count).setTotalChunkMsgSize(count);
        ByteBuf payload = Unpooled.copiedBuffer(uuid, StandardCharsets.UTF_8);
        try {
            ByteBuf entry = Commands.serializeMetadataAndPayload(Commands.ChecksumType.Crc32c, metadata, payload);
            try {
                byte[] bytes = new byte[entry.readableBytes()];
                entry.readBytes(bytes);
                return bytes;
            } finally {
                entry.release();
            }
        } finally {
            payload.release();
        }
    }

    @DataProvider(name = "retainNullKey")
    public static Object[][] retainNullKey() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "retainNullKey")
    public void testKeyLessMessagesPassThrough(boolean retainNullKey) throws Exception {
        conf.setTopicCompactionRetainNullKey(retainNullKey);
        restartBroker();
        FieldUtils.writeField(compactor, "topicCompactionRetainNullKey", retainNullKey, true);

        String topic = "persistent://my-tenant/my-ns/key-less-messages-pass-through-" + retainNullKey;

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producerNormal = pulsarClient.newProducer().topic(topic).create();
                Producer<byte[]> producerBatch = pulsarClient.newProducer().topic(topic).maxPendingMessages(3)
                .enableBatching(true).batchingMaxMessages(3)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS).create()) {
            producerNormal.newMessage().value("my-message-1".getBytes()).send();

            producerBatch.newMessage().value("my-message-2".getBytes()).sendAsync();
            producerBatch.newMessage().key("key1").value("my-message-3".getBytes()).sendAsync();
            producerBatch.newMessage().key("key1").value("my-message-4".getBytes()).send();

            producerBatch.newMessage().key("key2").value("my-message-5".getBytes()).sendAsync();
            producerBatch.newMessage().key("key2").value("my-message-6".getBytes()).sendAsync();
            producerBatch.newMessage().value("my-message-7".getBytes()).send();

            producerNormal.newMessage().value("my-message-8".getBytes()).send();
        }

        // compact the topic
        compact(topic);

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").readCompacted(true).subscribe()){
            if (getCompactor() instanceof StrategicTwoPhaseCompactor) {
                Message<byte[]> message3 = consumer.receive();
                assertEquals(message3.getKey(), "key1");
                assertEquals(new String(message3.getData()), "my-message-4");

                Message<byte[]> message4 = consumer.receive();
                assertEquals(message4.getKey(), "key2");
                assertEquals(new String(message4.getData()), "my-message-6");

                assertEquals(receiveUntilMarker(consumer), List.of());
            } else {
                List<Pair<String, String>> result = new ArrayList<>();
                for (Message<byte[]> message : receiveUntilMarker(consumer)) {
                    result.add(Pair.of(message.getKey(),
                            message.getData() == null ? null : new String(message.getData())));
                }

                List<Pair<String, String>> expectList;
                if (retainNullKey) {
                    expectList = List.of(
                        Pair.of(null, "my-message-1"), Pair.of(null, "my-message-2"),
                        Pair.of("key1", "my-message-4"), Pair.of("key2", "my-message-6"),
                        Pair.of(null, "my-message-7"), Pair.of(null, "my-message-8"));
                } else {
                    expectList = List.of(Pair.of("key1", "my-message-4"), Pair.of("key2", "my-message-6"));
                }
                assertEquals(result, expectList);
            }
        }
    }


    @Test
    public void testEmptyPayloadDeletes() throws Exception {
        String topic = "persistent://my-tenant/my-ns/empty-payload-deletes";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producerNormal = pulsarClient.newProducer()
                 .topic(topic)
                 .enableBatching(false)
                 .create();
             Producer<byte[]> producerBatch = pulsarClient.newProducer()
                 .topic(topic)
                 .maxPendingMessages(3)
                 .enableBatching(true)
                 .batchingMaxMessages(3)
                 .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                 .create()) {

            // key0 persists through it all
            producerNormal.newMessage()
                    .key("key0")
                    .value("my-message-0".getBytes())
                    .send();

            // key1 is added but then deleted
            producerNormal.newMessage()
                    .key("key1")
                    .value("my-message-1".getBytes())
                    .send();

            producerNormal.newMessage()
                    .key("key1")
                    .send();

            // key2 is added but deleted in same batch
            producerBatch.newMessage()
                    .key("key2")
                    .value("my-message-2".getBytes())
                    .sendAsync();
            producerBatch.newMessage()
                    .key("key3")
                    .value("my-message-3".getBytes())
                    .sendAsync();
            producerBatch.newMessage()
                    .key("key2").send();

            // key3 is added in previous batch, deleted in this batch
            producerBatch.newMessage()
                                    .key("key3")
                                    .sendAsync();
            producerBatch.newMessage()
                    .key("key4")
                    .value("my-message-3".getBytes())
                    .sendAsync();
            producerBatch.newMessage()
                                    .key("key4")
                                    .send();

            // key4 is added, deleted, then resurrected
            producerNormal.newMessage()
                    .key("key4")
                    .value("my-message-4".getBytes())
                    .send();
        }

        // compact the topic
        compact(topic);

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").readCompacted(true).subscribe()){
            Message<byte[]> message1 = consumer.receive();
            assertEquals(message1.getKey(), "key0");
            assertEquals(new String(message1.getData()), "my-message-0");

            Message<byte[]> message2 = consumer.receive();
            assertEquals(message2.getKey(), "key4");
            assertEquals(new String(message2.getData()), "my-message-4");
        }
    }

    @Test
    public void testEmptyPayloadDeletesWhenCompressed() throws Exception {
        String topic = "persistent://my-tenant/my-ns/empty-payload-deletes-when-compressed";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producerNormal = pulsarClient.newProducer()
                 .topic(topic)
                 .enableBatching(false)
                 .compressionType(CompressionType.LZ4)
                 .create();
             Producer<byte[]> producerBatch = pulsarClient.newProducer()
                 .topic(topic)
                 .maxPendingMessages(3)
                 .enableBatching(true)
                 .compressionType(CompressionType.LZ4)
                 .batchingMaxMessages(3)
                 .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                 .create()) {

            // key0 persists through it all
            producerNormal.newMessage()
                    .key("key0")
                    .value("my-message-0".getBytes()).send();

            // key1 is added but then deleted
            producerNormal.newMessage()
                    .key("key1")
                    .value("my-message-1".getBytes()).send();

            producerNormal.newMessage()
                    .key("key1").send();

            // key2 is added but deleted in same batch
            producerBatch.newMessage()
                    .key("key2")
                    .value("my-message-2".getBytes()).sendAsync();
            producerBatch.newMessage()
                    .key("key3")
                    .value("my-message-3".getBytes()).sendAsync();
            producerBatch.newMessage()
                    .key("key2").send();

            // key3 is added in previous batch, deleted in this batch
            producerBatch.newMessage()
                    .key("key3")
                    .sendAsync();
            producerBatch.newMessage()
                    .key("key4")
                    .value("my-message-3".getBytes())
                    .sendAsync();
            producerBatch.newMessage()
                    .key("key4")
                    .send();

            // key4 is added, deleted, then resurrected
            producerNormal.newMessage()
                    .key("key4")
                    .value("my-message-4".getBytes())
                    .send();
        }

        // compact the topic
        compact(topic);

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").readCompacted(true).subscribe()){
            Message<byte[]> message1 = consumer.receive();
            assertEquals(message1.getKey(), "key0");
            assertEquals(new String(message1.getData()), "my-message-0");

            Message<byte[]> message2 = consumer.receive();
            assertEquals(message2.getKey(), "key4");
            assertEquals(new String(message2.getData()), "my-message-4");
        }
    }

    // test compact no keys

    @Test
    public void testCompactorReadsCompacted() throws Exception {
        String topic = "persistent://my-tenant/my-ns/compactor-reads-compacted";

        // capture opened ledgers
        Set<Long> ledgersOpened = Sets.newConcurrentHashSet();
        when(pulsarTestContext.getBookKeeperClient().newOpenLedgerOp()).thenAnswer(
                (invocation) -> {
                    OpenBuilder builder = (OpenBuilder) spyWithoutRecordingInvocations(invocation.callRealMethod());
                    when(builder.withLedgerId(anyLong())).thenAnswer(
                            (invocation2) -> {
                                ledgersOpened.add((Long) invocation2.getArguments()[0]);
                                return invocation2.callRealMethod();
                            });
                    return builder;
                });

        // subscribe before sending anything, so that we get all messages in sub1
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1").subscribe().close();

        // create the topic on the broker
        try (Producer<byte[]> producerNormal = pulsarClient.newProducer().topic(topic).create()) {
            producerNormal.newMessage()
                    .key("key0")
                    .value("my-message-0".getBytes())
                    .send();
        }

        // force ledger roll
        pulsar.getBrokerService().getTopicReference(topic).get().close(false).get();

        // write a message to avoid issue #1517
        try (Producer<byte[]> producerNormal = pulsarClient.newProducer().topic(topic).create()) {
            producerNormal.newMessage()
                    .key("key1")
                    .value("my-message-1".getBytes())
                    .send();
        }

        // verify second ledger created
        String managedLedgerName = ((PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).get())
            .getManagedLedger().getName();
        ManagedLedgerInfo info = pulsar.getDefaultManagedLedgerFactory().getManagedLedgerInfo(managedLedgerName);
        assertEquals(info.ledgers.size(), 2);
        // Reloading the topic opens the last ledger to recover its stats and the cursor ledgers to recover the
        // cursors, through the same open builder. Only count the ledgers opened by the compaction itself.
        ledgersOpened.clear();

        // compact the topic
        compact(topic);

        // should have opened all except last to read
        assertTrue(ledgersOpened.contains(info.ledgers.get(0).ledgerId));
        assertFalse(ledgersOpened.contains(info.ledgers.get(1).ledgerId));
        ledgersOpened.clear();

        try (Producer<byte[]> producerNormal = pulsarClient.newProducer().topic(topic).create()) {
            producerNormal.newMessage()
                    .key("key2")
                    .value("my-message".getBytes())
                    .send();
        }
        // force broker to close resources for topic
        pulsar.getBrokerService().getTopicReference(topic).get().close(false).get();

        // write a message to avoid issue #1517
        try (Producer<byte[]> producerNormal = pulsarClient.newProducer().topic(topic).create()) {
            producerNormal.newMessage()
                    .key("key2")
                    .value("my-message-2".getBytes())
                    .send();
        }

        info = pulsar.getDefaultManagedLedgerFactory().getManagedLedgerInfo(managedLedgerName);
        assertEquals(info.ledgers.size(), 3);

        // should only have opened the penultimate ledger to get stat
        assertFalse(ledgersOpened.contains(info.ledgers.get(0).ledgerId));
        assertTrue(ledgersOpened.contains(info.ledgers.get(1).ledgerId));
        assertFalse(ledgersOpened.contains(info.ledgers.get(2).ledgerId));
        ledgersOpened.clear();

        // compact the topic again
        compact(topic);

        // shouldn't have opened first ledger (already compacted), penultimate would have some uncompacted data.
        // last ledger already open for writing
        assertFalse(ledgersOpened.contains(info.ledgers.get(0).ledgerId));
        assertTrue(ledgersOpened.contains(info.ledgers.get(1).ledgerId));
        assertFalse(ledgersOpened.contains(info.ledgers.get(2).ledgerId));

        // all three messages should be there when we read compacted
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").readCompacted(true).subscribe()){
            Message<byte[]> message1 = consumer.receive();
            assertEquals(message1.getKey(), "key0");
            assertEquals(new String(message1.getData()), "my-message-0");

            Message<byte[]> message2 = consumer.receive();
            assertEquals(message2.getKey(), "key1");
            assertEquals(new String(message2.getData()), "my-message-1");

            Message<byte[]> message3 = consumer.receive();
            assertEquals(message3.getKey(), "key2");
            assertEquals(new String(message3.getData()), "my-message-2");
        }
    }

    @Test
    public void testCompactCompressedNoBatch() throws Exception {
        String topic = "persistent://my-tenant/my-ns/compact-compressed-no-batch";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .compressionType(CompressionType.LZ4).enableBatching(false).create()) {
            producer.newMessage()
                    .key("key1")
                    .value("my-message-1".getBytes())
                    .sendAsync();
            producer.newMessage()
                    .key("key2")
                    .value("my-message-2".getBytes())
                    .sendAsync();
            producer.newMessage()
                    .key("key2")
                    .value("my-message-3".getBytes())
                    .send();
        }

        // compact the topic
        compact(topic);

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").readCompacted(true).subscribe()){
            Message<byte[]> message1 = consumer.receive();
            assertEquals(message1.getKey(), "key1");
            assertEquals(new String(message1.getData()), "my-message-1");

            Message<byte[]> message2 = consumer.receive();
            assertEquals(message2.getKey(), "key2");
            assertEquals(new String(message2.getData()), "my-message-3");
        }
    }

    @Test
    public void testCompactCompressedBatching() throws Exception {
        String topic = "persistent://my-tenant/my-ns/compact-compressed-batching";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .compressionType(CompressionType.LZ4)
                .maxPendingMessages(3)
                .enableBatching(true)
                .batchingMaxMessages(3)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS).create()) {
            producer.newMessage()
                    .key("key1")
                    .value("my-message-1".getBytes())
                    .sendAsync();
            producer.newMessage()
                    .key("key2")
                    .value("my-message-2".getBytes())
                    .sendAsync();
            producer.newMessage()
                    .key("key2")
                    .value("my-message-3".getBytes())
                    .send();
        }

        // compact the topic
        compact(topic);

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").readCompacted(true).subscribe()){
            Message<byte[]> message1 = consumer.receive();
            assertEquals(message1.getKey(), "key1");
            assertEquals(new String(message1.getData()), "my-message-1");

            Message<byte[]> message2 = consumer.receive();
            assertEquals(message2.getKey(), "key2");
            assertEquals(new String(message2.getData()), "my-message-3");
        }
    }

    public static class EncKeyReader implements CryptoKeyReader {
        EncryptionKeyInfo keyInfo = new EncryptionKeyInfo();

        @Override
        public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> keyMeta) {
            String certFilePath = "./src/test/resources/certificate/public-key." + keyName;
            if (Files.isReadable(Paths.get(certFilePath))) {
                try {
                    keyInfo.setKey(Files.readAllBytes(Paths.get(certFilePath)));
                    return keyInfo;
                } catch (IOException e) {
                    fail("Failed to read certificate from " + certFilePath);
                }
            } else {
                fail("Certificate file " + certFilePath + " is not present or not readable.");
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
                    fail("Failed to read certificate from " + certFilePath);
                }
            } else {
                fail("Certificate file " + certFilePath + " is not present or not readable.");
            }
            return null;
        }
    }

    @Test
    public void testCompactEncryptedNoBatch() throws Exception {
        String topic = "persistent://my-tenant/my-ns/compact-encrypted-no-batch";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .addEncryptionKey("client-ecdsa.pem").cryptoKeyReader(new EncKeyReader())
                .enableBatching(false).create()) {
            producer.newMessage()
                    .key("key1")
                    .value("my-message-1".getBytes())
                    .sendAsync();
            producer.newMessage()
                    .key("key2")
                    .value("my-message-2".getBytes())
                    .sendAsync();
            producer.newMessage()
                    .key("key2")
                    .value("my-message-3".getBytes())
                    .send();
        }

        // compact the topic
        compact(topic, new EncKeyReader());

        // Check that messages after compaction have same ids
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").cryptoKeyReader(new EncKeyReader())
                .readCompacted(true).subscribe()){
            Message<byte[]> message1 = consumer.receive();
            assertEquals(message1.getKey(), "key1");
            assertEquals(new String(message1.getData()), "my-message-1");

            Message<byte[]> message2 = consumer.receive();
            assertEquals(message2.getKey(), "key2");
            assertEquals(new String(message2.getData()), "my-message-3");
        }
    }

    @Test
    public void testCompactEncryptedBatching() throws Exception {
        String topic = "persistent://my-tenant/my-ns/compact-encrypted-batching";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        ProducerBuilder<byte[]> builder = pulsarClient.newProducer().topic(topic)
                .maxPendingMessages(3)
                .blockIfQueueFull(true)
                .enableBatching(true)
                .batchingMaxMessages(3)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS);
        try (Producer<byte[]> producer = builder.create()) {
            for (int i = 0; i < 3; i++) {
                producer.newMessage().key("A").value(("plain-" + i).getBytes(StandardCharsets.UTF_8)).sendAsync();
            }
            producer.flush();
        }
        try (Producer<byte[]> producer = builder.addEncryptionKey("client-ecdsa.pem")
                .cryptoKeyReader(new EncKeyReader()).create()) {
            // The first two batches start with the same key, and the last batch starts with no key.
            String[] keys = {"A", "B", "C", "A", "A", "A", null, "D", "E"};
            for (int i = 0; i < keys.length; i++) {
                producer.newMessage().key(keys[i]).value(("encrypted-" + i).getBytes(StandardCharsets.UTF_8))
                        .sendAsync();
            }
            producer.flush();
        }

        // compact the topic
        compact(topic, new EncKeyReader());

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").cryptoKeyReader(new EncKeyReader())
                .readCompacted(true).subscribe()) {
            assertThat(receiveUntilMarker(consumer))
                    .extracting(message -> new String(message.getData(), StandardCharsets.UTF_8))
                    .containsExactly("plain-2", "encrypted-0", "encrypted-1", "encrypted-2", "encrypted-3",
                            "encrypted-4", "encrypted-5", "encrypted-6", "encrypted-7", "encrypted-8");
        }
    }

    @Test
    public void testCompactEncryptedBatchFollowedByTombstones() throws Exception {
        String topic = "persistent://my-tenant/my-ns/compact-encrypted-batch-followed-by-tombstones";
        String valueSuffix = "-value";

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        ProducerBuilder<byte[]> encryptedBuilder = pulsarClient.newProducer().topic(topic)
                .maxPendingMessages(3)
                .blockIfQueueFull(true)
                .enableBatching(true)
                .batchingMaxMessages(3)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .addEncryptionKey("client-ecdsa.pem")
                .cryptoKeyReader(new EncKeyReader());
        try (Producer<byte[]> producer = encryptedBuilder.create()) {
            // Single-key batch followed by a tombstone for that key.
            for (int i = 0; i < 3; i++) {
                producer.newMessage().key("A").value(("A" + i + valueSuffix).getBytes(StandardCharsets.UTF_8))
                        .sendAsync();
            }
            producer.flush();
            // Batch starting with the deleted key and containing other keys.
            producer.newMessage().key("B").value(("B0" + valueSuffix).getBytes(StandardCharsets.UTF_8)).sendAsync();
            producer.newMessage().key("C").value(("C0" + valueSuffix).getBytes(StandardCharsets.UTF_8)).sendAsync();
            producer.newMessage().key("D").value(("D0" + valueSuffix).getBytes(StandardCharsets.UTF_8)).sendAsync();
            producer.flush();
            // Batch whose deleted key is not its first message.
            producer.newMessage().key("E").value(("E0" + valueSuffix).getBytes(StandardCharsets.UTF_8)).sendAsync();
            producer.newMessage().key("F").value(("F0" + valueSuffix).getBytes(StandardCharsets.UTF_8)).sendAsync();
            producer.newMessage().key("G").value(("G0" + valueSuffix).getBytes(StandardCharsets.UTF_8)).sendAsync();
            producer.flush();
        }
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
            producer.newMessage().key("A").send();
            producer.newMessage().key("B").send();
            producer.newMessage().key("D").value(new byte[0]).send();
            producer.newMessage().key("H").send();
            producer.newMessage().key("Z").send();
        }
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .maxPendingMessages(3)
                .blockIfQueueFull(true)
                .enableBatching(true)
                .batchingMaxMessages(3)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .create()) {
            // The tombstone for F shares a readable batch with a value and a null-key record that compaction drops.
            producer.newMessage().key("F").sendAsync();
            producer.newMessage().key("H").value(("H0" + valueSuffix).getBytes(StandardCharsets.UTF_8)).sendAsync();
            producer.newMessage().value(("null-key" + valueSuffix).getBytes(StandardCharsets.UTF_8)).sendAsync();
            producer.flush();
        }

        compact(topic, new EncKeyReader());

        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
            producer.newMessage().key("A").send();
        }
        // All chunks of the replacement must survive, and only the completed group supersedes the delete.
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false)
                .enableChunking(true).chunkMaxMessageSize(4).create()) {
            producer.newMessage().key("Z").value(("Z0" + valueSuffix).getBytes(StandardCharsets.UTF_8)).send();
        }
        // The tombstones must survive another compaction of the compacted messages.
        compact(topic, new EncKeyReader());

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").cryptoKeyReader(new EncKeyReader())
                .readCompacted(true).subscribe()) {
            List<String> received = receiveUntilMarker(consumer).stream()
                    .map(message -> message.getKey() + ":"
                            + (message.getData() == null ? "null"
                            : new String(message.getData(), StandardCharsets.UTF_8)))
                    .toList();
            assertThat(received).containsExactlyInAnyOrder(
                    "A:A0" + valueSuffix, "A:A1" + valueSuffix, "A:A2" + valueSuffix, "A:null",
                    "B:B0" + valueSuffix, "C:C0" + valueSuffix, "D:D0" + valueSuffix, "B:null", "D:",
                    "E:E0" + valueSuffix, "F:F0" + valueSuffix, "G:G0" + valueSuffix, "F:null",
                    "H:H0" + valueSuffix, "Z:Z0" + valueSuffix);
            for (String key : List.of("A", "B", "F")) {
                int tombstone = received.indexOf(key + ":null");
                assertThat(tombstone).isGreaterThan(-1);
                int lastValue = -1;
                for (int i = 0; i < received.size(); i++) {
                    if (received.get(i).startsWith(key + ":") && !received.get(i).endsWith(":null")) {
                        lastValue = i;
                    }
                }
                assertThat(tombstone).isGreaterThan(lastValue);
            }
        }
    }

    @Test
    public void testEventTimeCompactionRebatchesReadableBatchesAfterEncryptedBatch() throws Exception {
        EventTimeOrderCompactor eventTimeCompactor =
                new EventTimeOrderCompactor(conf, pulsarClient, bk, compactionScheduler);

        // Case 1: an older value in a readable batch after an opaque encrypted batch must not return.
        String olderValueTopic = "persistent://my-tenant/my-ns/event-time-older-value";
        pulsarClient.newConsumer().topic(olderValueTopic).subscriptionName("sub1")
                .readCompacted(true).subscribe().close();
        try (Producer<byte[]> encrypted = pulsarClient.newProducer().topic(olderValueTopic)
                .enableBatching(true).batchingMaxMessages(2).batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .addEncryptionKey("client-ecdsa.pem").cryptoKeyReader(new EncKeyReader()).create()) {
            encrypted.newMessage().key("O1").value("opaque-1".getBytes(StandardCharsets.UTF_8)).sendAsync();
            encrypted.newMessage().key("O2").value("opaque-2".getBytes(StandardCharsets.UTF_8)).sendAsync();
            encrypted.flush();
        }
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(olderValueTopic)
                .enableBatching(false).create()) {
            producer.newMessage().key("K").value("new".getBytes(StandardCharsets.UTF_8)).eventTime(200L).send();
        }
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(olderValueTopic)
                .enableBatching(true).batchingMaxMessages(2).batchingMaxPublishDelay(1, TimeUnit.HOURS).create()) {
            producer.newMessage().key("A").eventTime(300L).sendAsync();
            producer.newMessage().key("K").value("old".getBytes(StandardCharsets.UTF_8)).eventTime(100L).sendAsync();
            producer.flush();
        }
        eventTimeCompactor.compact(olderValueTopic).get(30, TimeUnit.SECONDS);
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(olderValueTopic)
                .subscriptionName("sub1").cryptoKeyReader(new EncKeyReader())
                .readCompacted(true).subscribe()) {
            List<String> kValues = receiveUntilMarker(consumer).stream()
                    .filter(message -> "K".equals(message.getKey()))
                    .map(message -> message.getValue() == null ? "null"
                            : new String(message.getValue(), StandardCharsets.UTF_8))
                    .toList();
            assertThat(kValues).containsExactly("new");
        }

        // Case 2: a rejected older tombstone must not be returned after the latest value.
        String rejectedTombstoneTopic = "persistent://my-tenant/my-ns/event-time-rejected-tombstone";
        pulsarClient.newConsumer().topic(rejectedTombstoneTopic).subscriptionName("sub1")
                .readCompacted(true).subscribe().close();
        try (Producer<byte[]> encrypted = pulsarClient.newProducer().topic(rejectedTombstoneTopic)
                .enableBatching(true).batchingMaxMessages(2).batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .addEncryptionKey("client-ecdsa.pem").cryptoKeyReader(new EncKeyReader()).create()) {
            encrypted.newMessage().key("O1").value("opaque-1".getBytes(StandardCharsets.UTF_8)).sendAsync();
            encrypted.newMessage().key("O2").value("opaque-2".getBytes(StandardCharsets.UTF_8)).sendAsync();
            encrypted.flush();
        }
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(rejectedTombstoneTopic)
                .enableBatching(false).create()) {
            producer.newMessage().key("K").value("value".getBytes(StandardCharsets.UTF_8)).eventTime(200L).send();
        }
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(rejectedTombstoneTopic)
                .enableBatching(true).batchingMaxMessages(2).batchingMaxPublishDelay(1, TimeUnit.HOURS).create()) {
            producer.newMessage().key("A").eventTime(300L).sendAsync();
            producer.newMessage().key("K").eventTime(100L).sendAsync();
            producer.flush();
        }
        eventTimeCompactor.compact(rejectedTombstoneTopic).get(30, TimeUnit.SECONDS);
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(rejectedTombstoneTopic)
                .subscriptionName("sub1").cryptoKeyReader(new EncKeyReader())
                .readCompacted(true).subscribe()) {
            List<String> kValues = receiveUntilMarker(consumer).stream()
                    .filter(message -> "K".equals(message.getKey()))
                    .map(message -> message.getValue() == null ? "null"
                            : new String(message.getValue(), StandardCharsets.UTF_8))
                    .toList();
            assertThat(kValues).containsExactly("value");
        }
    }

    @Test
    public void testCompactEncryptedAndCompressedNoBatch() throws Exception {
        String topic = "persistent://my-tenant/my-ns/compact-encrypted-and-compressed-no-batch";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .addEncryptionKey("client-ecdsa.pem").cryptoKeyReader(new EncKeyReader())
                .compressionType(CompressionType.LZ4)
                .enableBatching(false).create()) {
            producer.newMessage()
                    .key("key1")
                    .value("my-message-1".getBytes())
                    .sendAsync();
            producer.newMessage()
                    .key("key2")
                    .value("my-message-2".getBytes())
                    .sendAsync();
            producer.newMessage()
                    .key("key2")
                    .value("my-message-3".getBytes())
                    .send();
        }

        // compact the topic
        compact(topic, new EncKeyReader());

        // Check that messages after compaction have same ids
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").cryptoKeyReader(new EncKeyReader())
                .readCompacted(true).subscribe()){
            Message<byte[]> message1 = consumer.receive();
            assertEquals(message1.getKey(), "key1");
            assertEquals(new String(message1.getData()), "my-message-1");

            Message<byte[]> message2 = consumer.receive();
            assertEquals(message2.getKey(), "key2");
            assertEquals(new String(message2.getData()), "my-message-3");
        }
    }

    @Test
    public void testCompactEncryptedAndCompressedBatching() throws Exception {
        String topic = "persistent://my-tenant/my-ns/compact-encrypted-and-compressed-batching";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .addEncryptionKey("client-ecdsa.pem").cryptoKeyReader(new EncKeyReader())
                .compressionType(CompressionType.LZ4)
                .maxPendingMessages(3)
                .enableBatching(true)
                .batchingMaxMessages(3)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS).create()) {
            producer.newMessage()
                    .key("key1")
                    .value("my-message-1".getBytes())
                    .sendAsync();
            producer.newMessage()
                    .key("key2")
                    .value("my-message-2".getBytes())
                    .sendAsync();
            producer.newMessage()
                    .key("key2")
                    .value("my-message-3".getBytes())
                    .send();
        }

        // compact the topic
        compact(topic, new EncKeyReader());

        // with encryption, all messages are passed through compaction as it doesn't
        // have the keys to decrypt the batch payload
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName("sub1").cryptoKeyReader(new EncKeyReader())
                .readCompacted(true).subscribe()){
            Message<byte[]> message1 = consumer.receive();
            assertEquals(message1.getKey(), "key1");
            assertEquals(new String(message1.getData()), "my-message-1");


            if (getCompactor() instanceof StrategicTwoPhaseCompactor) {
                Message<byte[]> message3 = consumer.receive();
                assertEquals(message3.getKey(), "key2");
                assertEquals(new String(message3.getData()), "my-message-3");
            } else {
                Message<byte[]> message2 = consumer.receive();
                assertEquals(message2.getKey(), "key2");
                assertEquals(new String(message2.getData()), "my-message-2");

                Message<byte[]> message3 = consumer.receive();
                assertEquals(message3.getKey(), "key2");
                assertEquals(new String(message3.getData()), "my-message-3");
            }
        }
    }

    @Test
    public void testEmptyPayloadDeletesWhenEncrypted() throws Exception {
        String topic = "persistent://my-tenant/my-ns/empty-payload-deletes-when-encrypted";

        // subscribe before sending anything, so that we get all messages
        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
            .readCompacted(true).subscribe().close();

        try (Producer<byte[]> producerNormal = pulsarClient.newProducer()
                 .topic(topic)
                 .enableBatching(false)
                 .addEncryptionKey("client-ecdsa.pem").cryptoKeyReader(new EncKeyReader())
                 .create();
             Producer<byte[]> producerBatch = pulsarClient.newProducer()
                 .topic(topic)
                 .maxPendingMessages(3)
                 .enableBatching(true)
                 .addEncryptionKey("client-ecdsa.pem").cryptoKeyReader(new EncKeyReader())
                 .batchingMaxMessages(3)
                 .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                 .create()) {

            // key0 persists through it all
            producerNormal.newMessage()
                    .key("key0")
                    .value("my-message-0".getBytes()).send();

            // key1 is added but then deleted
            producerNormal.newMessage()
                    .key("key1")
                    .value("my-message-1".getBytes()).send();

            producerNormal.newMessage()
                    .key("key1")
                    .send();

            // key2 is added but deleted in same batch
            producerBatch.newMessage()
                    .key("key2")
                    .value("my-message-2".getBytes()).sendAsync();
            producerBatch.newMessage()
                    .key("key3")
                    .value("my-message-3".getBytes()).sendAsync();
            producerBatch.newMessage()
                    .key("key2").send();

            // key4 is added, deleted, then resurrected
            producerNormal.newMessage()
                    .key("key4")
                    .value("my-message-4".getBytes()).send();
        }

        // compact the topic
        compact(topic, new EncKeyReader());

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .cryptoKeyReader(new EncKeyReader())
                .subscriptionName("sub1").readCompacted(true).subscribe()){
            Message<byte[]> message1 = consumer.receive();
            assertEquals(message1.getKey(), "key0");
            assertEquals(new String(message1.getData()), "my-message-0");

            if (getCompactor() instanceof StrategicTwoPhaseCompactor) {
                Message<byte[]> message3 = consumer.receive();
                assertEquals(message3.getKey(), "key3");
                assertEquals(new String(message3.getData()), "my-message-3");

                Message<byte[]> message5 = consumer.receive();
                assertEquals(message5.getKey(), "key4");
                assertEquals(new String(message5.getData()), "my-message-4");
            } else {
                // see all messages from batch
                Message<byte[]> message2 = consumer.receive();
                assertEquals(message2.getKey(), "key2");
                assertEquals(new String(message2.getData()), "my-message-2");

                Message<byte[]> message3 = consumer.receive();
                assertEquals(message3.getKey(), "key3");
                assertEquals(new String(message3.getData()), "my-message-3");

                Message<byte[]> message4 = consumer.receive();
                assertEquals(message4.getKey(), "key2");
                assertNull(message4.getData());

                Message<byte[]> message5 = consumer.receive();
                assertEquals(message5.getKey(), "key4");
                assertEquals(new String(message5.getData()), "my-message-4");
            }
        }
    }

    @DataProvider(name = "lastDeletedBatching")
    public static Object[][] lastDeletedBatching() {
        return new Object[][] {{true}, {false}};
    }

    @Test(timeOut = 20000, dataProvider = "lastDeletedBatching")
    public void testCompactionWithLastDeletedKey(boolean batching) throws Exception {
        String topic = "persistent://my-tenant/my-ns/compaction-with-last-deleted-key-" + batching;

        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(batching)
                .messageRoutingMode(MessageRoutingMode.SinglePartition).create();

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1").readCompacted(true).subscribe().close();

        producer.newMessage().key("1").value("1".getBytes()).send();
        producer.newMessage().key("2").value("2".getBytes()).send();
        producer.newMessage().key("3").value("3".getBytes()).send();
        producer.newMessage().key("1").value("".getBytes()).send();
        producer.newMessage().key("2").value("".getBytes()).send();

        compact(topic);

        Set<String> expected = Sets.newHashSet("3");
        // consumer with readCompacted enabled only get compacted entries
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            Message<byte[]> m = consumer.receive(2, TimeUnit.SECONDS);
            assertTrue(expected.remove(m.getKey()));
        }
    }

    @Test(timeOut = 20000, dataProvider = "lastDeletedBatching")
    public void testEmptyCompactionLedger(boolean batching) throws Exception {
        String topic = "persistent://my-tenant/my-ns/empty-compaction-ledger-" + batching;

        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(batching)
                .messageRoutingMode(MessageRoutingMode.SinglePartition).create();

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1").readCompacted(true).subscribe().close();

        producer.newMessage().key("1").value("1".getBytes()).send();
        producer.newMessage().key("2").value("2".getBytes()).send();
        producer.newMessage().key("1").value("".getBytes()).send();
        producer.newMessage().key("2").value("".getBytes()).send();

        compact(topic);

        // consumer with readCompacted enabled only get compacted entries
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            assertEquals(receiveUntilMarker(consumer), List.of());
        }
    }

    @Test(timeOut = 20000, dataProvider = "lastDeletedBatching")
    public void testAllEmptyCompactionLedger(boolean batchEnabled) throws Exception {
        final String topic = "persistent://my-tenant/my-ns/testAllEmptyCompactionLedger" + UUID.randomUUID().toString();

        final int messages = 10;

        // 1.create producer and publish message to the topic.
        ProducerBuilder<byte[]> builder = pulsarClient.newProducer().topic(topic);
        if (!batchEnabled) {
            builder.enableBatching(false);
        } else {
            builder.batchingMaxMessages(messages / 5);
        }

        Producer<byte[]> producer = builder.create();

        List<CompletableFuture<MessageId>> futures = new ArrayList<>(messages);
        for (int i = 0; i < messages; i++) {
            futures.add(producer.newMessage().keyBytes("1".getBytes()).value("".getBytes()).sendAsync());
        }

        FutureUtil.waitForAll(futures).get();

        // 2.compact the topic.
        compact(topic);

        // consumer with readCompacted enabled only get compacted entries
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            assertEquals(receiveUntilMarker(consumer), List.of());
        }
    }

    @Test(timeOut = 20000)
    public void testBatchAndNonBatchWithoutEmptyPayload()
            throws PulsarClientException, ExecutionException, InterruptedException {
        final String topic = "persistent://my-tenant/my-ns/testBatchAndNonBatchWithoutEmptyPayload"
                + UUID.randomUUID().toString();

        // 1.create producer and publish message to the topic.
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxPublishDelay(1, TimeUnit.DAYS)
                .create();

        final String k1 = "k1";
        final String k2 = "k2";
        producer.newMessage().key(k1).value("0".getBytes()).send();
        List<CompletableFuture<MessageId>> futures = new ArrayList<>(7);
        for (int i = 0; i < 2; i++) {
            futures.add(producer.newMessage().key(k1).value((i + 1 + "").getBytes()).sendAsync());
        }
        producer.flush();
        producer.newMessage().key(k1).value("3".getBytes()).send();
        for (int i = 0; i < 2; i++) {
            futures.add(producer.newMessage().key(k1).value((i + 4 + "").getBytes()).sendAsync());
        }
        producer.flush();

        for (int i = 0; i < 3; i++) {
            futures.add(producer.newMessage().key(k2).value((i + "").getBytes()).sendAsync());
        }

        producer.newMessage().key(k2).value("3".getBytes()).send();
        producer.flush();
        FutureUtil.waitForAll(futures).get();

        // 2.compact the topic.
        compact(topic);

        // consumer with readCompacted enabled only get compacted entries
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            Message<byte[]> m1 = consumer.receive(2, TimeUnit.SECONDS);
            Message<byte[]> m2 = consumer.receive(2, TimeUnit.SECONDS);
            assertNotNull(m1);
            assertNotNull(m2);
            assertEquals(m1.getKey(), k1);
            assertEquals(new String(m1.getValue()), "5");
            assertEquals(m2.getKey(), k2);
            assertEquals(new String(m2.getValue()), "3");
            assertEquals(receiveUntilMarker(consumer), List.of());
        }
    }
    @Test(timeOut = 20000)
    public void testBatchAndNonBatchWithEmptyPayload()
            throws PulsarClientException, ExecutionException, InterruptedException {
        final String topic = "persistent://my-tenant/my-ns/testBatchAndNonBatchWithEmptyPayload"
                + UUID.randomUUID().toString();

        // 1.create producer and publish message to the topic.
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxPublishDelay(1, TimeUnit.DAYS)
                .create();

        final String k1 = "k1";
        final String k2 = "k2";
        final String k3 = "k3";
        producer.newMessage().key(k1).value("0".getBytes()).send();
        List<CompletableFuture<MessageId>> futures = new ArrayList<>(7);
        for (int i = 0; i < 2; i++) {
            futures.add(producer.newMessage().key(k1).value((i + 1 + "").getBytes()).sendAsync());
        }
        producer.flush();
        producer.newMessage().key(k1).value("3".getBytes()).send();
        for (int i = 0; i < 2; i++) {
            futures.add(producer.newMessage().key(k1).value((i + 4 + "").getBytes()).sendAsync());
        }
        producer.flush();

        for (int i = 0; i < 3; i++) {
            futures.add(producer.newMessage().key(k2).value((i + 10 + "").getBytes()).sendAsync());
        }
        producer.flush();

        producer.newMessage().key(k2).value("".getBytes()).send();

        producer.newMessage().key(k3).value("0".getBytes()).send();

        FutureUtil.waitForAll(futures).get();

        // 2.compact the topic.
        compact(topic);

        // consumer with readCompacted enabled only get compacted entries
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            Message<byte[]> m1 = consumer.receive();
            Message<byte[]> m2 = consumer.receive();
            assertNotNull(m1);
            assertNotNull(m2);
            assertEquals(m1.getKey(), k1);
            assertEquals(m2.getKey(), k3);
            assertEquals(new String(m1.getValue()), "5");
            assertEquals(new String(m2.getValue()), "0");
            assertEquals(receiveUntilMarker(consumer), List.of());
        }
    }

    @Test(timeOut = 20000)
    public void testBatchAndNonBatchEndOfEmptyPayload()
            throws PulsarClientException, ExecutionException, InterruptedException {
        final String topic = "persistent://my-tenant/my-ns/testBatchAndNonBatchWithEmptyPayload"
                + UUID.randomUUID().toString();

        // 1.create producer and publish message to the topic.
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .enableBatching(true)
                .batchingMaxPublishDelay(1, TimeUnit.DAYS)
                .create();

        final String k1 = "k1";
        final String k2 = "k2";
        producer.newMessage().key(k1).value("0".getBytes()).send();
        List<CompletableFuture<MessageId>> futures = new ArrayList<>(7);
        for (int i = 0; i < 2; i++) {
            futures.add(producer.newMessage().key(k1).value((i + 1 + "").getBytes()).sendAsync());
        }
        producer.flush();
        producer.newMessage().key(k1).value("3".getBytes()).send();
        for (int i = 0; i < 2; i++) {
            futures.add(producer.newMessage().key(k1).value((i + 4 + "").getBytes()).sendAsync());
        }
        producer.flush();

        for (int i = 0; i < 3; i++) {
            futures.add(producer.newMessage().key(k2).value((i + 10 + "").getBytes()).sendAsync());
        }
        producer.flush();

        producer.newMessage().key(k2).value("".getBytes()).send();

        FutureUtil.waitForAll(futures).get();

        // 2.compact the topic.
        compact(topic);

        // consumer with readCompacted enabled only get compacted entries
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            Message<byte[]> m1 = consumer.receive();
            assertNotNull(m1);
            assertEquals(m1.getKey(), k1);
            assertEquals(new String(m1.getValue()), "5");
            assertEquals(receiveUntilMarker(consumer), List.of());
        }
    }

    @Test(timeOut = 20000, dataProvider = "lastDeletedBatching")
    public void testCompactMultipleTimesWithoutEmptyMessage(boolean batchEnabled)
            throws PulsarClientException, ExecutionException, InterruptedException {
        final String topic = "persistent://my-tenant/my-ns/testCompactMultipleTimesWithoutEmptyMessage"
                + UUID.randomUUID().toString();

        final int messages = 10;
        final String key = "1";

        // 1.create producer and publish message to the topic.
        ProducerBuilder<byte[]> builder = pulsarClient.newProducer().topic(topic);
        if (!batchEnabled) {
            builder.enableBatching(false);
        } else {
            builder.batchingMaxMessages(messages / 5);
        }

        Producer<byte[]> producer = builder.create();

        List<CompletableFuture<MessageId>> futures = new ArrayList<>(messages);
        for (int i = 0; i < messages; i++) {
            futures.add(producer.newMessage().key(key).value((i + "").getBytes()).sendAsync());
        }

        FutureUtil.waitForAll(futures).get();

        // 2.compact the topic.
        compact(topic);

        // 3. Send more ten messages
        futures.clear();
        for (int i = 0; i < messages; i++) {
            futures.add(producer.newMessage().key(key).value((i + 10 + "").getBytes()).sendAsync());
        }
        FutureUtil.waitForAll(futures).get();

        // 4.compact again.
        compactor.compact(topic).get();

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            Message<byte[]> m1 = consumer.receive();
            assertNotNull(m1);
            assertEquals(m1.getKey(), key);
            assertEquals(new String(m1.getValue()), "19");
            assertEquals(receiveUntilMarker(consumer), List.of());
        }
    }

    @Test(timeOut = 2000000, dataProvider = "lastDeletedBatching")
    public void testReadUnCompacted(boolean batchEnabled)
            throws PulsarClientException, ExecutionException, InterruptedException {
        final String topic = "persistent://my-tenant/my-ns/testReadUnCompacted"
                + UUID.randomUUID().toString();

        final int messages = 10;
        final String key = "1";

        // 1.create producer and publish message to the topic.
        ProducerBuilder<byte[]> builder = pulsarClient.newProducer().topic(topic);
        if (!batchEnabled) {
            builder.enableBatching(false);
        } else {
            builder.batchingMaxMessages(messages / 5);
        }

        Producer<byte[]> producer = builder.create();

        List<CompletableFuture<MessageId>> futures = new ArrayList<>(messages);
        for (int i = 0; i < messages; i++) {
            futures.add(producer.newMessage().key(key).value((i + "").getBytes()).sendAsync());
        }

        FutureUtil.waitForAll(futures).get();

        // 2.compact the topic.
        compact(topic);

        // 3. Send more ten messages
        futures.clear();
        for (int i = 0; i < messages; i++) {
            futures.add(producer.newMessage().key(key).value((i + 10 + "").getBytes()).sendAsync());
        }
        FutureUtil.waitForAll(futures).get();
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub1")
                .readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe()) {
            for (int i = 0; i < 11; i++) {
                Message<byte[]> received = consumer.receive();
                assertNotNull(received);
                assertEquals(received.getKey(), key);
                assertEquals(new String(received.getValue()), i + 9 + "");
                consumer.acknowledge(received);
            }
            // The marker has an empty value, so it is a tombstone that the compaction below drops
            assertEquals(receiveUntilMarker(consumer, Schema.BYTES, new byte[0]), List.of());
        }

        // 4.Send empty message to delete the key-value in the compacted topic.
        producer.newMessage().key(key).value(("").getBytes()).send();

        // 5.compact the topic.
        compact(topic);

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub2")
                .readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe()) {
            assertEquals(receiveUntilMarker(consumer, Schema.BYTES, new byte[0]), List.of());
        }

        for (int i = 0; i < messages; i++) {
            futures.add(producer.newMessage().key(key).value((i + 20 + "").getBytes()).sendAsync());
        }
        FutureUtil.waitForAll(futures).get();

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub3")
                .readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe()) {
            // sub2's marker is after the compaction horizon, before the new messages
            Message<byte[]> marker = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(marker, "The marker message did not arrive");
            assertEquals(marker.getKey(), MARKER_KEY);
            for (int i = 0; i < 10; i++) {
                Message<byte[]> received = consumer.receive();
                assertNotNull(received);
                assertEquals(received.getKey(), key);
                assertEquals(new String(received.getValue()), i + 20 + "");
                consumer.acknowledge(received);
            }
            assertEquals(receiveUntilMarker(consumer), List.of());
        }
    }

    @SneakyThrows
    @Test
    public void testHealthCheckTopicNotCompacted() {
        NamespaceName heartbeatNamespace =
                NamespaceService.getHeartbeatNamespace(pulsar.getBrokerId(), pulsar.getConfiguration());
        String topic = "persistent://" + heartbeatNamespace.toString() + "/healthcheck";
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        Optional<Topic> topicReference = pulsar.getBrokerService().getTopic(topic, false).join();
        assertFalse(((SystemTopic) topicReference.get()).isCompactionEnabled());
        producer.close();
    }

    @Test(timeOut = 60000)
    public void testCompactionWithMarker() throws Exception {
        String namespace = "my-tenant/my-ns";
        final TopicName dest = TopicName.get(
                newUniqueName("persistent://" + namespace + "/testWriteMarker"));
        admin.topics().createNonPartitionedTopic(dest.toString());
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(dest.toString())
                .subscriptionName("test-compaction-sub")
                .subscriptionType(SubscriptionType.Exclusive)
                .readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Latest)
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(dest.toString())
                .enableBatching(false)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();
        producer.send("msg-1".getBytes(StandardCharsets.UTF_8));
        Optional<Topic> topic = pulsar.getBrokerService().getTopic(dest.toString(), true).join();
        assertTrue(topic.isPresent());
        PersistentTopic persistentTopic = (PersistentTopic) topic.get();
        Random random = new Random();
        for (int i = 0; i < 100; i++) {
            int rad = random.nextInt(3);
            ByteBuf marker;
            if (rad == 0) {
                marker = Markers.newTxnCommitMarker(-1L, 0, i);
            } else if (rad == 1) {
                marker = Markers.newTxnAbortMarker(-1L, 0, i);
            } else {
                marker = Markers.newReplicatedSubscriptionsSnapshotRequest(UUID.randomUUID().toString(), "r1");
            }
            persistentTopic.getManagedLedger().asyncAddEntry(marker, new AsyncCallbacks.AddEntryCallback() {
                @Override
                public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                    //
                }

                @Override
                public void addFailed(ManagedLedgerException exception, Object ctx) {
                    //
                }
            }, null);
            marker.release();
        }
        producer.send("msg-2".getBytes(StandardCharsets.UTF_8));
        admin.topics().triggerCompaction(dest.toString());
        Awaitility.await()
                .atMost(50, TimeUnit.SECONDS)
                .pollInterval(1, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    long ledgerId = admin.topics().getInternalStats(dest.toString()).compactedLedger.ledgerId;
                    assertNotEquals(ledgerId, -1L);
                });
    }

    @Test(timeOut = 100000)
    public void testReceiverQueueSize() throws Exception {
        final String topicName = newUniqueName("persistent://my-tenant/my-ns/testReceiverQueueSize");
        final String subName = "my-sub";
        final int receiveQueueSize = 1;
        @Cleanup
        PulsarClient client = newPulsarClient(lookupUrl.toString(), 100);
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();

        for (int i = 0; i < 10; i++) {
            producer.newMessage().key(String.valueOf(i % 2)).value(String.valueOf(i)).sendAsync();
        }
        producer.flush();

        admin.topics().triggerCompaction(topicName);

        Awaitility.await().untilAsserted(() -> {
            assertEquals(admin.topics().compactionStatus(topicName).status,
                    LongRunningProcessStatus.Status.SUCCESS);
        });

        ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                .topic(topicName).readCompacted(true).receiverQueueSize(receiveQueueSize).subscriptionName(subName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        //Give some time to consume
        Awaitility.await()
                .untilAsserted(() -> assertEquals(consumer.getStats().getMsgNumInReceiverQueue().intValue(),
                        receiveQueueSize));
        consumer.close();
        producer.close();
    }

    @Test
    public void testDispatcherMaxReadSizeBytes() throws Exception {
        final String topicName =
                newUniqueName("persistent://my-tenant/my-ns/testDispatcherMaxReadSizeBytes");
        final String subName = "my-sub";
        final int receiveQueueSize = 1;
        @Cleanup
        PulsarClient client = newPulsarClient(lookupUrl.toString(), 100);
        Producer<byte[]> producer = pulsarClient.newProducer(Schema.BYTES)
                .topic(topicName).create();

        for (int i = 0; i < 10; i += 2) {
            producer.newMessage().key(UUID.randomUUID().toString()).value(new byte[4 * 1024 * 1024]).send();
        }
        producer.flush();

        admin.topics().triggerCompaction(topicName);

        Awaitility.await().untilAsserted(() -> {
            assertEquals(admin.topics().compactionStatus(topicName).status,
                    LongRunningProcessStatus.Status.SUCCESS);
        });

        admin.topics().unload(topicName);


        PersistentTopic topic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topicName, true, Map.of()).get().get();
        TopicCompactionService topicCompactionService = spy(topic.getTopicCompactionService());
        FieldUtils.writeDeclaredField(topic, "topicCompactionService", topicCompactionService, true);

        ConsumerImpl<byte[]> consumer = (ConsumerImpl<byte[]>) client.newConsumer(Schema.BYTES)
                .topic(topicName).readCompacted(true).receiverQueueSize(receiveQueueSize).subscriptionName(subName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        Awaitility.await().untilAsserted(() -> {
            assertEquals(consumer.getStats().getMsgNumInReceiverQueue(),
                    1);
        });

        Mockito.verify(topicCompactionService, Mockito.times(1)).readCompactedEntries(Mockito.any(), Mockito.same(1));

        consumer.close();
        producer.close();
    }

    @Test
    public void testCompactionDuplicate() throws Exception {
        String topic = "persistent://my-tenant/my-ns/testCompactionDuplicate";
        final int numMessages = 1000;
        final int maxKeys = 800;

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
            .topic(topic)
            .enableBatching(false)
            .messageRoutingMode(MessageRoutingMode.SinglePartition)
            .create();

        // trigger compaction (create __compaction cursor)
        admin.topics().triggerCompaction(topic);

        Map<String, byte[]> expected = new HashMap<>();
        Random r = new Random(0);

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1").readCompacted(true).subscribe().close();

        for (int j = 0; j < numMessages; j++) {
            int keyIndex = r.nextInt(maxKeys);
            String key = "key" + keyIndex;
            byte[] data = ("my-message-" + key + "-" + j).getBytes();
            producer.newMessage().key(key).value(data).send();
            expected.put(key, data);
        }

        producer.flush();

        // trigger compaction
        admin.topics().triggerCompaction(topic);

        Awaitility.await().untilAsserted(() -> {
            assertEquals(admin.topics().compactionStatus(topic).status,
                    LongRunningProcessStatus.Status.RUNNING);
        });

        // Wait for phase one to complete
        Thread.sleep(500);

        Optional<Topic> previousTopicRef = pulsar.getBrokerService().getTopicIfExists(topic).get();
        assertTrue(previousTopicRef.isPresent());
        PersistentTopic previousPersistentTopic = (PersistentTopic) previousTopicRef.get();

        // Unload topic make reader of compaction reconnect
        admin.topics().unload(topic);

        Awaitility.await().untilAsserted(() -> {
            LongRunningProcessStatus previousLongRunningProcessStatus = previousPersistentTopic.compactionStatus();

            Optional<Topic> currentTopicReference = pulsar.getBrokerService().getTopicReference(topic);
            assertTrue(currentTopicReference.isPresent());
            PersistentTopic currentPersistentTopic = (PersistentTopic) currentTopicReference.get();
            LongRunningProcessStatus currentLongRunningProcessStatus = currentPersistentTopic.compactionStatus();

            if (previousLongRunningProcessStatus.status == LongRunningProcessStatus.Status.ERROR
                    && (currentLongRunningProcessStatus.status == LongRunningProcessStatus.Status.NOT_RUN
                    || currentLongRunningProcessStatus.status == LongRunningProcessStatus.Status.ERROR)) {
                // trigger compaction again
                admin.topics().triggerCompaction(topic);
                assertEquals(currentLongRunningProcessStatus.status, LongRunningProcessStatus.Status.SUCCESS);
            } else if (previousLongRunningProcessStatus.status == LongRunningProcessStatus.Status.RUNNING) {
                assertEquals(previousLongRunningProcessStatus.status, LongRunningProcessStatus.Status.SUCCESS);
            }
        });

        Awaitility.await().untilAsserted(() -> {
            PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topic, false);
            // Compacted topic ledger should have same number of entry equals to number of unique key.
            assertEquals(internalStats.compactedLedger.entries, expected.size());
            assertTrue(internalStats.compactedLedger.ledgerId > -1);
            assertFalse(internalStats.compactedLedger.offloaded);
        });

        // consumer with readCompacted enabled only get compacted entries
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            while (true) {
                Message<byte[]> m = consumer.receive(2, TimeUnit.SECONDS);
                assertEquals(expected.remove(m.getKey()), m.getData());
                if (expected.isEmpty()) {
                    break;
                }
            }
        }
    }
    @SuppressWarnings("deprecation")

    @Test
    public void testDeleteCompactedLedger() throws Exception {
        String topicName = "persistent://my-tenant/my-ns/testDeleteCompactedLedger";

        final String subName = "my-sub";
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();

        pulsarClient.newConsumer().topic(topicName).subscriptionName(subName).readCompacted(true).subscribe().close();

        for (int i = 0; i < 10; i++) {
            producer.newMessage().key(String.valueOf(i % 2)).value(String.valueOf(i)).sendAsync();
        }
        producer.flush();

        compact(topicName);

        MutableLong compactedLedgerId = new MutableLong(-1);
        Awaitility.await().untilAsserted(() -> {
            PersistentTopicInternalStats stats = admin.topics().getInternalStats(topicName);
            assertNotEquals(stats.compactedLedger.ledgerId, -1L);
            compactedLedgerId.setValue(stats.compactedLedger.ledgerId);
            assertEquals(stats.compactedLedger.entries, 2L);
        });

        // delete compacted ledger
        admin.topics().deleteSubscription(topicName, "__compaction");

        Awaitility.await().untilAsserted(() -> {
            PersistentTopicInternalStats stats = admin.topics().getInternalStats(topicName);
            assertEquals(stats.compactedLedger.ledgerId, -1L);
            assertEquals(stats.compactedLedger.entries, -1L);
            assertThrows(BKException.BKNoSuchLedgerExistsException.class, () -> pulsarTestContext.getBookKeeperClient()
                        .openLedger(compactedLedgerId.getValue(), BookKeeper.DigestType.CRC32C, new byte[]{}));
        });

        compact(topicName);

        MutableLong compactedLedgerId2 = new MutableLong(-1);
        Awaitility.await().untilAsserted(() -> {
            PersistentTopicInternalStats stats = admin.topics().getInternalStats(topicName);
            assertNotEquals(stats.compactedLedger.ledgerId, -1L);
            compactedLedgerId2.setValue(stats.compactedLedger.ledgerId);
            assertEquals(stats.compactedLedger.entries, 2L);
        });

        producer.close();
        admin.topics().delete(topicName);

        Awaitility.await().untilAsserted(() -> assertThrows(BKException.BKNoSuchLedgerExistsException.class,
                () -> pulsarTestContext.getBookKeeperClient().openLedger(
                        compactedLedgerId2.getValue(), BookKeeper.DigestType.CRC32, new byte[]{})));
    }

    @Test(timeOut = 10000)
    public void testDeleteCompactedLedgerWithSlowAck() throws Exception {
        String topicName = newUniqueName("persistent://my-tenant/my-ns/testDeleteCompactedLedgerWithSlowAck");
        admin.topics().createNonPartitionedTopic(topicName);
        // minimum compaction threshold
        admin.topicPolicies().setCompactionThreshold(topicName, 1);
        // infinite retention
        admin.topicPolicies().setRetention(topicName, new RetentionPolicies(-1, -1));

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();

        // send a single message
        producer.newMessage().key(String.valueOf(0)).value("0").send();
        // trigger compaction once to create __compaction subscription
        triggerCompactionAndWait(topicName);

        int numberOfMessages = 10;
        for (int i = 0; i < numberOfMessages; i++) {
            producer.newMessage().key(String.valueOf(i % 2)).value(String.valueOf(i)).sendAsync();
        }
        producer.flush();

        // replace the PersistentSubscription with a spy
        PersistentTopic topic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topicName).get();
        PersistentSubscription subscription =
                spyWithoutRecordingInvocations(topic.getSubscription(Compactor.COMPACTION_SUBSCRIPTION));
        topic.getSubscriptions().put(Compactor.COMPACTION_SUBSCRIPTION, subscription);

        // delay the ack of compaction
        CountDownLatch compactionAckedLatch = new CountDownLatch(1);
        AtomicLong compactedLedgerId = new AtomicLong(-1);
        Mockito.doAnswer(invocationOnMock -> {
            List<Position> positions = invocationOnMock.getArgument(0);
            Map<String, Long> properties = invocationOnMock.getArgument(2);
            log.info()
                    .attr("positions", positions)
                    .attr("properties", properties)
                    .log("acknowledgeMessage positions: properties");
            compactedLedgerId.set(properties.get(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY));
            @SuppressWarnings("unchecked")
            CompletableFuture<Void> ack = (CompletableFuture<Void>) invocationOnMock.callRealMethod();
            log.info().attr("positions", positions).log("acknowledgeMessage completed");
            compactionAckedLatch.countDown();
            // delay the completion of the ack to introduce possible races with deletion
            return ack.thenRunAsync(() -> { },
                    CompletableFuture.delayedExecutor(500, TimeUnit.MILLISECONDS));
        }).when(subscription).acknowledgeMessageAsync(Mockito.any(), Mockito.eq(
                CommandAck.AckType.Cumulative), Mockito.any());

        // trigger compaction
        admin.topics().triggerCompaction(topicName);

        // wait for compaction to acknowledge
        assertTrue(compactionAckedLatch.await(9, TimeUnit.SECONDS));

        // close the producer
        producer.close();

        // delete compacted ledger
        admin.topics().delete(topicName, true);

        // ensure that the compacted ledger is deleted
        Awaitility.await().untilAsserted(() -> assertThrows(BKException.BKNoSuchLedgerExistsException.class,
                () -> pulsarTestContext.getBookKeeperClient().openLedger(
                        compactedLedgerId.get(), BookKeeper.DigestType.CRC32, new byte[]{})));
    }

    @SuppressWarnings("unchecked")
    private void triggerCompactionAndWait(String topicName) throws Exception {
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topicName, false).get().get();
        persistentTopic.triggerCompactionWithCheckHasMoreMessages().join();
        CompletableFuture<Long> currentCompaction =
                (CompletableFuture<Long>) FieldUtils.readDeclaredField(persistentTopic, "currentCompaction", true);
        currentCompaction.get(10, TimeUnit.SECONDS);
    }

    @Test
    public void testCompactionWithTTL() throws Exception {
        String topicName = "persistent://my-tenant/my-ns/testCompactionWithTTL";
        String subName = "sub";
        pulsarClient.newConsumer(Schema.STRING).topic(topicName).subscriptionName(subName).readCompacted(true)
                .subscribe().close();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();

        producer.newMessage().key("K1").value("V1").send();
        producer.newMessage().key("K2").value("V2").send();

        admin.topics().triggerCompaction(topicName);

        Awaitility.await().untilAsserted(() -> {
            assertEquals(admin.topics().compactionStatus(topicName).status,
                    LongRunningProcessStatus.Status.SUCCESS);
        });

        producer.newMessage().key("K1").value("V3").send();
        producer.newMessage().key("K2").value("V4").send();

        Thread.sleep(1000);

        // expire messages
        admin.topics().expireMessagesForAllSubscriptions(topicName, 1);

        // trim the topic
        admin.topics().unload(topicName);

        Awaitility.await().untilAsserted(() -> {
            PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topicName, false);
            assertEquals(internalStats.numberOfEntries, 4);
        });

        producer.newMessage().key("K3").value("V5").send();

        admin.topics().triggerCompaction(topicName);

        Awaitility.await().untilAsserted(() -> {
            assertEquals(admin.topics().compactionStatus(topicName).status,
                    LongRunningProcessStatus.Status.SUCCESS);
        });

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionName("sub-2")
                .readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();

        List<String> result = new ArrayList<>();
        for (Message<String> receive : receiveUntilMarker(consumer, Schema.STRING, "marker")) {
            result.add(receive.getValue());
        }

        assertEquals(result, List.of("V3", "V4", "V5"));
    }

    @Test(timeOut = 60000)
    public void testDurableCompactedRollover() throws Exception {
        String topic = newUniqueName("persistent://my-tenant/my-ns/compacted-rollover");
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
        producer.newMessage().key("key").value("old").send();
        triggerAndWaitCompaction(topic);
        var builder = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).readCompacted(true)
                .isAckReceiptEnabled(true);
        try (Consumer<String> consumer = builder.subscribe()) {
            consumer.acknowledge(consumer.receive(10, TimeUnit.SECONDS));
            var ml = (ManagedLedgerImpl) ((PersistentTopic) pulsar.getBrokerService()
                    .getTopicReference(topic).orElseThrow()).getManagedLedger();
            ml.getConfig().setMaxEntriesPerLedger(1);
            ml.getConfig().setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
            ml.rollCurrentLedgerIfFull();
            Awaitility.await().untilAsserted(() ->
                    assertEquals(ml.openCursor("sub").getMarkDeletedPosition().getEntryId(), -1L));
        }
        producer.newMessage().key("next").value("new").send();
        try (Consumer<String> consumer = builder.subscribe()) {
            assertEquals(consumer.receive(10, TimeUnit.SECONDS).getValue(), "new");
        }

        admin.topics().unload(topic);
        var reloaded = (PersistentTopic) pulsar.getBrokerService().getTopic(topic, true).get().orElseThrow();
        var trimmed = new CompletableFuture<Void>();
        reloaded.getManagedLedger().trimConsumedLedgersInBackground(trimmed);
        trimmed.get();
        assertEquals(admin.topics().getInternalStats(topic, false).numberOfEntries, 1L);
        try (Consumer<String> consumer = builder.subscribe()) {
            assertEquals(consumer.receive(10, TimeUnit.SECONDS).getValue(), "new");
        }

        admin.topics().resetCursor(topic, "sub", MessageId.earliest);
        try (Consumer<String> consumer = builder.subscribe()) {
            assertEquals(consumer.receive(10, TimeUnit.SECONDS).getValue(), "old");
        }
    }

    @Test
    public void testAcknowledgeWithReconnection() throws Exception {
        final String topicName = newUniqueName("persistent://my-tenant/my-ns/testAcknowledge");
        final String subName = "my-sub";
        @Cleanup
        PulsarClient client = newPulsarClient(lookupUrl.toString(), 100);
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();

        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            producer.newMessage().key(String.valueOf(i)).value(String.valueOf(i)).send();
            expected.add(String.valueOf(i));
        }
        producer.flush();

        admin.topics().triggerCompaction(topicName);

        Awaitility.await().untilAsserted(() -> {
            assertEquals(admin.topics().compactionStatus(topicName).status,
                    LongRunningProcessStatus.Status.SUCCESS);
        });

        // trim the topic
        admin.topics().unload(topicName);

        Awaitility.await().untilAsserted(() -> {
            PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topicName, false);
            assertEquals(internalStats.numberOfEntries, 0);
        });

        ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                .topic(topicName).readCompacted(true).receiverQueueSize(1).subscriptionName(subName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .isAckReceiptEnabled(true)
                .subscribe();

        List<String> results = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            Message<String> message = consumer.receive(3, TimeUnit.SECONDS);
            if (message == null) {
                break;
            }
            results.add(message.getValue());
            consumer.acknowledge(message);
        }

        Awaitility.await().untilAsserted(() ->
                assertEquals(admin.topics().getStats(topicName, true).getSubscriptions().get(subName).getMsgBacklog(),
                        0));

        // Make consumer reconnect to broker
        admin.topics().unload(topicName);

        // Wait for consumer to reconnect and clear incomingMessages
        consumer.pause();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(consumer.numMessagesInQueue(), 0);
        });
        consumer.resume();

        for (int i = 0; i < 5; i++) {
            Message<String> message = consumer.receive(3, TimeUnit.SECONDS);
            if (message == null) {
                break;
            }
            results.add(message.getValue());
            consumer.acknowledge(message);
        }

        Awaitility.await().untilAsserted(() ->
                assertEquals(admin.topics().getStats(topicName, true).getSubscriptions().get(subName).getMsgBacklog(),
                        0));

        assertEquals(results, expected);

        // Make consumer reconnect to broker
        admin.topics().unload(topicName);

        // Nothing else is delivered after the reconnection, before the new message
        MessageId newMessageId = producer.newMessage().key("K").value("V").send();
        Message<String> message2 = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(message2);
        assertEquals(message2.getMessageId(), newMessageId);
        assertEquals(message2.getValue(), "V");
        consumer.acknowledge(message2);

        Awaitility.await().untilAsserted(() -> {
            PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topicName);
            assertEquals(internalStats.lastConfirmedEntry,
                    internalStats.cursors.get(subName).markDeletePosition);
        });

        consumer.close();
        producer.close();
    }

    @Test(timeOut = 120 * 1000)
    public void testConcurrentCompactionAndTopicDelete() throws Exception {
        final String topicName = newUniqueName("persistent://my-tenant/my-ns/concurrent-compaction-topic-delete");
        admin.topics().createNonPartitionedTopic(topicName);
        // Load up the topic.
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create();

        // Inject a reading delay to the compaction task,
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topicName, false).join().get();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        ManagedCursor compactionCursor = ml.openCursor(COMPACTION_SUBSCRIPTION);
        ManagedCursor spyCompactionCursor = spy(compactionCursor);
        CountDownLatch delayReadSignal = new CountDownLatch(1);
        Answer answer = new Answer() {
            @Override
            public Object answer(InvocationOnMock invocationOnMock) throws Throwable {
                delayReadSignal.await();
                return invocationOnMock.callRealMethod();
            }
        };
        doAnswer(answer).when(spyCompactionCursor).asyncReadEntries(anyInt(),
                any(AsyncCallbacks.ReadEntriesCallback.class), any(), any(Position.class));
        doAnswer(answer).when(spyCompactionCursor).asyncReadEntries(anyInt(), anyLong(),
                any(AsyncCallbacks.ReadEntriesCallback.class), any(), any(Position.class));
        doAnswer(answer).when(spyCompactionCursor).asyncReadEntriesOrWait(anyInt(), anyLong(),
                any(AsyncCallbacks.ReadEntriesCallback.class), any(), any(Position.class));
        ml.getCursors().removeCursor(COMPACTION_SUBSCRIPTION);
        ml.getCursors().add(spyCompactionCursor, ml.getLastConfirmedEntry());

        // Trigger a compaction task.
        for (int i = 0; i < 2000; i++) {
            producer.newMessage().key(String.valueOf(i)).value(String.valueOf(i)).send();
        }
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) pulsarClient.newConsumer(Schema.STRING)
                .topic(topicName).readCompacted(true).subscriptionName("s1")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .subscribe();
        persistentTopic.triggerCompactionWithCheckHasMoreMessages().join();
        Awaitility.await().untilAsserted(() -> {
           assertEquals(persistentTopic.getSubscriptions().get(COMPACTION_SUBSCRIPTION).getConsumers().size(), 1);
        });

        // Since we injected a delay reading, the compaction task started and not finish yet.
        // Call topic deletion, they two tasks are concurrently executed.
        producer.close();
        consumer.close();
        CompletableFuture<Void> deleteTopicFuture = persistentTopic.deleteForcefully();

        // Remove the injection after 3s.
        Thread.sleep(3000);
        delayReadSignal.countDown();

        // Verify: topic deletion is successfully executed. Asserting success (not just completion) covers the
        // case where fencing the topic terminates the in-flight compaction exceptionally: the failed compaction
        // must not fail the deletion (issue #24148).
        deleteTopicFuture.get(15, TimeUnit.SECONDS);
    }

    @Test(timeOut = 60 * 1000)
    public void testForcedDeleteCompletesWhileCompactionStuck() throws Exception {
        final String topicName = newUniqueName("persistent://my-tenant/my-ns/forced-delete-stuck-compaction");
        admin.topics().createNonPartitionedTopic(topicName);
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create()) {
            for (int i = 0; i < 10; i++) {
                producer.newMessage().key("key" + (i % 2)).value("value-" + i).send();
            }
        }

        // Block the compaction at the phase-two seek so its future never completes on its own. This reproduces an
        // in-flight compaction whose reader does not fail promptly when the topic is fenced (e.g. because a
        // reconnect keeps retrying a retriable lookup-stage error): the compaction future stays pending (issue
        // #24148).
        CompletableFuture<Void> blockedSeek = new CompletableFuture<>();
        CountDownLatch reachedSeek = new CountDownLatch(1);
        AbstractTwoPhaseCompactor.injectionPhaseTwoSeek = (reader, id) -> {
            reachedSeek.countDown();
            return blockedSeek;
        };
        try {
            PersistentTopic persistentTopic =
                    (PersistentTopic) pulsar.getBrokerService().getTopic(topicName, false).join().get();
            persistentTopic.triggerCompaction();
            assertTrue(reachedSeek.await(30, TimeUnit.SECONDS));
            assertEquals(persistentTopic.compactionStatus().status, LongRunningProcessStatus.Status.RUNNING);

            // The compaction future is stuck, but a forced deletion must complete promptly instead of waiting for
            // the in-flight compaction to finish (issue #24148).
            persistentTopic.deleteForcefully().get(15, TimeUnit.SECONDS);
        } finally {
            AbstractTwoPhaseCompactor.injectionPhaseTwoSeek = RawReader::seekAsync;
            // Unblock the stuck compaction so it can unwind and release its reader.
            blockedSeek.complete(null);
        }
    }

    @Test
    public void testForcedDeleteSucceedsAfterFailedCompaction() throws Exception {
        String topicName = newUniqueName("persistent://my-tenant/my-ns/delete-after-failed-compaction");
        admin.topics().createNonPartitionedTopic(topicName);
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create()) {
            for (int i = 0; i < 10; i++) {
                producer.newMessage().key("key" + (i % 2)).value("value-" + i).send();
            }
        }

        // Fail the compaction after the phase-two seek
        AbstractTwoPhaseCompactor.injectionPhaseTwoSeek =
                (reader, id) -> CompletableFuture.failedFuture(new RuntimeException("injected compaction failure"));
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topicName, false).join().get();
        persistentTopic.triggerCompaction();
        Awaitility.await().untilAsserted(() ->
                assertEquals(persistentTopic.compactionStatus().status, LongRunningProcessStatus.Status.ERROR));
        AbstractTwoPhaseCompactor.injectionPhaseTwoSeek = RawReader::seekAsync;

        // The failed compaction must not block the deletion of the compaction cursor
        admin.topics().delete(topicName, true);
    }

    @Test
    public void testForcedNamespaceDeleteWithInflightCompaction() throws Exception {
        String namespace = "my-tenant/my-ns-inflight-compaction";
        admin.namespaces().createNamespace(namespace, Set.of(configClusterName));
        final String topicName = newUniqueName("persistent://" + namespace + "/inflight-compaction");
        admin.topics().createNonPartitionedTopic(topicName);
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topicName).create()) {
            // dispatcherMaxReadBatchSize=1 makes the compactor read these one at a time, keeping the compaction
            // in-flight for several seconds while the namespace is deleted
            for (int i = 0; i < 2000; i++) {
                producer.newMessage().key(String.valueOf(i)).value(String.valueOf(i)).send();
            }
        }
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topicName, false).join().get();
        persistentTopic.triggerCompactionWithCheckHasMoreMessages().join();
        Awaitility.await().untilAsserted(() ->
                assertEquals(persistentTopic.getSubscriptions().get(COMPACTION_SUBSCRIPTION).getConsumers().size(),
                        1));

        // Forced namespace deletion must succeed while the compaction is in-flight: fencing the topic terminates
        // the compaction exceptionally, which must not fail the deletion of the compaction cursor (issue #24148)
        deleteNamespaceWithRetry(namespace, true, admin);
    }

    @Test
    public void testEarliestSubsAfterRollover() throws Exception {
        final String topicName = newUniqueName("persistent://my-tenant/my-ns/testEarliestSubsAfterRollover");
        final String subName = "my-sub";
        @Cleanup
        PulsarClient client = newPulsarClient(lookupUrl.toString(), 100);
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();

        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            producer.newMessage().key(String.valueOf(i)).value(String.valueOf(i)).send();
            expected.add(String.valueOf(i));
        }
        producer.flush();

        admin.topics().triggerCompaction(topicName);

        Awaitility.await().untilAsserted(() -> {
            assertEquals(admin.topics().compactionStatus(topicName).status,
                    LongRunningProcessStatus.Status.SUCCESS);
        });

        // trim the topic
        admin.topics().unload(topicName);

        Awaitility.await().untilAsserted(() -> {
            PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topicName, false);
            assertEquals(internalStats.numberOfEntries, 0);
        });

        // Make ml.getFirstPosition() return new ledger first position
        producer.newMessage().key("K").value("V").send();
        expected.add("V");

        @Cleanup
        ConsumerImpl<String> consumer = (ConsumerImpl<String>) client.newConsumer(Schema.STRING)
                .topic(topicName).readCompacted(true).receiverQueueSize(1).subscriptionName(subName)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .isAckReceiptEnabled(true)
                .subscribe();

        List<String> results = new ArrayList<>();
        for (Message<String> message : receiveUntilMarker(consumer, Schema.STRING, "marker")) {
            results.add(message.getValue());
            consumer.acknowledge(message);
        }

        assertEquals(results, expected);
    }

    @Test
    public void testPhaseTwoInterruption() throws Exception {
        // Set infinite retention to retain all original ledgers
        admin.namespaces().setRetention("my-tenant/my-ns", new RetentionPolicies(-1, -1));
        final var topic = "persistent://my-tenant/my-ns/phase-two-interruption";
        @Cleanup final var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        final BiConsumer<String, String> send = (key, value) -> {
            final var msgId = producer.newMessage().key(key).value(value).sendAsync().join();
            log.info().attr("sent", key).attr("value", value).attr("msgId", msgId).log("Sent => to");
        };

        send.accept("key-0", "value");
        for (int i = 0; i < 3; i++) {
            send.accept("key-1", "value-" + i);
        }

        triggerAndWaitCompaction(topic); // update the compaction horizon

        final var topicClosed = new CompletableFuture<Void>();
        // The close blocks, so it doesn't run on the common pool
        @Cleanup("shutdownNow")
        final ExecutorService closeExecutor = Executors.newSingleThreadExecutor();
        AbstractTwoPhaseCompactor.injectionAfterSeekInPhaseTwo = () -> {
            // Simulate the case when the topic is closed during compaction phase two
            FutureUtil.completeAfter(topicClosed, CompletableFuture.runAsync(() -> {
                final var persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic).join()
                        .orElseThrow();
                persistentTopic.close().join();
            }, closeExecutor));
        };
        // Send a new message so that the compaction won't be skipped
        send.accept("key-2", "value-0");
        send.accept("key-2", "value-1");
        admin.topics().triggerCompaction(topic);
        // Wait for the close itself: the producer reconnects and loads the topic again about 100 ms later, so polling
        // the broker's topic map can miss the time the topic isn't there
        topicClosed.get(10, TimeUnit.SECONDS);

        AbstractTwoPhaseCompactor.injectionAfterSeekInPhaseTwo = () -> {};

        // Messages of "key-2" are not compacted due to the injected failure, but the previous messages are read from
        // the compacted ledger rather than the original ledger.
        verifyReadKeyValues(topic, true, List.of("key-0", "value", "key-1", "value-2", "key-2", "value-0", "key-2",
                "value-1"));
        // The original ledger still exists so old values of "key-1" can be read
        verifyReadKeyValues(topic, false, List.of("key-0", "value", "key-1", "value-0", "key-1", "value-1", "key-1",
                "value-2", "key-2", "value-0", "key-2", "value-1"));
    }

    @Test
    public void testPhaseTwoSeekRetriesOnConnectException() throws Exception {
        final var topic = "persistent://my-tenant/my-ns/phase-two-seek-retry";
        @Cleanup final var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        producer.newMessage().key("k").value("v0").send();
        producer.newMessage().key("k").value("v1").send();

        // Simulate the production race: PersistentSubscription.resetCursorInternal disconnects the
        // consumer before responding to the seek, which fails the client's in-flight seek future
        // with ConnectException. The first attempt here returns a synthetic failure without invoking
        // the real seek (so nothing is in flight on the underlying ConsumerImpl); the retry calls
        // seekAsync for real and the compaction proceeds.
        final var attempts = new AtomicInteger(0);
        AbstractTwoPhaseCompactor.injectionPhaseTwoSeek = (reader, msgId) -> {
            if (attempts.getAndIncrement() == 0) {
                return FutureUtil.failedFuture(
                        new PulsarClientException.ConnectException("simulated disconnect during seek"));
            }
            return reader.seekAsync(msgId);
        };

        final long compactedLedgerId = compact(topic);
        assertNotEquals(compactedLedgerId, -1L);
        assertTrue(attempts.get() >= 2,
                "Seek should have been retried at least once, attempts=" + attempts.get());

        verifyReadKeyValues(topic, true, List.of("k", "v1"));
    }

    private void verifyReadKeyValues(String topic, boolean readCompacted, List<String> expectedKeyValues)
            throws Exception {
        @Cleanup final var reader = pulsarClient.newReader(Schema.STRING).topic(topic).readCompacted(readCompacted)
                .startMessageId(MessageId.earliest).create();
        final var keyValues = new ArrayList<String>();
        while (reader.hasMessageAvailable()) {
            final var msg = reader.readNext();
            keyValues.add(msg.getKey());
            keyValues.add(msg.getValue());
        }
        assertEquals(keyValues, expectedKeyValues,
                readCompacted + " " + String.join(",", keyValues.toArray(new String[0])));
    }

    private void triggerAndWaitCompaction(String topic) throws Exception {
        admin.topics().triggerCompaction(topic);
        Awaitility.await().untilAsserted(() -> assertEquals(
                admin.topics().compactionStatus(topic).status, LongRunningProcessStatus.Status.SUCCESS));
    }

    @Test(timeOut = 60000)
    public void testTombstoneAfterSnapshotLedgerTrim() throws Exception {
        String topic = newUniqueName("persistent://my-tenant/my-ns/trim-after-snapshot");
        admin.topics().createNonPartitionedTopic(topic);
        admin.topics().createSubscription(topic, "hold", MessageId.earliest);
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
        producer.newMessage().key("a").value("first").send();
        producer.newMessage().key("b").value("second").send();
        triggerAndWaitCompaction(topic);

        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topic).readCompacted(true)
                .receiverQueueSize(1).startMessageId(MessageId.earliest).create();
        assertEquals(reader.readNext(10, TimeUnit.SECONDS).getKey(), "a");
        assertEquals(reader.readNext(10, TimeUnit.SECONDS).getKey(), "b");

        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopicReference(topic).orElseThrow();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        ml.getConfig().setMaxEntriesPerLedger(2);
        ml.getConfig().setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        ml.rollCurrentLedgerIfFull();
        Awaitility.await().until(() -> ml.getLedgersInfo().size() == 2);
        ml.getConfig().setMaxEntriesPerLedger(100);
        admin.topics().deleteSubscription(topic, "hold");
        Awaitility.await().untilAsserted(() -> {
            admin.topics().trimTopic(topic);
            assertEquals(ml.getLedgersInfo().size(), 1);
        });

        // Fill the receiver queue so the tombstone stays unread until after the second compaction.
        producer.newMessage().key("c").value("queued").send();
        producer.newMessage().key("a").send();
        MessageIdAdv last = (MessageIdAdv) producer.newMessage().key("d").value("last").send();
        admin.topics().triggerCompaction(topic);
        Awaitility.await().untilAsserted(() -> assertTrue(persistentTopic.getTopicCompactionService()
                .getLastCompactedPosition().get().compareTo(last.getLedgerId(), last.getEntryId()) >= 0));

        assertEquals(reader.readNext(10, TimeUnit.SECONDS).getKey(), "c");
        Message<String> deletion = reader.readNext(10, TimeUnit.SECONDS);
        assertNotNull(deletion);
        assertEquals(deletion.getKey(), "a");
        assertNull(deletion.getValue());
    }

    /**
     * A readCompacted reader that already finished the compacted snapshot must receive the tombstones published
     * afterwards, even when a second compaction removes them before they are read. A reader created after that
     * compaction still sees only the compacted view.
     */
    @Test(timeOut = 30000)
    public void testReaderReceivesTombstonesWhenCompactionRunsBeforeConsumption() throws Exception {
        admin.namespaces().setRetention("my-tenant/my-ns", new RetentionPolicies(-1, -1));
        final String topic = newUniqueName("persistent://my-tenant/my-ns/tombstones-after-snapshot");

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe().close();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();

        final String keptKey = "key-keep";
        final List<String> deletedKeys = List.of("key-1", "key-2", "key-3");

        producer.newMessage().key(keptKey).value("value-keep").send();
        for (String key : deletedKeys) {
            producer.newMessage().key(key).value("value-" + key).send();
        }
        triggerAndWaitCompaction(topic);

        // A receiver queue of 1 keeps all but the first tombstone in the topic until the reader asks for them.
        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING)
                .topic(topic)
                .readCompacted(true)
                .receiverQueueSize(1)
                .startMessageId(MessageId.earliest)
                .create();

        Map<String, String> receivedValues = new HashMap<>();
        while (reader.hasMessageAvailable()) {
            Message<String> message = reader.readNext();
            receivedValues.put(message.getKey(), message.getValue());
        }
        assertEquals(receivedValues, Map.of(
                keptKey, "value-keep",
                "key-1", "value-key-1",
                "key-2", "value-key-2",
                "key-3", "value-key-3"));

        MessageIdAdv lastTombstoneId = null;
        for (String key : deletedKeys) {
            lastTombstoneId = (MessageIdAdv) producer.newMessage().key(key).send();
        }
        final Position lastTombstone = PositionFactory.create(lastTombstoneId.getLedgerId(),
                lastTombstoneId.getEntryId());
        final PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
        admin.topics().triggerCompaction(topic);
        Awaitility.await().untilAsserted(() -> {
            Position horizon = persistentTopic.getTopicCompactionService().getLastCompactedPosition().get();
            assertNotNull(horizon);
            assertTrue(horizon.compareTo(lastTombstone) >= 0);
        });

        final List<String> receivedTombstones = new ArrayList<>();
        for (int i = 0; i < deletedKeys.size(); i++) {
            Message<String> message = reader.readNext(5, TimeUnit.SECONDS);
            assertNotNull(message, "Expected tombstone " + (i + 1) + " of " + deletedKeys.size());
            assertNull(message.getValue(), "Expected a tombstone for key " + message.getKey());
            receivedTombstones.add(message.getKey());
        }
        assertEquals(receivedTombstones, deletedKeys);
        // The marker is after the compaction horizon, so both readers get it after the compacted entries
        MessageId markerId = producer.newMessage().key(MARKER_KEY).value("marker").send();
        Message<String> marker = reader.readNext(10, TimeUnit.SECONDS);
        assertNotNull(marker, "The marker message did not arrive");
        assertEquals(marker.getMessageId(), markerId);

        @Cleanup
        Reader<String> freshReader = pulsarClient.newReader(Schema.STRING)
                .topic(topic)
                .readCompacted(true)
                .startMessageId(MessageId.earliest)
                .create();
        Message<String> message = freshReader.readNext(5, TimeUnit.SECONDS);
        assertNotNull(message);
        assertEquals(message.getKey(), keptKey);
        assertEquals(message.getValue(), "value-keep");
        marker = freshReader.readNext(10, TimeUnit.SECONDS);
        assertNotNull(marker, "The marker message did not arrive");
        assertEquals(marker.getMessageId(), markerId);
    }

    @Test
    public void testReaderReadOnDeletedLedger() throws Exception {
        final var topic = "persistent://my-tenant/my-ns/reader-read-on-deleted-ledger";
        try (final var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create()) {
            for (int i = 0; i < 3; i++) {
                producer.newMessage().key("key-" + i).value("value-" + i).send();
            }
        }
        // Trigger the ledger rollover
        var ml = (ManagedLedgerImpl) ((PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic).get()
                .orElseThrow()).getManagedLedger();
        ml.getConfig().setMaxEntriesPerLedger(1);
        ml.getConfig().setMaxSizePerLedgerMb(0);
        ml.getConfig().setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        ml.rollCurrentLedgerIfFull();
        Awaitility.await().untilAsserted(() -> assertEquals(ml.getLedgersInfo().size(), 2));

        final var subName = "sub-" + System.currentTimeMillis();
        @Cleanup final var reader = pulsarClient.newReader(Schema.STRING).readCompacted(true).topic(topic)
                .subscriptionName(subName)
                .startMessageId(MessageId.earliest).create();

        // Slow down the pre-fetching
        pulsarTestContext.getMockBookKeeper().setDefaultReadEntriesDelayMillis(500);

        // Receive 1 message so that the startMessageId will be reset to ledger_id:0 after reconnection
        assertTrue(reader.hasMessageAvailable());
        final var firstMsg = reader.readNext(3, TimeUnit.SECONDS);
        assertNotNull(firstMsg);

        triggerAndWaitCompaction(topic);

        // Simulate the pending cumulative acknowledgment is flushed after the consumer is created
        // We don't need such interception if we can support controlling the acknowledgment flush for reader.
        final var firstTime = new AtomicBoolean(true);
        consumerCreated = serverConsumer -> {
            final var subscription = serverConsumer.getSubscription();
            if (subscription.getName().contains(subName) && firstTime.compareAndSet(true, false)) {
                final var msgId = (MessageIdAdv) firstMsg.getMessageId();
                subscription.acknowledgeMessageAsync(List.of(PositionFactory.create(msgId.getLedgerId(),
                        msgId.getEntryId())), CommandAck.AckType.Cumulative, Map.of());
            }
        };

        // Trigger the reconnection and trim the first ledger.
        admin.namespaces().unload("my-tenant/my-ns");
        admin.lookups().lookupTopic(topic);
        final var persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopic(topic, true).get()
                .orElseThrow();
        final var trimFuture = new CompletableFuture<Void>();
        persistentTopic.getManagedLedger().trimConsumedLedgersInBackground(trimFuture);
        trimFuture.get();
        assertEquals(persistentTopic.getManagedLedger().getLedgersInfo().size(), 1);

        pulsarTestContext.getMockBookKeeper().setDefaultReadEntriesDelayMillis(1);

        // Reading prefetched messages before resubscribing would advance the reader's start message ID.
        Awaitility.await().untilAsserted(() -> {
            final var subscription = persistentTopic.getSubscription(subName);
            assertNotNull(subscription);
            assertFalse(subscription.getConsumers().isEmpty());
        });
        while (reader.hasMessageAvailable()) {
            final var msg = reader.readNextAsync().get(3, TimeUnit.SECONDS);
            log.info().attr("id", msg.getMessageId()).attr("key", msg.getKey())
                    .attr("value", msg.getValue()).log("read");
        }

        final var serverConsumer = persistentTopic.getSubscription(subName).getDispatcher().getConsumers().get(0);
        assertEquals(((MessageIdAdv) serverConsumer.getStartMessageId()).getEntryId(), 0L);

        final var emptyLedgerId = persistentTopic.getManagedLedger().getLedgersInfo().lastEntry().getKey();
        assertEquals(persistentTopic.getTopicCompactionService().getLastCompactedPosition().get(),
                PositionFactory.create(emptyLedgerId, -1L));
    }

    @Test(timeOut = 60000)
    public void testNoEarlyEndOfTopicForKeyHashRangeReaderWhenLedgerIsTrimmed() throws Exception {
        final var topic = "persistent://my-tenant/my-ns/key-hash-range-reader-trimmed-ledger";
        final var range = Range.of(0, StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE / 2);
        final var keysByInside = IntStream.range(0, 100).mapToObj(i -> "key-" + i).collect(Collectors.partitioningBy(
                key -> Murmur3_32Hash.getInstance().makeHash(key.getBytes())
                        % StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE <= range.getEnd()));
        @Cleanup final var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                .create();
        final var insideId = (MessageIdAdv) producer.newMessage().key(keysByInside.get(true).get(0)).value("inside")
                .send();
        // Put the message outside of the range into a second ledger, and keep only this ledger after the compaction.
        final var persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic).get()
                .orElseThrow();
        final var ml = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        ml.getConfig().setMaxEntriesPerLedger(1);
        ml.getConfig().setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        ml.rollCurrentLedgerIfFull();
        Awaitility.await().untilAsserted(() -> assertEquals(ml.getLedgersInfo().size(), 2));
        admin.topics().createSubscription(topic, "keep-second-ledger", MessageId.earliest);
        final var outsideId = (MessageIdAdv) producer.newMessage().key(keysByInside.get(false).get(0)).value("outside")
                .send();
        triggerAndWaitCompaction(topic);
        persistentTopic.getSubscription("keep-second-ledger").getCursor()
                .markDelete(PositionFactory.create(insideId.getLedgerId(), insideId.getEntryId()));
        Awaitility.await().untilAsserted(() -> {
            final var trimFuture = new CompletableFuture<Void>();
            ml.trimConsumedLedgersInBackground(trimFuture);
            trimFuture.get();
            assertFalse(ml.getLedgersInfo().containsKey(insideId.getLedgerId()));
        });
        assertTrue(ml.getLedgersInfo().containsKey(outsideId.getLedgerId()));
        admin.topics().terminateTopic(topic);

        @Cleanup final var reader = pulsarClient.newReader(Schema.STRING).readCompacted(true).topic(topic)
                .startMessageId(MessageId.earliest).keyHashRange(range).create();
        Awaitility.await().untilAsserted(() ->
                assertEquals(((ReaderImpl<String>) reader).getConsumer().numMessagesInQueue(), 1));
        assertFalse(reader.hasReachedEndOfTopic(), "The message inside of the range is not read yet");
        assertEquals(reader.readNext(10, TimeUnit.SECONDS).getValue(), "inside");
    }

    @DataProvider(name = "maxReadBatchSize")
    public Object[][] maxReadBatchSize() {
        return new Object[][]{{1}, {100}};
    }

    @Test(timeOut = 60000, dataProvider = "maxReadBatchSize")
    public void testEndOfTopicWhenLastCompactedMessageIsOutsideOfKeyHashRange(int maxReadBatchSize) throws Exception {
        final var topic = newUniqueName("persistent://my-tenant/my-ns/compacted-key-hash-range-end-of-topic");
        final var defaultMaxReadBatchSize = conf.getDispatcherMaxReadBatchSize();
        conf.setDispatcherMaxReadBatchSize(maxReadBatchSize);
        try {
            @Cleanup final var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                    .create();
            producer.newMessage().key(keyInLowerHashRange(true)).value("inside").send();
            // The compaction removes this one. It stays in the backlog, but it is never read.
            producer.newMessage().key(keyInLowerHashRange(false)).value("outside-1").send();
            producer.newMessage().key(keyInLowerHashRange(false)).value("outside-2").send();
            triggerAndWaitCompaction(topic);
            admin.topics().terminateTopic(topic);

            @Cleanup final var reader = createCompactedReaderOfLowerHashRange(topic);
            assertEndOfTopicOnlyAfterReading(reader, "inside");
            final var subscription = getSubscription(reader);
            assertEquals(subscription.getNumberOfEntriesInBacklog(true), 0);
        } finally {
            conf.setDispatcherMaxReadBatchSize(defaultMaxReadBatchSize);
        }
    }

    @Test(timeOut = 60000)
    public void testEndOfTopicWhenLastMessageInKeyHashRangeIsTrimmed() throws Exception {
        final var topic = newUniqueName("persistent://my-tenant/my-ns/compacted-key-hash-range-trimmed-ledger");
        publishAndTrimMessageInLowerHashRange(topic);

        @Cleanup final var reader = createCompactedReaderOfLowerHashRange(topic);
        assertEndOfTopicOnlyAfterReading(reader, "inside");
    }

    /**
     * Publishes "inside" and "outside", compacts and terminates the topic, and trims the ledger of "inside", so that
     * this message is only left in the compacted ledger.
     *
     * @return the position of "outside"
     */
    private Position publishAndTrimMessageInLowerHashRange(String topic) throws Exception {
        @Cleanup final var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                .create();
        final var insideId = (MessageIdAdv) producer.newMessage().key(keyInLowerHashRange(true)).value("inside")
                .send();
        // Put the message outside of the range into a second ledger, and keep only this ledger after the compaction
        final var ml = (ManagedLedgerImpl) getPersistentTopic(topic).getManagedLedger();
        ml.getConfig().setMaxEntriesPerLedger(1);
        ml.getConfig().setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        ml.rollCurrentLedgerIfFull();
        Awaitility.await().untilAsserted(() -> assertEquals(ml.getLedgersInfo().size(), 2));
        admin.topics().createSubscription(topic, "keep-second-ledger", MessageId.earliest);
        final var outsideId = (MessageIdAdv) producer.newMessage().key(keyInLowerHashRange(false)).value("outside")
                .send();
        triggerAndWaitCompaction(topic);
        getPersistentTopic(topic).getSubscription("keep-second-ledger").getCursor()
                .markDelete(PositionFactory.create(insideId.getLedgerId(), insideId.getEntryId()));
        Awaitility.await().untilAsserted(() -> {
            final var trimFuture = new CompletableFuture<Void>();
            ml.trimConsumedLedgersInBackground(trimFuture);
            trimFuture.get();
            assertFalse(ml.getLedgersInfo().containsKey(insideId.getLedgerId()));
        });
        assertTrue(ml.getLedgersInfo().containsKey(outsideId.getLedgerId()));
        admin.topics().terminateTopic(topic);
        return PositionFactory.create(outsideId.getLedgerId(), outsideId.getEntryId());
    }

    @Test(timeOut = 60000)
    public void testRescheduledMessageIsNotSkippedWhenLastMessageIsOutsideOfKeyHashRange() throws Exception {
        final var topic = newUniqueName("persistent://my-tenant/my-ns/compacted-key-hash-range-rescheduled");
        @Cleanup final var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                .create();
        @Cleanup final var reader = createCompactedReaderOfLowerHashRange(topic);
        final var rescheduled = new AtomicBoolean();
        final var filter = Mockito.mock(EntryFilter.class);
        Mockito.when(filter.filterEntry(Mockito.any(), Mockito.any())).thenAnswer(__ ->
                rescheduled.compareAndSet(false, true) ? EntryFilter.FilterResult.RESCHEDULE
                        : EntryFilter.FilterResult.ACCEPT);
        final var subscription = getSubscription(reader);
        FieldUtils.writeField(subscription.getDispatcher(), "entryFilters", List.of(filter), true);

        producer.newMessage().key(keyInLowerHashRange(true)).value("inside").send();
        producer.newMessage().key(keyInLowerHashRange(false)).value("outside").send();
        admin.topics().terminateTopic(topic);
        assertEndOfTopicOnlyAfterReading(reader, "inside");
        assertTrue(rescheduled.get());
    }

    @Test(timeOut = 60000)
    public void testEndOfTopicIsNotReportedBeforeRescheduledMessageOfTrimmedLedgerIsRedelivered() throws Exception {
        final var topic = newUniqueName("persistent://my-tenant/my-ns/compacted-key-hash-range-rescheduled-trimmed");
        final var outsidePosition = publishAndTrimMessageInLowerHashRange(topic);
        final var filter = Mockito.mock(EntryFilter.class);
        Mockito.when(filter.filterEntry(Mockito.any(), Mockito.any()))
                .thenReturn(EntryFilter.FilterResult.RESCHEDULE, EntryFilter.FilterResult.ACCEPT);
        final var defaultRescheduleDelay = conf.getDispatcherEntryFilterRescheduledMessageDelay();
        // Trigger redelivery explicitly after checking that the reader hasn't reached the end.
        conf.setDispatcherEntryFilterRescheduledMessageDelay(120_000);
        try {
            @Cleanup final var reader = createCompactedReaderOfLowerHashRange(topic, filter);
            final var subscription = getSubscription(reader);
            Awaitility.await().untilAsserted(() ->
                    assertTrue(subscription.getCursor().getReadPosition().compareTo(outsidePosition) > 0));
            Mockito.verify(filter).filterEntry(Mockito.any(), Mockito.any());
            Awaitility.await().during(1, TimeUnit.SECONDS).atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertFalse(reader.hasReachedEndOfTopic());
                assertEquals(subscription.getNumberOfEntriesInBacklog(true), 1);
            });
            ((ReaderImpl<String>) reader).getConsumer().redeliverUnacknowledgedMessages();
            assertEndOfTopicOnlyAfterReading(reader, "inside");
        } finally {
            conf.setDispatcherEntryFilterRescheduledMessageDelay(defaultRescheduleDelay);
        }
    }

    @Test(timeOut = 60000)
    public void testRescheduledMessageIsNotSkippedAfterFilterFailure() throws Exception {
        final var topic = newUniqueName("persistent://my-tenant/my-ns/compacted-key-hash-range-filter-failure");
        @Cleanup final var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                .create();
        producer.newMessage().key(keyInLowerHashRange(true)).value("rescheduled").send();
        producer.newMessage().key(keyInLowerHashRange(true)).value("rejected").send();
        producer.newMessage().key(keyInLowerHashRange(false)).value("outside").send();
        admin.topics().terminateTopic(topic);

        // The filter fails for the second message in the same read in which it reschedules the first one. The read is
        // retried from the second message on before the first one is redelivered.
        final var filter = Mockito.mock(EntryFilter.class);
        Mockito.when(filter.filterEntry(Mockito.any(), Mockito.any()))
                .thenReturn(EntryFilter.FilterResult.RESCHEDULE)
                .thenThrow(new RuntimeException("filter failure"))
                .thenReturn(EntryFilter.FilterResult.REJECT, EntryFilter.FilterResult.ACCEPT);
        final var defaultMaxReadBatchSize = conf.getDispatcherMaxReadBatchSize();
        final var defaultReadFailureBackoff = conf.getDispatcherReadFailureBackoffInitialTimeInMs();
        conf.setDispatcherMaxReadBatchSize(100);
        conf.setDispatcherReadFailureBackoffInitialTimeInMs(10);
        try {
            @Cleanup final var reader = createCompactedReaderOfLowerHashRange(topic, filter);
            assertEndOfTopicOnlyAfterReading(reader, "rescheduled");
        } finally {
            conf.setDispatcherMaxReadBatchSize(defaultMaxReadBatchSize);
            conf.setDispatcherReadFailureBackoffInitialTimeInMs(defaultReadFailureBackoff);
        }
    }

    @Test(timeOut = 60000)
    public void testRedeliveredMessageIsNotSkippedWhenLastMessageIsOutsideOfKeyHashRange() throws Exception {
        final var topic = newUniqueName("persistent://my-tenant/my-ns/compacted-key-hash-range-redelivery");
        @Cleanup final var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                .create();
        producer.newMessage().key(keyInLowerHashRange(true)).value("inside-1").send();
        producer.newMessage().key(keyInLowerHashRange(true)).value("inside-2").send();
        producer.newMessage().key(keyInLowerHashRange(false)).value("outside").send();
        admin.topics().terminateTopic(topic);

        @Cleanup final var reader = compactedReaderOfLowerHashRange(topic).receiverQueueSize(3).create();
        final var consumer = ((ReaderImpl<String>) reader).getConsumer();
        final var subscription = getSubscription(reader);
        final var lastPosition = getPersistentTopic(topic).getLastPosition();
        Awaitility.await().untilAsserted(() -> {
            assertEquals(consumer.numMessagesInQueue(), 2);
            assertTrue(subscription.getCursor().getReadPosition().compareTo(lastPosition) > 0);
        });

        // The two messages used two of the three permits, and the paused consumer doesn't add new ones. So only the
        // first message is sent again.
        consumer.pause();
        consumer.redeliverUnacknowledgedMessages();
        assertEquals(reader.readNext(10, TimeUnit.SECONDS).getValue(), "inside-1");
        Awaitility.await().during(1, TimeUnit.SECONDS).atMost(5, TimeUnit.SECONDS)
                .until(() -> subscription.getNumberOfEntriesInBacklog(true) == 2);

        consumer.resume();
        assertEndOfTopicOnlyAfterReading(reader, "inside-2");
    }

    @Test(timeOut = 60000)
    public void testReadStartedBeforeRedeliveryDoesNotSkipRedeliveredMessage() throws Exception {
        final var topic = newUniqueName("persistent://my-tenant/my-ns/compacted-key-hash-range-read-before-redelivery");
        @Cleanup final var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                .create();
        final var insideId = (MessageIdAdv) producer.newMessage().key(keyInLowerHashRange(true)).value("inside")
                .send();
        producer.newMessage().key(keyInLowerHashRange(false)).value("outside").send();
        triggerAndWaitCompaction(topic);
        admin.topics().terminateTopic(topic);

        // Hold back the second read of the compacted ledger, which reads the message outside of the range
        final var persistentTopic = getPersistentTopic(topic);
        final var compactionService = spy(persistentTopic.getTopicCompactionService());
        FieldUtils.writeDeclaredField(persistentTopic, "topicCompactionService", compactionService, true);
        final var reads = new AtomicInteger();
        final var heldRead = new CompletableFuture<Void>();
        doAnswer(invocation -> {
            @SuppressWarnings("unchecked")
            final var read = (CompletableFuture<List<Entry>>) invocation.callRealMethod();
            return reads.incrementAndGet() == 2 ? read.thenCombine(heldRead, (entries, __) -> entries) : read;
        }).when(compactionService).readCompactedEntries(any(), anyInt());

        final var namespace = "my-tenant/my-ns";
        final var defaultMaxReadBatchSize = conf.getDispatcherMaxReadBatchSize();
        conf.setDispatcherMaxReadBatchSize(1);
        try {
            @Cleanup final var reader = createCompactedReaderOfLowerHashRange(topic);
            final var consumer = ((ReaderImpl<String>) reader).getConsumer();
            final var subscription = getSubscription(reader);
            Awaitility.await().untilAsserted(() -> {
                assertEquals(consumer.numMessagesInQueue(), 1);
                assertEquals(reads.get(), 2);
            });

            // Use up the dispatch quota, so that the redelivery doesn't start a new read
            admin.namespaces().setSubscriptionDispatchRate(namespace, DispatchRate.builder()
                    .dispatchThrottlingRateInMsg(1).ratePeriodInSecond(3600).build());
            final var dispatcher = subscription.getDispatcher();
            Awaitility.await().until(() -> dispatcher.getRateLimiter().isPresent()
                    && dispatcher.getRateLimiter().get().getDispatchRateOnMsg() == 1);
            dispatcher.getRateLimiter().get().consumeDispatchQuota(1, 0);
            consumer.redeliverUnacknowledgedMessages();
            final var insidePosition = PositionFactory.create(insideId.getLedgerId(), insideId.getEntryId());
            Awaitility.await().until(() ->
                    subscription.getCursor().getReadPosition().compareTo(insidePosition) <= 0);

            // The held read completes after the redelivery rewound the cursor. "inside" is not sent again yet.
            heldRead.complete(null);
            Awaitility.await().during(1, TimeUnit.SECONDS).atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
                assertFalse(reader.hasReachedEndOfTopic());
                assertEquals(subscription.getNumberOfEntriesInBacklog(true), 2);
            });

            admin.namespaces().removeSubscriptionDispatchRate(namespace);
            assertEndOfTopicOnlyAfterReading(reader, "inside");
        } finally {
            heldRead.complete(null);
            admin.namespaces().removeSubscriptionDispatchRate(namespace);
            conf.setDispatcherMaxReadBatchSize(defaultMaxReadBatchSize);
        }
    }

    @Test(timeOut = 60000)
    public void testEndOfTopicIsNotReportedBeforeLastBatchInKeyHashRangeIsRead() throws Exception {
        final var topic = newUniqueName("persistent://my-tenant/my-ns/compacted-key-hash-range-partial-batch");
        @Cleanup final var producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS).create();
        producer.newMessage().key(keyInLowerHashRange(true)).value("inside-1").sendAsync();
        producer.newMessage().key(keyInLowerHashRange(true)).value("inside-2").sendAsync();
        producer.flush();
        producer.newMessage().key(keyInLowerHashRange(false)).value("outside").sendAsync();
        producer.flush();
        admin.topics().terminateTopic(topic);

        @Cleanup final var reader = createCompactedReaderOfLowerHashRange(topic);
        final var message = reader.readNext(10, TimeUnit.SECONDS);
        assertEquals(message.getValue(), "inside-1");
        assertEquals(((MessageIdAdv) message.getMessageId()).getBatchSize(), 2);
        assertEndOfTopicOnlyAfterReading(reader, "inside-2");
    }

    private static String keyInLowerHashRange(boolean inside) {
        return IntStream.range(0, 100).mapToObj(i -> "key-" + i).collect(Collectors.partitioningBy(
                key -> Murmur3_32Hash.getInstance().makeHash(key.getBytes(StandardCharsets.UTF_8))
                        % StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE
                        <= StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE / 2)).get(inside).get(0);
    }

    private ReaderBuilder<String> compactedReaderOfLowerHashRange(String topic) {
        return pulsarClient.newReader(Schema.STRING).topic(topic).startMessageId(MessageId.earliest)
                .readCompacted(true).keyHashRange(Range.of(0, StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE / 2));
    }

    private Reader<String> createCompactedReaderOfLowerHashRange(String topic) throws PulsarClientException {
        return compactedReaderOfLowerHashRange(topic).create();
    }

    /**
     * Creates a reader whose dispatcher has the entry filter from its first read on.
     */
    private Reader<String> createCompactedReaderOfLowerHashRange(String topic, EntryFilter filter) throws Exception {
        final var entryFilterProvider = pulsar.getBrokerService().getEntryFilterProvider();
        FieldUtils.writeField(entryFilterProvider, "brokerEntryFilters", List.of(filter), true);
        try {
            return createCompactedReaderOfLowerHashRange(topic);
        } finally {
            FieldUtils.writeField(entryFilterProvider, "brokerEntryFilters", List.of(), true);
        }
    }

    private PersistentTopic getPersistentTopic(String topic) throws Exception {
        return (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic).get().orElseThrow();
    }

    private PersistentSubscription getSubscription(Reader<String> reader) throws Exception {
        return getPersistentTopic(reader.getTopic())
                .getSubscription(((ReaderImpl<String>) reader).getConsumer().getSubscription());
    }

    private void assertEndOfTopicOnlyAfterReading(Reader<String> reader, String value) throws PulsarClientException {
        Awaitility.await().untilAsserted(() ->
                assertEquals(((ReaderImpl<String>) reader).getConsumer().numMessagesInQueue(), 1));
        // Leave the broker some time to read the message outside of the range as well
        Awaitility.await().during(1, TimeUnit.SECONDS).atMost(5, TimeUnit.SECONDS)
                .until(() -> !reader.hasReachedEndOfTopic());
        assertEquals(reader.readNext(10, TimeUnit.SECONDS).getValue(), value);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).until(reader::hasReachedEndOfTopic);
    }

    @Test(timeOut = 60000)
    public void testInactiveTopicWithCompactedReader() throws Exception {
        String ns = newUniqueName("my-tenant/gc");
        admin.namespaces().createNamespace(ns, Set.of(configClusterName));
        var mode = InactiveTopicDeleteMode.delete_when_subscriptions_caught_up;
        admin.namespaces().setInactiveTopicPolicies(ns, new InactiveTopicPolicies(mode, 0, true));
        String topic = "persistent://" + ns + "/compacted";
        PersistentTopic persistentTopic;
        try (var producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false).create()) {
            persistentTopic = (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
            for (int i = 0; i < 4; i++) {
                producer.newMessage().key("key-" + i).value("value-" + i).send();
            }
            var ml = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
            ml.getConfig().setMaxEntriesPerLedger(4);
            ml.getConfig().setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
            ml.rollCurrentLedgerIfFull();
            Awaitility.await().untilAsserted(() -> assertEquals(ml.getLedgersInfo().size(), 2));
            triggerAndWaitCompaction(topic);
            Awaitility.await().untilAsserted(() -> {
                var trimmed = new CompletableFuture<Void>();
                ml.trimConsumedLedgersInBackground(trimmed);
                trimmed.get();
                assertEquals(ml.getNumberOfEntries(), 0L);
            });
        }
        Awaitility.await().until(() -> !persistentTopic.isActive(mode));
        // With no prefetch, the first compacted read has not started yet.
        try (var reader = pulsarClient.newReader(Schema.STRING).topic(topic).readCompacted(true)
                .startMessageId(MessageId.earliest).receiverQueueSize(0).create()) {
            assertTrue(reader.isConnected());
            assertTrue(persistentTopic.isActive(mode));
        }
        Awaitility.await().until(() -> !persistentTopic.isActive(mode));
        try (var reader = pulsarClient.newReader(Schema.STRING).topic(topic).readCompacted(true)
                .startMessageId(MessageId.earliest).receiverQueueSize(1).create()) {
            assertEquals(reader.readNext(5, TimeUnit.SECONDS).getValue(), "value-0");
            persistentTopic.checkGC();
            assertFalse(persistentTopic.isFenced());
            assertTrue(persistentTopic.isActive(mode));
            // Simulate an inactivity scan that ran before the reader connected.
            var staleScan = spy(persistentTopic);
            Mockito.doReturn(false).when(staleScan).isActive(mode);
            staleScan.checkGC();
            assertFalse(staleScan.isFenced());
            for (int i = 1; i < 4; i++) {
                assertEquals(reader.readNext(5, TimeUnit.SECONDS).getValue(), "value-" + i);
            }
            Awaitility.await().until(() -> !persistentTopic.isActive(mode));
        }
    }

    private ManagedCursorInfo readCursorInfo(String ledgerName, String cursorName) throws InterruptedException {
        MetaStore metaStore =
                ((ManagedLedgerFactoryImpl) pulsar.getDefaultManagedLedgerFactory()).getMetaStore();
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<ManagedCursorInfo> infoRef = new AtomicReference<>();
        AtomicReference<Throwable> failureRef = new AtomicReference<>();
        metaStore.asyncGetCursorInfo(ledgerName, cursorName, new MetaStoreCallback<ManagedCursorInfo>() {
            @Override
            public void operationComplete(ManagedCursorInfo result, Stat stat) {
                infoRef.set(result);
                latch.countDown();
            }

            @Override
            public void operationFailed(ManagedLedgerException.MetaStoreException e) {
                failureRef.set(e);
                latch.countDown();
            }
        });
        latch.await();
        if (failureRef.get() != null) {
            throw new IllegalStateException("asyncGetCursorInfo failed", failureRef.get());
        }
        return infoRef.get();
    }

    private void overwriteCursorInfo(String ledgerName, String cursorName, ManagedCursorInfo info) {
        MetaStore metaStore =
                ((ManagedLedgerFactoryImpl) pulsar.getDefaultManagedLedgerFactory()).getMetaStore();
        Awaitility.await().untilAsserted(() -> {
            CountDownLatch readLatch = new CountDownLatch(1);
            AtomicReference<Stat> statRef = new AtomicReference<>();
            metaStore.asyncGetCursorInfo(ledgerName, cursorName, new MetaStoreCallback<ManagedCursorInfo>() {
                @Override
                public void operationComplete(ManagedCursorInfo result, Stat stat) {
                    statRef.set(stat);
                    readLatch.countDown();
                }

                @Override
                public void operationFailed(ManagedLedgerException.MetaStoreException e) {
                    readLatch.countDown();
                }
            });
            readLatch.await();
            assertNotNull(statRef.get(), "cursor info not found for " + cursorName);

            CountDownLatch updateLatch = new CountDownLatch(1);
            AtomicBoolean updated = new AtomicBoolean(false);
            metaStore.asyncUpdateCursorInfo(ledgerName, cursorName, info, statRef.get(),
                    new MetaStoreCallback<Void>() {
                        @Override
                        public void operationComplete(Void result, Stat stat) {
                            updated.set(true);
                            updateLatch.countDown();
                        }

                        @Override
                        public void operationFailed(ManagedLedgerException.MetaStoreException e) {
                            updateLatch.countDown();
                        }
                    });
            updateLatch.await();
            assertTrue(updated.get(), "failed to overwrite cursor info for " + cursorName);
        });
    }

    /**
     * A cursor-ledger recovery failure rolls the cursor properties back to the metadata-store
     * snapshot, which may still reference a compacted ledger that a newer compaction has already
     * deleted (the snapshot only advances on rollover or graceful close, while the previous
     * compacted ledger is deleted as soon as the compactor subscription's mark-delete is persisted
     * in the cursor ledger). Keep this as an explicit failure: the original entries are not
     * guaranteed to exist, so recovery must not silently serve an incomplete uncompacted view.
     */
    @Test
    public void testReadCompactedAfterRecoveryRestoredDeletedCompactedLedger() throws Exception {
        String topic = "persistent://my-tenant/my-ns/read-compacted-after-cursor-recovery";
        String mlName = TopicName.get(topic).getPersistenceNamingEncoding();

        // Roll the cursor ledger over on every persist, so the metadata-store snapshot carries the
        // compactor subscription's mark-delete position and properties. The infinite retention
        // keeps the consumed data ledgers around so that the recovered position is not clamped
        // to a newer ledger. MissingCompactedLedgerTest also covers real retention trimming.
        // Both go through the broker configuration and the namespace policies: any policy update
        // reaching the topic replaces its managed-ledger config with one built from them.
        conf.setManagedLedgerCursorMaxEntriesPerLedger(1);
        admin.namespaces().setRetention("my-tenant/my-ns", new RetentionPolicies(-1, -1));

        try (Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic).enableBatching(false).create()) {
            producer.newMessage().key("k1").value("v1a".getBytes()).send();
            producer.newMessage().key("k2").value("v2a".getBytes()).send();
        }
        long compactedLedger1 = compact(topic);

        // Durable state after the first compaction: a snapshot at P1 referencing L1. The second
        // compaction below deletes L1 while its own snapshot is only in the cursor ledger, so this
        // snapshot becomes stale.
        AtomicReference<ManagedCursorInfo> snapshotRef = new AtomicReference<>();
        Awaitility.await().untilAsserted(() -> {
            snapshotRef.set(readCursorInfo(mlName, COMPACTION_SUBSCRIPTION));
            assertEquals(snapshotRef.get().getPropertiesCount(), 1);
            assertEquals(snapshotRef.get().getPropertyAt(0).getName(),
                    Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY);
            assertEquals(snapshotRef.get().getPropertyAt(0).getValue(), compactedLedger1);
        });
        ManagedCursorInfo staleSnapshot = snapshotRef.get();
        assertNotEquals(staleSnapshot.getCursorsLedgerId(), -1L);
        Position staleMarkDeletePosition = PositionFactory.create(staleSnapshot.getMarkDeleteLedgerId(),
                staleSnapshot.getMarkDeleteEntryId());

        try (Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic).enableBatching(false).create()) {
            producer.newMessage().key("k1").value("v1b".getBytes()).send();
            producer.newMessage().key("k2").value("v2b".getBytes()).send();
        }
        long compactedLedger2 = compact(topic);
        assertNotEquals(compactedLedger2, compactedLedger1);
        // the acknowledged second compaction deleted the ledger the stale snapshot references
        Awaitility.await().until(() ->
                !pulsarTestContext.getMockBookKeeper().getLedgerMap().containsKey(compactedLedger1));

        // Recreate the recovery preconditions: the metadata-store snapshot has not advanced beyond
        // P1/L1 and the cursor ledger it references cannot be opened anymore. No client may hold
        // the topic open here, otherwise its reconnect would reload the topic before the snapshot
        // is put back in place.
        admin.topics().unload(topic);
        Awaitility.await().until(() -> pulsar.getBrokerService().getTopicReference(topic).isEmpty());
        pulsarTestContext.getMockBookKeeper().getLedgerMap().remove(staleSnapshot.getCursorsLedgerId());
        overwriteCursorInfo(mlName, COMPACTION_SUBSCRIPTION, staleSnapshot);

        // Reloading the topic recovers the cursor from the stale snapshot: the position and the
        // compacted-ledger pointer are rolled back to P1/L1 although L1 no longer exists.
        PersistentTopic persistentTopic = (PersistentTopic)
                pulsar.getBrokerService().getTopic(topic, true).get().orElseThrow();
        PersistentSubscription compactionSubscription =
                persistentTopic.getSubscription(COMPACTION_SUBSCRIPTION);
        ManagedCursor compactionCursor = compactionSubscription.getCursor();
        assertEquals(compactionCursor.getMarkDeletedPosition(), staleMarkDeletePosition);
        assertEquals(compactionCursor.getProperties().get(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY),
                (Long) compactedLedger1);

        // A persisted reference to a missing compacted ledger must remain distinguishable from
        // a topic with no compacted data, even when the original entries happen to be retained.
        TopicCompactionService service = persistentTopic.getTopicCompactionService();
        assertThatThrownBy(() -> service.getLastCompactedPosition().get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(BKException.class);
        assertThatThrownBy(() -> service.getLastMessagePosition().get(5, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class).hasCauseInstanceOf(BKException.class);
    }

    @Test
    public void testIndividualAcknowledgeWithReconnection() throws Exception {
        final String topicName = newUniqueName("persistent://my-tenant/my-ns/testIndividualAcknowledge");
        final String subName = "my-sub";
        final int numMessages = 10;
        final int numKeys = 4;
        // Compaction keeps the last message of each key. The others are never delivered nor acknowledged, so the
        // individual acks below leave the mark-delete position before the first message.
        final int backlog = numMessages - numKeys;

        pulsarClient.newConsumer().topic(topicName).subscriptionName(subName).readCompacted(true).subscribe()
                .close();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false).topic(topicName).create();

        Map<String, String> expected = new HashMap<>();
        for (int i = 0; i < numMessages; i++) {
            String key = "key-" + (i % numKeys);
            String value = "value-" + i;
            producer.newMessage().key(key).value(value).send();
            expected.put(key, value);
        }
        compact(topicName);

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topicName)
                .subscriptionName(subName).readCompacted(true).subscribe();

        Map<String, String> results = new HashMap<>();
        for (int i = 0; i < numKeys; i++) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            results.put(message.getKey(), message.getValue());
            consumer.acknowledge(message);
        }
        assertEquals(results, expected);
        Awaitility.await().untilAsserted(() -> assertEquals(
                admin.topics().getStats(topicName, true).getSubscriptions().get(subName).getMsgBacklog(), backlog));

        // After the reconnection, the dispatcher reads the compacted ledger again before the new message
        admin.topics().unload(topicName);
        producer.newMessage().key("key-new").value("value-new").send();
        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(message);
        assertEquals(message.getValue(), "value-new");
        consumer.acknowledge(message);
        Awaitility.await().untilAsserted(() -> assertEquals(
                admin.topics().getStats(topicName, true).getSubscriptions().get(subName).getMsgBacklog(), backlog));

        // A redelivery rewinds the cursor to the mark-delete position
        consumer.redeliverUnacknowledgedMessages();
        assertEquals(receiveUntilMarker(consumer, Schema.STRING, "marker"), List.of());
    }

    @Test(timeOut = 60000)
    public void testLateIndividualAckAfterRewindKeepsCompactedEntries() throws Exception {
        String topic = newUniqueName("persistent://my-tenant/my-ns/late-ack-rewind-compacted");
        @Cleanup Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(false).create();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) ((PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(topic).get().orElseThrow()).getManagedLedger();
        ledger.getConfig().setRetentionTime(-1, TimeUnit.MINUTES);
        ledger.getConfig().setRetentionSizeInMB(-1);
        ledger.getConfig().setMaxEntriesPerLedger(2);
        ledger.getConfig().setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        for (int i = 0; i < 4; i++) {
            if (i == 3) {
                // Keep the second ledger open so only the first one can be trimmed.
                ledger.getConfig().setMaxEntriesPerLedger(3);
            }
            producer.newMessage().key("key-" + i).value("value-" + i).send();
        }
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.getLedgersInfo().size(), 2));

        @Cleanup Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName("sub").subscriptionMode(SubscriptionMode.NonDurable)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .readCompacted(true).receiverQueueSize(4)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).isAckReceiptEnabled(true)
                .startPaused(true).subscribe();
        triggerAndWaitCompaction(topic);
        ledger.getConfig().setRetentionTime(0, TimeUnit.MILLISECONDS);
        ledger.getConfig().setRetentionSizeInMB(0);
        Awaitility.await().untilAsserted(() -> {
            CompletableFuture<Void> trimmed = new CompletableFuture<>();
            ledger.trimConsumedLedgersInBackground(trimmed);
            trimmed.get();
            assertEquals(ledger.getLedgersInfo().size(), 1);
        });

        consumer.resume();
        Awaitility.await().untilAsserted(() -> assertEquals(((ConsumerImpl<?>) consumer).numMessagesInQueue(), 4));
        consumer.pause();

        List<Message<String>> received = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(message.getKey(), "key-" + i);
            received.add(message);
        }
        consumer.acknowledgeAsync(received.get(3)).get(10, TimeUnit.SECONDS);

        PersistentTopic persistentTopic = (PersistentTopic) pulsar.getBrokerService()
                .getTopicReference(topic).orElseThrow();
        PersistentSubscription subscription = persistentTopic.getSubscription("sub");
        assertNotNull(subscription);
        MessageIdAdv firstMessageId = (MessageIdAdv) received.get(0).getMessageId();
        Position firstPosition = PositionFactory.create(firstMessageId.getLedgerId(),
                firstMessageId.getEntryId());
        consumer.redeliverUnacknowledgedMessages();
        Awaitility.await().untilAsserted(() ->
                assertEquals(subscription.getCursor().getReadPosition(), firstPosition));

        consumer.acknowledgeAsync(received.get(0)).get(10, TimeUnit.SECONDS);
        consumer.resume();
        List<String> redelivered = new ArrayList<>();
        for (Message<String> message : receiveUntilMarker(consumer, Schema.STRING, "marker")) {
            redelivered.add(message.getKey());
        }
        assertEquals(redelivered, List.of("key-1", "key-2"));
    }

    @DataProvider(name = "truncatedBatchValidPrefixCases")
    public Object[][] truncatedBatchValidPrefixCases() {
        return new Object[][] {
                { 2, 1, CompressionType.NONE },
                { 3, 2, CompressionType.LZ4 }
        };
    }

    @Test(dataProvider = "truncatedBatchValidPrefixCases")
    public void testTruncatedBatchWithValidPrefixAsLastCompactedEntry(int batchSize, int validRecordCount,
                                                                      CompressionType compressionType)
            throws Exception {
        String topic = newUniqueName("persistent://my-tenant/my-ns/truncated-batch-valid-prefix");
        admin.topics().createNonPartitionedTopic(topic);
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topic, true).join().orElseThrow();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) persistentTopic.getManagedLedger();

        long beforeEarlier = System.currentTimeMillis();
        Position earlierPos = ml.addEntry(buildNonBatchEntry("k0", "v0".getBytes(StandardCharsets.UTF_8), 0));
        long truncatedPublishTime = System.currentTimeMillis() + 1000;
        List<Pair<String, byte[]>> batchRecords = new ArrayList<>();
        List<Pair<String, String>> expectedMessages = new ArrayList<>();
        expectedMessages.add(Pair.of("k0", "v0"));
        for (int i = 0; i < validRecordCount; i++) {
            String key = "k" + (i + 1);
            String value = "v" + (i + 1);
            batchRecords.add(Pair.of(key, value.getBytes(StandardCharsets.UTF_8)));
            expectedMessages.add(Pair.of(key, value));
        }
        Position truncatedPos = ml.addEntry(buildBatchEntry(batchSize, batchRecords, Set.of(), compressionType,
                truncatedPublishTime, 1));

        long compactedLedgerId = compact(topic);
        PulsarTopicCompactionService service =
                (PulsarTopicCompactionService) persistentTopic.getTopicCompactionService();
        Awaitility.await().untilAsserted(() -> {
            Optional<CompactedTopicContext> context = service.getCompactedTopic().getCompactedTopicContext();
            assertThat(context).isPresent();
            assertThat(context.get().ledger.getId()).isEqualTo(compactedLedgerId);
        });

        int expectedBatchIndex = validRecordCount - 1;
        MessagePosition lastMessagePosition = service.getLastMessagePosition().get(5, TimeUnit.SECONDS);
        assertThat(lastMessagePosition).isEqualTo(new MessagePosition(
                truncatedPos.getLedgerId(), truncatedPos.getEntryId(), expectedBatchIndex, truncatedPublishTime));

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub-last-id")
                .readCompacted(true)
                .subscribe()) {
            MessageIdAdv lastMessageId = (MessageIdAdv) consumer.getLastMessageIds().get(0);
            assertThat(lastMessageId.getLedgerId()).isEqualTo(truncatedPos.getLedgerId());
            assertThat(lastMessageId.getEntryId()).isEqualTo(truncatedPos.getEntryId());
            // ConsumerImpl maps batchIndex <= 0 from GetLastMessageIdResponse to a non-batch MessageIdImpl (-1)
            assertThat(lastMessageId.getBatchIndex()).isEqualTo(expectedBatchIndex > 0 ? expectedBatchIndex : -1);
        }

        try (Reader<byte[]> reader = pulsarClient.newReader()
                .topic(topic)
                .startMessageId(MessageId.earliest)
                .readCompacted(true)
                .create()) {
            List<Pair<String, String>> received = new ArrayList<>();
            while (reader.hasMessageAvailable()) {
                Message<byte[]> msg = reader.readNext(5, TimeUnit.SECONDS);
                assertThat(msg).isNotNull();
                received.add(Pair.of(msg.getKey(), new String(msg.getValue(), StandardCharsets.UTF_8)));
            }
            assertThat(received).containsExactlyElementsOf(expectedMessages);
        }

        assertThat(admin.topics().getMessageIdByTimestamp(topic, truncatedPublishTime))
                .isEqualTo(new MessageIdImpl(truncatedPos.getLedgerId(), truncatedPos.getEntryId(), -1));
        assertThat(admin.topics().getMessageIdByTimestamp(topic, beforeEarlier))
                .isEqualTo(new MessageIdImpl(earlierPos.getLedgerId(), earlierPos.getEntryId(), -1));
    }

    @Test
    public void testTruncatedBatchWithoutValidRecordAsLastCompactedEntry() throws Exception {
        String topic = newUniqueName("persistent://my-tenant/my-ns/truncated-batch-no-valid-record");
        admin.topics().createNonPartitionedTopic(topic);
        PersistentTopic persistentTopic =
                (PersistentTopic) pulsar.getBrokerService().getTopic(topic, true).join().orElseThrow();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) persistentTopic.getManagedLedger();

        long publishTime = System.currentTimeMillis();
        // Truncate inside record 0's payload while keeping >= 12 payload bytes so the broker dispatches the batch
        Position truncatedPos = ml.addEntry(buildBatchEntry(2,
                List.of(Pair.of("k1", "0123456789abcdef".getBytes(StandardCharsets.UTF_8))),
                Set.of(), CompressionType.NONE, publishTime, 0, 16));

        long compactedLedgerId = compact(topic);
        PulsarTopicCompactionService service =
                (PulsarTopicCompactionService) persistentTopic.getTopicCompactionService();
        Awaitility.await().untilAsserted(() -> {
            Optional<CompactedTopicContext> context = service.getCompactedTopic().getCompactedTopicContext();
            assertThat(context).isPresent();
            assertThat(context.get().ledger.getId()).isEqualTo(compactedLedgerId);
        });

        MessagePosition lastMessagePosition = service.getLastMessagePosition().get(5, TimeUnit.SECONDS);
        assertThat(lastMessagePosition).isEqualTo(
                new MessagePosition(truncatedPos.getLedgerId(), truncatedPos.getEntryId(), 1, publishTime));

        try (Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub-last-id")
                .readCompacted(true)
                .subscribe()) {
            MessageIdAdv lastMessageId = (MessageIdAdv) consumer.getLastMessageIds().get(0);
            assertThat(lastMessageId.getLedgerId()).isEqualTo(truncatedPos.getLedgerId());
            assertThat(lastMessageId.getEntryId()).isEqualTo(truncatedPos.getEntryId());
            assertThat(lastMessageId.getBatchIndex()).isEqualTo(1);
        }

        try (Reader<byte[]> reader = pulsarClient.newReader()
                .topic(topic)
                .startMessageId(MessageId.earliest)
                .readCompacted(true)
                .create()) {
            assertThat(reader.hasMessageAvailable()).isTrue();
        }

        assertThat(admin.topics().getMessageIdByTimestamp(topic, publishTime))
                .isEqualTo(new MessageIdImpl(truncatedPos.getLedgerId(), truncatedPos.getEntryId(), -1));
    }

    @Test
    public void testGetLastMessagePositionWithCompactedOutRecordsAndTruncation() throws Exception {
        long publishTime = System.currentTimeMillis();
        Position entryPos = PositionFactory.create(10L, 1L);

        // Fully decodable batch where every record is compacted out still fails with IllegalStateException
        byte[] allCompactedOutEntry = buildBatchEntry(2,
                List.of(Pair.of("k1", new byte[0]), Pair.of("k2", new byte[0])),
                Set.of(0, 1), CompressionType.NONE, publishTime, 0);
        try (PulsarTopicCompactionService service = new PulsarTopicCompactionService(
                newUniqueName("persistent://my-tenant/my-ns/all-compacted-out"), bk, () -> compactor)) {
            long ledgerId = createCompactedLedgerWithEntry(entryPos, allCompactedOutEntry);
            service.getCompactedTopic().newCompactedLedger(entryPos, ledgerId).join();
            assertThatThrownBy(() -> service.getLastMessagePosition().get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(IllegalStateException.class);
        }

        // Valid index 0 followed by compacted-out index 1 and missing index 2 returns last valid index 0
        byte[] validThenCompactedOutThenTruncated = buildBatchEntry(3,
                List.of(Pair.of("k1", "v1".getBytes(StandardCharsets.UTF_8)), Pair.of("k2", new byte[0])),
                Set.of(1), CompressionType.NONE, publishTime, 1);
        try (PulsarTopicCompactionService service = new PulsarTopicCompactionService(
                newUniqueName("persistent://my-tenant/my-ns/compacted-out-then-truncated-with-valid"),
                bk, () -> compactor)) {
            long ledgerId = createCompactedLedgerWithEntry(entryPos, validThenCompactedOutThenTruncated);
            service.getCompactedTopic().newCompactedLedger(entryPos, ledgerId).join();
            assertThat(service.getLastMessagePosition().get(5, TimeUnit.SECONDS))
                    .isEqualTo(new MessagePosition(entryPos.getLedgerId(), entryPos.getEntryId(), 0, publishTime));
        }

        // Compacted-out index 0 followed by missing index 1 has no valid index and falls back to batchSize - 1
        byte[] compactedOutThenTruncated = buildBatchEntry(2,
                List.of(Pair.of("k1", new byte[0])),
                Set.of(0), CompressionType.NONE, publishTime, 2);
        try (PulsarTopicCompactionService service = new PulsarTopicCompactionService(
                newUniqueName("persistent://my-tenant/my-ns/compacted-out-then-truncated"),
                bk, () -> compactor)) {
            long ledgerId = createCompactedLedgerWithEntry(entryPos, compactedOutThenTruncated);
            service.getCompactedTopic().newCompactedLedger(entryPos, ledgerId).join();
            assertThat(service.getLastMessagePosition().get(5, TimeUnit.SECONDS))
                    .isEqualTo(new MessagePosition(entryPos.getLedgerId(), entryPos.getEntryId(), 1, publishTime));
        }
    }

    @Test(timeOut = 60000)
    public void testClearNamespaceBacklogKeepsCompactionCursor() throws Exception {
        String namespace = "my-tenant/clear-backlog-" + UUID.randomUUID();
        String topic = "persistent://" + namespace + "/topic";
        admin.namespaces().createNamespace(namespace, Set.of(configClusterName));
        try {
            admin.topics().createNonPartitionedTopic(topic);
            @Cleanup Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                    .topic(topic).enableBatching(false).create();
            producer.newMessage().key("key").value("value").send();
            triggerAndWaitCompaction(topic);

            PersistentTopicInternalStats stats = admin.topics().getInternalStats(topic);
            String compactionPosition = stats.cursors.get(COMPACTION_SUBSCRIPTION).markDeletePosition;
            Long compactedLedger = stats.cursors.get(COMPACTION_SUBSCRIPTION).properties.get(
                    Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY);
            assertNotNull(compactedLedger);

            admin.topics().createSubscription(topic, "sub", MessageId.earliest);
            producer.newMessage().key("key").value(null).send();

            admin.namespaces().clearNamespaceBacklog(namespace);

            assertEquals(admin.topics().getStats(topic).getSubscriptions().get("sub").getMsgBacklog(), 0);
            stats = admin.topics().getInternalStats(topic);
            assertEquals(stats.cursors.get(COMPACTION_SUBSCRIPTION).markDeletePosition, compactionPosition);
            assertEquals(stats.cursors.get(COMPACTION_SUBSCRIPTION).properties.get(
                    Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY), compactedLedger);

            admin.topics().unload(topic);
            @Cleanup Reader<String> reader = pulsarClient.newReader(Schema.STRING)
                    .topic(topic).readCompacted(true).startMessageId(MessageId.earliest).create();
            Map<String, String> values = new HashMap<>();
            while (true) {
                Message<String> message = reader.readNext(2, TimeUnit.SECONDS);
                if (message == null) {
                    break;
                }
                if (message.getValue() == null) {
                    values.remove(message.getKey());
                } else {
                    values.put(message.getKey(), message.getValue());
                }
            }
            assertThat(values).isEmpty();
        } finally {
            deleteNamespaceWithRetry(namespace, true, admin);
        }
    }

    private byte[] buildBatchEntry(int batchSize, List<Pair<String, byte[]>> records, Set<Integer> compactedOutIndexes,
                                   CompressionType compressionType, long publishTime, long sequenceId) {
        return buildBatchEntry(batchSize, records, compactedOutIndexes, compressionType, publishTime, sequenceId, -1);
    }

    private byte[] buildBatchEntry(int batchSize, List<Pair<String, byte[]>> records, Set<Integer> compactedOutIndexes,
                                   CompressionType compressionType, long publishTime, long sequenceId,
                                   int maxUncompressedBytes) {
        ByteBuf batchPayload = PulsarByteBufAllocator.DEFAULT.buffer();
        ByteBuf encodedPayload = null;
        ByteBuf serialized = null;
        try {
            for (int i = 0; i < records.size(); i++) {
                Pair<String, byte[]> record = records.get(i);
                SingleMessageMetadata singleMetadata = new SingleMessageMetadata();
                if (compactedOutIndexes.contains(i)) {
                    singleMetadata.setCompactedOut(true);
                } else if (record.getLeft() != null) {
                    singleMetadata.setPartitionKey(record.getLeft());
                }
                byte[] value = record.getRight();
                ByteBuf recordPayload = value != null ? Unpooled.wrappedBuffer(value) : Unpooled.EMPTY_BUFFER;
                try {
                    Commands.serializeSingleMessageInBatchWithPayload(singleMetadata, recordPayload, batchPayload);
                } finally {
                    recordPayload.release();
                }
            }
            if (maxUncompressedBytes >= 0 && batchPayload.readableBytes() > maxUncompressedBytes) {
                batchPayload.writerIndex(batchPayload.readerIndex() + maxUncompressedBytes);
            }

            MessageMetadata metadata = new MessageMetadata()
                    .setProducerName("test-truncated-batch")
                    .setSequenceId(sequenceId)
                    .setPublishTime(publishTime)
                    .setNumMessagesInBatch(batchSize);
            if (compressionType != CompressionType.NONE) {
                int uncompressedSize = batchPayload.readableBytes();
                encodedPayload = CompressionCodecProvider.getCompressionCodec(compressionType).encode(batchPayload);
                metadata.setCompression(CompressionCodecProvider.convertToWireProtocol(compressionType));
                metadata.setUncompressedSize(uncompressedSize);
            } else {
                encodedPayload = batchPayload.retain();
            }

            serialized = Commands.serializeMetadataAndPayload(
                    Commands.ChecksumType.Crc32c, metadata, encodedPayload);
            byte[] bytes = new byte[serialized.readableBytes()];
            serialized.readBytes(bytes);
            return bytes;
        } finally {
            if (serialized != null) {
                serialized.release();
            }
            if (encodedPayload != null) {
                encodedPayload.release();
            }
            batchPayload.release();
        }
    }

    private long createCompactedLedgerWithEntry(Position position, byte[] entryBytes) throws Exception {
        LedgerHandle lh = bk.createLedger(1, 1,
                Compactor.COMPACTED_TOPIC_LEDGER_DIGEST_TYPE,
                Compactor.COMPACTED_TOPIC_LEDGER_PASSWORD);
        try {
            MessageIdData id = new MessageIdData()
                    .setLedgerId(position.getLedgerId())
                    .setEntryId(position.getEntryId());
            ByteBuf headersAndPayload = Unpooled.wrappedBuffer(entryBytes);
            try (RawMessage rawMessage = new RawMessageImpl(id, headersAndPayload)) {
                ByteBuf serialized = rawMessage.serialize();
                try {
                    byte[] ledgerEntry = new byte[serialized.readableBytes()];
                    serialized.readBytes(ledgerEntry);
                    lh.addEntry(ledgerEntry);
                } finally {
                    serialized.release();
                }
            } finally {
                headersAndPayload.release();
            }
        } finally {
            lh.close();
        }
        return lh.getId();
    }

    @DataProvider
    public Object[][] trimmedLedgers() {
        return new Object[][] {{0}, {1}, {2}};
    }

    @Test(timeOut = 60000, dataProvider = "trimmedLedgers")
    public void testIndividualAckAcrossCompactedLedgers(int trimmedLedgers) throws Exception {
        String topic = newUniqueName("persistent://my-tenant/my-ns/compacted-ack");
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) ((PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(topic).get().orElseThrow()).getManagedLedger();
        ledger.getConfig().setRetentionTime(-1, TimeUnit.MINUTES);
        ledger.getConfig().setRetentionSizeInMB(-1);
        ledger.getConfig().setMaxEntriesPerLedger(2);
        ledger.getConfig().setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        for (int i = 0; i < 4; i++) {
            if (i == 3 && trimmedLedgers == 1) {
                // Keep the second ledger open so only the first one can be trimmed.
                ledger.getConfig().setMaxEntriesPerLedger(3);
            }
            producer.newMessage().key("key-" + i).value("value-" + i).send();
        }
        Awaitility.await().untilAsserted(() -> assertEquals(ledger.getLedgersInfo().size(),
                trimmedLedgers == 1 ? 2 : 3));

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).readCompacted(true)
                .subscriptionName("sub").subscriptionMode(SubscriptionMode.NonDurable)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .acknowledgmentGroupTime(0, TimeUnit.MILLISECONDS).isAckReceiptEnabled(true)
                .startPaused(true).subscribe();
        triggerAndWaitCompaction(topic);
        if (trimmedLedgers > 0) {
            ledger.getConfig().setRetentionTime(0, TimeUnit.MILLISECONDS);
            ledger.getConfig().setRetentionSizeInMB(0);
            Awaitility.await().untilAsserted(() -> {
                CompletableFuture<Void> trimmed = new CompletableFuture<>();
                ledger.trimConsumedLedgersInBackground(trimmed);
                trimmed.get();
                assertEquals(ledger.getLedgersInfo().size(), 1);
            });
        }

        consumer.resume();
        List<Message<String>> messages = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Message<String> message = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(message.getKey(), "key-" + i);
            messages.add(message);
        }
        consumer.acknowledge(messages.get(3));
        assertRedeliveredKeys(consumer, "key-0", "key-1", "key-2");

        // Acknowledging the first entry must not bridge the gap to the next ledger.
        consumer.acknowledge(messages.get(2));
        consumer.acknowledge(messages.get(0));
        assertRedeliveredKeys(consumer, "key-1");
        consumer.acknowledge(messages.get(1));
        assertRedeliveredKeys(consumer);

        var cursor = ((PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow())
                .getSubscription("sub").getCursor();
        assertEquals(cursor.getNumberOfEntriesInBacklog(true), 0L);
        producer.newMessage().key("new").value("value").send();
        Message<String> message = consumer.receive(5, TimeUnit.SECONDS);
        assertNotNull(message);
        assertEquals(message.getKey(), "new");
        assertEquals(cursor.getNumberOfEntriesInBacklog(true), 1L);
    }

    private void assertRedeliveredKeys(Consumer<String> consumer, String... keys) throws Exception {
        consumer.redeliverUnacknowledgedMessages();
        for (String key : keys) {
            Message<String> message = consumer.receive(5, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(message.getKey(), key);
        }
        assertNull(consumer.receive(1, TimeUnit.SECONDS));
    }

    @Test(timeOut = 60000)
    public void testRedeliverMessagesOfTrimmedLedger() throws Exception {
        final String topic = newUniqueName("persistent://my-tenant/my-ns/redeliver-trimmed-ledger");
        publishAndTrimFirstLedger(topic);

        @Cleanup
        Consumer<String> consumer = compactedConsumer(topic, SubscriptionType.Exclusive).subscribe();
        assertEquals(receiveKeys(consumer, 3), List.of("key-0", "key-1", "key-2"));

        // Nothing was acknowledged. The second redelivery checks that the first one didn't change the start.
        for (int i = 0; i < 2; i++) {
            consumer.redeliverUnacknowledgedMessages();
            assertEquals(receiveKeys(consumer, 3), List.of("key-0", "key-1", "key-2"));
        }
        assertEquals(receiveUntilMarker(consumer, Schema.STRING, "marker"), List.of());
    }

    @Test(timeOut = 60000)
    public void testFailoverWithMessagesOfTrimmedLedger() throws Exception {
        final String topic = newUniqueName("persistent://my-tenant/my-ns/failover-trimmed-ledger");
        publishAndTrimFirstLedger(topic);

        Consumer<String> consumer1 = compactedConsumer(topic, SubscriptionType.Failover)
                .consumerName("consumer-1").subscribe();
        assertEquals(receiveKeys(consumer1, 3), List.of("key-0", "key-1", "key-2"));

        // Whichever consumer is active after the second one subscribes, it is the second one after the close
        @Cleanup
        Consumer<String> consumer2 = compactedConsumer(topic, SubscriptionType.Failover)
                .consumerName("consumer-2").subscribe();
        consumer1.close();
        assertEquals(receiveKeys(consumer2, 3), List.of("key-0", "key-1", "key-2"));
        assertEquals(receiveUntilMarker(consumer2, Schema.STRING, "marker"), List.of());
    }

    @Test(timeOut = 60000)
    public void testRedeliverAfterAcknowledgingMessagesOfTrimmedLedger() throws Exception {
        final String topic = newUniqueName("persistent://my-tenant/my-ns/redeliver-after-ack-trimmed-ledger");
        ManagedLedgerImpl ml = publishAndTrimFirstLedger(topic);
        long firstRetainedLedgerId = ml.getLedgersInfo().firstKey();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(false).create();
        producer.newMessage().key("key-3").value("value-3").send();

        // Acknowledge individually: the client drops messages up to its last cumulative acknowledgment by itself
        @Cleanup
        Consumer<String> consumer = compactedConsumer(topic, SubscriptionType.Exclusive).subscribe();
        for (int i = 0; i < 4; i++) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(message.getKey(), "key-" + i);
            consumer.acknowledge(message);
        }

        producer.newMessage().key("key-4").value("value-4").send();
        awaitMarkDeleteAtStartOfNextLedger(ml, topic, firstRetainedLedgerId);
        assertEquals(receiveKeys(consumer, 1), List.of("key-4"));

        consumer.redeliverUnacknowledgedMessages();
        assertEquals(receiveKeys(consumer, 1), List.of("key-4"));
        assertEquals(receiveUntilMarker(consumer, Schema.STRING, "marker"), List.of());
    }

    @Test(timeOut = 60000)
    public void testAcknowledgeMessagesOfTrimmedLedgerBeforeRedelivery() throws Exception {
        final String topic = newUniqueName("persistent://my-tenant/my-ns/ack-before-redelivery-trimmed-ledger");
        ManagedLedgerImpl ml = publishAndTrimFirstLedger(topic);
        long firstRetainedLedgerId = ml.getLedgersInfo().firstKey();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(false).create();
        producer.newMessage().key("key-3").value("value-3").send();

        // The paused consumer has no permits left after 4 messages, so the redelivery request only rewinds the cursor
        @Cleanup
        Consumer<String> consumer = compactedConsumer(topic, SubscriptionType.Exclusive).receiverQueueSize(4)
                .subscribe();
        consumer.pause();
        List<Message<String>> messages = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(message.getKey(), "key-" + i);
            messages.add(message);
        }
        consumer.redeliverUnacknowledgedMessages();
        ManagedCursor cursor = getCursor(topic);
        Awaitility.await().untilAsserted(() -> assertEquals(cursor.getReadPosition(),
                PositionFactory.create(firstRetainedLedgerId, 0)));

        // Everything is acknowledged before the consumer has permits for the next read
        for (Message<String> message : messages) {
            consumer.acknowledge(message);
        }
        producer.newMessage().key("key-4").value("value-4").send();
        awaitMarkDeleteAtStartOfNextLedger(ml, topic, firstRetainedLedgerId);
        consumer.resume();
        assertEquals(receiveKeys(consumer, 1), List.of("key-4"));

        consumer.redeliverUnacknowledgedMessages();
        assertEquals(receiveKeys(consumer, 1), List.of("key-4"));
        assertEquals(receiveUntilMarker(consumer, Schema.STRING, "marker"), List.of());
    }

    @DataProvider
    public Object[][] resetToEarliest() {
        return new Object[][] {{true}, {false}};
    }

    @Test(timeOut = 60000, dataProvider = "resetToEarliest")
    public void testRedeliverAfterResetWithStandbyConsumer(boolean resetToEarliest) throws Exception {
        final String topic = newUniqueName("persistent://my-tenant/my-ns/redeliver-after-reset-trimmed-ledger");
        publishAndTrimFirstLedger(topic);

        @Cleanup
        Consumer<String> consumer = compactedConsumer(topic, SubscriptionType.Failover)
                .consumerName("consumer-1").subscribe();
        assertEquals(receiveKeys(consumer, 2), List.of("key-0", "key-1"));
        Message<String> retained = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(retained);

        // With a standby consumer connected, the dispatcher keeps its state across the reset
        @Cleanup
        Consumer<String> standby = compactedConsumer(topic, SubscriptionType.Failover)
                .consumerName("consumer-2").priorityLevel(1).subscribe();
        admin.topics().resetCursor(topic, "sub", resetToEarliest ? MessageId.earliest : retained.getMessageId());

        // The redelivery doesn't go back further than the reset did
        List<String> expected = resetToEarliest ? List.of("key-0", "key-1", "key-2") : List.of("key-2");
        assertEquals(receiveKeys(consumer, expected.size()), expected);
        consumer.redeliverUnacknowledgedMessages();
        assertEquals(receiveKeys(consumer, expected.size()), expected);
        assertEquals(receiveUntilMarker(consumer, Schema.STRING, "marker"), List.of());
    }

    private ManagedCursor getCursor(String topic) throws Exception {
        return ((PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic).get().orElseThrow())
                .getSubscription("sub").getCursor();
    }

    /**
     * When all messages of a ledger are acknowledged, the managed ledger moves the mark-delete position to the start
     * of the next ledger. It does so on a rollover, which may come before the acknowledgment.
     */
    private void awaitMarkDeleteAtStartOfNextLedger(ManagedLedgerImpl ml, String topic, long ledgerId)
            throws Exception {
        ManagedCursor cursor = getCursor(topic);
        Awaitility.await().untilAsserted(() -> {
            ml.maybeUpdateCursorBeforeTrimmingConsumedLedger().get();
            assertTrue(cursor.getMarkDeletedPosition().getLedgerId() > ledgerId);
            assertEquals(cursor.getMarkDeletedPosition().getEntryId(), -1L);
        });
    }

    /**
     * Publishes key-0 to key-2, compacts them and trims the original ledger of key-0 and key-1, so that these two
     * are only left in the compacted ledger.
     */
    private ManagedLedgerImpl publishAndTrimFirstLedger(String topic) throws Exception {
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic)
                .enableBatching(false).create();
        ManagedLedgerImpl ml = (ManagedLedgerImpl) ((PersistentTopic) pulsar.getBrokerService()
                .getTopicIfExists(topic).get().orElseThrow()).getManagedLedger();
        ml.getConfig().setRetentionTime(-1, TimeUnit.MINUTES);
        ml.getConfig().setRetentionSizeInMB(-1);
        ml.getConfig().setMaxEntriesPerLedger(2);
        ml.getConfig().setMinimumRolloverTime(0, TimeUnit.MILLISECONDS);
        for (int i = 0; i < 3; i++) {
            producer.newMessage().key("key-" + i).value("value-" + i).send();
        }
        assertEquals(ml.getLedgersInfo().size(), 2);
        triggerAndWaitCompaction(topic);

        ml.getConfig().setRetentionTime(0, TimeUnit.MILLISECONDS);
        ml.getConfig().setRetentionSizeInMB(0);
        Awaitility.await().untilAsserted(() -> {
            CompletableFuture<Void> trimFuture = new CompletableFuture<>();
            ml.trimConsumedLedgersInBackground(trimFuture);
            trimFuture.get();
            assertEquals(ml.getLedgersInfo().size(), 1);
        });
        return ml;
    }

    private ConsumerBuilder<String> compactedConsumer(String topic, SubscriptionType subscriptionType) {
        return pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscriptionType(subscriptionType).readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest);
    }

    private static List<String> receiveKeys(Consumer<String> consumer, int count) throws PulsarClientException {
        List<String> keys = new ArrayList<>();
        Message<String> message;
        while (keys.size() < count && (message = consumer.receive(10, TimeUnit.SECONDS)) != null) {
            keys.add(message.getKey());
        }
        return keys;
    }
}
