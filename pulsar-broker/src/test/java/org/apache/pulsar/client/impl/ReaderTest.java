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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import com.google.common.collect.Sets;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.BrokerServiceException.ConsumerBusyException;
import org.apache.pulsar.broker.service.StickyKeyConsumerSelector;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.ConsumerCryptoFailureAction;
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
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderBuilder;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.TopicMessageId;
import org.apache.pulsar.client.impl.conf.ReaderConfigurationData;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.intercept.AppendBrokerTimestampMetadataInterceptor;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.ManagedLedgerInternalStats;
import org.apache.pulsar.common.policies.data.PartitionedTopicInternalStats;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.util.Murmur3_32Hash;
import org.apache.pulsar.compaction.PulsarCompactionServiceFactory;
import org.apache.pulsar.schema.Schemas;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
@Test(groups = "broker-impl")
public class ReaderTest extends MockedPulsarServiceBaseTest {

    private static final String subscription = "reader-sub";

    @BeforeClass(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.internalSetup();

        admin.clusters().createCluster("test",
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        admin.tenants().createTenant("my-property",
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Sets.newHashSet("test")));
        admin.namespaces().createNamespace("my-property/my-ns", Sets.newHashSet("test"));
    }

    @AfterClass(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    private Set<String> publishMessages(String topic, int count, boolean enableBatch) throws Exception {
        Set<String> keys = new HashSet<>();
        ProducerBuilder<byte[]> builder = pulsarClient.newProducer();
        builder.messageRoutingMode(MessageRoutingMode.SinglePartition);
        builder.maxPendingMessages(count);
        // disable periodical flushing
        builder.batchingMaxPublishDelay(1, TimeUnit.DAYS);
        builder.topic(topic);
        if (enableBatch) {
            builder.enableBatching(true);
            builder.batchingMaxMessages(count);
        } else {
            builder.enableBatching(false);
        }
        try (Producer<byte[]> producer = builder.create()) {
            Future<?> lastFuture = null;
            for (int i = 0; i < count; i++) {
                String key = "key" + i;
                byte[] data = ("my-message-" + i).getBytes();
                lastFuture = producer.newMessage().key(key).value(data).sendAsync();
                keys.add(key);
            }
            producer.flush();
            lastFuture.get();
        }
        return keys;
    }

    @Test
    public void testReadMessageWithoutBatching() throws Exception {
        String topic = "persistent://my-property/my-ns/my-reader-topic";
        testReadMessages(topic, false);
    }

    @Test
    public void testReadMessageWithoutBatchingWithMessageInclusive() throws Exception {
        String topic = "persistent://my-property/my-ns/my-reader-topic-inclusive";
        Set<String> keys = publishMessages(topic, 10, false);

        Reader<byte[]> reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.latest)
                                            .startMessageIdInclusive().readerName(subscription).create();

        Assert.assertTrue(reader.hasMessageAvailable());
        Assert.assertTrue(keys.remove(reader.readNext().getKey()));
        Assert.assertFalse(reader.hasMessageAvailable());
    }

    @Test
    public void testReaderGetLastMessageIds() throws Exception {
        String topic1 = "persistent://my-property/my-ns/testReaderGetLastMessageIds-1";
        String topic2 = "persistent://my-property/my-ns/testReaderGetLastMessageIds-2";
        List<String> topicList = new ArrayList<>();
        topicList.add(topic1);
        topicList.add(topic2);
        @Cleanup
        Reader<byte[]> reader1 = pulsarClient.newReader()
                .topic(topic1)
                .startMessageId(MessageId.earliest)
                .readerName(subscription)
                .create();
        @Cleanup
        Reader<byte[]> reader2 = pulsarClient.newReader()
                .topics(topicList)
                .startMessageId(MessageId.earliest)
                .readerName(subscription)
                .create();

        Producer<byte[]> producer1 = pulsarClient.newProducer()
                .topic(topic1)
                .create();
        Producer<byte[]> producer2 = pulsarClient.newProducer()
                .topic(topic2)
                .create();
        MessageIdImpl messageId1 = (MessageIdImpl) producer1.newMessage().send();
        MessageIdImpl messageId2 = (MessageIdImpl) producer2.newMessage().send();
        reader1.readNext();
        reader2.readNext();
        reader2.readNext();
        List<TopicMessageId> topicMessageIds1 =  reader1.getLastMessageIds();
        assertEquals(topicMessageIds1.size(), 1);
        assertEquals(topicMessageIds1.get(0).getOwnerTopic(), topic1);
        assertEquals(((MessageIdAdv) topicMessageIds1.get(0)).getEntryId(), messageId1.getEntryId());
        assertEquals(((MessageIdAdv) topicMessageIds1.get(0)).getLedgerId(), messageId1.getLedgerId());

        List<TopicMessageId> topicMessageIds2 = reader2.getLastMessageIds();
        assertEquals(topicMessageIds2.size(), 2);
        for (TopicMessageId topicMessageId: topicMessageIds2) {
            if (topicMessageId.getOwnerTopic().equals(topic1)) {
                assertEquals(((MessageIdAdv) topicMessageId).getLedgerId(), messageId1.getLedgerId());
            } else {
                assertEquals(((MessageIdAdv) topicMessageId).getEntryId(), messageId2.getEntryId());
                assertEquals(((MessageIdAdv) topicMessageId).getLedgerId(), messageId2.getLedgerId());
            }
        }
    }

    @Test
    public void testReadMessageWithBatching() throws Exception {
        String topic = "persistent://my-property/my-ns/my-reader-topic-with-batching";
        testReadMessages(topic, true);
    }

    @Test
    public void testCompactedTimeStartWithBrokerTimestamp() throws Exception {
        String topic = "persistent://my-property/my-ns/broker-time";
        var interceptors = pulsar.getBrokerService().getBrokerEntryMetadataInterceptors();
        var interceptor = new AppendBrokerTimestampMetadataInterceptor();
        interceptors.add(interceptor);
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
            long timestamp = System.currentTimeMillis();
            sendOldKey(producer);
            producer.newMessage().key("fresh").value(new byte[]{2}).send();
            ((PulsarCompactionServiceFactory) pulsar.getCompactionServiceFactory()).getCompactor().compact(topic).get();
            try (Reader<byte[]> reader = pulsarClient.newReader().topic(topic).readCompacted(true)
                    .startMessageId(MessageId.latest).create()) {
                reader.seek(timestamp);
                assertEquals(reader.readNext(2, TimeUnit.SECONDS).getKey(), "k0");
                assertEquals(reader.readNext(2, TimeUnit.SECONDS).getKey(), "fresh");
            }
        } finally {
            interceptors.remove(interceptor);
        }
    }

    private void sendOldKey(Producer<byte[]> producer) throws Exception {
        TypedMessageBuilderImpl<byte[]> message = (TypedMessageBuilderImpl<byte[]>) producer.newMessage()
                .key("k0").value(new byte[]{1});
        message.getMetadataBuilder().setPublishTime(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(5))
                .setProducerName(producer.getProducerName()).setSequenceId(0).setReplicatedFrom("us-west1");
        message.send();
    }

    @Test(timeOut = 30000)
    public void testCompactedEarliestAfterRefusedRollback() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/refused-rollback");
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        sendOldKey(producer);
        producer.newMessage().key("fresh").value(new byte[]{2}).send();
        ((PulsarCompactionServiceFactory) pulsar.getCompactionServiceFactory()).getCompactor().compact(topic).get();
        PersistentTopic persistent = (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic).get().get();
        admin.topicPolicies().setMaxConsumers(topic, 1);
        try (Reader<byte[]> blocker = pulsarClient.newReader().topic(topic).startMessageId(MessageId.latest).create()) {
            Awaitility.await().until(persistent::isConsumersExceededOnTopic);
            var cnx = persistent.getProducers().get(producer.getProducerName()).getCnx();
            assertThatThrownBy(() -> persistent.subscribe(cnx, subscription, 42, SubType.Exclusive, 0, "reader",
                    false, MessageId.earliest, Map.of(), true, InitialPosition.Latest, 7200, false, null).get())
                    .hasCauseInstanceOf(ConsumerBusyException.class);
        }
        Awaitility.await().until(() -> !persistent.isConsumersExceededOnTopic());
        @Cleanup
        Reader<byte[]> reader = pulsarClient.newReader().topic(topic).subscriptionName(subscription)
                .readCompacted(true).startMessageId(MessageId.earliest).create();
        assertEquals(reader.readNext(2, TimeUnit.SECONDS).getKey(), "k0");
    }

    @Test(dataProvider = "compactedReconnect")
    public void testCompactedTimeStartLegacyRollback(boolean replacement, boolean useRollback) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/legacy-rollback");
        @Cleanup
        PulsarClient first = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        @Cleanup
        Producer<byte[]> producer = first.newProducer().topic(topic).enableBatching(false).create();
        sendOldKey(producer);
        producer.newMessage().key("fresh").value(new byte[]{2}).send();
        ((PulsarCompactionServiceFactory) pulsar.getCompactionServiceFactory()).getCompactor().compact(topic).get();
        PersistentTopic persistent = (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic).get().get();
        // Simulate the first subscribe without a client automatically racing to reconnect on seek.
        var cnx = persistent.getProducers().get(producer.getProducerName()).getCnx();
        var original = persistent.subscribe(cnx, subscription, 0, SubType.Exclusive, 0, "reader", false,
                MessageId.earliest, Map.of(), true, InitialPosition.Latest, 7200, false, null).get();
        if (replacement) {
            original.getSubscription().resetCursor(System.currentTimeMillis() - TimeUnit.HOURS.toMillis(2)).get();
        } else {
            original.getSubscription().resetCursor(PositionFactory.EARLIEST).get();
        }
        Awaitility.await().until(() -> persistent.getSubscription(subscription) == null);
        // Both clients start with consumer ID 0. Only the original reader should keep the seek position.
        @Cleanup
        PulsarClient second = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        var builder = (replacement ? second : first).newReader().topic(topic).subscriptionName(subscription)
                .readerName("reader").readCompacted(true);
        if (useRollback) {
            builder.startMessageFromRollbackDuration(replacement ? 6 : 2, TimeUnit.HOURS);
        } else {
            builder.startMessageId(MessageId.earliest);
        }
        @Cleanup
        Reader<byte[]> reader = builder.create();
        assertEquals(reader.readNext(2, TimeUnit.SECONDS).getKey(), "k0");
    }

    @DataProvider
    public Object[][] compactedReconnect() {
        return new Object[][]{{false, true}, {true, true}, {true, false}};
    }

    @Test
    public void testCompactedTimeStartEmptySnapshot() throws Exception {
        String topic = "persistent://my-property/my-ns/empty-snapshot";
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        producer.newMessage().key("k").value(new byte[]{1}).send();
        var compactor = ((PulsarCompactionServiceFactory) pulsar.getCompactionServiceFactory()).getCompactor();
        compactor.compact(topic).get();
        PersistentTopic persistent = (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic).get().get();
        var service = persistent.getTopicCompactionService();
        long timestamp = service.getLastMessagePosition().get().publishTime();
        producer.newMessage().key("k").value(null).send();
        compactor.compact(topic).get();
        assertNull(service.findEntryByPublishTime(timestamp).get());
    }

    @DataProvider
    public static Object[][] timeStarts() {
        return new Object[][] {{true, true}, {true, false}, {false, true}, {false, false}};
    }

    @Test(dataProvider = "timeStarts")
    public void testCompactedTimeStart(boolean compact, boolean rollback) throws Exception {
        String topic = "persistent://my-property/my-ns/time-start-" + compact + "-" + rollback;
        admin.namespaces().setRetention("my-property/my-ns", new RetentionPolicies(-1, -1));
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create();
        long old = System.currentTimeMillis() - TimeUnit.HOURS.toMillis(5);
        for (int i = 0; i < 3; i++) {
            TypedMessageBuilderImpl<byte[]> message = (TypedMessageBuilderImpl<byte[]>) producer.newMessage()
                    .key("k" + i).value(new byte[]{1});
            message.getMetadataBuilder().setPublishTime(old).setProducerName(producer.getProducerName())
                    .setSequenceId(i).setReplicatedFrom("us-west1");
            message.send();
        }
        if (compact) {
            ((PulsarCompactionServiceFactory) pulsar.getCompactionServiceFactory()).getCompactor().compact(topic).get();
        }
        ReaderBuilder<byte[]> builder = pulsarClient.newReader().topic(topic).readCompacted(true);
        @Cleanup
        Reader<byte[]> reader = rollback ? builder.startMessageFromRollbackDuration(2, TimeUnit.HOURS).create()
                : builder.startMessageId(MessageId.latest).create();
        if (!rollback) {
            reader.seek(System.currentTimeMillis());
        }
        boolean available = reader.hasMessageAvailable();
        assertNull(reader.readNext(2, TimeUnit.SECONDS));
        assertFalse(available);
        MessageId fresh = producer.newMessage().key("fresh").value(new byte[]{2}).send();
        assertTrue(reader.hasMessageAvailable());
        assertEquals(reader.readNext(2, TimeUnit.SECONDS).getMessageId(), fresh);
        reader.seek(old);
        assertTrue(reader.hasMessageAvailable());
        assertEquals(reader.readNext(2, TimeUnit.SECONDS).getKey(), "k0");
        reader.seek(MessageId.earliest);
        assertEquals(reader.readNext(2, TimeUnit.SECONDS).getKey(), "k0");
    }

    @Test
    public void testHasMessageAvailableAfterConsumingUndecryptableBatch() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/undecryptable-batch");
        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .addEncryptionKey("client-rsa.pem")
                .defaultCryptoKeyReader("file:./src/test/resources/certificate/public-key.client-rsa.pem")
                .batchingMaxPublishDelay(1, TimeUnit.DAYS).batchingMaxMessages(10).create();
        for (int i = 0; i < 10; i++) {
            producer.sendAsync(new byte[] {(byte) i});
        }
        producer.flush();

        @Cleanup Reader<byte[]> reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .defaultCryptoKeyReader("file:./src/test/resources/certificate/private-key.client-mismatch-rsa.pem")
                .cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME).create();
        Message<byte[]> message = reader.readNext(5, TimeUnit.SECONDS);
        assertNotNull(message);
        var encryptionContext = message.getEncryptionCtx().orElseThrow();
        assertTrue(encryptionContext.isEncrypted());
        assertEquals(encryptionContext.getBatchSize().orElseThrow().intValue(), 10);
        assertFalse(reader.hasMessageAvailable());
    }

    @Test
    public void testHasMessageAvailableFromUndecryptableBatch() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/undecryptable-batch-resume");
        @Cleanup Producer<byte[]> producer = pulsarClient.newProducer().topic(topic)
                .addEncryptionKey("client-rsa.pem")
                .defaultCryptoKeyReader("file:./src/test/resources/certificate/public-key.client-rsa.pem")
                .batchingMaxPublishDelay(1, TimeUnit.DAYS).batchingMaxMessages(10).create();
        for (int i = 0; i < 10; i++) {
            producer.sendAsync(new byte[] {(byte) i});
        }
        producer.flush();

        @Cleanup Reader<byte[]> reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .defaultCryptoKeyReader("file:./src/test/resources/certificate/private-key.client-mismatch-rsa.pem")
                .cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME).create();
        Message<byte[]> message = reader.readNext(5, TimeUnit.SECONDS);
        assertNotNull(message);
        assertEquals(((MessageIdAdv) message.getMessageId()).getBatchIndex(), -1);
        MessageId startMessageId = message.getMessageId();

        @Cleanup Reader<byte[]> resumedReader = pulsarClient.newReader().topic(topic)
                .startMessageId(startMessageId)
                .defaultCryptoKeyReader("file:./src/test/resources/certificate/private-key.client-mismatch-rsa.pem")
                .cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME).create();
        assertFalse(resumedReader.hasMessageAvailable());
        assertNull(resumedReader.readNext(1, TimeUnit.SECONDS));
        assertFalse(resumedReader.hasMessageAvailable());

        reader.seek(startMessageId);
        assertFalse(reader.hasMessageAvailable());
        assertNull(reader.readNext(1, TimeUnit.SECONDS));
        assertFalse(reader.hasMessageAvailable());

        @Cleanup Reader<byte[]> inclusiveReader = pulsarClient.newReader().topic(topic)
                .startMessageId(startMessageId).startMessageIdInclusive()
                .defaultCryptoKeyReader("file:./src/test/resources/certificate/private-key.client-mismatch-rsa.pem")
                .cryptoFailureAction(ConsumerCryptoFailureAction.CONSUME).create();
        assertTrue(inclusiveReader.hasMessageAvailable());
        assertNotNull(inclusiveReader.readNext(1, TimeUnit.SECONDS));
        assertFalse(inclusiveReader.hasMessageAvailable());

        @Cleanup Producer<String> plainProducer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        plainProducer.send("after");
        assertTrue(resumedReader.hasMessageAvailable());
        Message<byte[]> after = resumedReader.readNext(2, TimeUnit.SECONDS);
        assertNotNull(after);
        assertEquals(new String(after.getData(), StandardCharsets.UTF_8), "after");
        assertFalse(resumedReader.hasMessageAvailable());
    }

    @DataProvider
    public static Object[][] seekBeforeHasMessageAvailable() {
        return new Object[][] { { true }, { false } };
    }

    @Test(timeOut = 20000, dataProvider = "seekBeforeHasMessageAvailable")
    public void testReadMessageWithBatchingWithMessageInclusive(boolean seekBeforeHasMessageAvailable)
            throws Exception {
        String topic = "persistent://my-property/my-ns/my-reader-topic-with-batching-inclusive";
        Set<String> keys = publishMessages(topic, 10, true);

        Reader<byte[]> reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.latest)
                                            .startMessageIdInclusive().readerName(subscription).create();

        if (seekBeforeHasMessageAvailable) {
            reader.seek(0L); // it should seek to the earliest
        }

        assertTrue(reader.hasMessageAvailable());
        final Message<byte[]> msg = reader.readNext();
        assertTrue(keys.remove(msg.getKey()));
        // start from latest with start message inclusive should only read the last message in batch
        assertEquals(keys.size(), 9);

        final MessageIdAdv msgId = (MessageIdAdv) msg.getMessageId();
        if (seekBeforeHasMessageAvailable) {
            assertEquals(msgId.getBatchIndex(), 0);
            assertFalse(keys.contains("key0"));
            assertTrue(reader.hasMessageAvailable());
        } else {
            assertEquals(msgId.getBatchIndex(), 9);
            assertFalse(reader.hasMessageAvailable());
            assertFalse(keys.contains("key9"));
            assertFalse(reader.hasMessageAvailable());
        }
    }

    private void testReadMessages(String topic, boolean enableBatch) throws Exception {
        int numKeys = 10;

        Set<String> keys = publishMessages(topic, numKeys, enableBatch);
        Reader<byte[]> reader = pulsarClient.newReader()
                .topic(topic)
                .startMessageId(MessageId.earliest)
                .readerName(subscription)
                .create();

        while (reader.hasMessageAvailable()) {
            Message<byte[]> message = reader.readNext();
            Assert.assertTrue(keys.remove(message.getKey()));
        }
        Assert.assertTrue(keys.isEmpty());

        Reader<byte[]> readLatest = pulsarClient.newReader().topic(topic).startMessageId(MessageId.latest)
                                                .readerName(subscription + "latest").create();
        Assert.assertFalse(readLatest.hasMessageAvailable());
    }

    @Test
    public void testMultiTopicSeekByFunction() throws Exception {
        final String topicName = "persistent://my-property/my-ns/test" + UUID.randomUUID();
        int msgNum = 10;
        publishMessages(topicName, msgNum, false);
        Reader<byte[]> reader = pulsarClient
                .newReader().startMessageIdInclusive().startMessageId(MessageId.latest)
                .topic(topicName).subscriptionName("my-sub").create();
        long now = System.currentTimeMillis();
        reader.seek((topic) -> now);
        assertNull(reader.readNext(1, TimeUnit.SECONDS));
        // seek by time
        reader.seek((topic) -> {
            assertFalse(TopicName.get(topic).isPartitioned());
            return now - 999999;
        });
        int count = 0;
        while (true) {
            Message<byte[]> message = reader.readNext(1, TimeUnit.SECONDS);
            if (message == null) {
                break;
            }
            count++;
        }
        assertEquals(count, msgNum);
        // seek by msg id
        reader.seek((topic) -> {
            assertFalse(TopicName.get(topic).isPartitioned());
            return MessageId.earliest;
        });
        count = 0;
        while (true) {
            Message<byte[]> message = reader.readNext(1, TimeUnit.SECONDS);
            if (message == null) {
                break;
            }
            count++;
        }
        assertEquals(count, msgNum);
    }

    @Test
    public void testReadFromPartition() throws Exception {
        String topic = "persistent://my-property/my-ns/testReadFromPartition";
        String partition0 = topic + "-partition-0";
        admin.topics().createPartitionedTopic(topic, 4);
        int numKeys = 10;

        Set<String> keys = publishMessages(partition0, numKeys, false);
        Reader<byte[]> reader = pulsarClient.newReader()
                .topic(partition0)
                .startMessageId(MessageId.earliest)
                .create();

        while (reader.hasMessageAvailable()) {
            Message<byte[]> message = reader.readNext();
            Assert.assertTrue(keys.remove(message.getKey()));
        }
        Assert.assertTrue(keys.isEmpty());
    }

    /**
     * It verifies that reader can set initial position based on provided rollback time.
     * <pre>
     * 1. publish messages which are 5 hour old
     * 2. publish messages which are 1 hour old
     * 3. Create reader with rollback time 2 hours
     * 4. Reader should be able to read only messages which are only 2 hours old
     * </pre>
     * @throws Exception
     */
    @Test
    public void testReaderWithTimeLong() throws Exception {
        String ns = "my-property/my-ns";
        String topic = "persistent://" + ns + "/testReaderWithTimeLong";
        RetentionPolicies retention = new RetentionPolicies(-1, -1);
        admin.namespaces().setRetention(ns, retention);

        ProducerBuilder<byte[]> produceBuilder = pulsarClient.newProducer();
        produceBuilder.topic(topic);
        produceBuilder.enableBatching(false);
        Producer<byte[]> producer = produceBuilder.create();
        MessageId lastMsgId = null;
        int totalMsg = 10;
        // (1) Publish 10 messages with publish-time 5 HOUR back
        long oldMsgPublishTime = System.currentTimeMillis() - TimeUnit.HOURS.toMillis(5); // 5 hours old
        for (int i = 0; i < totalMsg; i++) {
            TypedMessageBuilderImpl<byte[]> msg = (TypedMessageBuilderImpl<byte[]>) producer.newMessage()
                    .value(("old" + i).getBytes());
            msg.getMetadataBuilder()
                .setPublishTime(oldMsgPublishTime)
                .setSequenceId(i)
                .setProducerName(producer.getProducerName())
                .setReplicatedFrom("us-west1");
            lastMsgId = msg.send();
        }

        // (2) Publish 10 messages with publish-time 1 HOUR back
        long newMsgPublishTime = System.currentTimeMillis() - TimeUnit.HOURS.toMillis(1); // 1 hour old
        MessageId firstMsgId = null;
        for (int i = 0; i < totalMsg; i++) {
            TypedMessageBuilderImpl<byte[]> msg = (TypedMessageBuilderImpl<byte[]>) producer.newMessage()
                    .value(("new" + i).getBytes());
            msg.getMetadataBuilder()
                    .setPublishTime(newMsgPublishTime)
                    .setProducerName(producer.getProducerName())
                    .setReplicatedFrom("us-west1");
            MessageId msgId = msg.send();
            if (firstMsgId == null) {
                firstMsgId = msgId;
            }
        }

        // (3) Create reader and set position 1 hour back so, it should only read messages which are 2 hours old which
        // published on step 2
        Reader<byte[]> reader = pulsarClient.newReader().topic(topic)
                .startMessageFromRollbackDuration(2, TimeUnit.HOURS).create();

        List<MessageId> receivedMessageIds = new ArrayList<>();

        while (reader.hasMessageAvailable()) {
            Message<byte[]> msg = reader.readNext(1, TimeUnit.SECONDS);
            if (msg == null) {
                break;
            }
            System.out.println("msg.getMessageId()=" + msg.getMessageId() + ", data=" + (new String(msg.getData())));
            receivedMessageIds.add(msg.getMessageId());
        }

        assertEquals(receivedMessageIds.size(), totalMsg);
        assertEquals(receivedMessageIds.get(0), firstMsgId);

        restartBroker();

        assertFalse(reader.hasMessageAvailable());
    }

    /**
     * We need to ensure that delete subscription of read also need to delete the
     * non-durable cursor, because data deletion depends on the mark delete position of all cursors.
     */
    @Test
    public void testRemoveSubscriptionForReaderNeedRemoveCursor() throws IOException, PulsarAdminException {

        final String topic = "persistent://my-property/my-ns/testRemoveSubscriptionForReaderNeedRemoveCursor";

        @Cleanup
        Reader<byte[]> reader1 = pulsarClient.newReader()
                .topic(topic)
                .startMessageId(MessageId.earliest)
            .create();

        @Cleanup
        Reader<byte[]> reader2 = pulsarClient.newReader()
                .topic(topic)
                .startMessageId(MessageId.earliest)
            .create();

        Assert.assertEquals(admin.topics().getStats(topic).getSubscriptions().size(), 2);
        Assert.assertEquals(admin.topics().getInternalStats(topic, false).cursors.size(), 2);

        reader1.close();

        Assert.assertEquals(admin.topics().getStats(topic).getSubscriptions().size(), 1);
        Assert.assertEquals(admin.topics().getInternalStats(topic, false).cursors.size(), 1);

        reader2.close();

        Assert.assertEquals(admin.topics().getStats(topic).getSubscriptions().size(), 0);
        Assert.assertEquals(admin.topics().getInternalStats(topic, false).cursors.size(), 0);

    }

    @Test
    public void testReaderHasMessageAvailable() throws Exception {
        final String topic = "persistent://my-property/my-ns/testReaderHasMessageAvailable"
                + System.currentTimeMillis();
        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING)
                .topic(topic)
                .startMessageId(MessageId.latest)
                .startMessageIdInclusive()
                .create();
        assertFalse(reader.hasMessageAvailable());
    }

    @Test
    public void testKeyHashRangeReader() throws IOException {
         final List<String> keys = Arrays.asList("0", "1", "2", "3", "4", "5", "6", "7", "8", "9");
        final String topic = "persistent://my-property/my-ns/testKeyHashRangeReader";

        try {
            pulsarClient.newReader()
                    .topic(topic)
                    .startMessageId(MessageId.earliest)
                    .keyHashRange(Range.of(0, 10000), Range.of(8000, 12000))
                    .create();
            fail("should failed with unexpected key hash range");
        } catch (IllegalArgumentException e) {
            log.error().exception(e).log("Create key hash range failed");
        }

        try {
            pulsarClient.newReader()
                    .topic(topic)
                    .startMessageId(MessageId.earliest)
                    .keyHashRange(Range.of(30000, 20000))
                    .create();
            fail("should failed with unexpected key hash range");
        } catch (IllegalArgumentException e) {
            log.error().exception(e).log("Create key hash range failed");
        }

        try {
            pulsarClient.newReader()
                    .topic(topic)
                    .startMessageId(MessageId.earliest)
                    .keyHashRange(Range.of(80000, 90000))
                    .create();
            fail("should failed with unexpected key hash range");
        } catch (IllegalArgumentException e) {
            log.error().exception(e).log("Create key hash range failed");
        }

        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING)
                .topic(topic)
                .startMessageId(MessageId.earliest)
                .keyHashRange(Range.of(0, StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE / 2))
                .create();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create();

        int expectedMessages = 0;
        for (String key : keys) {
            int slot = Murmur3_32Hash.getInstance().makeHash(key.getBytes())
                    % StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE;
            if (slot <= StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE / 2) {
                expectedMessages++;
            }
            producer.newMessage()
                    .key(key)
                    .value(key)
                    .send();
            log.info().attr("slot", slot).log("Publish message to slot");
        }

        List<String> receivedMessages = new ArrayList<>();

        Message<String> msg;
        do {
            msg = reader.readNext(1, TimeUnit.SECONDS);
            if (msg != null) {
                receivedMessages.add(msg.getValue());
            }
        } while (msg != null);

        assertTrue(expectedMessages > 0);
        assertEquals(receivedMessages.size(), expectedMessages);
        for (String receivedMessage : receivedMessages) {
            log.info().attr("message", receivedMessage).log("Receive message");
            assertTrue(Integer.parseInt(receivedMessage) <= StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE / 2);
        }

    }

    @DataProvider
    public static Object[][] terminateBeforeReading() {
        return new Object[][] {{true}, {false}};
    }

    @Test(timeOut = 60000, dataProvider = "terminateBeforeReading")
    public void testEndOfTopicWhenLastMessageIsOutsideOfKeyHashRange(boolean terminateBeforeReading) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/key-hash-range-end-of-topic");
        Range range = Range.of(0, StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE / 2);
        publishMessagesInsideAndOutsideOfRange(topic, range);
        if (terminateBeforeReading) {
            admin.topics().terminateTopic(topic);
        }

        @Cleanup
        Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topic).subscriptionName(subscription)
                .startMessageId(MessageId.earliest).keyHashRange(range).create();
        Awaitility.await().untilAsserted(() ->
                assertEquals(((ReaderImpl<String>) reader).getConsumer().numMessagesInQueue(), 1));
        assertFalse(reader.hasReachedEndOfTopic(), "The message inside of the range is not read yet");
        assertEquals(reader.readNext(10, TimeUnit.SECONDS).getValue(), "inside");
        Awaitility.await().untilAsserted(() -> assertEquals(
                admin.topics().getStats(topic).getSubscriptions().get(subscription).getMsgBacklog(), 0));
        if (!terminateBeforeReading) {
            assertFalse(reader.hasReachedEndOfTopic(), "The topic is not terminated yet");
            admin.topics().terminateTopic(topic);
        }
        Awaitility.await().untilAsserted(() -> assertTrue(reader.hasReachedEndOfTopic()));
    }

    @Test(timeOut = 60000)
    public void testDurableSubscriptionKeepsMessagesOutsideOfKeyHashRange() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://my-property/my-ns/key-hash-range-durable");
        Range range = Range.of(0, StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE / 2);
        publishMessagesInsideAndOutsideOfRange(topic, range);

        ReaderConfigurationData<String> conf = new ReaderConfigurationData<>();
        conf.setTopicName(topic);
        conf.setSubscriptionName(subscription);
        conf.setSubscriptionMode(SubscriptionMode.Durable);
        conf.setSubscriptionInitialPosition(SubscriptionInitialPosition.Earliest);
        conf.setStartMessageId(MessageId.earliest);
        conf.setKeyHashRanges(List.of(range));
        try (Reader<String> reader = ((PulsarClientImpl) pulsarClient).createReaderAsync(conf, Schema.STRING).get()) {
            assertEquals(reader.readNext(10, TimeUnit.SECONDS).getValue(), "inside");
        }

        // The next consumer of the subscription has no range, so it must get the message that the reader didn't get.
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName(subscription).subscribe();
        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertNotNull(message);
        assertEquals(message.getValue(), "outside");
    }

    private void publishMessagesInsideAndOutsideOfRange(String topic, Range range) throws Exception {
        String insideKey = null;
        String outsideKey = null;
        for (int i = 0; insideKey == null || outsideKey == null; i++) {
            String key = "key-" + i;
            int slot = Murmur3_32Hash.getInstance().makeHash(key.getBytes())
                    % StickyKeyConsumerSelector.DEFAULT_RANGE_SIZE;
            if (slot <= range.getEnd()) {
                insideKey = key;
            } else {
                outsideKey = key;
            }
        }
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
        producer.newMessage().key(insideKey).value("inside").send();
        producer.newMessage().key(outsideKey).value("outside").send();
    }

    @Test
    public void testReaderSubName() throws Exception {
        doTestReaderSubName(true);
        doTestReaderSubName(false);
    }

    private void doTestReaderSubName(boolean setPrefix) throws Exception {
        final String topic = "persistent://my-property/my-ns/testReaderSubName" + System.currentTimeMillis();
        final String subName = "my-sub-name";

        ReaderBuilder<String> builder = pulsarClient.newReader(Schema.STRING)
                .subscriptionName(subName)
                .topic(topic)
                .startMessageId(MessageId.earliest);
        if (setPrefix) {
            builder = builder.subscriptionRolePrefix(subName + System.currentTimeMillis());
        }
        Reader<String> reader = builder.create();
        ReaderImpl<String> readerImpl = (ReaderImpl<String>) reader;
        assertEquals(readerImpl.getConsumer().getSubscription(), subName);
        reader.close();

        final String topic2 = "persistent://my-property/my-ns/testReaderSubName2" + System.currentTimeMillis();
        admin.topics().createPartitionedTopic(topic2, 3);
        builder = pulsarClient.newReader(Schema.STRING)
                .subscriptionName(subName)
                .topic(topic2)
                .startMessageId(MessageId.earliest);
        if (setPrefix) {
            builder = builder.subscriptionRolePrefix(subName + System.currentTimeMillis());
        }
        reader = builder.create();
        MultiTopicsReaderImpl<String> multiTopicsReader = (MultiTopicsReaderImpl<String>) reader;
        multiTopicsReader.getMultiTopicsConsumer().getConsumers()
                .forEach(consumerImpl -> assertEquals(consumerImpl.getSubscription(), subName));
        multiTopicsReader.close();
    }

    @Test
    public void testSameSubName() throws Exception {
        final String topic = "persistent://my-property/my-ns/testSameSubName";
        final String subName = "my-sub-name";

        Reader<String> reader = pulsarClient.newReader(Schema.STRING)
                .subscriptionName(subName)
                .topic(topic)
                .startMessageId(MessageId.earliest).create();
        //We can not create a new reader with the same subscription name
        try (Reader<String> ignored = pulsarClient.newReader(Schema.STRING)
                .subscriptionName(subName)
                .topic(topic)
                .startMessageId(MessageId.earliest).create()) {
            fail("should fail");
        } catch (PulsarClientException e) {
            assertTrue(e instanceof PulsarClientException.ConsumerBusyException);
            assertTrue(e.getMessage().contains("Exclusive consumer is already connected"));
        }
        //It is possible to create a new reader with the same subscription name after closing the first reader
        reader.close();
        pulsarClient.newReader(Schema.STRING)
                .subscriptionName(subName)
                .topic(topic)
                .startMessageId(MessageId.earliest).create().close();

    }

    @Test(timeOut = 30000)
    public void testAvoidUsingIoThreadToGetValueOfMessage() throws Exception {
        final String topic = "persistent://my-property/my-ns/testAvoidUsingIoThreadToGetValueOfMessage";

        @Cleanup
        Producer<Schemas.PersonOne> producer = pulsarClient.newProducer(Schema.AVRO(Schemas.PersonOne.class))
                .topic(topic)
                .create();

        producer.send(new Schemas.PersonOne(1));

        @Cleanup
        Reader<Schemas.PersonOne> reader = pulsarClient.newReader(Schema.AVRO(Schemas.PersonOne.class))
                .topic(topic)
                .startMessageId(MessageId.earliest)
                .create();

        CountDownLatch latch = new CountDownLatch(1);
        List<Schemas.PersonOne> received = new ArrayList<>(1);
        // Make sure the message is added to the incoming queue
        Awaitility.await().untilAsserted(() ->
                assertTrue(((ReaderImpl<?>) reader).getConsumer().incomingMessages.size() > 0));
        reader.hasMessageAvailableAsync().whenComplete((has, e) -> {
            if (e == null && has) {
                CompletableFuture<Message<Schemas.PersonOne>> future = reader.readNextAsync();
                // Make sure the future completed
                Awaitility.await().pollInterval(1, TimeUnit.MILLISECONDS).untilAsserted(future::isDone);
                future.whenComplete((msg, ex) -> {
                    if (ex == null) {
                        received.add(msg.getValue());
                    }
                    latch.countDown();
                });
            } else {
                latch.countDown();
            }
        });
        latch.await();
        Assert.assertEquals(received.size(), 1);
    }

    @Test(timeOut = 1000 * 10)
    public void removeNonPersistentTopicReaderTest() throws Exception {
        final String topic = "non-persistent://my-property/my-ns/non-topic";

        Reader<byte[]> reader = pulsarClient.newReader()
                .topic(topic)
                .startMessageId(MessageId.earliest)
                .create();
        Reader<byte[]> reader2 = pulsarClient.newReader()
                .topic(topic)
                .startMessageId(MessageId.earliest)
                .create();

        Awaitility.await()
                .until(() -> {
                    TopicStats topicStats = admin.topics().getStats(topic);
                    System.out.println("subscriptions size: " + topicStats.getSubscriptions().size());
                    return topicStats.getSubscriptions().size() == 2;
                });

        reader.close();
        reader2.close();

        Awaitility.await().until(() -> {
            TopicStats topicStats = admin.topics().getStats(topic);
            System.out.println("subscriptions size: " + topicStats.getSubscriptions().size());
            return topicStats.getSubscriptions().size() == 0;
        });

        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName("sub")
                .subscribe();
        consumer.close();

        Awaitility.await()
                .until(() -> {
            TopicStats topicStats = admin.topics().getStats(topic);
            System.out.println("subscriptions size: " + topicStats.getSubscriptions().size());
            return topicStats.getSubscriptions().size() == 0;
        });
    }

    @Test
    public void testReaderCursorStatsCorrect() throws Exception {
        final String readerNotAckTopic = "persistent://my-property/my-ns/testReaderCursorStatsCorrect";
        @Cleanup
        Reader<byte[]> reader = pulsarClient.newReader()
                .topic(readerNotAckTopic)
                .startMessageId(MessageId.earliest)
                .create();
        PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(readerNotAckTopic);
        Assert.assertEquals(internalStats.cursors.size(), 1);
        String key = new ArrayList<>(internalStats.cursors.keySet()).get(0);
        ManagedLedgerInternalStats.CursorStats cursor = internalStats.cursors.get(key);
        Assert.assertEquals(cursor.state, "Open");
        reader.close();
        internalStats = admin.topics().getInternalStats(readerNotAckTopic);
        Assert.assertEquals(internalStats.cursors.size(), 0);
    }

    @Test
    public void testReaderListenerAcknowledgement()
            throws IOException, InterruptedException, PulsarAdminException {
        // non-partitioned topic
        final String topic = "persistent://my-property/my-ns/" + UUID.randomUUID();
        admin.topics().createNonPartitionedTopic(topic);
        final Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .create();
        producer.send("0".getBytes(StandardCharsets.UTF_8));
        // non-pool
        final CountDownLatch readerNonPoolLatch = new CountDownLatch(1);
        final Reader<byte[]> readerNonPool = pulsarClient.newReader()
                .topic(topic)
                .subscriptionName("reader-non-pool")
                .startMessageId(MessageId.earliest)
                .readerListener((innerReader, message) -> {
                    // no operation
                    readerNonPoolLatch.countDown();
                }).create();
        readerNonPoolLatch.await();
        Awaitility.await().untilAsserted(() -> {
            final PersistentTopicInternalStats internal = admin.topics().getInternalStats(topic);
            final String lastConfirmedEntry = internal.lastConfirmedEntry;
            Assert.assertTrue(internal.cursors.containsKey("reader-non-pool"));
            Assert.assertEquals(internal.cursors.get("reader-non-pool").markDeletePosition, lastConfirmedEntry);
        });
        // pooled
        final CountDownLatch readerPooledLatch = new CountDownLatch(1);
        final Reader<byte[]> readerPooled = pulsarClient.newReader()
                .topic(topic)
                .subscriptionName("reader-pooled")
                .startMessageId(MessageId.earliest)
                .poolMessages(true)
                .readerListener((innerReader, message) -> {
                    try {
                        // no operation
                        readerPooledLatch.countDown();
                    } finally {
                        message.release();
                    }
                }).create();
        readerPooledLatch.await();
        Awaitility.await().untilAsserted(() -> {
            final PersistentTopicInternalStats internal = admin.topics().getInternalStats(topic);
            final String lastConfirmedEntry = internal.lastConfirmedEntry;
            Assert.assertTrue(internal.cursors.containsKey("reader-pooled"));
            Assert.assertEquals(internal.cursors.get("reader-pooled").markDeletePosition, lastConfirmedEntry);
        });
        producer.close();
        readerNonPool.close();
        readerPooled.close();
        admin.topics().delete(topic);
        // ---- partitioned topic
        final String partitionedTopic = "persistent://my-property/my-ns/" + UUID.randomUUID();
        admin.topics().createPartitionedTopic(partitionedTopic, 2);
        final Producer<byte[]> producer2 = pulsarClient.newProducer()
                .topic(partitionedTopic)
                .create();
        producer2.send("0".getBytes(StandardCharsets.UTF_8));
        // non-pool
        final CountDownLatch readerNonPoolLatch2 = new CountDownLatch(1);
        final Reader<byte[]> readerNonPool2 = pulsarClient.newReader()
                .topic(partitionedTopic)
                .subscriptionName("reader-non-pool")
                .startMessageId(MessageId.earliest)
                .readerListener((innerReader, message) -> {
                    // no operation
                    readerNonPoolLatch2.countDown();
                }).create();
        readerNonPoolLatch2.await();
        Awaitility.await().untilAsserted(() -> {
            PartitionedTopicInternalStats partitionedInternal =
                    admin.topics().getPartitionedInternalStats(partitionedTopic);
            for (PersistentTopicInternalStats internal : partitionedInternal.partitions.values()) {
                final String lastConfirmedEntry = internal.lastConfirmedEntry;
                Assert.assertTrue(internal.cursors.containsKey("reader-non-pool"));
                Assert.assertEquals(internal.cursors.get("reader-non-pool").markDeletePosition, lastConfirmedEntry);
            }
        });
        // pooled
        final CountDownLatch readerPooledLatch2 = new CountDownLatch(1);
        final Reader<byte[]> readerPooled2 = pulsarClient.newReader()
                .topic(partitionedTopic)
                .subscriptionName("reader-pooled")
                .startMessageId(MessageId.earliest)
                .poolMessages(true)
                .readerListener((innerReader, message) -> {
                    try {
                        // no operation
                        readerPooledLatch2.countDown();
                    } finally {
                        message.release();
                    }
                }).create();
        readerPooledLatch2.await();
        Awaitility.await().untilAsserted(() -> {
            PartitionedTopicInternalStats partitionedInternal =
                    admin.topics().getPartitionedInternalStats(partitionedTopic);
            for (PersistentTopicInternalStats internal : partitionedInternal.partitions.values()) {
                final String lastConfirmedEntry = internal.lastConfirmedEntry;
                Assert.assertTrue(internal.cursors.containsKey("reader-pooled"));
                Assert.assertEquals(internal.cursors.get("reader-pooled").markDeletePosition, lastConfirmedEntry);
            }
        });
        producer2.close();
        readerNonPool2.close();
        readerPooled2.close();
        admin.topics().deletePartitionedTopic(partitionedTopic);
    }

    @Test
    public void testReaderReconnectedFromNextEntry() throws Exception {
        final String topic = "persistent://my-property/my-ns/testReaderReconnectedFromNextEntry";
        Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topic).receiverQueueSize(1)
                .startMessageId(MessageId.earliest).create();
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();

        // Send 3 and consume 1.
        producer.send("1");
        producer.send("2");
        producer.send("3");
        Message<String> msg1 = reader.readNext(2, TimeUnit.SECONDS);
        assertEquals(msg1.getValue(), "1");

        // Trigger reader reconnect.
        admin.topics().unload(topic);

        // For non-durable we are going to restart from the next entry.
        Message<String> msg2 = reader.readNext(2, TimeUnit.SECONDS);
        assertEquals(msg2.getValue(), "2");
        Message<String> msg3 = reader.readNext(2, TimeUnit.SECONDS);
        assertEquals(msg3.getValue(), "3");

        // cleanup.
        reader.close();
        producer.close();
        admin.topics().delete(topic, false);
    }

    @DataProvider
    public static Object[][] initializeLastMessageIdInBroker() {
        return new Object[][] { { true }, { false } };
    }

    @Test(dataProvider = "initializeLastMessageIdInBroker")
    public void testHasMessageAvailableAfterSeek(boolean initializeLastMessageIdInBroker) throws Exception {
        final String topic = "persistent://my-property/my-ns/test-has-message-available-after-seek";
        @Cleanup Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topic).receiverQueueSize(1)
                .startMessageId(MessageId.earliest).create();

        @Cleanup Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        producer.send("msg");

        if (initializeLastMessageIdInBroker) {
            assertTrue(reader.hasMessageAvailable());
        } // else: lastMessageIdInBroker is earliest

        reader.seek(MessageId.latest);
        // lastMessageIdInBroker is the last message ID, while startMessageId is still earliest
        assertFalse(reader.hasMessageAvailable());

        producer.send("msg");
        assertTrue(reader.hasMessageAvailable());
    }

    @Test(dataProvider = "initializeLastMessageIdInBroker")
    public void testHasMessageAvailableAfterSeekTimestamp(boolean initializeLastMessageIdInBroker) throws Exception {
        final String topic = "persistent://my-property/my-ns/test-has-message-available-after-seek-timestamp";

        @Cleanup Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        final long timestampBeforeSend = System.currentTimeMillis();
        final MessageId sentMsgId = producer.send("msg");

        final List<MessageId> messageIds = new ArrayList<>();
        messageIds.add(MessageId.earliest);
        messageIds.add(sentMsgId);
        messageIds.add(MessageId.latest);

        for (MessageId messageId : messageIds) {
            @Cleanup Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topic).receiverQueueSize(1)
                    .startMessageId(messageId).create();
            if (initializeLastMessageIdInBroker) {
                if (messageId == MessageId.earliest) {
                    assertTrue(reader.hasMessageAvailable());
                } else {
                    assertFalse(reader.hasMessageAvailable());
                }
            } // else: lastMessageIdInBroker is earliest
            reader.seek(System.currentTimeMillis());
            assertFalse(reader.hasMessageAvailable());
        }

        for (MessageId messageId : messageIds) {
            @Cleanup Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topic).receiverQueueSize(1)
                    .startMessageId(messageId).create();
            if (initializeLastMessageIdInBroker) {
                if (messageId == MessageId.earliest) {
                    assertTrue(reader.hasMessageAvailable());
                } else {
                    assertFalse(reader.hasMessageAvailable());
                }
            } // else: lastMessageIdInBroker is earliest
            reader.seek(timestampBeforeSend);
            assertTrue(reader.hasMessageAvailable());
        }
    }

    @Test
    public void testHasMessageAvailableAfterSeekTimestampWithMessageIdInclusive() throws Exception {
        final String topic = "persistent://my-property/my-ns/"
                + "testHasMessageAvailableAfterSeekTimestampWithMessageInclusive";

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).create();
        final long timestampBeforeSend = System.currentTimeMillis();
        final MessageId sentMsgId = producer.send("msg");

        final List<MessageId> messageIds = new ArrayList<>();
        messageIds.add(MessageId.earliest);
        messageIds.add(sentMsgId);
        messageIds.add(MessageId.latest);

        for (MessageId messageId : messageIds) {
            @Cleanup
            Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topic).receiverQueueSize(1)
                    .startMessageIdInclusive()
                    .startMessageId(messageId).create();
            assertTrue(reader.hasMessageAvailable());

            reader.seek(System.currentTimeMillis());
            assertFalse(reader.hasMessageAvailable());
            // A reader gets the messages of a topic in order: if the seek let it read anything before the marker
            // published now, that would come first.
            producer.send("marker");
            Message<String> message = reader.readNext(10, TimeUnit.SECONDS);
            assertNotNull(message);
            assertEquals(message.getValue(), "marker");
        }

        for (MessageId messageId : messageIds) {
            @Cleanup
            Reader<String> reader = pulsarClient.newReader(Schema.STRING).topic(topic).receiverQueueSize(1)
                    .startMessageIdInclusive()
                    .startMessageId(messageId).create();
            assertTrue(reader.hasMessageAvailable());

            reader.seek(timestampBeforeSend);
            assertTrue(reader.hasMessageAvailable());
        }
    }

    @Test
    public void testReaderBuilderStateOnRetryFailure() throws Exception {
        String ns = "my-property/my-ns";
        String topic = "persistent://" + ns + "/testRetryReader";
        RetentionPolicies retention = new RetentionPolicies(-1, -1);
        admin.namespaces().setRetention(ns, retention);
        String badUrl = "pulsar://bad-host:8080";

        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(badUrl).build();

        ReaderBuilder<byte[]> readerBuilder = client.newReader().topic(topic).startMessageFromRollbackDuration(100,
                TimeUnit.SECONDS);
        for (int i = 0; i < 3; i++) {
            try {
                readerBuilder.createAsync().get(100, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                log.info("It should time out due to invalid url");
            } catch (IllegalArgumentException e) {
                fail("It should not fail with corrupt reader state");
            }
        }
    }

    @Test(timeOut = 10000)
    public void testReaderDecryptFailListenerException() {
        final String topic = BrokerTestUtil.newUniqueName(
                "persistent://my-property/my-ns/testReaderDecryptFailListenerException-"
        );
        // should throw exception if readerDecryptFailListener is set without setting a readerListener
        assertThatThrownBy(
                () -> pulsarClient.newReader().topic(topic)
                        .readerDecryptFailListener(((reader, msg) -> {
                        }))
                        .startMessageId(MessageId.earliest)
                        .create()
        )
                .isInstanceOf(PulsarClientException.class)
                .hasMessageContaining("readerDecryptFailListener must be set with readerListener");

        // should throw exception if readerDecryptFailListener was set with cryptoFailureAction
        assertThatThrownBy(
                () -> pulsarClient.newReader().topic(topic)
                        .readerDecryptFailListener(((reader, msg) -> {
                        }))
                        .readerListener((reader, msg) -> {
                        })
                        .startMessageId(MessageId.latest)
                        .cryptoFailureAction(ConsumerCryptoFailureAction.FAIL)
                        .create()
        )
                .isInstanceOf(PulsarClientException.class)
                .hasMessageContaining("readerDecryptFailListener cannot set with cryptoFailureAction");
    }

    @Test(timeOut = 20000)
    public void testReaderDecryptFailListenerBehaviorWithReaderImpl() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName(
                "persistent://my-property/my-ns/testDecryptFailListenerBehaviorWithConsumerImpl"
        );
        admin.topics().createNonPartitionedTopic(topic);
        ReaderImpl<byte[]> reader1 = (ReaderImpl<byte[]>) pulsarClient.newReader().topic(topic)
                .readerDecryptFailListener(((r, msg) -> {
                }))
                .readerListener((r, msg) -> {
                })
                .startMessageId(MessageId.earliest)
                .create();

        ReaderImpl<byte[]> reader2 = (ReaderImpl<byte[]>) pulsarClient.newReader().topic(topic)
                .readerListener((reader, msg) -> {
                })
                .startMessageId(MessageId.earliest)
                .create();

        // cryptoFailureAction should be null when readerDecryptFailListener is set
        assertNull(reader1.getConsumer().conf.getCryptoFailureAction());
        // cryptoFailureAction should be FAIL by default when readerDecryptFailListener is not set
        assertEquals(reader2.getConsumer().conf.getCryptoFailureAction(), ConsumerCryptoFailureAction.FAIL);

        reader1.close();
        reader2.close();
    }

    @Test(timeOut = 20000)
    public void testReaderDecryptFailListenerBehaviorWithMultiReaderImpl() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName(
                "persistent://my-property/my-ns/testDecryptFailListenerBehaviorWithConsumerImpl"
        );
        admin.topics().createPartitionedTopic(topic, 3);
        MultiTopicsReaderImpl<byte[]> reader1 = (MultiTopicsReaderImpl<byte[]>) pulsarClient.newReader().topic(topic)
                .readerDecryptFailListener(((r, msg) -> {
                }))
                .readerListener((r, msg) -> {
                })
                .startMessageId(MessageId.earliest)
                .create();

        MultiTopicsReaderImpl<byte[]> reader2 = (MultiTopicsReaderImpl<byte[]>) pulsarClient.newReader().topic(topic)
                .readerListener((reader, msg) -> {
                })
                .startMessageId(MessageId.earliest)
                .create();

        // cryptoFailureAction should be null when readerDecryptFailListener is set
        assertNull(reader1.getMultiTopicsConsumer().conf.getCryptoFailureAction());
        // cryptoFailureAction should be FAIL by default when readerDecryptFailListener is not set
        assertEquals(reader2.getMultiTopicsConsumer().conf.getCryptoFailureAction(), ConsumerCryptoFailureAction.FAIL);

        reader1.close();
        reader2.close();
    }

    @Test(timeOut = 30000)
    public void testReaderDecryptFailListenerReceiveMessage() throws Exception {
        final String topic = BrokerTestUtil.newUniqueName(
                "persistent://my-property/my-ns/testReaderDecryptFailListenerReceiveMessage"
        );
        admin.topics().createNonPartitionedTopic(topic);
        int totalMessages = 10;
        CountDownLatch countDownLatch = new CountDownLatch(10);
        Reader<byte[]> reader = pulsarClient.newReader().topic(topic)
                .readerDecryptFailListener(((c, msg) -> {
                    // all messages should come into this listener due to no crypto key is set in this consumer
                    assertTrue(msg.getEncryptionCtx().isPresent());
                    assertTrue(msg.getEncryptionCtx().get().isEncrypted());
                    countDownLatch.countDown();
                }))
                .readerListener((c, msg) -> {
                })
                .startMessageId(MessageId.earliest)
                .create();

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

        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .addEncryptionKey("client-rsa.pem")
                .cryptoKeyReader(new EncKeyReader())
                .enableBatching(false)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();

        for (int i = 0; i < totalMessages; i++) {
            producer.send(("msg-" + i).getBytes());
        }
        countDownLatch.await();

        reader.close();
        producer.close();
    }

}
