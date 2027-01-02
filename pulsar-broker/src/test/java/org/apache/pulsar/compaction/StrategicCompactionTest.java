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

import static org.apache.pulsar.broker.loadbalance.extensions.channel.ServiceUnitStateTableViewImpl.MSG_COMPRESSION_TYPE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.testng.Assert.assertEquals;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.client.BookKeeper;
import org.apache.bookkeeper.client.LedgerHandle;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.CryptoKeyReader;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.TableView;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.PersistentTopicInternalStats;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.common.topics.TopicCompactionStrategy;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

@Test(groups = "broker-compaction")
public class StrategicCompactionTest extends MockedPulsarServiceBaseTest {

    protected ScheduledExecutorService compactionScheduler;
    protected BookKeeper bk;
    private TopicCompactionStrategy strategy;
    private StrategicTwoPhaseCompactor compactor;

    @BeforeClass
    @Override
    public void setup() throws Exception {
        super.internalSetup();

        admin.clusters().createCluster("test",
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        admin.tenants().createTenant("my-property",
                new TenantInfoImpl(Sets.newHashSet("appid1", "appid2"), Sets.newHashSet("test")));
        admin.namespaces().createNamespace("my-property/my-ns");

        compactionScheduler = Executors.newSingleThreadScheduledExecutor(
                new ThreadFactoryBuilder().setNameFormat("compaction-%d").setDaemon(true).build());
        bk = pulsar.getBookKeeperClientFactory().create(this.conf, null, null, Optional.empty(), null).get();
        compactor = new StrategicTwoPhaseCompactor(conf, pulsarClient, bk, compactionScheduler);
        strategy = new TopicCompactionStrategyTest.DummyTopicCompactionStrategy();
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

    @SuppressWarnings("unchecked")
    private long compact(String topic) throws ExecutionException, InterruptedException {
        return (long) compactor.compact(topic, strategy).get();
    }
    @SuppressWarnings({"deprecation", "unchecked"})

    @Test
    public void testNumericOrderCompaction() throws Exception {

        strategy = new NumericOrderCompactionStrategy();

        String topic = "persistent://my-property/my-ns/numeric-order-compaction";
        final int numMessages = 50;
        final int maxKeys = 5;

        Producer<Integer> producer = pulsarClient.newProducer(strategy.getSchema())
                .topic(topic)
                .enableBatching(false)
                .messageRoutingMode(MessageRoutingMode.SinglePartition)
                .create();

        Map<String, Integer> expected = new HashMap<>();
        List<Pair<String, Integer>> all = new ArrayList<>();
        Random r = new Random(0);

        pulsarClient.newConsumer().topic(topic).subscriptionName("sub1").readCompacted(true).subscribe().close();

        for (int j = 0; j < numMessages; j++) {
            int keyIndex = r.nextInt(maxKeys);
            String key = "key" + keyIndex;
            int seed = r.nextInt(j + 1);
            Integer cur = seed < j / 5 ? null : seed;
            producer.newMessage().key(key).value(cur).send();
            Integer prev = expected.get(key);
            if (!strategy.shouldKeepLeft(prev, cur)) {
                if (cur == null) {
                    expected.remove(key);
                } else {
                    expected.put(key, cur);
                }
            }
            all.add(Pair.of(key, cur));
        }

        compact(topic);

        PersistentTopicInternalStats internalStats = admin.topics().getInternalStats(topic, false);
        // Compacted topic ledger should have same number of entry equals to number of unique key.
        Assert.assertEquals(expected.size(), internalStats.compactedLedger.entries);
        Assert.assertTrue(internalStats.compactedLedger.ledgerId > -1);
        Assert.assertFalse(internalStats.compactedLedger.offloaded);

        Map<String, Integer> expectedCopy = new HashMap<>(expected);
        // consumer with readCompacted enabled only get compacted entries
        try (Consumer<Integer> consumer =
                     pulsarClient.newConsumer(strategy.getSchema()).topic(topic).subscriptionName("sub1")
                .readCompacted(true).subscribe()) {
            while (!expected.isEmpty()) {
                Message<Integer> m = consumer.receive(2, TimeUnit.SECONDS);
                Assert.assertEquals(m.getValue(), expected.remove(m.getKey()), m.getKey());
            }
            Assert.assertTrue(expected.isEmpty());
        }

        // can get full backlog if read compacted disabled
        try (Consumer<Integer> consumer =
                     pulsarClient.newConsumer(strategy.getSchema()).topic(topic).subscriptionName("sub1")
                .readCompacted(false).subscribe()) {
            while (true) {
                Message<Integer> m = consumer.receive(2, TimeUnit.SECONDS);
                Pair<String, Integer> expectedMessage = all.remove(0);
                Assert.assertEquals(m.getKey(), expectedMessage.getLeft());
                Assert.assertEquals(m.getValue(), expectedMessage.getRight());
                if (all.isEmpty()) {
                    break;
                }
            }
            Assert.assertTrue(all.isEmpty());
        }

        TableView<Integer> tableView = pulsar.getClient().newTableViewBuilder(strategy.getSchema())
                .topic(topic)
                .loadConf(Map.of(
                        "topicCompactionStrategyClassName", strategy.getClass().getCanonicalName()))
                .create();
        Assert.assertEquals(tableView.entrySet(), expectedCopy.entrySet());
    }

    @Test(timeOut = 20000)
    @SuppressWarnings("unchecked")
    public void testSameBatchCompactToSameBatch() throws Exception {
        final String topic =
                "persistent://my-property/my-ns/testSameBatchCompactToSameBatch" + UUID.randomUUID();

        // Use odd number to make sure the last message is flush by `reader.hasNext() == false`.
        final int messages = 11;

        // 1.create producer and publish message to the topic.
        ProducerBuilder<Integer> builder = pulsarClient.newProducer(Schema.INT32)
                .compressionType(MSG_COMPRESSION_TYPE).topic(topic);
        builder.batchingMaxMessages(2)
                .batchingMaxPublishDelay(10, TimeUnit.MILLISECONDS);

        Producer<Integer> producer = builder.create();

        List<CompletableFuture<MessageId>> futures = new ArrayList<>(messages);
        for (int i = 0; i < messages; i++) {
            futures.add(producer.newMessage().key(String.valueOf(i))
                    .value(i)
                    .sendAsync());
        }
        FutureUtil.waitForAll(futures).get();

        // 2.compact the topic.
        StrategicTwoPhaseCompactor compactor =
                new StrategicTwoPhaseCompactor(conf, pulsarClient, bk, compactionScheduler);
        compactor.compact(topic, strategy).get();

        // consumer with readCompacted enabled only get compacted entries
        try (Consumer<Integer> consumer = pulsarClient
                .newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName("sub1")
                .readCompacted(true)
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe()) {
            int received = 0;
            while (true) {
                Message<Integer> m = consumer.receive(2, TimeUnit.SECONDS);
                if (m == null) {
                    break;
                }
                MessageIdAdv messageId = (MessageIdAdv) m.getMessageId();
                if (received < messages - 1) {
                    assertEquals(messageId.getBatchSize(), 2);
                } else {
                    assertEquals(messageId.getBatchSize(), 0);
                }
                received++;
            }
            assertEquals(received, messages);
        }

    }

    private PersistentTopic getTopic(String topic) {
        return (PersistentTopic) pulsar.getBrokerService().getTopicReference(topic).orElseThrow();
    }

    private ManagedCursor getCompactionCursor(String topic) {
        return getTopic(topic).getSubscription(Compactor.COMPACTION_SUBSCRIPTION).getCursor();
    }

    private boolean ledgerExists(long ledgerId) {
        return pulsarTestContext.getMockBookKeeper().getLedgerMap().containsKey(ledgerId);
    }

    private void sendWithKey(String topic, String key, int value) throws PulsarClientException {
        try (Producer<Integer> producer = pulsarClient.newProducer(Schema.INT32).topic(topic)
                .enableBatching(false).create()) {
            producer.newMessage().key(key).value(value).send();
        }
    }

    private long compactAndAwaitAck(String topic) throws Exception {
        long ledgerId = compact(topic);
        Awaitility.await().untilAsserted(() -> assertThat(getCompactionCursor(topic).getProperties())
                .containsEntry(Compactor.COMPACTED_TOPIC_LEDGER_PROPERTY, ledgerId));
        return ledgerId;
    }

    /**
     * Compacts the topic while the cursor can store the mark-delete neither in its ledger nor in the metadata store.
     */
    @SuppressWarnings("unchecked")
    private long compactWithFailedMarkDelete(String topic) throws Exception {
        String cursorPath = TopicName.get(topic).getPersistenceNamingEncoding() + "/"
                + Compactor.COMPACTION_SUBSCRIPTION;
        AtomicLong compactedLedger = new AtomicLong();
        AtomicBoolean metadataWriteFailed = new AtomicBoolean();
        StrategicTwoPhaseCompactor failingCompactor =
                new StrategicTwoPhaseCompactor(conf, pulsarClient, bk, compactionScheduler) {
                    @Override
                    protected CompletableFuture<Void> closeLedger(LedgerHandle ledger) {
                        compactedLedger.set(ledger.getId());
                        // The next write to BookKeeper stores the mark-delete.
                        return super.closeLedger(ledger).thenRun(() -> {
                            mockZooKeeper.failConditional(KeeperException.Code.SESSIONEXPIRED,
                                    (op, path) -> op == MockZooKeeper.Op.SET && path.endsWith(cursorPath)
                                            && metadataWriteFailed.compareAndSet(false, true));
                            pulsarTestContext.getMockBookKeeper()
                                    .addEntryFailAfter(0, BKException.Code.NotEnoughBookiesException);
                        });
                    }
                };
        // Only the broker side matters here, not whether the compactor notices the failure.
        failingCompactor.compact(topic, strategy).exceptionally(e -> null).get();
        Awaitility.await().untilTrue(metadataWriteFailed);
        return compactedLedger.get();
    }

    @Test(timeOut = 60000)
    public void testReplacedLedgersAreDeletedAfterFailedMarkDeletes() throws Exception {
        String topic = "persistent://my-property/my-ns/replaced-ledgers-" + UUID.randomUUID();
        sendWithKey(topic, "key1", 1);
        long storedLedger = compactAndAwaitAck(topic);
        // A throttled mark-delete would complete without being persisted.
        getCompactionCursor(topic).setThrottleMarkDelete(0);

        sendWithKey(topic, "key2", 2);
        long firstUnstoredLedger = compactWithFailedMarkDelete(topic);
        sendWithKey(topic, "key3", 3);
        long secondUnstoredLedger = compactWithFailedMarkDelete(topic);
        assertThat(ledgerExists(storedLedger)).as("ledger that the stored cursor references exists").isTrue();

        sendWithKey(topic, "key4", 4);
        long newLedger = compactAndAwaitAck(topic);

        Awaitility.await().untilAsserted(() -> {
            assertThat(ledgerExists(storedLedger)).as("ledger replaced by the first failure exists").isFalse();
            assertThat(ledgerExists(firstUnstoredLedger)).as("ledger replaced by the second failure exists").isFalse();
            assertThat(ledgerExists(secondUnstoredLedger)).as("previous ledger exists").isFalse();
        });
        assertThat(ledgerExists(newLedger)).as("current ledger exists").isTrue();
    }

    @Test(timeOut = 60000)
    public void testCompactionCursorMarkDeleteIsNotThrottled() throws Exception {
        String topic = "persistent://my-property/my-ns/unthrottled-mark-delete-" + UUID.randomUUID();
        sendWithKey(topic, "key1", 1);
        long storedLedger = compactAndAwaitAck(topic);
        // The compaction cursor is exempt from throttling. Otherwise a new rate limiter with this rate would grant
        // the first mark-delete, which fails, and throttle the one after it.
        ManagedCursor cursor = getCompactionCursor(topic);
        cursor.setThrottleMarkDelete(0);
        cursor.setThrottleMarkDelete(0.0001);

        sendWithKey(topic, "key2", 2);
        long unstoredLedger = compactWithFailedMarkDelete(topic);
        assertThat(ledgerExists(storedLedger)).as("ledger that the stored cursor references exists").isTrue();
        Position storedPosition = cursor.getPersistentMarkDeletedPosition();

        sendWithKey(topic, "key3", 3);
        long newLedger = compactAndAwaitAck(topic);

        Awaitility.await().untilAsserted(() -> {
            assertThat(cursor.getPersistentMarkDeletedPosition()).isGreaterThan(storedPosition);
            assertThat(ledgerExists(storedLedger)).as("replaced ledger exists").isFalse();
            assertThat(ledgerExists(unstoredLedger)).as("previous ledger exists").isFalse();
        });
        assertThat(ledgerExists(newLedger)).as("current ledger exists").isTrue();
    }

    @Test(timeOut = 60000)
    public void testReplacedLedgerIsKeptUntilStoredPositionAdvances() throws Exception {
        String topic = "persistent://my-property/my-ns/unchanged-mark-delete-position-" + UUID.randomUUID();
        sendWithKey(topic, "key1", 1);
        long storedLedger = compactAndAwaitAck(topic);
        long unstoredLedger = compactWithFailedMarkDelete(topic);

        // Without new messages, the positions can't show whether this mark-delete was persisted.
        compactAndAwaitAck(topic);
        Awaitility.await().untilAsserted(() ->
                assertThat(ledgerExists(unstoredLedger)).as("previous ledger exists").isFalse());
        assertThat(ledgerExists(storedLedger)).as("replaced ledger exists").isTrue();

        sendWithKey(topic, "key2", 2);
        compactAndAwaitAck(topic);
        Awaitility.await().untilAsserted(() ->
                assertThat(ledgerExists(storedLedger)).as("replaced ledger exists").isFalse());
    }

    @Test(timeOut = 60000)
    public void testReplacedLedgersAreDeletedWithTheTopic() throws Exception {
        String topic = "persistent://my-property/my-ns/replaced-ledgers-topic-deletion-" + UUID.randomUUID();
        sendWithKey(topic, "key1", 1);
        long storedLedger = compactAndAwaitAck(topic);
        getCompactionCursor(topic).setThrottleMarkDelete(0);
        sendWithKey(topic, "key2", 2);
        long unstoredLedger = compactWithFailedMarkDelete(topic);

        admin.topics().delete(topic, true);

        Awaitility.await().untilAsserted(() -> {
            assertThat(ledgerExists(storedLedger)).as("replaced ledger exists").isFalse();
            assertThat(ledgerExists(unstoredLedger)).as("current ledger exists").isFalse();
        });
    }

    @Test(timeOut = 60000)
    public void testCompactionFailsAndKeepsLedgerWhenAcknowledgmentIsNotPersisted() throws Exception {
        String topic = "persistent://my-property/my-ns/ack-not-persisted-" + UUID.randomUUID();
        TopicCompactionStrategy<byte[]> strategy = new TopicCompactionStrategyTest.DummyTopicCompactionStrategy();
        admin.topics().createNonPartitionedTopic(topic);

        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
            producer.newMessage().key("key1").value(new byte[]{1}).send();
            assertThat(compactor.compact(topic, strategy)).succeedsWithin(15, TimeUnit.SECONDS);
            producer.newMessage().key("key2").value(new byte[]{2}).send();
        }

        StrategicTwoPhaseCompactor failingCompactor =
                new StrategicTwoPhaseCompactor(conf, pulsarClient, bk, compactionScheduler) {
                    @Override
                    protected CompletableFuture<Void> closeLedger(LedgerHandle ledger) {
                        // The acknowledgment comes next. Fail to store it in the cursor ledger and then in the
                        // metadata store, once each.
                        return super.closeLedger(ledger).thenRun(() -> {
                            mockZooKeeper.failConditional(KeeperException.Code.SESSIONEXPIRED,
                                    (op, path) -> op == MockZooKeeper.Op.SET
                                            && path.endsWith("/" + Compactor.COMPACTION_SUBSCRIPTION));
                            pulsarTestContext.getMockBookKeeper()
                                    .addEntryFailAfter(0, BKException.Code.NotEnoughBookiesException);
                        });
                    }
                };
        assertThat(failingCompactor.compact(topic, strategy))
                .as("compaction whose acknowledgment was not persisted")
                .failsWithin(15, TimeUnit.SECONDS);

        // The cursor still holds the reference to the new ledger and stores it when the topic is closed.
        admin.topics().unload(topic);
        Set<String> keys = new HashSet<>();
        try (Reader<byte[]> reader = pulsarClient.newReader().topic(topic).readCompacted(true)
                .startMessageId(MessageId.earliest).create()) {
            while (reader.hasMessageAvailable()) {
                keys.add(reader.readNext(5, TimeUnit.SECONDS).getKey());
            }
        }
        assertThat(keys).as("compacted data after the topic was reloaded").containsExactlyInAnyOrder("key1", "key2");
    }

    @Test(timeOut = 60000)
    public void testCompactionDeletesLedgerWhenReaderIsDisconnectedBeforeAcknowledgment() throws Exception {
        String topic = "persistent://my-property/my-ns/reader-disconnected-" + UUID.randomUUID();
        TopicCompactionStrategy<byte[]> strategy = new TopicCompactionStrategyTest.DummyTopicCompactionStrategy();
        admin.topics().createNonPartitionedTopic(topic);
        try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false).create()) {
            producer.newMessage().key("key1").value(new byte[]{1}).send();
        }

        AtomicReference<Reader<?>> compactionReader = new AtomicReference<>();
        AtomicReference<LedgerHandle> compactedLedger = new AtomicReference<>();
        StrategicTwoPhaseCompactor disconnectingCompactor =
                new StrategicTwoPhaseCompactor(conf, pulsarClient, bk, compactionScheduler) {
                    @Override
                    <T> CompletableFuture<Long> compactAndCloseReader(Reader<T> reader,
                                                                      TopicCompactionStrategy strategy,
                                                                      CryptoKeyReader cryptoKeyReader) {
                        compactionReader.set(reader);
                        return super.compactAndCloseReader(reader, strategy, cryptoKeyReader);
                    }

                    @Override
                    protected CompletableFuture<Void> closeLedger(LedgerHandle ledger) {
                        // The acknowledgment comes next. Close the reader so that it cannot reconnect before that.
                        compactedLedger.set(ledger);
                        return super.closeLedger(ledger).thenCompose(__ -> compactionReader.get().closeAsync());
                    }
                };
        assertThat(disconnectingCompactor.compact(topic, strategy))
                .as("compaction whose acknowledgment was not sent")
                .failsWithin(15, TimeUnit.SECONDS);

        assertThatThrownBy(() -> bk.openLedger(compactedLedger.get().getId(),
                Compactor.COMPACTED_TOPIC_LEDGER_DIGEST_TYPE, Compactor.COMPACTED_TOPIC_LEDGER_PASSWORD))
                .as("compacted ledger that the broker never saw")
                .isInstanceOf(BKException.BKNoSuchLedgerExistsException.class);
    }
}
