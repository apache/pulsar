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
package org.apache.pulsar.broker.transaction.pendingack;

import static org.apache.pulsar.broker.stats.BrokerOpenTelemetryTestUtil.assertMetricLongSumValue;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.Metric;
import static org.apache.pulsar.broker.stats.prometheus.PrometheusMetricsClient.parseMetrics;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.AssertJUnit.assertFalse;
import static org.testng.AssertJUnit.assertNotNull;
import static org.testng.AssertJUnit.assertTrue;
import static org.testng.AssertJUnit.fail;
import com.google.common.collect.Multimap;
import io.opentelemetry.api.common.Attributes;
import java.io.ByteArrayOutputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.api.BKException;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.pulsar.PrometheusMetricsTestUtil;
import org.apache.pulsar.broker.BrokerTestUtil;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.AbstractTopic;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.stats.OpenTelemetryTransactionPendingAckStoreStats;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.broker.transaction.pendingack.impl.MLPendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleImpl;
import org.apache.pulsar.broker.transaction.pendingack.impl.PendingAckHandleState;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicDomain;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.opentelemetry.OpenTelemetryAttributes;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.MockZooKeeper;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Test for consuming transaction messages.
 */
@CustomLog
@Test(groups = "broker")
public class PendingAckPersistentTest extends TransactionTestBase {

    private static final String PENDING_ACK_REPLAY_TOPIC = NAMESPACE1 + "/pending-ack-replay";

    private static final int NUM_PARTITIONS = 16;

    @BeforeMethod(alwaysRun = true)
    public void setup() throws Exception {
        setUpBase(1, NUM_PARTITIONS, PENDING_ACK_REPLAY_TOPIC, 0);
    }

    @AfterMethod(alwaysRun = true)
    protected void cleanup() {
        super.internalCleanup();
    }

    @DataProvider(name = "retryableErrors")
    public Object[][] retryableErrors() {
        return new Object[][] {
            {new ManagedLedgerException("mock retryable error")},
            {new MetadataStoreException("mock retryable error")},
            {new BKException(-1)},
        };
    }

    /**
     * Test consumer can be built successfully with retryable exception
     * and get correct error with no-retryable exception.
     * @throws Exception
     */
    @Test(timeOut = 60000, dataProvider = "retryableErrors")
    public void testBuildConsumerEncounterPendingAckInitFailure(Exception retryableError) throws Exception {
        // 1. Prepare and make sure the consumer can be built successfully.
        String topic = BrokerTestUtil.newUniqueName(NAMESPACE1 + "/tp");
        admin.topics().createNonPartitionedTopic(topic);
        Consumer<byte[]> consumer1 = pulsarClient.newConsumer()
                .subscriptionName("subName1")
                .topic(topic)
                .subscribe();
        // 2. Mock a transactionPendingAckStoreProvider to test building consumer
        // failing at transactionPendingAckStoreProvider::checkInitializedBefore.
        Field transactionPendingAckStoreProviderField = PulsarService.class
                .getDeclaredField("transactionPendingAckStoreProvider");
        transactionPendingAckStoreProviderField.setAccessible(true);
        TransactionPendingAckStoreProvider pendingAckStoreProvider =
                (TransactionPendingAckStoreProvider) transactionPendingAckStoreProviderField
                        .get(pulsarServiceList.get(0));
        TransactionPendingAckStoreProvider mockProvider = mock(pendingAckStoreProvider.getClass());
        // 3. Test retryable exception when checkInitializedBefore:
        // The consumer will be built successfully after one time retry.
        when(mockProvider.checkInitializedBefore(any()))
                // First, the method checkInitializedBefore will fail with a retryable exception.
                .thenReturn(FutureUtil.failedFuture(retryableError))
                // Then, the method will be executed successfully.
                .thenReturn(CompletableFuture.completedFuture(false));
        transactionPendingAckStoreProviderField.set(pulsarServiceList.get(0), mockProvider);
        Consumer<byte[]> consumer2 = pulsarClient.newConsumer()
                .subscriptionName("subName2")
                .topic(topic)
                .subscribe();

        // 4. Test retryable exception when newPendingAckStore:
        // The consumer will be built successfully after one time retry.
        when(mockProvider.checkInitializedBefore(any()))
                .thenReturn(CompletableFuture.completedFuture(true));

        when(mockProvider.newPendingAckStore(any()))
                // First, the method newPendingAckStore will fail with a retryable exception.
                .thenReturn(FutureUtil.failedFuture(new ManagedLedgerException("mock fail new store")))
                // Then, the method will be executed successfully. Delegate to the real provider
                // rather than thenCallRealMethod(): the configured provider is now the dispatching
                // provider, and a Mockito mock of it has null delegate fields, so calling its real
                // method would NPE. The original real provider behaves identically for this topic.
                .thenAnswer(invocation -> pendingAckStoreProvider.newPendingAckStore(invocation.getArgument(0)));
        transactionPendingAckStoreProviderField.set(pulsarServiceList.get(0), mockProvider);
        Consumer<byte[]> consumer3 = pulsarClient.newConsumer()
                .subscriptionName("subName3")
                .topic(topic)
                .subscribe();

        // 5. Test no-retryable exception:
        // The consumer building will be failed without retrying.
        when(mockProvider.checkInitializedBefore(any()))
                // The method checkInitializedBefore will fail with a no-retryable exception without retrying.
                .thenReturn(FutureUtil.failedFuture(new ManagedLedgerException
                        .NonRecoverableLedgerException("mock fail")))
                .thenReturn(CompletableFuture.completedFuture(false));
        // The broker fails every subscribe attempt the same way, and the client retries until its operation timeout
        PulsarClient pulsarClient = PulsarClient.builder()
                .serviceUrl(pulsarServiceList.get(0).getBrokerServiceUrl())
                .operationTimeout(1, TimeUnit.SECONDS)
                .build();
        try {
            @Cleanup
            Consumer<byte[]> consumer4 = pulsarClient.newConsumer()
                    .subscriptionName("subName4")
                    .topic(topic)
                    .subscribe();
            fail();
        } catch (Exception exception) {
            assertTrue(exception.getMessage().contains("Failed to init transaction pending ack."));
        }

        // cleanup.
        consumer1.close();
        consumer2.close();
        consumer3.close();
        pulsarClient.close();
        admin.topics().delete(topic, false);
    }

    @DataProvider
    public Object[][] pendingAckReadFailures() {
        return new Object[][]{
                {BKException.Code.BookieHandleNotAvailableException},
                {BKException.Code.NoSuchLedgerExistsException}
        };
    }

    @Test(dataProvider = "pendingAckReadFailures")
    public void testReloadSubscriptionWithUnreadablePendingAckLog(int readErrorCode) throws Exception {
        String topic = BrokerTestUtil.newUniqueName(NAMESPACE1 + "/pending-ack-force-recovery");
        String subscription = "sub";
        PulsarService broker = pulsarServiceList.get(0);
        var bookKeeper = pulsarTestContexts.get(0).getMockBookKeeper();
        Transaction txn = pulsarClient.newTransaction()
                .withTransactionTimeout(1, TimeUnit.MINUTES).build().get(10, TimeUnit.SECONDS);

        MessageId messageId;
        long pendingAckLedgerId;
        try (Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic)
                .subscriptionName(subscription).subscriptionType(SubscriptionType.Shared).subscribe();
             Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create()) {
            messageId = producer.send(new byte[]{1});
            Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).isNotNull();
            consumer.acknowledgeAsync(message.getMessageId(), txn).get(10, TimeUnit.SECONDS);
            PersistentTopic loadedTopic = (PersistentTopic) broker.getBrokerService().getTopicIfExists(topic)
                    .get(10, TimeUnit.SECONDS).orElseThrow();
            pendingAckLedgerId = loadedTopic.getSubscription(subscription).getPendingAckManageLedger()
                    .get(10, TimeUnit.SECONDS).getLastConfirmedEntry().getLedgerId();
        }

        admin.topics().unload(topic);
        CompletableFuture<Void> readFailed = new CompletableFuture<>();
        AtomicInteger failedReads = new AtomicInteger();
        bookKeeper.setReadHandleInterceptor((ledgerId, firstEntry, lastEntry, entries) -> {
            if (ledgerId == pendingAckLedgerId) {
                entries.close();
                failedReads.incrementAndGet();
                readFailed.complete(null);
                return CompletableFuture.failedFuture(new BKException(readErrorCode));
            }
            return CompletableFuture.completedFuture(entries);
        });
        broker.getConfiguration().setManagedLedgerForceRecovery(true);
        try {
            CompletableFuture<Consumer<byte[]>> resubscribe = pulsarClient.newConsumer().topic(topic)
                    .subscriptionName(subscription).subscriptionType(SubscriptionType.Shared).subscribeAsync();
            readFailed.get(10, TimeUnit.SECONDS);
            try (Consumer<byte[]> consumer = resubscribe.get(10, TimeUnit.SECONDS)) {
                Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
                assertThat(message).isNotNull();
                assertThat(message.getMessageId()).isEqualTo(messageId);
                assertThat(failedReads.get()).isEqualTo(
                        readErrorCode == BKException.Code.BookieHandleNotAvailableException ? 4 : 1);
            }
        } finally {
            broker.getConfiguration().setManagedLedgerForceRecovery(false);
            bookKeeper.setReadHandleInterceptor(null);
        }
    }

    @Test
    public void testForceRecoveryRetriesOneTimedOutRead() throws Exception {
        String topic = BrokerTestUtil.newUniqueName(NAMESPACE1 + "/pending-ack-timeout");
        String subscription = "sub";
        PulsarService broker = pulsarServiceList.get(0);
        var bookKeeper = pulsarTestContexts.get(0).getMockBookKeeper();
        Transaction original = newPendingAckTransaction();
        MessageId message;
        long ledgerId;
        try (var consumer = newPendingAckConsumer(topic, subscription, SubscriptionType.Shared);
             var producer = pulsarClient.newProducer().topic(topic).create()) {
            message = sendAndReceive(producer, consumer);
            consumer.acknowledgeAsync(message, original).get(10, TimeUnit.SECONDS);
            ledgerId = getPendingAckLedgerId(topic, subscription);
        }

        admin.topics().unload(topic);
        AtomicInteger reads = new AtomicInteger();
        bookKeeper.setReadHandleInterceptor((id, firstEntry, lastEntry, entries) -> {
            if (id == ledgerId && reads.getAndIncrement() == 0) {
                entries.close();
                return CompletableFuture.failedFuture(new BKException(BKException.Code.TimeoutException));
            }
            return CompletableFuture.completedFuture(entries);
        });
        broker.getConfiguration().setManagedLedgerForceRecovery(true);
        try (var consumer = newPendingAckConsumer(topic, subscription, SubscriptionType.Shared)) {
            assertThat(reads.get()).isPositive();
            Transaction other = newPendingAckTransaction();
            assertThatThrownBy(() -> consumer.acknowledgeAsync(message, other).get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(PulsarClientException.TransactionConflictException.class);
            assertThat(reads.get()).isGreaterThan(1);
        } finally {
            bookKeeper.setReadHandleInterceptor(null);
            broker.getConfiguration().setManagedLedgerForceRecovery(false);
        }
    }

    @DataProvider
    public Object[][] forceRecoveryAfterReload() {
        return new Object[][]{{false}, {true}};
    }

    @Test(dataProvider = "forceRecoveryAfterReload")
    public void testForceRecoveryKeepsReadablePrefixAndNewAcks(boolean forceRecoveryAfterReload) throws Exception {
        String topic = BrokerTestUtil.newUniqueName(NAMESPACE1 + "/pending-ack-reload");
        String subscription = "sub";
        PulsarService broker = pulsarServiceList.get(0);
        var bookKeeper = pulsarTestContexts.get(0).getMockBookKeeper();
        MessageId prefix;
        long prefixLedger;
        try (var consumer = newPendingAckConsumer(topic, subscription, SubscriptionType.Shared);
             var producer = pulsarClient.newProducer().topic(topic).create()) {
            prefix = sendAndReceive(producer, consumer);
            consumer.acknowledgeAsync(prefix, newPendingAckTransaction()).get(10, TimeUnit.SECONDS);
            prefixLedger = getPendingAckLedgerId(topic, subscription);
        }
        admin.topics().unload(topic);

        long unreadableLedger;
        try (var consumer = newPendingAckConsumer(topic, subscription, SubscriptionType.Shared);
             var producer = pulsarClient.newProducer().topic(topic).create()) {
            MessageId message = sendAndReceive(producer, consumer);
            consumer.acknowledgeAsync(message, newPendingAckTransaction()).get(10, TimeUnit.SECONDS);
            unreadableLedger = getPendingAckLedgerId(topic, subscription);
        }
        assertThat(unreadableLedger).isGreaterThan(prefixLedger);
        admin.topics().unload(topic);

        try (var consumer = newPendingAckConsumer(topic, subscription, SubscriptionType.Shared);
             var producer = pulsarClient.newProducer().topic(topic).create()) {
            MessageId message = sendAndReceive(producer, consumer);
            consumer.acknowledgeAsync(message, newPendingAckTransaction()).get(10, TimeUnit.SECONDS);
            assertThat(getPendingAckLedgerId(topic, subscription)).isGreaterThan(unreadableLedger);
        }
        admin.topics().unload(topic);
        // Delete an interior ledger so the next load encounters it during replay rather than during ledger recovery.
        bookKeeper.newDeleteLedgerOp().withLedgerId(unreadableLedger).execute().get(10, TimeUnit.SECONDS);

        broker.getConfiguration().setManagedLedgerForceRecovery(true);
        broker.getConfiguration().setAutoSkipNonRecoverableData(forceRecoveryAfterReload);
        try {
            MessageId newAck;
            try (var consumer = newPendingAckConsumer(topic, subscription, SubscriptionType.Shared);
                 var producer = pulsarClient.newProducer().topic(topic).create()) {
                Transaction afterRecovery = newPendingAckTransaction();
                assertThatThrownBy(() -> consumer.acknowledgeAsync(prefix, afterRecovery).get(10, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(PulsarClientException.TransactionConflictException.class);
                newAck = producer.send(new byte[]{2});
                consumer.acknowledgeAsync(newAck, afterRecovery).get(10, TimeUnit.SECONDS);
            }
            admin.topics().unload(topic);
            broker.getConfiguration().setManagedLedgerForceRecovery(forceRecoveryAfterReload);
            try (var consumer = newPendingAckConsumer(topic, subscription, SubscriptionType.Shared)) {
                Transaction other = newPendingAckTransaction();
                assertThatThrownBy(() -> consumer.acknowledgeAsync(prefix, other).get(10, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(PulsarClientException.TransactionConflictException.class);
                assertThatThrownBy(() -> consumer.acknowledgeAsync(newAck, other).get(10, TimeUnit.SECONDS))
                        .hasCauseInstanceOf(PulsarClientException.TransactionConflictException.class);
            }
        } finally {
            broker.getConfiguration().setManagedLedgerForceRecovery(false);
            broker.getConfiguration().setAutoSkipNonRecoverableData(false);
        }
    }

    @Test
    public void testForceRecoveryClearsCumulativeAckAcrossReloads() throws Exception {
        String topic = BrokerTestUtil.newUniqueName(NAMESPACE1 + "/pending-ack-cumulative-recovery");
        String subscription = "sub";
        PulsarService broker = pulsarServiceList.get(0);
        var bookKeeper = pulsarTestContexts.get(0).getMockBookKeeper();
        Transaction original = newPendingAckTransaction();
        MessageId message;
        long prefixLedger;
        try (var consumer = newPendingAckConsumer(topic, subscription, SubscriptionType.Exclusive);
             var producer = pulsarClient.newProducer().topic(topic).create()) {
            message = sendAndReceive(producer, consumer);
            consumer.acknowledgeCumulativeAsync(message, original).get(10, TimeUnit.SECONDS);
            prefixLedger = getPendingAckLedgerId(topic, subscription);
        }
        admin.topics().unload(topic);
        long abortLedger;
        try (var ignored = newPendingAckConsumer(topic, subscription, SubscriptionType.Exclusive)) {
            original.abort().get(10, TimeUnit.SECONDS);
            abortLedger = getPendingAckLedgerId(topic, subscription);
        }
        assertThat(abortLedger).isGreaterThan(prefixLedger);
        admin.topics().unload(topic);

        bookKeeper.setReadHandleInterceptor((id, firstEntry, lastEntry, entries) -> {
            if (id == abortLedger) {
                entries.close();
                return CompletableFuture.failedFuture(new BKException(BKException.Code.NoSuchLedgerExistsException));
            }
            return CompletableFuture.completedFuture(entries);
        });
        broker.getConfiguration().setManagedLedgerForceRecovery(true);
        try {
            Transaction afterRecovery = newPendingAckTransaction();
            try (var consumer = newPendingAckConsumer(topic, subscription, SubscriptionType.Exclusive)) {
                consumer.acknowledgeCumulativeAsync(message, afterRecovery).get(10, TimeUnit.SECONDS);
            }
            admin.topics().unload(topic);
            broker.getConfiguration().setManagedLedgerForceRecovery(false);
            try (var consumer = newPendingAckConsumer(topic, subscription, SubscriptionType.Exclusive);
                 var producer = pulsarClient.newProducer().topic(topic).create()) {
                MessageId next = producer.send(new byte[]{2});
                // Only the new transaction should hold the cumulative acknowledgment after the reload.
                consumer.acknowledgeCumulativeAsync(next, afterRecovery).get(10, TimeUnit.SECONDS);
            }
        } finally {
            bookKeeper.setReadHandleInterceptor(null);
            broker.getConfiguration().setManagedLedgerForceRecovery(false);
        }
    }

    private Consumer<byte[]> newPendingAckConsumer(String topic, String subscription, SubscriptionType type)
            throws Exception {
        return pulsarClient.newConsumer().topic(topic).subscriptionName(subscription).subscriptionType(type)
                .subscribeAsync().get(10, TimeUnit.SECONDS);
    }

    private Transaction newPendingAckTransaction() throws Exception {
        return pulsarClient.newTransaction().withTransactionTimeout(1, TimeUnit.MINUTES)
                .build().get(10, TimeUnit.SECONDS);
    }

    private MessageId sendAndReceive(Producer<byte[]> producer, Consumer<byte[]> consumer) throws Exception {
        MessageId messageId = producer.send(new byte[]{1});
        Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).isNotNull();
        assertThat(message.getMessageId()).isEqualTo(messageId);
        return messageId;
    }

    private long getPendingAckLedgerId(String topic, String subscription) throws Exception {
        PersistentTopic loadedTopic = (PersistentTopic) pulsarServiceList.get(0).getBrokerService()
                .getTopicIfExists(topic).get(10, TimeUnit.SECONDS).orElseThrow();
        return loadedTopic.getSubscription(subscription).getPendingAckManageLedger()
                .get(10, TimeUnit.SECONDS).getLastConfirmedEntry().getLedgerId();
    }

    @Test
    public void individualPendingAckReplayTest() throws Exception {
        int messageCount = 1000;
        String subName = "individual-test";
        // Each transactional ack is an add to the pending ack log: don't make every add sleep 1 ms
        pulsarTestContexts.get(0).getMockBookKeeper().setDefaultAddEntryDelayMillis(0);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(PENDING_ACK_REPLAY_TOPIC)
                .enableBatching(true)
                .batchingMaxMessages(200)
                .create();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(PENDING_ACK_REPLAY_TOPIC)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Shared)
                .subscribe();

        Transaction abortTxn = pulsarClient.newTransaction()
                .withTransactionTimeout(30, TimeUnit.SECONDS).build().get();

        // Send every message on its own (one entry each), then receive them: receiving each one right after sending
        // it waits for the broker's new entries check delay (10 ms) every time
        for (int i = 0; i < messageCount; i++) {
            producer.send("Hello Pulsar!".getBytes());
        }
        List<MessageId> pendingAckMessageIds = new ArrayList<>();
        List<MessageId> normalAckMessageIds = new ArrayList<>();
        for (int i = 0; i < messageCount; i++) {
            Message<byte[]> message = consumer.receive();
            if (i % 2 == 0) {
                consumer.acknowledgeAsync(message.getMessageId(), abortTxn).get();
                pendingAckMessageIds.add(message.getMessageId());
            } else {
                normalAckMessageIds.add(message.getMessageId());
            }
        }

        //in order to test pending ack replay
        admin.topics().unload(PENDING_ACK_REPLAY_TOPIC);
        Awaitility.await().until(consumer::isConnected);
        Transaction commitTxn = pulsarClient.newTransaction()
                .withTransactionTimeout(30, TimeUnit.SECONDS).build().get();

        Transaction txn = pulsarClient.newTransaction()
                .withTransactionTimeout(30, TimeUnit.SECONDS).build().get();

        // this messageIds are ack by transaction
        for (int i = 0; i < pendingAckMessageIds.size(); i++) {
            try {
                consumer.acknowledgeAsync(pendingAckMessageIds.get(i), txn).get();
                fail();
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof PulsarClientException.TransactionConflictException);
            }
        }
        // this messageIds are not ack by transaction
        for (int i = 0; i < normalAckMessageIds.size(); i++) {
            consumer.acknowledgeAsync(normalAckMessageIds.get(i), commitTxn).get();
        }

        txn.abort().get();
        // commit this txn, normalAckMessageIds are in pending ack state
        commitTxn.commit().get();
        // abort this txn, pendingAckMessageIds are delete from pending ack state
        abortTxn.abort().get();

        // replay this pending ack
        admin.topics().unload(PENDING_ACK_REPLAY_TOPIC);
        Awaitility.await().until(consumer::isConnected);

        abortTxn = pulsarClient.newTransaction()
                .withTransactionTimeout(30, TimeUnit.SECONDS).build().get();

        commitTxn = pulsarClient.newTransaction()
                .withTransactionTimeout(30, TimeUnit.SECONDS).build().get();
        // normalAckMessageIds are ack and then commit, so ack fail
        for (int i = 0; i < normalAckMessageIds.size(); i++) {
            try {
                consumer.acknowledgeAsync(normalAckMessageIds.get(i), abortTxn).get();
                fail();
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof PulsarClientException.TransactionConflictException);
            }
        }

        // pendingAckMessageIds are all abort, so can ack again
        for (int i = 0; i < pendingAckMessageIds.size(); i++) {
            consumer.acknowledgeAsync(pendingAckMessageIds.get(i), commitTxn).get();
        }

        abortTxn.abort().get();
        commitTxn.commit().get();

        PersistentTopic topic = (PersistentTopic) getPulsarServiceList().get(0).getBrokerService()
                .getTopic(TopicName.get(PENDING_ACK_REPLAY_TOPIC).toString(), false).get().get();
        Field field = PersistentSubscription.class.getDeclaredField("pendingAckHandle");
        field.setAccessible(true);
        PendingAckHandleImpl pendingAckHandle =
                (PendingAckHandleImpl) field.get(topic.getSubscription(subName));
        field = PendingAckHandleImpl.class.getDeclaredField("pendingAckStoreFuture");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        CompletableFuture<PendingAckStore> pendingAckStoreCompletableFuture =
                (CompletableFuture<PendingAckStore>) field.get(pendingAckHandle);
        pendingAckStoreCompletableFuture.get();

        field = MLPendingAckStore.class.getDeclaredField("cursor");
        field.setAccessible(true);

        ManagedCursor managedCursor = (ManagedCursor) field.get(pendingAckStoreCompletableFuture.get());

        // in order to check out the pending ack cursor is clear whether or not.
        Awaitility.await()
                .until(() -> (managedCursor.getMarkDeletedPosition())
                        .compareTo(managedCursor.getManagedLedger().getLastConfirmedEntry()) == -1);
    }

    @Test
    public void testPendingAckMetrics() throws Exception {
        final int messageCount = 100;
        String subName = "testMetric" + UUID.randomUUID();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(PENDING_ACK_REPLAY_TOPIC)
                .create();

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(PENDING_ACK_REPLAY_TOPIC)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Exclusive)
                .subscribe();

        for (int a = 0; a < messageCount; a++) {
            producer.send(UUID.randomUUID().toString());
        }

        for (int a = 0; a < messageCount; a++) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            if (null == message) {
                break;
            }

            Transaction txn = pulsarClient.newTransaction()
                    .withTransactionTimeout(10, TimeUnit.SECONDS).build().get();
            consumer.acknowledgeCumulativeAsync(message.getMessageId(), txn).get();
            if (a % 2 == 0) {
                txn.abort().get();
            } else {
                txn.commit().get();
            }
        }

        @Cleanup
        ByteArrayOutputStream statsOut = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsarServiceList.get(0), true, false, false, statsOut);
        String metricsStr = statsOut.toString();
        Multimap<String, Metric> metricsMap = parseMetrics(metricsStr);

        Collection<Metric> abortedCount = metricsMap.get("pulsar_txn_tp_aborted_count_total");
        Collection<Metric> committedCount = metricsMap.get("pulsar_txn_tp_committed_count_total");
        Collection<Metric> commitLatency = metricsMap.get("pulsar_txn_tp_commit_latency");
        Assert.assertTrue(commitLatency.size() > 0);

        int count = 0;
        for (Metric metric : commitLatency) {
            if (metric.tags.get("topic").endsWith(PENDING_ACK_REPLAY_TOPIC) && metric.value > 0) {
                count++;
            }
        }
        Assert.assertTrue(count > 0);

        // Half of the transactions were aborted and half committed; each outcome must show up as exactly one
        // succeeded series for this subscription with that count.
        List<Metric> aborted = abortedCount.stream()
                .filter(m -> subName.equals(m.tags.get("subscription")) && "succeed".equals(m.tags.get("status")))
                .toList();
        Assert.assertEquals(aborted.size(), 1);
        assertTrue(aborted.get(0).tags.get("topic").endsWith(PENDING_ACK_REPLAY_TOPIC));
        Assert.assertEquals(aborted.get(0).value, messageCount / 2.0);
        List<Metric> committed = committedCount.stream()
                .filter(m -> subName.equals(m.tags.get("subscription")) && "succeed".equals(m.tags.get("status")))
                .toList();
        Assert.assertEquals(committed.size(), 1);
        assertTrue(committed.get(0).tags.get("topic").endsWith(PENDING_ACK_REPLAY_TOPIC));
        Assert.assertEquals(committed.get(0).value, messageCount / 2.0);

        var otelMetrics = pulsarTestContexts.get(0).getOpenTelemetryMetricReader().collectAllMetrics();
        var commonAttributes = Attributes.builder()
                .put(OpenTelemetryAttributes.PULSAR_TENANT, "tnx")
                .put(OpenTelemetryAttributes.PULSAR_NAMESPACE, "tnx/ns1")
                .put(OpenTelemetryAttributes.PULSAR_TOPIC, TopicName.get(PENDING_ACK_REPLAY_TOPIC).toString())
                .put(OpenTelemetryAttributes.PULSAR_SUBSCRIPTION_NAME, subName)
                .build();
        assertMetricLongSumValue(otelMetrics, OpenTelemetryTransactionPendingAckStoreStats.ACK_COUNTER,
                Attributes.builder()
                        .putAll(commonAttributes)
                        .put(OpenTelemetryAttributes.PULSAR_TRANSACTION_STATUS, "committed")
                        .put(OpenTelemetryAttributes.PULSAR_TRANSACTION_ACK_STORE_OPERATION_STATUS, "success")
                        .build(),
                50);
        assertMetricLongSumValue(otelMetrics, OpenTelemetryTransactionPendingAckStoreStats.ACK_COUNTER,
                Attributes.builder()
                        .putAll(commonAttributes)
                        .put(OpenTelemetryAttributes.PULSAR_TRANSACTION_STATUS, "committed")
                        .put(OpenTelemetryAttributes.PULSAR_TRANSACTION_ACK_STORE_OPERATION_STATUS, "failure")
                        .build(),
                0);
        assertMetricLongSumValue(otelMetrics, OpenTelemetryTransactionPendingAckStoreStats.ACK_COUNTER,
                Attributes.builder()
                        .putAll(commonAttributes)
                        .put(OpenTelemetryAttributes.PULSAR_TRANSACTION_STATUS, "aborted")
                        .put(OpenTelemetryAttributes.PULSAR_TRANSACTION_ACK_STORE_OPERATION_STATUS, "success")
                        .build(),
                50);
        assertMetricLongSumValue(otelMetrics, OpenTelemetryTransactionPendingAckStoreStats.ACK_COUNTER,
                Attributes.builder()
                        .putAll(commonAttributes)
                        .put(OpenTelemetryAttributes.PULSAR_TRANSACTION_STATUS, "aborted")
                        .put(OpenTelemetryAttributes.PULSAR_TRANSACTION_ACK_STORE_OPERATION_STATUS, "failure")
                        .build(),
                0);
    }

    @Test
    public void testPendingAckMetricsRemovedWhenSubscriptionDeleted() throws Exception {
        String subName = "testMetricRemoved" + UUID.randomUUID();

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(PENDING_ACK_REPLAY_TOPIC)
                .create();
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(PENDING_ACK_REPLAY_TOPIC)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Exclusive)
                .subscribe();

        for (int i = 0; i < 2; i++) {
            producer.send(UUID.randomUUID().toString());
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            Assert.assertNotNull(message);
            Transaction txn = pulsarClient.newTransaction()
                    .withTransactionTimeout(10, TimeUnit.SECONDS).build().get();
            consumer.acknowledgeCumulativeAsync(message.getMessageId(), txn).get();
            if (i == 0) {
                txn.abort().get();
            } else {
                txn.commit().get();
            }
        }

        List<String> seriesNames = List.of("pulsar_txn_tp_committed_count_total", "pulsar_txn_tp_aborted_count_total",
                "pulsar_txn_tp_commit_latency_count");
        for (String name : seriesNames) {
            Assert.assertEquals(pendingAckSeriesOf(name, subName).size(), 1, name);
        }

        consumer.close();
        admin.topics().deleteSubscription(PENDING_ACK_REPLAY_TOPIC, subName);

        for (String name : seriesNames) {
            Assert.assertEquals(pendingAckSeriesOf(name, subName).size(), 0,
                    name + " must not be exported for a deleted subscription");
        }
    }

    private List<Metric> pendingAckSeriesOf(String metricName, String subName) throws Exception {
        @Cleanup
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        PrometheusMetricsTestUtil.generate(pulsarServiceList.get(0), true, false, false, out);
        return parseMetrics(out.toString()).get(metricName).stream()
                .filter(m -> subName.equals(m.tags.get("subscription")))
                .toList();
    }

    @Test
    public void cumulativePendingAckReplayTest() throws Exception {
        int messageCount = 1000;
        getPulsarServiceList().get(0).getConfig().setTransactionPendingAckLogIndexMinLag(4 * messageCount + 2);
        getPulsarServiceList().get(0).getConfiguration().setManagedLedgerDefaultMarkDeleteRateLimit(10);
        String subName = "cumulative-test";
        // Each transactional ack is an add to the pending ack log: don't make every add sleep 1 ms
        pulsarTestContexts.get(0).getMockBookKeeper().setDefaultAddEntryDelayMillis(0);

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(PENDING_ACK_REPLAY_TOPIC)
                .enableBatching(true)
                .batchingMaxMessages(200)
                .create();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(PENDING_ACK_REPLAY_TOPIC)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe();

        Transaction abortTxn = pulsarClient.newTransaction()
                .withTransactionTimeout(30, TimeUnit.SECONDS).build().get();

        List<MessageId> pendingAckMessageIds = new ArrayList<>();
        for (int i = 0; i < messageCount; i++) {
            producer.send("Hello Pulsar!".getBytes());
        }

        for (int i = 0; i < messageCount; i++) {
            Message<byte[]> message = consumer.receive();
            pendingAckMessageIds.add(message.getMessageId());
            consumer.acknowledgeCumulativeAsync(message.getMessageId(), abortTxn).get();
        }

        admin.topics().unload(PENDING_ACK_REPLAY_TOPIC);
        Transaction txn = pulsarClient.newTransaction()
                .withTransactionTimeout(30, TimeUnit.SECONDS).build().get();

        Awaitility.await().until(consumer::isConnected);

        for (int i = 0; i < pendingAckMessageIds.size(); i++) {
            try {
                consumer.acknowledgeCumulativeAsync(pendingAckMessageIds.get(i), txn).get();
                fail();
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof PulsarClientException.TransactionConflictException);
            }
        }
        Transaction commitTxn = pulsarClient.newTransaction()
                .withTransactionTimeout(30, TimeUnit.SECONDS).build().get();
        abortTxn.abort().get();

        for (int i = 0; i < pendingAckMessageIds.size(); i++) {
            consumer.acknowledgeCumulativeAsync(pendingAckMessageIds.get(i), commitTxn).get();
        }
        commitTxn.commit().get();

        admin.topics().unload(PENDING_ACK_REPLAY_TOPIC);
        Awaitility.await().until(consumer::isConnected);

        for (int i = 0; i < pendingAckMessageIds.size(); i++) {
            try {
                consumer.acknowledgeCumulativeAsync(pendingAckMessageIds.get(i), txn).get();
                fail();
            } catch (ExecutionException e) {
                assertTrue(e.getCause() instanceof PulsarClientException.TransactionConflictException);
            }
        }

        PersistentTopic topic = (PersistentTopic) getPulsarServiceList().get(0).getBrokerService()
                .getTopic(TopicName.get(PENDING_ACK_REPLAY_TOPIC).toString(), false).get().get();
        Field field = PersistentSubscription.class.getDeclaredField("pendingAckHandle");
        field.setAccessible(true);
        PendingAckHandleImpl pendingAckHandle =
                (PendingAckHandleImpl) field.get(topic.getSubscription(subName));
        field = PendingAckHandleImpl.class.getDeclaredField("pendingAckStoreFuture");
        field.setAccessible(true);
        @SuppressWarnings("unchecked")
        CompletableFuture<PendingAckStore> pendingAckStoreCompletableFuture =
                (CompletableFuture<PendingAckStore>) field.get(pendingAckHandle);
        pendingAckStoreCompletableFuture.get();

        field = MLPendingAckStore.class.getDeclaredField("cursor");
        field.setAccessible(true);

        ManagedCursor managedCursor = (ManagedCursor) field.get(pendingAckStoreCompletableFuture.get());

        // in order to check out the pending ack cursor is clear whether or not.
        Awaitility.await()
                .until(() -> (managedCursor.getMarkDeletedPosition())
                        .compareTo(managedCursor.getManagedLedger().getLastConfirmedEntry()) == 0);
    }

    @Test
    private void testDeleteSubThenDeletePendingAckManagedLedger() throws Exception {

        String subName = "test-delete";

        String topic = TopicName.get(TopicDomain.persistent.toString(),
                NamespaceName.get(NAMESPACE1), "test-delete").toString();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe();

        consumer.close();

        admin.topics().deleteSubscription(topic, subName);

        List<String> topics = admin.namespaces().getTopics(NAMESPACE1);

        TopicStats topicStats = admin.topics().getStats(topic, false);

        assertFalse(topics.contains(MLPendingAckStore.getTransactionPendingAckStoreSuffix(topic, subName)));

        assertTrue(topics.contains(topic));
    }

    @Test
    private void testDeleteTopicThenDeletePendingAckManagedLedger() throws Exception {

        String subName1 = "test-delete";
        String subName2 = "test-delete";

        String topic = TopicName.get(TopicDomain.persistent.toString(),
                NamespaceName.get(NAMESPACE1), "test-delete").toString();
        @Cleanup
        Consumer<byte[]> consumer1 = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subName1)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe();

        consumer1.close();

        @Cleanup
        Consumer<byte[]> consumer2 = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subName2)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe();

        consumer2.close();

        admin.topics().delete(topic);

        List<String> topics = admin.namespaces().getTopics(NAMESPACE1);

        assertFalse(topics.contains(MLPendingAckStore.getTransactionPendingAckStoreSuffix(topic, subName1)));
        assertFalse(topics.contains(MLPendingAckStore.getTransactionPendingAckStoreSuffix(topic, subName2)));
        assertFalse(topics.contains(topic));
    }

    @Test(groups = "quarantine")
    public void testDeleteUselessLogDataWhenSubCursorMoved() throws Exception {
        getPulsarServiceList().get(0).getConfig().setTransactionPendingAckLogIndexMinLag(5);
        getPulsarServiceList().get(0).getConfiguration().setManagedLedgerDefaultMarkDeleteRateLimit(5);
        String subName = "test-log-delete";
        String topic = TopicName.get(TopicDomain.persistent.toString(),
                NamespaceName.get(NAMESPACE1), "test-log-delete").toString();

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subName)
                .subscribe();
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .sendTimeout(0, TimeUnit.SECONDS)
                .enableBatching(false)
                .create();

        for (int i = 0; i < 20; i++) {
            producer.newMessage().send();
        }
        // init
        Message<byte[]> message = consumer.receive(5, TimeUnit.SECONDS);
        Transaction transaction = pulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.SECONDS)
                .build()
                .get();
        consumer.acknowledgeAsync(message.getMessageId(), transaction).get();

        PersistentTopic persistentTopic = (PersistentTopic) getPulsarServiceList().get(0)
                .getBrokerService().getTopic(topic, false).get().get();

        PersistentSubscription persistentSubscription = persistentTopic.getSubscription(subName);
        Field field = PersistentSubscription.class.getDeclaredField("pendingAckHandle");
        field.setAccessible(true);
        PendingAckHandleImpl pendingAckHandle = (PendingAckHandleImpl) field.get(persistentSubscription);
        Field field1 = PendingAckHandleImpl.class.getDeclaredField("pendingAckStoreFuture");
        field1.setAccessible(true);
        @SuppressWarnings("unchecked")
        CompletableFuture<PendingAckStore> storeFuture =
                (CompletableFuture<PendingAckStore>) field1.get(pendingAckHandle);
        PendingAckStore pendingAckStore = storeFuture.get();

        Field field3 = MLPendingAckStore.class.getDeclaredField("pendingAckLogIndex");
        Field field4 = MLPendingAckStore.class.getDeclaredField("maxIndexLag");

        field3.setAccessible(true);
        field4.setAccessible(true);

        @SuppressWarnings("unchecked")
        ConcurrentSkipListMap<Position, Position> pendingAckLogIndex =
                (ConcurrentSkipListMap<Position, Position>) field3.get(pendingAckStore);
        long maxIndexLag = (long) field4.get(pendingAckStore);
        Assert.assertEquals(pendingAckLogIndex.size(), 0);
        Assert.assertEquals(maxIndexLag, 5);
        transaction.commit().get();

        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(persistentSubscription.getCursor().getPersistentMarkDeletedPosition().getEntryId(),
                        ((MessageIdImpl) message.getMessageId()).getEntryId()));
        // 7 more acks. Will find that there are still only two records in the map.
        Transaction transaction1 = pulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.SECONDS)
                .build()
                .get();
        Message<byte[]> message0 = null;
        //remove previous index
        for (int i = 0; i < 4; i++) {
            message0 = consumer.receive(5, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(message0.getMessageId(), transaction1).get();
        }
        Assert.assertEquals(pendingAckLogIndex.size(), 1);
        maxIndexLag = (long) field4.get(pendingAckStore);
        Assert.assertEquals(maxIndexLag, 5);
        //add new index
        for (int i = 0; i < 9; i++) {
            message0 = consumer.receive(5, TimeUnit.SECONDS);
            consumer.acknowledgeAsync(message0.getMessageId(), transaction1).get();
        }

        Assert.assertEquals(pendingAckLogIndex.size(), 2);
        maxIndexLag = (long) field4.get(pendingAckStore);
        Assert.assertEquals(maxIndexLag, 10);

        transaction1.commit().get();
        Message<byte[]> message1 = message0;
        Awaitility.await().untilAsserted(() ->
                Assert.assertEquals(persistentSubscription.getCursor().getPersistentMarkDeletedPosition().getEntryId(),
                        ((MessageIdImpl) message1.getMessageId()).getEntryId()));

        Transaction transaction2 = pulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.SECONDS)
                .build()
                .get();
        Message<byte[]> message2 = consumer.receive(5, TimeUnit.SECONDS);
        consumer.acknowledgeAsync(message2.getMessageId(), transaction2).get();

        Assert.assertEquals(pendingAckLogIndex.size(), 0);
        maxIndexLag = (long) field4.get(pendingAckStore);
        Assert.assertEquals(maxIndexLag, 5);
    }

    @Test
    public void testPendingAckLowWaterMarkRemoveFirstTxn() throws Exception {
        String topic = TopicName.get(TopicDomain.persistent.toString(),
                NamespaceName.get(NAMESPACE1), "test").toString();

        String subName = "subName";

        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer()
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Failover)
                .subscribe();

        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer()
                .topic(topic)
                .sendTimeout(0, TimeUnit.SECONDS)
                .create();

        for (int i = 0; i < 5; i++) {
            producer.newMessage().send();
        }

        Transaction transaction1 = pulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.SECONDS)
                .build()
                .get();

        Message<byte[]> message1 = consumer.receive(5, TimeUnit.SECONDS);
        consumer.acknowledgeAsync(message1.getMessageId(), transaction1);
        transaction1.commit().get();

        Transaction transaction2 = pulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.SECONDS)
                .build()
                .get();
        while (transaction1.getTxnID().getMostSigBits() != transaction2.getTxnID().getMostSigBits()) {
            transaction2 = pulsarClient.newTransaction()
                    .withTransactionTimeout(5, TimeUnit.SECONDS)
                    .build()
                    .get();
        }

        Transaction transaction3 = pulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.SECONDS)
                .build()
                .get();
        while (transaction1.getTxnID().getMostSigBits() != transaction3.getTxnID().getMostSigBits()) {
            transaction3 = pulsarClient.newTransaction()
                    .withTransactionTimeout(5, TimeUnit.SECONDS)
                    .build()
                    .get();
        }

        Message<byte[]> message3 = consumer.receive(5, TimeUnit.SECONDS);
        consumer.acknowledgeAsync(message3.getMessageId(), transaction2);
        transaction2.commit().get();

        Message<byte[]> message2 = consumer.receive(5, TimeUnit.SECONDS);

        Field field = TransactionImpl.class.getDeclaredField("state");
        field.setAccessible(true);
        field.set(transaction1, TransactionImpl.State.OPEN);

        consumer.acknowledgeAsync(message2.getMessageId(), transaction1).get();
        Message<byte[]> message4 = consumer.receive(5, TimeUnit.SECONDS);
        field.set(transaction2, TransactionImpl.State.OPEN);
        consumer.acknowledgeAsync(message4.getMessageId(), transaction2).get();

        Message<byte[]> message5 = consumer.receive(5, TimeUnit.SECONDS);
        consumer.acknowledgeAsync(message5.getMessageId(), transaction3);
        transaction3.commit().get();

        PersistentTopic persistentTopic =
                (PersistentTopic) getPulsarServiceList()
                        .get(0)
                        .getBrokerService()
                        .getTopic(topic, false)
                        .get()
                        .get();

        PersistentSubscription persistentSubscription = persistentTopic.getSubscription(subName);
        Field field1 = PersistentSubscription.class.getDeclaredField("pendingAckHandle");
        field1.setAccessible(true);
        PendingAckHandleImpl oldPendingAckHandle = (PendingAckHandleImpl) field1.get(persistentSubscription);
        Field field2 = PendingAckHandleImpl.class.getDeclaredField("individualAckOfTransaction");
        field2.setAccessible(true);
        @SuppressWarnings("unchecked")
        LinkedMap<TxnID, HashMap<Position, Position>> oldIndividualAckOfTransaction =
                (LinkedMap<TxnID, HashMap<Position, Position>>) field2.get(oldPendingAckHandle);
        Awaitility.await().untilAsserted(() -> Assert.assertEquals(oldIndividualAckOfTransaction.size(), 0));

        PendingAckHandleImpl pendingAckHandle = new PendingAckHandleImpl(persistentSubscription);

        Method method = PendingAckHandleImpl.class.getDeclaredMethod("initPendingAckStore");
        method.setAccessible(true);
        method.invoke(pendingAckHandle);

        Field field3 = PendingAckHandleImpl.class.getDeclaredField("pendingAckStoreFuture");
        field3.setAccessible(true);

        Awaitility.await().until(() -> {
            @SuppressWarnings("unchecked")
            CompletableFuture<PendingAckStore> completableFuture =
                    (CompletableFuture<PendingAckStore>) field3.get(pendingAckHandle);
            completableFuture.get();
            return true;
        });

        @SuppressWarnings("unchecked")
        LinkedMap<TxnID, HashMap<Position, Position>> individualAckOfTransaction =
                (LinkedMap<TxnID, HashMap<Position, Position>>) field2.get(pendingAckHandle);

        assertFalse(individualAckOfTransaction.containsKey(transaction1.getTxnID()));
        assertFalse(individualAckOfTransaction.containsKey(transaction2.getTxnID()));
    }

    @Test
    public void testTransactionConflictExceptionWhenAckBatchMessage() throws Exception {
        String topic = TopicName.get(TopicDomain.persistent.toString(),
                NamespaceName.get(NAMESPACE1), "test").toString();

        String subscriptionName = "my-subscription-batch";
        pulsarServiceList.get(0).getBrokerService()
                .getManagedLedgerConfig(TopicName.get(topic)).get()
                .setDeletionAtBatchIndexLevelEnabled(true);

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(true)
                .batchingMaxMessages(3)
                // set batch max publish delay big enough to make sure entry has 3 messages
                .batchingMaxPublishDelay(10, TimeUnit.SECONDS)
                .topic(topic).create();

        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Exclusive)
                .isAckReceiptEnabled(true)
                .topic(topic)
                .subscribe();

        List<MessageId> messageIds = new ArrayList<>();
        List<CompletableFuture<MessageId>> futureMessageIds = new ArrayList<>();

        List<String> messages = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            String message = "my-message-" + i;
            messages.add(message);
            CompletableFuture<MessageId> messageIdCompletableFuture = producer.sendAsync(message);
            futureMessageIds.add(messageIdCompletableFuture);
        }

        for (CompletableFuture<MessageId> futureMessageId : futureMessageIds) {
            MessageId messageId = futureMessageId.get();
            messageIds.add(messageId);
        }

        Transaction transaction = pulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.DAYS)
                .build()
                .get();

        Message<String> message1 = consumer.receive();
        Message<String> message2 = consumer.receive();

        BatchMessageIdImpl messageId = (BatchMessageIdImpl) message2.getMessageId();
        consumer.acknowledgeAsync(messageId, transaction).get();

        Transaction transaction2 = pulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.DAYS)
                .build()
                .get();
        transaction.commit().get();

        try {
            consumer.acknowledgeAsync(messageId, transaction2).get();
            fail();
        } catch (ExecutionException e) {
            Assert.assertTrue(e.getCause() instanceof PulsarClientException.TransactionConflictException);
        }
    }

    @Test
    public void testGetSubPatternTopicFilterTxnInternalTopic() throws Exception {
        String topic = TopicName.get(TopicDomain.persistent.toString(),
                NamespaceName.get(NAMESPACE1), "testGetSubPatternTopicFilterTxnInternalTopic").toString();

        int partition = 3;
        admin.topics().createPartitionedTopic(topic, partition);

        String subscriptionName = "sub";

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false)
                .topic(topic).create();

        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .topic(topic)
                .subscribe();

        for (int i = 0; i < partition; i++) {
            producer.send("test");
        }

        // creat pending ack managedLedger
        for (int i = 0; i < partition; i++) {
            Transaction transaction = pulsarClient.newTransaction()
                    .withTransactionTimeout(5, TimeUnit.SECONDS)
                    .build()
                    .get();
            consumer.acknowledgeAsync(consumer.receive().getMessageId(), transaction);
            transaction.commit().get();
        }

        consumer.close();
        admin.namespaces().getTopics(NAMESPACE1).forEach(name ->
                assertFalse(SystemTopicNames.isTransactionInternalName(TopicName.get(name))));

        @Cleanup
        Consumer<String> patternConsumer = pulsarClient.newConsumer(Schema.STRING)
                .subscriptionName("patternSub")
                .subscriptionType(SubscriptionType.Shared)
                .topicsPattern("persistent://" + NAMESPACE1 + "/.*")
                .subscribe();

        for (int i = 0; i < partition; i++) {
            producer.send("test" + i);
        }

        // can use pattern sub consume
        for (int i = 0; i < partition; i++) {
            patternConsumer.acknowledgeAsync(patternConsumer.receive().getMessageId());
        }
        patternConsumer.close();
        producer.close();
    }

    @Test
    public void testGetManagedLegerConfigFailThenUnload() throws Exception {
        String topic = TopicName.get(TopicDomain.persistent.toString(),
                NamespaceName.get(NAMESPACE1), "testGetManagedLegerConfigFailThenUnload").toString();

        String subscriptionName = "sub";

        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .enableBatching(false)
                .topic(topic).create();

        PersistentTopic persistentTopic =
                (PersistentTopic) getPulsarServiceList()
                        .get(0)
                        .getBrokerService()
                        .getTopic(topic, false)
                        .get().orElse(null);

        assertNotNull(persistentTopic);
        BrokerService brokerService = spy(persistentTopic.getBrokerService());
        AtomicBoolean isGetManagedLedgerConfigFail = new AtomicBoolean(false);
        doAnswer(invocation -> {
            if (isGetManagedLedgerConfigFail.get()) {
                return FutureUtil.failedFuture(new BrokerServiceException.ServiceUnitNotReadyException("test"));
            } else {
                return invocation.callRealMethod();
            }
        }).when(brokerService).getManagedLedgerConfig(any());
        Field field = AbstractTopic.class.getDeclaredField("brokerService");
        field.setAccessible(true);
        field.set(persistentTopic, brokerService);

        // init pending ack store
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .subscriptionName(subscriptionName)
                .subscriptionType(SubscriptionType.Shared)
                .topic(topic)
                .subscribe();

        producer.send("test");
        Transaction transaction = pulsarClient.newTransaction()
                .withTransactionTimeout(10, TimeUnit.SECONDS).build().get();

        isGetManagedLedgerConfigFail.set(true);
        // pending ack init fail, so the ack will throw exception
        try {
            consumer.acknowledgeAsync(consumer.receive().getMessageId(), transaction).get();
            fail("ack should fail");
        } catch (Exception e) {
            assertTrue(e.getCause() instanceof PulsarClientException.LookupException);
        }

        // can unload success
        admin.topics().unload(topic);
    }

    @DataProvider(name = "ownStoreFails")
    public Object[][] ownStoreFails() {
        return new Object[][] {{false}, {true}};
    }

    @Test(timeOut = 60_000, dataProvider = "ownStoreFails")
    public void testTransactionalAckAfterFailedTopicClose(boolean ownStoreFails) throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + NAMESPACE1 + "/failed-close");
        admin.topics().createNonPartitionedTopic(topic);
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
        producer.send("pending");
        producer.send("unacked");
        // The first message is pending ack in a transaction that is still open when the topic is closed.
        Transaction openTxn = newTransaction();
        MessageId pendingId = assertReceived(consumer, "pending");
        consumer.acknowledgeAsync(pendingId, openTxn).get();
        MessageId unackedId = assertReceived(consumer, "unacked");

        // Fail the close of the topic, at another subscription or at the pending ack store of this one. This puts the
        // topic back into service.
        PersistentTopic persistentTopic = getPersistentTopic(topic);
        if (ownStoreFails) {
            pulsarTestContexts.get(0).getMockZooKeeper().failConditional(KeeperException.Code.SESSIONEXPIRED,
                    (op, path) -> op == MockZooKeeper.Op.SET && path.contains("failed-close")
                            && path.endsWith("/" + MLPendingAckStore.getTransactionPendingAckStoreCursorName()));
            assertThatThrownBy(() -> persistentTopic.close(false).get(30, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(KeeperException.SessionExpiredException.class);
        } else {
            PersistentSubscription failingSubscription = mock(PersistentSubscription.class);
            when(failingSubscription.close(anyBoolean(), any()))
                    .thenReturn(CompletableFuture.failedFuture(new RuntimeException("injected close failure")));
            persistentTopic.getSubscriptions().put("failing-sub", failingSubscription);
            assertThatThrownBy(() -> persistentTopic.close(false).get(30, TimeUnit.SECONDS))
                    .hasRootCauseMessage("injected close failure");
            persistentTopic.getSubscriptions().remove("failing-sub");
        }

        // The consumer reconnects to the same subscription, which has recovered its pending acks.
        PersistentSubscription subscription = persistentTopic.getSubscription("sub");
        Awaitility.await().untilAsserted(() -> assertThat(subscription.getConsumers()).hasSize(1));
        Transaction conflictingTxn = newTransaction();
        assertThatThrownBy(() -> consumer.acknowledgeAsync(pendingId, conflictingTxn).get())
                .hasCauseInstanceOf(PulsarClientException.TransactionConflictException.class);
        Transaction txn = newTransaction();
        consumer.acknowledgeAsync(unackedId, txn).get();
        txn.commit().get();
        openTxn.commit().get();
        assertThat(getPersistentTopic(topic)).as("topic in service").isSameAs(persistentTopic);
        assertThat(subscription.getNumberOfEntriesInBacklog(true)).as("backlog").isZero();

        // The next close succeeds, and the acks are still there after the topic is loaded again.
        admin.topics().unload(topic);
        assertThat(admin.topics().getStats(topic, true).getSubscriptions().get("sub").getMsgBacklog())
                .as("backlog after unload").isZero();
        assertThat(getPersistentTopic(topic)).as("topic in service after unload").isNotSameAs(persistentTopic);
    }

    private Transaction newTransaction() throws Exception {
        return pulsarClient.newTransaction().withTransactionTimeout(1, TimeUnit.MINUTES).build().get();
    }

    private PersistentTopic getPersistentTopic(String topic) {
        return (PersistentTopic) pulsarServiceList.get(0).getBrokerService().getTopicReference(topic).orElseThrow();
    }

    private static MessageId assertReceived(Consumer<String> consumer, String expected) throws PulsarClientException {
        Message<String> message = consumer.receive(15, TimeUnit.SECONDS);
        assertThat(message).as("message '%s'", expected).isNotNull();
        assertThat(message.getValue()).isEqualTo(expected);
        return message.getMessageId();
    }

    @Test(timeOut = 120_000)
    public void testConsumerReconnectsWhenTopicUnloadedDuringPendingAckRecovery() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + NAMESPACE1 + "/unload-during-recovery");
        admin.topics().createNonPartitionedTopic(topic);
        // With a short operation timeout, a subscribe request that the broker never answers fails within the test.
        @Cleanup
        PulsarClient client = PulsarClient.builder().serviceUrl(getPulsarServiceList().get(0).getBrokerServiceUrl())
                .operationTimeout(3, TimeUnit.SECONDS).enableTransaction(true).build();
        @Cleanup
        Consumer<String> consumer = client.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscriptionType(SubscriptionType.Shared).subscribe();
        @Cleanup
        Producer<String> producer = client.newProducer(Schema.STRING).topic(topic).enableBatching(false).create();
        producer.send("pending");
        producer.send("unacked");
        // The open transaction creates the pending ack store, which is recovered when the topic is loaded.
        Transaction openTxn = client.newTransaction().withTransactionTimeout(5, TimeUnit.MINUTES).build().get();
        Message<String> pending = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(pending.getValue()).isEqualTo("pending");
        consumer.acknowledgeAsync(pending.getMessageId(), openTxn).get();

        // Load the topic again. The consumer waits for the recovery, which waits for the store to open.
        CompletableFuture<Void> storeOpened = new CompletableFuture<>();
        delayPendingAckStore(storeOpened);
        admin.topics().unload(topic);
        PendingAckHandleImpl handle = Awaitility.await().until(() -> getPendingAckHandle(topic, "sub"),
                recovering -> recovering != null && recovering.getState() == PendingAckHandleState.State.Initializing
                        && recovering.pendingAckHandleFuture().getNumberOfDependents() > 0);

        CompletableFuture<Void> unloaded = admin.topics().unloadAsync(topic);
        Awaitility.await().untilAsserted(() -> assertThat(handle.checkIfClose()).as("handle closed").isTrue());
        storeOpened.complete(null);
        unloaded.get(30, TimeUnit.SECONDS);

        Awaitility.await().atMost(20, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(consumer.isConnected()).as("consumer connected after the unload").isTrue());
        producer.send("new");
        for (String expected : List.of("unacked", "new")) {
            Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message '%s'", expected).isNotNull();
            assertThat(message.getValue()).isEqualTo(expected);
        }
    }

    @Test(timeOut = 60_000)
    public void testUnsubscribeOfUnloadedTopicKeepsPendingAcks() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + NAMESPACE1 + "/unsubscribe-unloaded");
        admin.topics().createNonPartitionedTopic(topic);
        Transaction openTxn = acknowledgeInOpenTransaction(topic, "sub");
        PersistentTopic unloaded = getLoadedTopic(topic);
        PersistentSubscription unloadedSubscription = unloaded.getSubscription("sub");
        admin.topics().unload(topic);
        PersistentTopic reloaded = getLoadedTopic(topic);
        assertThat(reloaded).isNotSameAs(unloaded);

        Throwable unsubscribeFailure = catchThrowable(() -> unloaded.unsubscribe("sub").get(30, TimeUnit.SECONDS));
        Throwable deleteFailure = catchThrowable(() -> unloadedSubscription.delete().get(30, TimeUnit.SECONDS));

        assertThat(listManagedLedgers()).contains(MLPendingAckStore.getTransactionPendingAckStoreSuffix(topic, "sub"));
        assertThat(unsubscribeFailure).hasCauseInstanceOf(BrokerServiceException.TopicFencedException.class);
        assertThat(deleteFailure).hasCauseInstanceOf(BrokerServiceException.TopicFencedException.class);
        // Recover the pending acks from the store: the open transaction still has its ack, and commits it.
        admin.topics().unload(topic);
        PersistentSubscription subscription = getLoadedTopic(topic).getSubscription("sub");
        subscription.getPendingAckHandle().pendingAckHandleFuture().get(30, TimeUnit.SECONDS);
        assertThat(subscription.getNumberOfEntriesInBacklog(true)).as("backlog before the commit").isOne();
        openTxn.commit().get(30, TimeUnit.SECONDS);
        Awaitility.await().untilAsserted(() ->
                assertThat(subscription.getNumberOfEntriesInBacklog(true)).as("backlog after the commit").isZero());
    }

    @Test(timeOut = 60_000)
    public void testDeleteTopicDeletesPendingAckStores() throws Exception {
        String topic = BrokerTestUtil.newUniqueName("persistent://" + NAMESPACE1 + "/delete-pending-ack-stores");
        admin.topics().createNonPartitionedTopic(topic);
        List<String> stores = new ArrayList<>();
        for (String subscription : List.of("sub-1", "sub-2")) {
            acknowledgeInOpenTransaction(topic, subscription);
            stores.add(MLPendingAckStore.getTransactionPendingAckStoreSuffix(topic, subscription));
        }
        assertThat(listManagedLedgers()).containsAll(stores);

        admin.topics().delete(topic);

        assertThat(listManagedLedgers()).doesNotContainAnyElementsOf(stores).doesNotContain(topic);
    }

    /** Publishes a message and acknowledges it in a transaction that is left open, which creates the store. */
    private Transaction acknowledgeInOpenTransaction(String topic, String subscription) throws Exception {
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING).topic(topic)
                .subscriptionName(subscription).subscriptionType(SubscriptionType.Shared).subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING).topic(topic).enableBatching(false)
                .create();
        producer.send("pending");
        Message<String> message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).isNotNull();
        Transaction txn = pulsarClient.newTransaction().withTransactionTimeout(5, TimeUnit.MINUTES).build().get();
        consumer.acknowledgeAsync(message.getMessageId(), txn).get();
        return txn;
    }

    private PersistentTopic getLoadedTopic(String topic) {
        return (PersistentTopic) getPulsarServiceList().get(0).getBrokerService().getTopic(topic, false).join()
                .orElseThrow();
    }

    private List<String> listManagedLedgers() {
        return getPulsarServiceList().get(0).getPulsarResources().getTopicResources()
                .listPersistentTopicsAsync(NamespaceName.get(NAMESPACE1)).join();
    }

    /** Makes the pending ack stores that are created from now on available only when the given future completes. */
    private void delayPendingAckStore(CompletableFuture<Void> storeOpened) {
        PulsarService pulsar = getPulsarServiceList().get(0);
        TransactionPendingAckStoreProvider provider = pulsar.getTransactionPendingAckStoreProvider();
        TransactionPendingAckStoreProvider delayedProvider = mock(TransactionPendingAckStoreProvider.class);
        when(delayedProvider.checkInitializedBefore(any()))
                .thenAnswer(invocation -> provider.checkInitializedBefore(invocation.getArgument(0)));
        when(delayedProvider.newPendingAckStore(any()))
                .thenAnswer(invocation -> provider.newPendingAckStore(invocation.getArgument(0))
                        .thenCombine(storeOpened, (store, __) -> store));
        doReturn(delayedProvider).when(pulsar).getTransactionPendingAckStoreProvider();
    }

    private PendingAckHandleImpl getPendingAckHandle(String topic, String subscription) {
        return getPulsarServiceList().get(0).getBrokerService().getTopicReference(topic)
                .map(loaded -> (PersistentSubscription) loaded.getSubscription(subscription))
                .map(loaded -> (PendingAckHandleImpl) loaded.getPendingAckHandle())
                .orElse(null);
    }

    @DataProvider(name = "unloadBeforeCommit")
    public Object[][] unloadBeforeCommit() {
        return new Object[][] {{true}, {false}};
    }

    @Test(timeOut = 60000, dataProvider = "unloadBeforeCommit")
    public void testCumulativeAckOfPartialBatchAfterUnload(boolean unloadBeforeCommit) throws Exception {
        String topic = BrokerTestUtil.newUniqueName(NAMESPACE1 + "/tp");
        String subName = "sub";
        int batchSize = 10;
        int ackedMessages = 4;

        Consumer<Integer> consumer = subscribeWithBatchIndexAck(topic, subName);
        @Cleanup
        Producer<Integer> producer = pulsarClient.newProducer(Schema.INT32)
                .topic(topic)
                .batchingMaxMessages(batchSize)
                .batchingMaxPublishDelay(1, TimeUnit.HOURS)
                .create();
        for (int i = 0; i < batchSize; i++) {
            producer.sendAsync(i);
        }
        producer.flush();

        Transaction txn = pulsarClient.newTransaction()
                .withTransactionTimeout(1, TimeUnit.MINUTES).build().get();
        for (int i = 0; i < ackedMessages; i++) {
            Message<Integer> message = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message %s", i).isNotNull();
            assertThat(((BatchMessageIdImpl) message.getMessageId()).getBatchSize())
                    .as("all messages must be in one batch").isEqualTo(batchSize);
            consumer.acknowledgeCumulativeAsync(message.getMessageId(), txn).get();
        }
        consumer.close();

        // The pending ack log is replayed when the topic is loaded again.
        if (unloadBeforeCommit) {
            admin.topics().unload(topic);
            txn.commit().get();
        } else {
            txn.commit().get();
            admin.topics().unload(topic);
        }

        @Cleanup
        Consumer<Integer> newConsumer = subscribeWithBatchIndexAck(topic, subName);
        for (int i = ackedMessages; i < batchSize; i++) {
            Message<Integer> message = newConsumer.receive(10, TimeUnit.SECONDS);
            assertThat(message).as("message %s was not acknowledged and must be delivered again", i).isNotNull();
            assertThat(message.getValue()).isEqualTo(i);
        }
    }

    private Consumer<Integer> subscribeWithBatchIndexAck(String topic, String subName) throws Exception {
        return pulsarClient.newConsumer(Schema.INT32)
                .topic(topic)
                .subscriptionName(subName)
                .subscriptionType(SubscriptionType.Exclusive)
                .enableBatchIndexAcknowledgment(true)
                .subscribe();
    }
}
