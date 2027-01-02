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
package org.apache.pulsar.broker.transaction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;
import static org.testng.AssertJUnit.assertEquals;
import static org.testng.AssertJUnit.assertNotNull;
import io.netty.buffer.ByteBuf;
import java.lang.reflect.Field;
import java.util.LinkedList;
import java.util.List;
import java.util.NavigableMap;
import java.util.Optional;
import java.util.Queue;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import lombok.Cleanup;
import lombok.CustomLog;
import org.apache.bookkeeper.client.PulsarMockBookKeeper;
import org.apache.bookkeeper.client.api.LedgerEntries;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.bookkeeper.mledger.proto.ManagedLedgerInfo;
import org.apache.commons.collections4.map.LinkedMap;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.service.BrokerService;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService.ReferenceCountedWriter;
import org.apache.pulsar.broker.service.Topic;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.systopic.NamespaceEventsSystemTopicFactory;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.broker.transaction.buffer.impl.SingleSnapshotAbortedTxnProcessorImpl;
import org.apache.pulsar.broker.transaction.buffer.impl.SnapshotSegmentAbortedTxnProcessorImpl;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotIndexes;
import org.apache.pulsar.broker.transaction.buffer.metadata.v2.TransactionBufferSnapshotSegment;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.Transactions;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.common.events.EventType;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AutoTopicCreationOverride;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.apache.pulsar.common.policies.data.TopicStats;
import org.apache.pulsar.common.policies.data.TopicType;
import org.apache.pulsar.common.policies.data.TransactionBufferStats;
import org.awaitility.Awaitility;
import org.awaitility.reflect.WhiteboxImpl;
import org.mockito.ArgumentCaptor;
import org.testng.Assert;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@CustomLog
public class SegmentAbortedTxnProcessorTest extends TransactionTestBase {

    private static final String PROCESSOR_TOPIC = "persistent://" + NAMESPACE1 + "/abortedTxnProcessor";
    private static final int SEGMENT_SIZE = 5;
    private static final int SNAPSHOT_TOPIC_PARTITIONS = 3;
    private PulsarService pulsarService = null;

    @Override
    @BeforeClass
    protected void setup() throws Exception {
        setUpBase(1, 1, null, 0);
        this.pulsarService = getPulsarServiceList().get(0);
        this.pulsarService.getConfig().setTransactionBufferSegmentedSnapshotEnabled(true);
        this.pulsarService.getConfig().setTransactionBufferSnapshotSegmentSize(8 + PROCESSOR_TOPIC.length()
                + SEGMENT_SIZE * 3);
        admin.topics().createNonPartitionedTopic(PROCESSOR_TOPIC);
        assertTrue(getSnapshotAbortedTxnProcessor(PROCESSOR_TOPIC) instanceof SnapshotSegmentAbortedTxnProcessorImpl);
    }

    @Override
    @AfterClass
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    /**
     * Test api:
     *   1. putAbortedTxnAndPosition
     *   2. checkAbortedTransaction
     *   3. takeAbortedTxnsSnapshot
     *   4. recoverFromSnapshot
     *   5. trimExpiredAbortedTxns
     * @throws Exception
     */
    @Test
    public void testPutAbortedTxnIntoProcessor() throws Exception {
        PersistentTopic persistentTopic = (PersistentTopic) pulsarService.getBrokerService()
                .getTopic(PROCESSOR_TOPIC, false).get().get();
        AbortedTxnProcessor processor = new SnapshotSegmentAbortedTxnProcessorImpl(persistentTopic);
        //1. prepare test data.
        //1.1 Put 10 aborted txn IDs to persistent two sealed segments.
        for (int i = 0; i < 10; i++) {
            TxnID txnID = new TxnID(0, i);
            Position position = PositionFactory.create(0, i);
            processor.putAbortedTxnAndPosition(txnID, position);
        }
        //1.2 Put 4 aborted txn IDs into the unsealed segment.
        for (int i = 10; i < 14; i++) {
            TxnID txnID = new TxnID(0, i);
            Position position = PositionFactory.create(0, i);
            processor.putAbortedTxnAndPosition(txnID, position);
        }
        //1.3 Verify the common data flow
        verifyAbortedTxnIDAndSegmentIndex(processor, 0, 14);
        //2. Take the latest snapshot and verify recover from snapshot
        AbortedTxnProcessor newProcessor = new SnapshotSegmentAbortedTxnProcessorImpl(persistentTopic);
        Position maxReadPosition = PositionFactory.create(0, 14);
        //2.1 Avoid update operation being canceled.
        waitTaskExecuteCompletely(processor);
        //2.2 take the latest snapshot
        processor.takeAbortedTxnsSnapshot(maxReadPosition).get();
        newProcessor.recoverFromSnapshot().get();
        //Verify the recovery data flow
        verifyAbortedTxnIDAndSegmentIndex(newProcessor, 0, 14);
        //3. Delete the ledgers and then verify the date.
        Field ledgersField = ManagedLedgerImpl.class.getDeclaredField("ledgers");
        ledgersField.setAccessible(true);
        @SuppressWarnings("unchecked")
        NavigableMap<Long, ManagedLedgerInfo.LedgerInfo> ledgers =
                (NavigableMap<Long, ManagedLedgerInfo.LedgerInfo>)
                        ledgersField.get(persistentTopic.getManagedLedger());
        ledgers.forEach((k, v) -> {
            ledgers.remove(k);
        });
        newProcessor.trimExpiredAbortedTxns();
        //4. Verify the two sealed segment will be deleted.
        Awaitility.await().untilAsserted(() -> verifyAbortedTxnIDAndSegmentIndex(newProcessor, 11, 4));
        processor.closeAsync().get(5, TimeUnit.SECONDS);
    }

    @Test(timeOut = 30_000)
    public void testTrimExpiredSegmentKeepsLaterRetainedAbort() throws Exception {
        String topicName = "persistent://" + NAMESPACE1 + "/retry-abort";
        PersistentTopic topic = (PersistentTopic) pulsarService.getBrokerService()
                .getTopic(topicName, true).get().orElseThrow();
        AbortedTxnProcessor processor = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
        try {
            long retainedLedger = topic.getManagedLedger().getLedgersInfo().firstKey();
            long expiredLedger = retainedLedger - 1;
            TxnID retained = new TxnID(1, 2);
            // Fill one expired segment with distinct transaction IDs. Duplicate abort IDs are ignored.
            long capacity = processor.generateSnapshotStats(true).segmentsStats.currentSegmentCapacity;
            assertThat(capacity).isPositive();
            for (int i = 0; i < capacity; i++) {
                processor.putAbortedTxnAndPosition(new TxnID(0, i), PositionFactory.create(expiredLedger, i));
            }
            processor.putAbortedTxnAndPosition(retained, PositionFactory.create(retainedLedger, 1));
            assertThat(processor.checkAbortedTransaction(retained)).isTrue();

            processor.trimExpiredAbortedTxns();
            assertThat(processor.checkAbortedTransaction(new TxnID(0, 0))).isFalse();
            assertThat(processor.checkAbortedTransaction(new TxnID(0, capacity - 1))).isFalse();
            assertThat(processor.checkAbortedTransaction(retained)).isTrue();
        } finally {
            processor.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @DataProvider
    public Object[][] snapshotReadOutcomes() {
        return new Object[][] {{"success"}, {"timeout"}, {"interrupt"}};
    }

    @Test(dataProvider = "snapshotReadOutcomes", timeOut = 30000)
    public void testRecoveryReleasesReadEntry(String outcome) throws Exception {
        String topicName = "persistent://" + NAMESPACE1 + "/snapshot-entry-" + outcome;
        admin.topics().createNonPartitionedTopic(topicName);
        PersistentTopic topic = (PersistentTopic) pulsarService.getBrokerService()
                .getTopic(topicName, false).get(5, TimeUnit.SECONDS).orElseThrow();
        SnapshotSegmentAbortedTxnProcessorImpl writer = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
        SnapshotSegmentAbortedTxnProcessorImpl reader = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
        PulsarMockBookKeeper bookKeeper = pulsarTestContexts.get(0).getMockBookKeeper();
        ClientConfigurationData clientConfig = ((PulsarClientImpl) pulsarService.getClient()).getConfiguration();
        long originalTimeout = clientConfig.getOperationTimeoutMs();
        CompletableFuture<LedgerEntries> readGate = new CompletableFuture<>();
        CompletableFuture<LedgerEntries> readStarted = new CompletableFuture<>();
        AtomicReference<ByteBuf> readBuffer = new AtomicReference<>();
        int retainedReferences = 0;
        ManagedLedgerConfig segmentConfig = null;
        long originalReadTimeout = 0;
        boolean readDelivered = false;
        try {
            Position position = topic.getManagedLedger().addEntry(new byte[] {1});
            int segmentCapacity = (pulsarService.getConfig().getTransactionBufferSnapshotSegmentSize()
                    - 8 - topicName.length()) / 3;
            for (int i = 0; i < segmentCapacity; i++) {
                writer.putAbortedTxnAndPosition(new TxnID(0, i), position);
            }
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(writer.takeAbortedTxnsSnapshot(position).handle((ignored, error) -> error)
                            .get(5, TimeUnit.SECONDS)).isNull());
            String segmentTopicName = "persistent://" + NAMESPACE1 + "/"
                    + SystemTopicNames.TRANSACTION_BUFFER_SNAPSHOT_SEGMENTS;
            PersistentTopic segmentTopic = (PersistentTopic) pulsarService.getBrokerService()
                    .getTopic(segmentTopicName, false).get(5, TimeUnit.SECONDS).orElseThrow();
            segmentConfig = segmentTopic.getManagedLedger().getConfig();
            originalReadTimeout = segmentConfig.getReadEntryTimeoutSeconds();
            segmentConfig.setReadEntryTimeoutSeconds(0);
            pulsarService.getBrokerService().getManagedLedgerFactoryForTopic(TopicName.get(segmentTopicName))
                    .get(5, TimeUnit.SECONDS).getEntryCacheManager()
                    .getEntryCache(segmentTopic.getManagedLedger()).clear();
            long segmentLedgerId = segmentTopic.getManagedLedger().getLedgersInfo().lastKey();
            bookKeeper.setReadHandleInterceptor((ledgerId, first, last, entries) -> {
                if (ledgerId == segmentLedgerId) {
                    readBuffer.set(entries.getEntry(first).getEntryBuffer());
                    readStarted.complete(entries);
                    return readGate;
                }
                return CompletableFuture.completedFuture(entries);
            });
            Thread recoveryThread = pulsarService.getTransactionSnapshotRecoverExecutorProvider()
                    .chooseThread(TopicName.get(topicName).getNamespace())
                    .submit(Thread::currentThread).get(5, TimeUnit.SECONDS);
            clientConfig.setOperationTimeoutMs(outcome.equals("timeout") ? 500 : 5_000);
            CompletableFuture<Position> recovery = reader.recoverFromSnapshot();
            LedgerEntries entries = readStarted.get(5, TimeUnit.SECONDS);
            retainedReferences = readBuffer.get().refCnt() - 1;
            if (outcome.equals("success")) {
                readGate.complete(entries);
                assertThat(recovery.get(5, TimeUnit.SECONDS)).isEqualTo(position);
            } else {
                if (outcome.equals("interrupt")) {
                    recoveryThread.interrupt();
                }
                assertThatThrownBy(() -> recovery.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(
                        outcome.equals("timeout") ? TimeoutException.class : InterruptedException.class);
                readGate.complete(entries);
            }
            readDelivered = true;
            int expectedReferences = retainedReferences;
            Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(readBuffer.get().refCnt()).as("The abandoned read must release its Entry")
                            .isEqualTo(expectedReferences));
        } finally {
            bookKeeper.setReadHandleInterceptor(null);
            clientConfig.setOperationTimeoutMs(originalTimeout);
            if (segmentConfig != null) {
                segmentConfig.setReadEntryTimeoutSeconds(originalReadTimeout);
            }
            if (readStarted.isDone()) {
                readGate.complete(readStarted.join());
            }
            reader.closeAsync().get(5, TimeUnit.SECONDS);
            writer.closeAsync().get(5, TimeUnit.SECONDS);
            // Also clean up the leaked read reference when running this regression against unpatched code.
            ByteBuf buffer = readBuffer.get();
            if (readDelivered && buffer != null && buffer.refCnt() > retainedReferences) {
                buffer.release(buffer.refCnt() - retainedReferences);
            }
        }
    }

    private void waitTaskExecuteCompletely(AbortedTxnProcessor processor) throws Exception {
        Field workerField = SnapshotSegmentAbortedTxnProcessorImpl.class.getDeclaredField("persistentWorker");
        workerField.setAccessible(true);
        SnapshotSegmentAbortedTxnProcessorImpl.PersistentWorker persistentWorker =
                (SnapshotSegmentAbortedTxnProcessorImpl.PersistentWorker) workerField.get(processor);
        Field taskQueueField = SnapshotSegmentAbortedTxnProcessorImpl.PersistentWorker.class
                .getDeclaredField("taskQueue");
        taskQueueField.setAccessible(true);
        Queue<?> queue = (Queue<?>) taskQueueField.get(persistentWorker);
        Awaitility.await().untilAsserted(() -> assertEquals(queue.size(), 0));
    }

    private void verifyAbortedTxnIDAndSegmentIndex(AbortedTxnProcessor processor, int begin, int txnIdSize)
            throws Exception {
        //Verify the checking of the aborted txn IDs
        for (int i = begin; i < txnIdSize; i++) {
            Assert.assertTrue(processor.checkAbortedTransaction(new TxnID(0, i)));
        }
        //Verify there are 2 sealed segment and the unsealed segment size is 4.
        Field unsealedSegmentField = SnapshotSegmentAbortedTxnProcessorImpl.class
                .getDeclaredField("unsealedTxnIds");
        Field indexField = SnapshotSegmentAbortedTxnProcessorImpl.class
                .getDeclaredField("segmentIndex");
        unsealedSegmentField.setAccessible(true);
        indexField.setAccessible(true);
        @SuppressWarnings("unchecked")
        LinkedList<TxnID> unsealedSegment = (LinkedList<TxnID>) unsealedSegmentField.get(processor);
        @SuppressWarnings("unchecked")
        LinkedMap<Position, TxnID> indexes = (LinkedMap<Position, TxnID>) indexField.get(processor);
        assertEquals(unsealedSegment.size(), txnIdSize % SEGMENT_SIZE);
        assertEquals(indexes.size(), txnIdSize / SEGMENT_SIZE);
    }

    // Verify the update index future can be completed when the queue has other tasks.
    @Test
    public void testFuturesCanCompleteWhenItIsCanceled() throws Exception {
        PersistentTopic persistentTopic = (PersistentTopic) pulsarService.getBrokerService()
                .getTopic(PROCESSOR_TOPIC, false).get().get();
        AbortedTxnProcessor processor = new SnapshotSegmentAbortedTxnProcessorImpl(persistentTopic);
        Field workerField = SnapshotSegmentAbortedTxnProcessorImpl.class.getDeclaredField("persistentWorker");
        workerField.setAccessible(true);
        SnapshotSegmentAbortedTxnProcessorImpl.PersistentWorker persistentWorker =
                (SnapshotSegmentAbortedTxnProcessorImpl.PersistentWorker) workerField.get(processor);
        Field taskQueueField = SnapshotSegmentAbortedTxnProcessorImpl.PersistentWorker.class
                .getDeclaredField("taskQueue");
        taskQueueField.setAccessible(true);
        Supplier<?> task = CompletableFuture::new;
        @SuppressWarnings({"unchecked", "rawtypes"})
        Queue<Object> queue = (Queue) taskQueueField.get(persistentWorker);
        queue.add(new MutablePair<>(SnapshotSegmentAbortedTxnProcessorImpl.PersistentWorker.OperationType.WriteSegment,
                new MutablePair<>(new CompletableFuture<>(), task)));
        try {
            processor.takeAbortedTxnsSnapshot(PositionFactory.create(1, 10)).get(2, TimeUnit.SECONDS);
            fail("The update index operation should fail.");
        } catch (Exception e) {
            Assert.assertTrue(e.getCause() instanceof BrokerServiceException.ServiceUnitNotReadyException);
        } finally {
            processor.closeAsync().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void testClearSnapshotSegments() throws Exception {
        PersistentTopic persistentTopic = (PersistentTopic) pulsarService.getBrokerService()
                .getTopic(PROCESSOR_TOPIC, false).get().get();
        AbortedTxnProcessor processor = new SnapshotSegmentAbortedTxnProcessorImpl(persistentTopic);
        //1. Write two snapshot segment.
        for (int j = 0; j < SEGMENT_SIZE * 2; j++) {
            TxnID txnID = new TxnID(0, j);
            Position position = PositionFactory.create(0, j);
            processor.putAbortedTxnAndPosition(txnID, position);
        }
        Awaitility.await().untilAsserted(() -> verifySnapshotSegmentsSize(PROCESSOR_TOPIC, 2));
        //2. Close index writer, making the index can not be updated.
        Field field = SnapshotSegmentAbortedTxnProcessorImpl.class.getDeclaredField("persistentWorker");
        field.setAccessible(true);
        SnapshotSegmentAbortedTxnProcessorImpl.PersistentWorker worker =
                (SnapshotSegmentAbortedTxnProcessorImpl.PersistentWorker) field.get(processor);
        Field indexWriteFutureField = SnapshotSegmentAbortedTxnProcessorImpl
                .PersistentWorker.class.getDeclaredField("snapshotIndexWriter");
        indexWriteFutureField.setAccessible(true);
        ReferenceCountedWriter<TransactionBufferSnapshotIndexes> snapshotIndexWriter =
                (ReferenceCountedWriter<TransactionBufferSnapshotIndexes>) indexWriteFutureField.get(worker);
        snapshotIndexWriter.release();
        // After release, the writer should be closed, call close method again to make sure the writer was closed.
        snapshotIndexWriter.getFuture().get().close();
        //3. Use new transaction IDs to write a third segment that will fail to update indexes.
        for (int j = SEGMENT_SIZE * 2; j < SEGMENT_SIZE * 3; j++) {
            TxnID txnID = new TxnID(0, j);
            Position position = PositionFactory.create(0, j);
            processor.putAbortedTxnAndPosition(txnID, position);
        }
        //4. Wait writing segment completed.
        Awaitility.await().untilAsserted(() -> verifySnapshotSegmentsSize(PROCESSOR_TOPIC, 3));
        //5. Clear all the snapshot segments and indexes.
        try {
            processor.clearAbortedTxnSnapshot().get();
            //Failed to clear index due to the index writer is closed.
            Assert.fail();
        } catch (Exception ignored) {
        }
        //6. Do compaction and wait it completed.
        TopicName segmentTopicName  = NamespaceEventsSystemTopicFactory.getSystemTopicName(
                TopicName.get(PROCESSOR_TOPIC).getNamespaceObject(),
                EventType.TRANSACTION_BUFFER_SNAPSHOT_SEGMENTS);
        TopicName indexTopicName  = NamespaceEventsSystemTopicFactory.getSystemTopicName(
                TopicName.get(PROCESSOR_TOPIC).getNamespaceObject(),
                EventType.TRANSACTION_BUFFER_SNAPSHOT_INDEXES);
        doCompaction(segmentTopicName);
        doCompaction(indexTopicName);
        //7. Verify the snapshot segments and index after clearing.
        verifySnapshotSegmentsSize(PROCESSOR_TOPIC, 0);
        verifySnapshotSegmentsIndexSize(PROCESSOR_TOPIC, 1);
        processor.closeAsync().get(5, TimeUnit.SECONDS);
    }

    @Test
    public void testTxnSegmentStats() throws Exception {
        // Set up test environment
        String namespace = TENANT + "/testTxnSegmentStats";
        String topic = "persistent://" + namespace + "/testTxnSegmentStats";
        this.pulsarService.getConfig().setTransactionBufferSnapshotSegmentSize(8 + topic.length() + SEGMENT_SIZE * 3);

        // Create necessary resources
        Transactions transactions = admin.transactions();
        admin.namespaces().createNamespace(namespace);
        admin.topics().createNonPartitionedTopic(topic);

        // Prepare topic, producer, and consumer
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topic).subscriptionName("my-sub").subscribe();

        // Record the start time of the test
        long testStartTime = System.currentTimeMillis();

        Transaction transaction = null;
        // Send messages with transactions and abort them
        for (int i = 0; i < SEGMENT_SIZE; i++) {
            transaction = pulsarClient.newTransaction()
                    .withTransactionTimeout(5, TimeUnit.HOURS).build().get();
            producer.newMessage(transaction).send();
            transaction.abort().get();
        }

        Transaction txn = pulsarClient.newTransaction().withTransactionTimeout(5, TimeUnit.HOURS).build().get();
        producer.newMessage(txn).send();
        txn.abort().get();

        // Get the transaction buffer stats without segment stats
        TransactionBufferStats statsWithoutSegmentStats = transactions
                .getTransactionBufferStats(topic, false, false);
        assertNotNull(statsWithoutSegmentStats);
        assertNotNull(statsWithoutSegmentStats.segmentsStats);
        assertNull(statsWithoutSegmentStats.segmentsStats.segmentStats);
        assertEquals(statsWithoutSegmentStats.snapshotType, AbortedTxnProcessor.SnapshotType.Segment.toString());

        // Verify the segment stats
        assertEquals(statsWithoutSegmentStats.segmentsStats.segmentsSize, 1L);
        assertEquals(statsWithoutSegmentStats.segmentsStats.unsealedAbortTxnIDSize, 1L);
        assertEquals(statsWithoutSegmentStats.segmentsStats.currentSegmentCapacity, SEGMENT_SIZE);
        assertEquals(statsWithoutSegmentStats.totalAbortedTransactions, SEGMENT_SIZE + 1);
        assertTrue(statsWithoutSegmentStats.segmentsStats.lastTookSnapshotSegmentTimestamp >= testStartTime);

        // Get the transaction buffer stats with segment stats
        TransactionBufferStats statsWithSegmentStats = transactions
                .getTransactionBufferStats(topic, false, true);
        assertNotNull(statsWithSegmentStats);
        assertNotNull(statsWithSegmentStats.segmentsStats.segmentStats);

        // Verify if the segment stats are present when requested
        assertEquals(statsWithSegmentStats.segmentsStats.segmentStats.size(), 1);
        assertEquals(statsWithSegmentStats.segmentsStats.segmentStats.get(0).lastTxnID,
                transaction.getTxnID().toString());

        // Verify multiple segments
        for (int i = 0; i < SEGMENT_SIZE * 3; i++) {
            transaction = pulsarClient.newTransaction()
                    .withTransactionTimeout(5, TimeUnit.HOURS).build().get();
            producer.newMessage(transaction).send();
            transaction.abort().get();
        }
        statsWithSegmentStats = transactions.getTransactionBufferStats(topic, false, true);

        // Verify the segment stats
        assertEquals(statsWithSegmentStats.segmentsStats.segmentsSize, 4L);
        assertEquals(statsWithSegmentStats.segmentsStats.unsealedAbortTxnIDSize, 1L);
        assertEquals(statsWithSegmentStats.totalAbortedTransactions, SEGMENT_SIZE * 4 + 1);

        // Reset the configuration
        this.pulsarService.getConfig()
                .setTransactionBufferSnapshotSegmentSize(8 + PROCESSOR_TOPIC.length() + SEGMENT_SIZE * 3);
    }

    private void verifySnapshotSegmentsSize(String topic, int size) throws Exception {
        SystemTopicClient.Reader<TransactionBufferSnapshotSegment> reader =
                pulsarService.getTransactionBufferSnapshotServiceFactory()
                        .getTxnBufferSnapshotSegmentService()
                        .createReader(TopicName.get(topic)).get();
        int segmentCount = 0;
        while (reader.hasMoreEvents()) {
            @Cleanup("release")
            Message<TransactionBufferSnapshotSegment> message = reader.readNextAsync()
                    .get(5, TimeUnit.SECONDS);
            if (topic.equals(message.getValue().getTopicName())) {
                segmentCount++;
            }
        }
        assertEquals(segmentCount, size);
    }

    private void verifySnapshotSegmentsIndexSize(String topic, int size) throws Exception {
        SystemTopicClient.Reader<TransactionBufferSnapshotIndexes> reader =
                pulsarService.getTransactionBufferSnapshotServiceFactory()
                        .getTxnBufferSnapshotIndexService()
                        .createReader(TopicName.get(topic)).get();
        int indexCount = 0;
        while (reader.hasMoreEvents()) {
            @Cleanup("release")
            Message<TransactionBufferSnapshotIndexes> message = reader.readNextAsync()
                    .get(5, TimeUnit.SECONDS);
            if (topic.equals(message.getValue().getTopicName())) {
                indexCount++;
            }
            System.out.printf("message.getValue().getTopicName() :" + message.getValue().getTopicName());
        }
        assertEquals(indexCount, size);
    }

    private void doCompaction(TopicName topic) throws Exception {
        PersistentTopic snapshotTopic = (PersistentTopic) pulsarService.getBrokerService()
                .getTopic(topic.toString(), false).get().get();
        Field field = PersistentTopic.class.getDeclaredField("currentCompaction");
        field.setAccessible(true);
        snapshotTopic.triggerCompaction();
        @SuppressWarnings("unchecked")
        CompletableFuture<Long> compactionFuture = (CompletableFuture<Long>) field.get(snapshotTopic);
        org.awaitility.Awaitility.await().untilAsserted(() -> assertTrue(compactionFuture.isDone()));
    }

    /**
     * This test verifies the compatibility of the transaction buffer segmented snapshot feature
     * when enabled on an existing topic.
     * It performs the following steps:
     * 1. Creates a topic with segmented snapshot disabled.
     * 2. Sends 10 messages without using transactions.
     * 3. Sends 10 messages using transactions and aborts them.
     * 4. Sends 10 messages without using transactions.
     * 5. Verifies that only the non-transactional messages are received.
     * 6. Enables the segmented snapshot feature and sets the snapshot segment size.
     * 7. Unloads the topic.
     * 8. Sends a new message using a transaction and aborts it.
     * 9. Verifies that the topic has exactly one segment.
     * 10. Re-subscribes the consumer and re-verifies that only the non-transactional messages are received.
     */
    @Test
    public void testSnapshotProcessorUpgrade() throws Exception {
        String nameSpace2 = TENANT + "/ns2";
        admin.namespaces().createNamespace(nameSpace2);
        this.pulsarService = getPulsarServiceList().get(0);
        this.pulsarService.getConfig().setTransactionBufferSegmentedSnapshotEnabled(false);

        // Create a topic, send 10 messages without using transactions, and send 10 messages using transactions.
        // Abort these transactions and verify the data.
        final String topicName = "persistent://" + nameSpace2 + "/testSnapshotProcessorUpgrade";
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName)
                .subscriptionName("test-sub").subscribe();

        assertTrue(getSnapshotAbortedTxnProcessor(topicName) instanceof SingleSnapshotAbortedTxnProcessorImpl);
        // Send 10 messages without using transactions
        for (int i = 0; i < 10; i++) {
            producer.send(("test-message-" + i).getBytes());
        }

        // Send 10 messages using transactions and abort them
        for (int i = 0; i < 10; i++) {
            Transaction txn = pulsarClient.newTransaction()
                    .withTransactionTimeout(5, TimeUnit.SECONDS)
                    .build().get();
            producer.newMessage(txn).value(("test-txn-message-" + i).getBytes()).sendAsync();
            txn.abort().get();
        }

        // Send 10 messages without using transactions
        for (int i = 10; i < 20; i++) {
            producer.send(("test-message-" + i).getBytes());
        }

        // Verify the data
        for (int i = 0; i < 20; i++) {
            Message<byte[]> msg = consumer.receive(5, TimeUnit.SECONDS);
            assertEquals("test-message-" + i, new String(msg.getData()));
        }

        // Enable segmented snapshot
        this.pulsarService.getConfig().setTransactionBufferSegmentedSnapshotEnabled(true);
        this.pulsarService.getConfig().setTransactionBufferSnapshotSegmentSize(8 + PROCESSOR_TOPIC.length()
                + SEGMENT_SIZE * 3);

        // Unload the topic
        admin.topics().unload(topicName);
        assertTrue(getSnapshotAbortedTxnProcessor(topicName) instanceof SnapshotSegmentAbortedTxnProcessorImpl);

        // Sends a new message using a transaction and aborts it.
        Transaction txn = pulsarClient.newTransaction()
                .withTransactionTimeout(5, TimeUnit.SECONDS)
                .build().get();
        producer.newMessage(txn).value("test-message-new".getBytes()).send();
        txn.abort().get();

        // Verifies that the topic has exactly one segment.
        Awaitility.await().untilAsserted(() -> {
            String segmentTopic = "persistent://" + nameSpace2 + "/"
                    + SystemTopicNames.TRANSACTION_BUFFER_SNAPSHOT_SEGMENTS;
            TopicStats topicStats = admin.topics().getStats(segmentTopic);
            assertEquals(1, topicStats.getMsgInCounter());
        });

        // Re-subscribes the consumer and re-verifies that only the non-transactional messages are received.
        consumer.close();
        consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName("test-sub").subscribe();
        for (int i = 0; i < 20; i++) {
            Message<byte[]> msg = consumer.receive(5, TimeUnit.SECONDS);
            assertEquals("test-message-" + i, new String(msg.getData()));
        }
    }

    @DataProvider
    public Object[][] downgradeSegmentCapacity() {
        return new Object[][] { {1}, {5} };
    }

    @Test(dataProvider = "downgradeSegmentCapacity", timeOut = 60_000)
    public void testSnapshotProcessorDowngrade(int segmentCapacity) throws Exception {
        String namespace = TENANT + "/downgrade-" + segmentCapacity;
        admin.namespaces().createNamespace(namespace);
        admin.namespaces().setRetention(namespace, new RetentionPolicies(60, 100));
        String partitionedTopic = "persistent://" + namespace + "/partitioned-topic";
        admin.topics().createPartitionedTopic(partitionedTopic, 2);
        String topic = partitionedTopic + "-partition-0";
        var config = pulsarService.getConfig();
        boolean originalMode = config.isTransactionBufferSegmentedSnapshotEnabled();
        int originalSize = config.getTransactionBufferSnapshotSegmentSize();
        try {
            config.setTransactionBufferSegmentedSnapshotEnabled(true);
            config.setTransactionBufferSnapshotSegmentSize(8 + topic.length() + 3 * segmentCapacity);
            Transaction aborted = pulsarClient.newTransaction().build().get();
            Transaction ongoing = pulsarClient.newTransaction().build().get();
            try (Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).create()) {
                producer.newMessage(aborted).value(new byte[]{1}).send();
                aborted.abort().get();
                producer.newMessage(ongoing).value(new byte[]{2}).send();
            }
            var executor = pulsarService.getTransactionSnapshotRecoverExecutorProvider().chooseThread(namespace);
            var services = pulsarService.getTransactionBufferSnapshotServiceFactory();
            Awaitility.await().untilAsserted(() -> {
                var index = executor.submit(() -> services.getTxnBufferSnapshotIndexService()
                        .getTableView(executor).readLatest(topic)).get();
                assertNotNull(index);
                assertEquals(segmentCapacity == 1 ? 1 : 0, index.getIndexList().size());
                assertEquals(segmentCapacity == 1 ? 0 : 1, index.getSnapshot().getAborts().size());
            });
            Position expectedCheckpoint = getPersistentTopic(topic).getTransactionBuffer().getMaxReadPosition();
            admin.topics().unload(topic);
            config.setTransactionBufferSegmentedSnapshotEnabled(false);
            if (segmentCapacity == 1) {
                verifyDowngradeWriteFailure(topic, aborted, ongoing);
            }
            verifyDowngradedTransactions(topic, aborted, ongoing);
            Awaitility.await().untilAsserted(() -> {
                var snapshot = executor.submit(() -> services.getTxnBufferSnapshotService()
                        .getTableView(executor).readLatest(topic)).get();
                assertNotNull(snapshot);
                assertEquals(1, snapshot.getAborts().size());
                assertEquals(expectedCheckpoint, PositionFactory.create(snapshot.getMaxReadPositionLedgerId(),
                        snapshot.getMaxReadPositionEntryId()));
            });

            admin.topics().unload(topic);
            verifyDowngradedTransactions(topic, aborted, ongoing);
            ongoing.commit().get();
            // A segmented index in the same namespace belongs only to its physical partition.
            String sibling = partitionedTopic + "-partition-1";
            admin.topics().unload(sibling);
            PersistentTopic unused = (PersistentTopic) pulsarService.getBrokerService()
                    .getTopic(sibling, true).get().orElseThrow();
            unused.checkIfTransactionBufferRecoverCompletely().get();
            assertEquals("NoSnapshot", unused.getTransactionBuffer().getStats(false, false).state);
        } finally {
            config.setTransactionBufferSegmentedSnapshotEnabled(originalMode);
            config.setTransactionBufferSnapshotSegmentSize(originalSize);
        }
    }

    private void verifyDowngradeWriteFailure(String topic, Transaction aborted, Transaction ongoing)
            throws Exception {
        var writer = pulsarService.getTransactionBufferSnapshotServiceFactory().getTxnBufferSnapshotService()
                .getReferenceWriter(TopicName.get(topic).getNamespaceObject());
        try {
            writer.getFuture().get().close();
            // A closed writer must not prevent loading the topic, even on successive replays.
            for (int i = 0; i < 2; i++) {
                verifyDowngradedTransactions(topic, aborted, ongoing);
                admin.topics().unload(topic);
            }
        } finally {
            writer.release();
        }
    }

    private void verifyDowngradedTransactions(String topic, Transaction aborted, Transaction ongoing)
            throws Exception {
        PersistentTopic reloaded = getPersistentTopic(topic);
        reloaded.checkIfTransactionBufferRecoverCompletely().get();
        assertTrue(reloaded.isTxnAborted(aborted.getTxnID(), null));
        assertTrue(reloaded.getTransactionBuffer().isTxnOngoing(ongoing.getTxnID()));
    }

    /**
     * This test verifies that when the segmented snapshot feature is enabled, creating a new topic
     * does not create a __transaction_buffer_snapshot topic in the same namespace.
     * The test performs the following steps:
     * 1. Enable the segmented snapshot feature.
     * 2. Create a new namespace.
     * 3. Create a new topic in the namespace.
     * 4. Check that the __transaction_buffer_snapshot topic is not created in the same namespace.
     * 5. Destroy the namespace after the test.
     */
    @Test
    public void testSegmentedSnapshotWithoutCreatingOldSnapshotTopic() throws Exception {
        // Enable the segmented snapshot feature
        pulsarService = getPulsarServiceList().get(0);
        pulsarService.getConfig().setTransactionBufferSegmentedSnapshotEnabled(true);

        // Create a new namespace
        String namespaceName = "tnx/testSegmentedSnapshotWithoutCreatingOldSnapshotTopic";
        admin.namespaces().createNamespace(namespaceName);

        // Create a new topic in the namespace
        String topicName = "persistent://" + namespaceName + "/newTopic";
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.close();
        assertTrue(getSnapshotAbortedTxnProcessor(topicName) instanceof SnapshotSegmentAbortedTxnProcessorImpl);
        // Check that the __transaction_buffer_snapshot topic is not created in the same namespace
        String transactionBufferSnapshotTopic = "persistent://" + namespaceName + "/"
                + SystemTopicNames.TRANSACTION_BUFFER_SNAPSHOT;
        try {
            admin.topics().getStats(transactionBufferSnapshotTopic);
            fail("The __transaction_buffer_snapshot topic should not exist");
        } catch (PulsarAdminException e) {
            assertEquals(e.getStatusCode(), 404);
        }

        // Destroy the namespace after the test
        admin.namespaces().deleteNamespace(namespaceName, true);
    }

    @DataProvider
    public Object[][] sealedSegments() {
        return new Object[][] {{0}, {2}};
    }

    @Test(dataProvider = "sealedSegments", timeOut = 60_000)
    public void testRecoverFromPartitionedSegmentsTopic(int segments) throws Exception {
        pulsarService = getPulsarServiceList().get(0);
        pulsarService.getConfig().setTransactionBufferSegmentedSnapshotEnabled(true);
        String namespace = TENANT + "/partitionedSegments" + segments;
        String topicName = "persistent://" + namespace + "/topic";
        createTopicWithPartitionedAutoCreation(namespace, topicName);
        AbortedTxnProcessor processor = getSnapshotAbortedTxnProcessor(topicName);
        int segmentCapacity = (int) processor.generateSnapshotStats(false).segmentsStats.currentSegmentCapacity;
        assertThat(segmentCapacity).isGreaterThan(1);
        int abortedTxns = segments * segmentCapacity + 1;
        sendNormalAndAbortedMessages(topicName, abortedTxns);

        // Wait until the segments and an index that contains all of them are stored.
        Awaitility.await().untilAsserted(() -> {
            assertThat(processor.generateSnapshotStats(false).segmentsStats.segmentsSize).isEqualTo(segments);
            assertThat(processor.takeAbortedTxnsSnapshot(getPersistentTopic(topicName).getMaxReadPosition())
                    .handle((ignored, error) -> error).get(5, TimeUnit.SECONDS)).isNull();
        });
        String segmentsTopicName = "persistent://" + namespace + "/"
                + SystemTopicNames.TRANSACTION_BUFFER_SNAPSHOT_SEGMENTS;
        assertThat(admin.topics().getPartitionedTopicMetadata(segmentsTopicName).partitions)
                .isEqualTo(SNAPSHOT_TOPIC_PARTITIONS);
        List<String> segmentPartitions = getSegmentPartitions(segmentsTopicName);
        assertThat(segmentPartitions).as("segments in different partitions")
                .hasSize(segments).doesNotHaveDuplicates();

        admin.topics().unload(topicName);
        assertOnlyNormalMessageIsReceived(topicName);
        TransactionBufferStats stats = getSnapshotAbortedTxnProcessor(topicName).generateSnapshotStats(false);
        assertThat(stats.totalAbortedTransactions).isEqualTo(abortedTxns);
        assertThat(stats.segmentsStats.segmentsSize).isEqualTo(segments);
        // A ledger can be opened by its id through any partition, so a successful recovery doesn't show that the
        // segments were read from their own partitions.
        assertThat(getPartitionsOpenedByRecovery(topicName)).as("partitions opened by the recovery")
                .isEqualTo(segmentPartitions);
    }

    @Test(timeOut = 60_000)
    public void testSnapshotProcessorUpgradeWithPartitionedSnapshotTopic() throws Exception {
        pulsarService = getPulsarServiceList().get(0);
        pulsarService.getConfig().setTransactionBufferSegmentedSnapshotEnabled(false);
        String namespace = TENANT + "/partitionedOldSnapshot";
        String topicName = "persistent://" + namespace + "/topic";
        createTopicWithPartitionedAutoCreation(namespace, topicName);
        AbortedTxnProcessor processor = getSnapshotAbortedTxnProcessor(topicName);
        assertThat(processor).isInstanceOf(SingleSnapshotAbortedTxnProcessorImpl.class);
        sendNormalAndAbortedMessages(topicName, 1);

        // Wait until a snapshot is stored.
        Awaitility.await().untilAsserted(() ->
                assertThat(processor.generateSnapshotStats(false).lastSnapshotTimestamps).isPositive());
        assertThat(admin.topics().getPartitionedTopicMetadata("persistent://" + namespace + "/"
                + SystemTopicNames.TRANSACTION_BUFFER_SNAPSHOT).partitions).isEqualTo(SNAPSHOT_TOPIC_PARTITIONS);

        pulsarService.getConfig().setTransactionBufferSegmentedSnapshotEnabled(true);
        admin.topics().unload(topicName);
        assertOnlyNormalMessageIsReceived(topicName);
        assertThat(getSnapshotAbortedTxnProcessor(topicName))
                .isInstanceOf(SnapshotSegmentAbortedTxnProcessorImpl.class);
    }

    /** Returns the partitions to which the segments of a single topic were written, in the order of the segments. */
    private List<String> getSegmentPartitions(String segmentsTopicName) throws Exception {
        TreeMap<String, String> partitions = new TreeMap<>();
        @Cleanup
        Reader<byte[]> reader = pulsarClient.newReader().topic(segmentsTopicName)
                .startMessageId(MessageId.earliest).create();
        while (reader.hasMessageAvailable()) {
            Message<byte[]> segment = reader.readNext(5, TimeUnit.SECONDS);
            assertThat(segment).isNotNull();
            partitions.put(segment.getKey(), segment.getTopicName());
        }
        return List.copyOf(partitions.values());
    }

    /** Recovers the snapshot of the topic with a new processor, and returns the partitions it opened, in order. */
    private List<String> getPartitionsOpenedByRecovery(String topicName) throws Exception {
        ManagedLedgerFactory managedLedgerFactory = mock(ManagedLedgerFactory.class,
                delegatesTo(pulsarService.getDefaultManagedLedgerFactory()));
        BrokerService brokerService = mock(BrokerService.class, delegatesTo(pulsarService.getBrokerService()));
        doReturn(CompletableFuture.completedFuture(managedLedgerFactory))
                .when(brokerService).getManagedLedgerFactoryForTopic(any());
        PersistentTopic topic = mock(PersistentTopic.class, delegatesTo(getPersistentTopic(topicName)));
        doReturn(brokerService).when(topic).getBrokerService();
        AbortedTxnProcessor processor = new SnapshotSegmentAbortedTxnProcessorImpl(topic);
        try {
            processor.recoverFromSnapshot().get(10, TimeUnit.SECONDS);
        } finally {
            processor.closeAsync().get(5, TimeUnit.SECONDS);
        }
        ArgumentCaptor<String> names = ArgumentCaptor.forClass(String.class);
        verify(managedLedgerFactory, atLeast(0))
                .asyncOpenReadOnlyManagedLedger(names.capture(), any(), any(), any());
        return names.getAllValues().stream().map(TopicName::fromPersistenceNamingEncoding).toList();
    }

    private void createTopicWithPartitionedAutoCreation(String namespace, String topicName) throws Exception {
        admin.namespaces().createNamespace(namespace);
        admin.namespaces().setAutoTopicCreation(namespace, AutoTopicCreationOverride.builder()
                .allowAutoTopicCreation(true)
                .topicType(TopicType.PARTITIONED.toString())
                .defaultNumPartitions(SNAPSHOT_TOPIC_PARTITIONS)
                .build());
        admin.topics().createNonPartitionedTopic(topicName);
        admin.topics().createSubscription(topicName, "sub", MessageId.earliest);
    }

    private void sendNormalAndAbortedMessages(String topicName, int abortedTxns) throws Exception {
        @Cleanup
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topicName).create();
        producer.send("normal".getBytes());
        for (int i = 0; i < abortedTxns; i++) {
            Transaction txn = pulsarClient.newTransaction()
                    .withTransactionTimeout(30, TimeUnit.SECONDS)
                    .build().get();
            producer.newMessage(txn).value(("aborted-" + i).getBytes()).send();
            txn.abort().get();
        }
    }

    private void assertOnlyNormalMessageIsReceived(String topicName) throws Exception {
        @Cleanup
        Consumer<byte[]> consumer = pulsarClient.newConsumer().topic(topicName).subscriptionName("sub").subscribe();
        Message<byte[]> message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).isNotNull();
        assertThat(new String(message.getData())).isEqualTo("normal");
        assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
    }

    private AbortedTxnProcessor getSnapshotAbortedTxnProcessor(String topicName) {
        PersistentTopic persistentTopic = getPersistentTopic(topicName);
        return WhiteboxImpl.getInternalState(persistentTopic.getTransactionBuffer(), "snapshotAbortedTxnProcessor");
    }

    private PersistentTopic getPersistentTopic(String topicName) {
        for (PulsarService pulsar : getPulsarServiceList()) {
            CompletableFuture<Optional<Topic>> future =
                    pulsar.getBrokerService().getTopic(topicName, false);
            if (future == null) {
                continue;
            }
            return (PersistentTopic) future.join().get();
        }
        throw new NullPointerException("topic[" + topicName +  "] not found");
    }
}
