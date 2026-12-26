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
package org.apache.pulsar.broker.transaction.buffer.impl;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferProvider;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.TopicMessageIdImpl;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TopicTransactionBufferLastDispatchablePositionTest extends SharedPulsarBaseTest {

    @Test(timeOut = 60_000)
    public void testGetLastMessageIdDuringFirstSnapshotIsNotCached() throws Exception {
        String topic = newTopicName();
        CompletableFuture<Void> firstSnapshot = new CompletableFuture<>();
        AbortedTxnProcessor processor = mock(AbortedTxnProcessor.class);
        when(processor.recoverFromSnapshot()).thenReturn(CompletableFuture.completedFuture(null));
        when(processor.takeAbortedTxnsSnapshot(any())).thenReturn(firstSnapshot);
        when(processor.clearAbortedTxnSnapshot()).thenReturn(CompletableFuture.completedFuture(null));
        when(processor.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        TransactionBufferProvider originalProvider = getPulsar().getTransactionBufferProvider();
        getPulsar().setTransactionBufferProvider(originTopic -> {
            if (!originTopic.getName().equals(topic)) {
                return originalProvider.newTransactionBuffer(originTopic);
            }
            return new TopicTransactionBuffer((PersistentTopic) originTopic, processor,
                    AbortedTxnProcessor.SnapshotType.Single);
        });
        Transaction txn = null;
        try {
            @Cleanup
            PulsarClient client = PulsarClient.builder()
                    .serviceUrl(getBrokerServiceUrl())
                    .enableTransaction(true)
                    .build();
            MessageIdImpl lastNormalMessageId = null;
            try (Producer<String> producer = client.newProducer(Schema.STRING)
                    .topic(topic)
                    .enableBatching(false)
                    .create()) {
                for (int i = 0; i < 3; i++) {
                    lastNormalMessageId = (MessageIdImpl) producer.send("normal-" + i);
                }
            }
            // Unload and reload to clear the topic's cached last dispatchable position.
            admin.topics().unload(topic);
            PersistentTopic persistentTopic = (PersistentTopic) getTopic(topic, false)
                    .get(10, TimeUnit.SECONDS).orElseThrow();
            TopicTransactionBuffer transactionBuffer = (TopicTransactionBuffer) persistentTopic.getTransactionBuffer();
            Awaitility.await().untilAsserted(() -> Assert.assertEquals(transactionBuffer.getState(),
                    TopicTransactionBufferState.State.NoSnapshot));

            @Cleanup
            Producer<String> producer = client.newProducer(Schema.STRING)
                    .topic(topic)
                    .enableBatching(false)
                    .create();
            @Cleanup
            Consumer<String> consumer = client.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName("sub")
                    .subscribe();

            txn = client.newTransaction()
                    .withTransactionTimeout(5, TimeUnit.MINUTES)
                    .build().get(10, TimeUnit.SECONDS);
            ((TransactionImpl) txn).registerProducedTopic(topic).get(10, TimeUnit.SECONDS);
            CompletableFuture<MessageId> txnSend = producer.newMessage(txn).value("txn").sendAsync();
            Awaitility.await().untilAsserted(() -> Assert.assertEquals(transactionBuffer.getState(),
                    TopicTransactionBufferState.State.FirstSnapshotting));

            // The lookup runs while the buffer returns the -1:-1 placeholder for its max read position.
            TopicMessageIdImpl duringSnapshot = (TopicMessageIdImpl) consumer.getLastMessageIds().get(0);
            assertEquals(duringSnapshot.getLedgerId(), -1L);
            assertEquals(duringSnapshot.getEntryId(), -1L);

            firstSnapshot.complete(null);
            Awaitility.await().untilAsserted(() -> Assert.assertEquals(transactionBuffer.getState(),
                    TopicTransactionBufferState.State.Ready));
            txnSend.get(10, TimeUnit.SECONDS);

            // The placeholder returned during the snapshot must not stay cached once the buffer is ready.
            assertGetLastMessageId(consumer, lastNormalMessageId);
            @Cleanup
            Reader<String> reader = client.newReader(Schema.STRING)
                    .topic(topic)
                    .startMessageId(MessageId.earliest)
                    .create();
            Assert.assertTrue(reader.hasMessageAvailable());

        } finally {
            firstSnapshot.complete(null);
            if (txn != null) {
                try {
                    txn.abort().get(10, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                    // The test may fail before the transaction is usable.
                }
            }
            getPulsar().setTransactionBufferProvider(originalProvider);
        }
    }

    @Test(timeOut = 60_000)
    public void testGetLastMessageIdAfterCompactionLookupDuringRecoveryIsNotCached() throws Exception {
        String topic = newTopicName();
        MessageIdImpl lastNormalMessageId = null;
        try (Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(topic)
                .enableBatching(false)
                .create()) {
            for (int i = 0; i < 3; i++) {
                lastNormalMessageId = (MessageIdImpl) producer.send("normal-" + i);
            }
        }
        CompletableFuture<Position> recovery = new CompletableFuture<>();
        AbortedTxnProcessor processor = mock(AbortedTxnProcessor.class);
        when(processor.recoverFromSnapshot()).thenReturn(recovery);
        when(processor.clearAbortedTxnSnapshot()).thenReturn(CompletableFuture.completedFuture(null));
        when(processor.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        TransactionBufferProvider originalProvider = getPulsar().getTransactionBufferProvider();
        getPulsar().setTransactionBufferProvider(originTopic -> {
            if (!originTopic.getName().equals(topic)) {
                return originalProvider.newTransactionBuffer(originTopic);
            }
            return new TopicTransactionBuffer((PersistentTopic) originTopic, processor,
                    AbortedTxnProcessor.SnapshotType.Single);
        });
        try {
            admin.topics().unload(topic);
            PersistentTopic persistentTopic = (PersistentTopic) getTopic(topic, true)
                    .get(10, TimeUnit.SECONDS).orElseThrow();
            TopicTransactionBuffer transactionBuffer = (TopicTransactionBuffer) persistentTopic.getTransactionBuffer();
            Awaitility.await().untilAsserted(() -> Assert.assertEquals(transactionBuffer.getState(),
                    TopicTransactionBufferState.State.Initializing));

            // The admin compaction request searches for the last dispatchable position while recovery is pending.
            admin.topics().triggerCompactionAsync(topic).get(10, TimeUnit.SECONDS);
            Assert.assertEquals(transactionBuffer.getState(), TopicTransactionBufferState.State.Initializing);

            recovery.complete(null);
            Awaitility.await().untilAsserted(() -> Assert.assertEquals(transactionBuffer.getState(),
                    TopicTransactionBufferState.State.NoSnapshot));

            // The lookup returned during recovery must not stay cached on this idle topic.
            Assert.assertEquals(persistentTopic.getLastDispatchablePosition().get(10, TimeUnit.SECONDS),
                    PositionFactory.create(lastNormalMessageId.getLedgerId(), lastNormalMessageId.getEntryId()));
            @Cleanup
            Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName("sub")
                    .subscribe();
            assertGetLastMessageId(consumer, lastNormalMessageId);
        } finally {
            recovery.complete(null);
            getPulsar().setTransactionBufferProvider(originalProvider);
        }
    }

    private void assertGetLastMessageId(Consumer<?> consumer, MessageIdImpl expected) throws Exception {
        TopicMessageIdImpl actual = (TopicMessageIdImpl) consumer.getLastMessageIds().get(0);
        assertEquals(actual.getEntryId(), expected.getEntryId());
        assertEquals(actual.getLedgerId(), expected.getLedgerId());
    }
}
