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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.buffer.AbortedTxnProcessor;
import org.apache.pulsar.broker.transaction.buffer.TransactionBufferProvider;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.client.impl.transaction.TransactionImpl;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TopicTransactionBufferAbortDuringFirstSnapshotTest extends SharedPulsarBaseTest {

    @DataProvider
    public Object[][] snapshotProcessors() {
        return new Object[][] {{false}, {true}};
    }

    /**
     * Aborting during the first snapshot must unblock later messages while filtering the aborted transaction.
     * Uses a real consumer and simulates the coordinator request through the topic.
     */
    @Test(dataProvider = "snapshotProcessors", timeOut = 60_000)
    public void testAbortDuringFirstSnapshotMustNotStallTheTopic(boolean realSnapshot) throws Exception {
        String topic = newTopicName();
        admin.namespaces().setDeduplicationStatus(getNamespace(), false);

        CompletableFuture<Void> firstSnapshot = new CompletableFuture<>();
        AbortedTxnProcessor processor = mock(AbortedTxnProcessor.class);
        when(processor.recoverFromSnapshot()).thenReturn(CompletableFuture.completedFuture(null));
        when(processor.takeAbortedTxnsSnapshot(any())).thenReturn(firstSnapshot);
        when(processor.clearAbortedTxnSnapshot()).thenReturn(CompletableFuture.completedFuture(null));
        when(processor.closeAsync()).thenReturn(CompletableFuture.completedFuture(null));
        Set<TxnID> abortedTransactions = ConcurrentHashMap.newKeySet();
        doAnswer(invocation -> {
            abortedTransactions.add(invocation.getArgument(0));
            return null;
        }).when(processor).putAbortedTxnAndPosition(any(), any());
        when(processor.checkAbortedTransaction(any()))
                .thenAnswer(invocation -> abortedTransactions.contains(invocation.getArgument(0)));

        TransactionBufferProvider originalProvider = getPulsar().getTransactionBufferProvider();
        getPulsar().setTransactionBufferProvider(originTopic -> {
            if (!originTopic.getName().equals(topic)) {
                return originalProvider.newTransactionBuffer(originTopic);
            }
            AbortedTxnProcessor snapshotProcessor = realSnapshot
                    ? new SingleSnapshotAbortedTxnProcessorImpl((PersistentTopic) originTopic) {
                        @Override
                        public CompletableFuture<Void> takeAbortedTxnsSnapshot(Position maxReadPosition) {
                            return firstSnapshot.thenCompose(ignored -> super.takeAbortedTxnsSnapshot(maxReadPosition));
                        }
                    } : processor;
            return new TopicTransactionBuffer((PersistentTopic) originTopic, snapshotProcessor,
                    AbortedTxnProcessor.SnapshotType.Single);
        });
        try {
            @Cleanup
            PulsarClient client = PulsarClient.builder()
                    .serviceUrl(getBrokerServiceUrl())
                    .enableTransaction(true)
                    .build();
            @Cleanup
            Producer<String> producer = client.newProducer(Schema.STRING)
                    .topic(topic)
                    .enableBatching(false)
                    .create();
            @Cleanup
            Producer<String> lateProducer = client.newProducer(Schema.STRING)
                    .topic(topic)
                    .enableBatching(false)
                    .create();
            @Cleanup
            Consumer<String> consumer = client.newConsumer(Schema.STRING)
                    .topic(topic)
                    .subscriptionName("sub")
                    .subscribe();

            PersistentTopic persistentTopic = (PersistentTopic) getTopicIfExists(topic).get().orElseThrow();
            persistentTopic.getTransactionBuffer().checkIfTBRecoverCompletely().get(10, TimeUnit.SECONDS);

            Transaction txn = client.newTransaction()
                    .withTransactionTimeout(1, TimeUnit.MINUTES)
                    .build()
                    .get(10, TimeUnit.SECONDS);
            TxnID txnId = txn.getTxnID();
            ((TransactionImpl) txn).registerProducedTopic(topic).get(10, TimeUnit.SECONDS);

            // The first transactional message flips the buffer to FirstSnapshotting and holds the append until
            // the first snapshot completes.
            CompletableFuture<MessageId> abortedSend = producer.newMessage(txn).value("aborted").sendAsync();
            TopicTransactionBuffer buffer = (TopicTransactionBuffer) persistentTopic.getTransactionBuffer();
            Awaitility.await().untilAsserted(() -> assertThat(buffer.getState())
                    .isEqualTo(TopicTransactionBufferState.State.FirstSnapshotting));

            // Simulate the transaction coordinator timing the transaction out and sending
            // END_TXN_ON_PARTITION(ABORT) to the topic while the buffer is still taking its first snapshot.
            CompletableFuture<Void> abort =
                    persistentTopic.endTxn(txnId, TxnAction.ABORT_VALUE, txnId.getLeastSigBits() - 1);

            // A send issued before the client observes the timeout can reach the broker after abort admission.
            // The coordinator's low-water mark still does not cover this transaction.
            CompletableFuture<MessageId> lateSend = lateProducer.newMessage(txn).value("late-aborted").sendAsync();

            // Release the snapshot before awaiting abort: its marker must follow the held transactional data.
            firstSnapshot.complete(null);
            abortedSend.get(10, TimeUnit.SECONDS);
            abort.get(10, TimeUnit.SECONDS);
            assertThatThrownBy(() -> lateSend.get(10, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(PulsarClientException.NotAllowedException.class);

            // A plain message published after the aborted transaction must still reach consumers.
            producer.newMessage().value("after").sendAsync().get(10, TimeUnit.SECONDS);

            Message<String> received = consumer.receive(10, TimeUnit.SECONDS);
            assertThat(received)
                    .as("a plain message published after an aborted transaction must be delivered; the dropped "
                            + "abort marker leaves the aborted message registered as ongoing and pins maxReadPosition")
                    .isNotNull();
            assertThat(received.getValue()).isEqualTo("after");
            assertThat(consumer.receive(1, TimeUnit.SECONDS)).isNull();
            assertThat(buffer.isTxnOngoing(txnId)).isFalse();
            assertThat(buffer.isTxnAborted(txnId, null)).isTrue();
        } finally {
            firstSnapshot.complete(null);
            getPulsar().setTransactionBufferProvider(originalProvider);
        }
    }
}
