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
package org.apache.pulsar.testclient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.function.Supplier;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.MethodUtils;
import org.apache.pulsar.client.api.ClientBuilder;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TypedMessageBuilder;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.client.api.transaction.TransactionBuilder;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.utils.TestLogAppender;
import org.mockito.MockedStatic;
import org.testng.annotations.Test;

/**
 * How a {@code produce -txn} run reports the ends of its transactions, against a fake client whose sends
 * and transaction ends complete when the test says.
 */
public class PerformanceProducerTransactionEndTest {

    @Test(timeOut = 30000)
    public void reportsSuccessfulAndFailedTransactionEndsPerSecond() throws Exception {
        var ends = List.<CompletableFuture<Void>>of(CompletableFuture.completedFuture(null),
                CompletableFuture.failedFuture(new IllegalStateException("Commit failed"))).iterator();
        FakeTransactionalProducer producer = new FakeTransactionalProducer(
                () -> CompletableFuture.completedFuture(null), ends::next);
        producer.arguments.numMessages = 2;
        producer.arguments.numMessagesPerTransaction = 1;

        try (TestLogAppender appender = TestLogAppender.create(PerformanceProducer.class)) {
            producer.run();

            // With one message per transaction, both rates use the same count and elapsed time.
            List<String> lines = appender.getEvents().stream().map(e -> e.getMessage().getFormattedMessage()).toList();
            String summary = lines.stream().filter(line -> line.startsWith("Aggregated throughput stats"))
                    .findFirst().orElseThrow();
            String rate = StringUtils.substringBetween(summary, "records sent --- ", " msg/s");
            assertThat(lines).anyMatch(line -> line.endsWith(" --- " + rate + " Txn/s"));
        }
    }

    /**
     * Runs one test thread of {@code produce -txn} on a fake client and prints the summary. Each send and
     * each transaction end gets the future its supplier returns.
     */
    private static final class FakeTransactionalProducer {
        private final PerformanceProducer arguments = new PerformanceProducer();
        private final ClientBuilder clientBuilder = mock(ClientBuilder.class, RETURNS_SELF);
        private final TypedMessageBuilder<byte[]> messageBuilder;

        @SuppressWarnings("unchecked")
        FakeTransactionalProducer(Supplier<CompletableFuture<MessageId>> sends,
                                  Supplier<CompletableFuture<Void>> ends) throws Exception {
            arguments.isEnableTransaction = true;
            arguments.topics = List.of("my-topic");
            arguments.msgRate = 1_000_000;

            Transaction transaction = mock(Transaction.class);
            when(transaction.getTxnID()).thenReturn(new TxnID(0, 1));
            when(transaction.commit()).thenAnswer(invocation -> ends.get());
            TransactionBuilder transactionBuilder = mock(TransactionBuilder.class, RETURNS_SELF);
            doReturn(CompletableFuture.completedFuture(transaction)).when(transactionBuilder).build();

            messageBuilder = mock(TypedMessageBuilder.class, RETURNS_SELF);
            when(messageBuilder.sendAsync()).thenAnswer(invocation -> sends.get());
            Producer<byte[]> producer = mock(Producer.class);
            when(producer.newMessage(any(Transaction.class))).thenReturn(messageBuilder);
            ProducerBuilder<byte[]> producerBuilder = mock(ProducerBuilder.class, RETURNS_SELF);
            doReturn(producerBuilder).when(producerBuilder).clone();
            doReturn(CompletableFuture.completedFuture(producer)).when(producerBuilder).createAsync();

            PulsarClient client = mock(PulsarClient.class);
            when(client.newTransaction()).thenReturn(transactionBuilder);
            when(client.newProducer(any(Schema.class))).thenReturn(producerBuilder);
            doReturn(client).when(clientBuilder).build();
        }

        /**
         * PerformanceProducer has no hook for replacing the client, and a static mock only applies to the
         * thread that created it, so this calls the parts of PerformanceProducer.run() on the test's thread.
         */
        void run() throws Exception {
            try (MockedStatic<PerfClientUtils> utils = mockStatic(PerfClientUtils.class, CALLS_REAL_METHODS)) {
                utils.when(() -> PerfClientUtils.createClientBuilderFromArguments(any())).thenReturn(clientBuilder);
                long start = System.nanoTime();
                MethodUtils.invokeMethod(arguments, true, "runProducer", 0, arguments, arguments.numMessages,
                        arguments.msgRate, List.of(), new byte[16], new CountDownLatch(1));
                // runProducer logs its failures: without this, a run that sent nothing would report equal rates.
                verify(messageBuilder, times((int) arguments.numMessages)).sendAsync();
                MethodUtils.invokeMethod(arguments, true, "printAggregatedThroughput", start);
            }
        }
    }
}
