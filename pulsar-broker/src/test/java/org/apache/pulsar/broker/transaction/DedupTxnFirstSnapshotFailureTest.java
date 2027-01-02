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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService;
import org.apache.pulsar.broker.service.SystemTopicTxnBufferSnapshotService.ReferenceCountedWriter;
import org.apache.pulsar.broker.systopic.SystemTopicClient;
import org.apache.pulsar.broker.transaction.buffer.metadata.TransactionBufferSnapshot;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DedupTxnFirstSnapshotFailureTest extends TransactionTestBase {
    @BeforeMethod(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        setUpBase(1, 1, null, 0);
        admin.namespaces().setDeduplicationStatus(NAMESPACE1, true);
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Test(timeOut = 300_000)
    public void confirmedMessagesAreStored() throws Exception {
        Object factory = pulsarServiceList.get(0).getTransactionBufferSnapshotServiceFactory();
        SystemTopicTxnBufferSnapshotService<TransactionBufferSnapshot> service =
                pulsarServiceList.get(0).getTransactionBufferSnapshotServiceFactory().getTxnBufferSnapshotService();
        for (int round = 0; round < 30; round++) {
            String topic = "persistent://" + NAMESPACE1 + "/first-snapshot-" + round;
            // The snapshot writer that the topic gets when it is loaded can't be created. The next one can
            CompletableFuture<SystemTopicClient.Writer<TransactionBufferSnapshot>> writer = new CompletableFuture<>();
            AtomicBoolean used = new AtomicBoolean();
            SystemTopicTxnBufferSnapshotService<TransactionBufferSnapshot> spiedService = spy(service);
            doAnswer(invocation -> {
                Object reference = invocation.callRealMethod();
                if (used.compareAndSet(false, true)) {
                    reference = spy(reference);
                    doReturn(writer).when((ReferenceCountedWriter<?>) reference).getFuture();
                }
                return reference;
            }).when(spiedService).getReferenceWriter(any());
            FieldUtils.writeField(factory, "txnBufferSnapshotService", spiedService, true);

            Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false)
                    .sendTimeout(0, TimeUnit.SECONDS).maxPendingMessages(10_000).create();
            Transaction transaction = pulsarClient.newTransaction().withTransactionTimeout(2, TimeUnit.MINUTES).build()
                    .get(10, TimeUnit.SECONDS);
            // The first transactional message waits for the first snapshot, and the messages after it wait too
            producer.newMessage(transaction).value("transactional".getBytes()).sendAsync();
            Thread.sleep(200);
            CompletableFuture.delayedExecutor(50, TimeUnit.MILLISECONDS).execute(() ->
                    writer.completeExceptionally(new RuntimeException("injected")));
            Set<String> expected = new HashSet<>();
            List<CompletableFuture<MessageId>> sends = new ArrayList<>();
            long start = System.nanoTime();
            for (int i = 0; i < 900; i++) {
                expected.add("message-" + i);
                sends.add(producer.sendAsync(("message-" + i).getBytes()));
                while (System.nanoTime() < start + i * 100_000L) { // 10,000 messages per second
                    Thread.onSpinWait();
                }
            }
            // Every send succeeds
            for (CompletableFuture<MessageId> send : sends) {
                send.get(30, TimeUnit.SECONDS);
            }
            transaction.commit().get(10, TimeUnit.SECONDS);
            producer.close();
            try (Reader<byte[]> reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                    .create()) {
                while (reader.hasMessageAvailable()) {
                    Message<byte[]> message = reader.readNext(5, TimeUnit.SECONDS);
                    if (message == null) {
                        break;
                    }
                    expected.remove(new String(message.getData()));
                }
            }
            assertThat(expected).as("confirmed messages that are not in the topic, round %s", round).isEmpty();
        }
    }
}
