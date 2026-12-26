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
package org.apache.pulsar.broker.transaction.buffer;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.client.BKException;
import org.apache.bookkeeper.mledger.impl.ManagedLedgerImpl;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.common.api.proto.TxnAction;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class TransactionMarkerAfterFailedWriteTest extends TransactionTestBase {
    @BeforeMethod(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        setUpBase(1, 1, null, 0);
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @DataProvider
    public static Object[] deduplication() {
        return new Object[] {true, false};
    }

    @Test(timeOut = 60_000, dataProvider = "deduplication")
    public void messagesStayInOrder(boolean deduplication) throws Exception {
        admin.namespaces().setDeduplicationStatus(NAMESPACE1, deduplication);
        String topic = "persistent://" + NAMESPACE1 + "/marker-after-failed-write";
        Producer<byte[]> producer = pulsarClient.newProducer().topic(topic).enableBatching(false)
                .sendTimeout(0, TimeUnit.SECONDS).create();
        Transaction transaction = pulsarClient.newTransaction().withTransactionTimeout(1, TimeUnit.MINUTES).build()
                .get(10, TimeUnit.SECONDS);
        producer.newMessage(transaction).value("message-0".getBytes()).send();
        PersistentTopic persistentTopic = (PersistentTopic) pulsarServiceList.get(0).getBrokerService()
                .getTopicReference(topic).orElseThrow();
        ManagedLedgerImpl ledger = (ManagedLedgerImpl) persistentTopic.getManagedLedger();
        Thread.sleep(1000);

        // Message 1 fills the ledger, and the creation of the next one is slow. Message 2 waits for it
        CompletableFuture<Void> creation = pulsarTestContexts.get(0).getMockBookKeeper().promiseAfter(2);
        ledger.getConfig().setMinimumRolloverTime(0, TimeUnit.SECONDS);
        ledger.getConfig().setMaxEntriesPerLedger(1);
        producer.send("message-1".getBytes());
        Awaitility.await().until(() -> creation.getNumberOfDependents() > 0);
        ledger.getConfig().setMaxEntriesPerLedger(1000);
        List<CompletableFuture<MessageId>> sends = new ArrayList<>();
        sends.add(producer.sendAsync("message-2".getBytes()));
        Awaitility.await().until(() -> ledger.getPendingAddEntriesCount() == 1);

        // The creation of the ledger fails. Before the managed ledger handles that, the transaction is committed and
        // message 3 is sent
        CountDownLatch busy = new CountDownLatch(1);
        ledger.getExecutor().execute(() -> {
            try {
                busy.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        try {
            creation.completeExceptionally(BKException.create(BKException.Code.NotEnoughBookiesException));
            persistentTopic.endTxn(transaction.getTxnID(), TxnAction.COMMIT_VALUE, -1);
            sends.add(producer.sendAsync("message-3".getBytes()));
            Awaitility.await().until(() -> persistentTopic.getPendingWriteOps().get() == 2);
        } finally {
            busy.countDown();
        }
        for (CompletableFuture<MessageId> send : sends) {
            send.get(20, TimeUnit.SECONDS);
        }
        transaction.commit().get(20, TimeUnit.SECONDS);

        List<String> stored = new ArrayList<>();
        try (Reader<byte[]> reader = pulsarClient.newReader().topic(topic).startMessageId(MessageId.earliest)
                .create()) {
            while (reader.hasMessageAvailable()) {
                var message = reader.readNext(5, TimeUnit.SECONDS);
                if (message == null) {
                    break;
                }
                stored.add(new String(message.getData()));
            }
        }
        assertThat(stored.stream().distinct()).containsExactly("message-0", "message-1", "message-2", "message-3");
    }
}
