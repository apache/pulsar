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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.pulsar.broker.TransactionMetadataStoreService;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.transaction.Transaction;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.apache.pulsar.transaction.coordinator.impl.MLTransactionMetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TransactionLostLogLedgerTest extends TransactionTestBase {

    private static final String TOPIC = "persistent://" + NAMESPACE1 + "/lost-log-ledger";

    @BeforeMethod(alwaysRun = true)
    protected void setup() throws Exception {
        setUpBase(1, 1, TOPIC, 0);
    }

    @AfterMethod(alwaysRun = true)
    protected void cleanup() {
        super.internalCleanup();
    }

    @Test
    public void testCommittedMessagesAreDeliveredAfterLastLogLedgerIsLost() throws Exception {
        @Cleanup
        Consumer<String> consumer = pulsarClient.newConsumer(Schema.STRING)
                .topic(TOPIC)
                .subscriptionName("sub")
                .subscribe();
        @Cleanup
        Producer<String> producer = pulsarClient.newProducer(Schema.STRING)
                .topic(TOPIC)
                .create();

        // The topic remembers the second transaction ID as aborted.
        newTransaction().commit().get(10, TimeUnit.SECONDS);
        Transaction aborted = newTransaction();
        producer.newMessage(aborted).value("aborted").send();
        aborted.abort().get(10, TimeUnit.SECONDS);
        newTransaction().commit().get(10, TimeUnit.SECONDS);

        TransactionMetadataStoreService storeService =
                getPulsarServiceList().get(0).getTransactionMetadataStoreService();
        TransactionCoordinatorID coordinatorId = TransactionCoordinatorID.get(0);
        ManagedLedger transactionLog =
                ((MLTransactionMetadataStore) storeService.getStores().get(coordinatorId)).getManagedLedger();
        Awaitility.await().untilAsserted(() -> assertThat(transactionLog.getCursors())
                .allSatisfy(cursor -> assertThat(cursor.getNumberOfEntriesInBacklog(true)).isZero()));
        long lastLedgerId = transactionLog.getLastConfirmedEntry().getLedgerId();

        storeService.removeTransactionMetadataStore(coordinatorId).get(10, TimeUnit.SECONDS);
        pulsarTestContexts.get(0).getMockBookKeeper().deleteLedger(lastLedgerId);
        storeService.handleTcClientConnect(coordinatorId).get(10, TimeUnit.SECONDS);
        // The low water mark isn't stored, so the reloaded topic doesn't reject a reused transaction ID.
        admin.topics().unload(TOPIC);

        List<String> committed = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            Transaction transaction = newTransaction();
            producer.newMessage(transaction).value("committed-" + i).send();
            transaction.commit().get(10, TimeUnit.SECONDS);
            committed.add("committed-" + i);
        }

        List<String> received = new ArrayList<>();
        while (received.size() < committed.size()) {
            Message<String> message = consumer.receive(5, TimeUnit.SECONDS);
            if (message == null) {
                break;
            }
            received.add(message.getValue());
        }
        assertThat(received).as("messages of the committed transactions").containsExactlyElementsOf(committed);
    }

    private Transaction newTransaction() throws Exception {
        return pulsarClient.newTransaction()
                .withTransactionTimeout(1, TimeUnit.MINUTES)
                .build()
                .get(10, TimeUnit.SECONDS);
    }
}
