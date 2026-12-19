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
package org.apache.pulsar.broker.admin.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import jakarta.ws.rs.container.AsyncResponse;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.TransactionMetadataStoreService;
import org.apache.pulsar.broker.web.RestException;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.admin.Transactions;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.TransactionInBufferStats;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStore;
import org.apache.pulsar.transaction.coordinator.TxnMeta;
import org.apache.pulsar.transaction.coordinator.proto.TxnStatus;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.Test;

@Test(groups = "broker-admin")
public class TransactionsFailureStatusTest {

    /**
     * The slow transactions of one coordinator are described by asking every partition the transaction produced to
     * through the internal admin client. When one of those calls fails with a client error, the request must answer
     * with that status instead of 500.
     */
    @Test
    public void testGetSlowTransactionsOfCoordinatorKeepsPartitionStatus() throws Exception {
        CoordinatorTransactions transactions = new CoordinatorTransactions();
        transactions.bufferStats.completeExceptionally(new PulsarAdminException.ConflictException(
                new IllegalStateException("partition is fenced"), "conflict", 409));

        transactions.requestSlowTransactions();

        assertThat(resumedError(transactions.response).getResponse().getStatus()).isEqualTo(409);
    }

    @Test
    public void testGetTransactionMetadataKeepsPartitionStatus() throws Exception {
        CoordinatorTransactions transactions = new CoordinatorTransactions();
        transactions.bufferStats.completeExceptionally(new PulsarAdminException.ConflictException(
                new IllegalStateException("partition is fenced"), "conflict", 409));

        transactions.requestTransactionMetadata();

        assertThat(resumedError(transactions.response).getResponse().getStatus()).isEqualTo(409);
    }

    private static RestException resumedError(AsyncResponse response) {
        ArgumentCaptor<RestException> result = ArgumentCaptor.forClass(RestException.class);
        verify(response).resume(result.capture());
        verifyNoMoreInteractions(response);
        return result.getValue();
    }

    private static class CoordinatorTransactions extends TransactionsBase {
        private static final int COORDINATOR_ID = 0;
        private final PulsarService pulsarService = mock(PulsarService.class);
        private final AsyncResponse response = mock(AsyncResponse.class);
        private final TxnID txnId = new TxnID(COORDINATOR_ID, 2);
        private final CompletableFuture<TransactionInBufferStats> bufferStats = new CompletableFuture<>();

        private CoordinatorTransactions() throws Exception {
            String partition = TopicName.get("persistent://tenant/namespace/topic").getPartition(0).toString();
            TxnMeta txnMeta = mock(TxnMeta.class);
            when(txnMeta.id()).thenReturn(txnId);
            when(txnMeta.status()).thenReturn(TxnStatus.OPEN);
            when(txnMeta.producedPartitions()).thenReturn(List.of(partition));
            when(txnMeta.ackedPartitions()).thenReturn(Collections.emptyList());

            TransactionMetadataStore store = mock(TransactionMetadataStore.class);
            when(store.getSlowTransactions(anyLong())).thenReturn(List.of(txnMeta));
            TransactionMetadataStoreService storeService = mock(TransactionMetadataStoreService.class);
            when(storeService.getStores()).thenReturn(Map.of(TransactionCoordinatorID.get(COORDINATOR_ID), store));
            when(storeService.getTxnMeta(eq(txnId))).thenReturn(CompletableFuture.completedFuture(txnMeta));
            when(pulsarService.getTransactionMetadataStoreService()).thenReturn(storeService);

            Transactions adminTransactions = mock(Transactions.class);
            when(adminTransactions.getTransactionInBufferStatsAsync(eq(txnId), eq(partition))).thenReturn(bufferStats);
            PulsarAdmin admin = mock(PulsarAdmin.class);
            when(admin.transactions()).thenReturn(adminTransactions);
            when(pulsarService.getAdminClient()).thenReturn(admin);
        }

        private void requestSlowTransactions() {
            internalGetSlowTransactions(response, true, 1000, COORDINATOR_ID);
        }

        private void requestTransactionMetadata() {
            internalGetTransactionMetadata(response, true, (int) txnId.getMostSigBits(), txnId.getLeastSigBits());
        }

        @Override
        protected PulsarService pulsar() {
            return pulsarService;
        }

        @Override
        public void validateSuperUserAccess() {
        }

        @Override
        protected void validateTopicOwnership(TopicName topicName, boolean authoritative) {
        }
    }
}
