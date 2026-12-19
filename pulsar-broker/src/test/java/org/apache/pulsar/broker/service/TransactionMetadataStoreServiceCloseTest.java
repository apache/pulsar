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
package org.apache.pulsar.broker.service;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.fail;
import io.netty.util.HashedWheelTimer;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerFactory;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.TransactionMetadataStoreService;
import org.apache.pulsar.broker.storage.ManagedLedgerStorage;
import org.apache.pulsar.broker.storage.ManagedLedgerStorageClass;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStore;
import org.apache.pulsar.transaction.coordinator.TransactionMetadataStoreProvider;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class TransactionMetadataStoreServiceCloseTest {

    private static final TransactionCoordinatorID TC_ID = TransactionCoordinatorID.get(0);

    private BrokerService brokerService;
    private TransactionMetadataStoreProvider storeProvider;
    private HashedWheelTimer timer;
    private TransactionMetadataStoreService service;
    private CompletableFuture<ManagedLedgerConfig> managedLedgerConfigFuture;

    @BeforeMethod
    public void setup() {
        PulsarService pulsar = mock(PulsarService.class);
        brokerService = mock(BrokerService.class);
        storeProvider = mock(TransactionMetadataStoreProvider.class);
        when(pulsar.getBrokerService()).thenReturn(brokerService);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        when(pulsar.getConfig()).thenReturn(new ServiceConfiguration());
        ManagedLedgerStorage managedLedgerStorage = mock(ManagedLedgerStorage.class);
        ManagedLedgerStorageClass storageClass = mock(ManagedLedgerStorageClass.class);
        when(pulsar.getManagedLedgerStorage()).thenReturn(managedLedgerStorage);
        when(managedLedgerStorage.getManagedLedgerStorageClass(any())).thenReturn(Optional.of(storageClass));
        when(storageClass.getManagedLedgerFactory()).thenReturn(mock(ManagedLedgerFactory.class));
        when(brokerService.checkTopicNsOwnership(anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        managedLedgerConfigFuture = new CompletableFuture<>();
        when(brokerService.getManagedLedgerConfig(any(TopicName.class))).thenReturn(managedLedgerConfigFuture);

        timer = new HashedWheelTimer();
        service = new TransactionMetadataStoreService(storeProvider, pulsar, null, timer);
    }

    @AfterMethod(alwaysRun = true)
    public void cleanup() {
        service.close();
        timer.stop();
    }

    @Test(timeOut = 30000)
    public void testConnectCompletesWhenExecutorIsShutDownAndOpenFails() throws Exception {
        CompletableFuture<Void> connect = service.handleTcClientConnect(TC_ID);
        // a second request for the same TC is queued behind the one that opens the store
        CompletableFuture<Void> queuedConnect = service.handleTcClientConnect(TC_ID);
        verify(brokerService, timeout(10000)).getManagedLedgerConfig(any(TopicName.class));
        verify(brokerService, timeout(10000).times(2)).checkTopicNsOwnership(anyString());

        // the broker closes while the store is being opened, then the open fails
        service.close();
        managedLedgerConfigFuture.completeExceptionally(new RuntimeException("open failed"));

        assertCompletedExceptionally(connect);
        assertCompletedExceptionally(queuedConnect);
    }

    @Test(timeOut = 30000)
    public void testConnectCompletesWhenExecutorIsShutDownAndOpenSucceeds() throws Exception {
        TransactionMetadataStore store = mock(TransactionMetadataStore.class);
        when(storeProvider.openStore(any(), any(), any(), any(), any(), anyLong(),
                any(), any())).thenReturn(CompletableFuture.completedFuture(store));

        CompletableFuture<Void> connect = service.handleTcClientConnect(TC_ID);
        verify(brokerService, timeout(10000)).getManagedLedgerConfig(any(TopicName.class));

        // the broker closes while the store is being opened, then the open succeeds
        service.close();
        managedLedgerConfigFuture.complete(new ManagedLedgerConfig());

        verify(storeProvider, timeout(10000)).openStore(any(), any(), any(), any(), any(),
                anyLong(), any(), any());
        assertCompletedExceptionally(connect);
    }

    private static void assertCompletedExceptionally(CompletableFuture<Void> future) throws Exception {
        try {
            future.get(10, TimeUnit.SECONDS);
            fail("the connect future should not complete normally");
        } catch (ExecutionException e) {
            assertNotNull(e.getCause());
        }
    }
}
