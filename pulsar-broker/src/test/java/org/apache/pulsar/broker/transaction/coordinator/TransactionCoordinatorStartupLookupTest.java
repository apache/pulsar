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
package org.apache.pulsar.broker.transaction.coordinator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import com.google.common.collect.Sets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.TransactionMetadataStoreService;
import org.apache.pulsar.broker.auth.MockedPulsarServiceBaseTest;
import org.apache.pulsar.client.impl.LookupService;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.partition.PartitionedTopicMetadata;
import org.apache.pulsar.common.policies.data.ClusterData;
import org.apache.pulsar.common.policies.data.TenantInfoImpl;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Verifies that startup recovery does not look up coordinator assignments for coordinators that have no transaction
 * log. A fresh broker has no transaction client, so no coordinator log exists.
 */
public class TransactionCoordinatorStartupLookupTest extends MockedPulsarServiceBaseTest {

    @BeforeMethod
    @Override
    protected void setup() throws Exception {
        ServiceConfiguration config = getDefaultConf();
        config.setTransactionCoordinatorEnabled(true);
        config.setBrokerDeduplicationEnabled(true);
        super.internalSetup(config);

        admin.clusters().createCluster("test",
                ClusterData.builder().serviceUrl(pulsar.getWebServiceAddress()).build());
        admin.tenants().createTenant(NamespaceName.SYSTEM_NAMESPACE.getTenant(),
                new TenantInfoImpl(Sets.newHashSet("appid1"), Sets.newHashSet("test")));
        admin.namespaces().createNamespace(NamespaceName.SYSTEM_NAMESPACE.toString());
        pulsar.getPulsarResources().getNamespaceResources().getPartitionedTopicResources()
                .createPartitionedTopic(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN,
                        new PartitionedTopicMetadata(4));

        // The broker starts before the assignment topic exists, so its first startup scan may be waiting to retry.
        // Let any pending retry finish with an empty assignment list before each test drives the recovery explicitly.
        TransactionMetadataStoreService service = pulsar.getTransactionMetadataStoreService();
        service.setCoordinatorMetadataLoader(
                () -> CompletableFuture.completedFuture(new PartitionedTopicMetadata(0)));
        Awaitility.await().pollDelay(3, TimeUnit.SECONDS).until(() -> true);

        // The system namespace was created after the broker started. Do one lookup so this broker loads its system
        // bundle and owns the coordinator assignment before a test creates a coordinator store.
        TopicName assignPartition0 = SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition(0);
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(admin.lookups().lookupTopic(assignPartition0.toString())).isNotBlank());
        Awaitility.await().pollDelay(2, TimeUnit.SECONDS).until(() -> true);
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    private void useRealCoordinatorMetadataLoader(TransactionMetadataStoreService service) {
        service.setCoordinatorMetadataLoader(() -> pulsar.getBrokerService()
                .fetchPartitionedTopicMetadataAsync(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN));
    }

    @Test
    public void testStartupRecoveryDoesNotLookupCoordinatorsWithoutTransactionLogs() throws Exception {
        TransactionMetadataStoreService service = pulsar.getTransactionMetadataStoreService();
        PulsarClientImpl client = (PulsarClientImpl) pulsar.getClient();
        LookupService lookupSpy = spy(client.getLookup());
        client.setLookup(lookupSpy);

        useRealCoordinatorMetadataLoader(service);
        service.recoverAssignedTransactionCoordinators();

        Awaitility.await().pollDelay(5, TimeUnit.SECONDS).until(() -> true);
        verify(lookupSpy, never()).getBroker(argThat(topic ->
                topic.toString().contains("transaction_coordinator_assign")));
        assertThat(service.getStores()).isEmpty();
    }

    @Test
    public void testStartupRecoveryLooksUpOnlyCoordinatorWithTransactionLog() throws Exception {
        TransactionMetadataStoreService service = pulsar.getTransactionMetadataStoreService();
        TransactionCoordinatorID tc0 = TransactionCoordinatorID.get(0);
        service.handleTcClientConnect(tc0).get(20, TimeUnit.SECONDS);
        assertThat(service.getStores()).containsOnlyKeys(tc0);
        service.removeTransactionMetadataStore(tc0).get(20, TimeUnit.SECONDS);
        assertThat(service.getStores()).isEmpty();

        PulsarClientImpl client = (PulsarClientImpl) pulsar.getClient();
        LookupService lookupSpy = spy(client.getLookup());
        client.setLookup(lookupSpy);

        useRealCoordinatorMetadataLoader(service);
        service.recoverAssignedTransactionCoordinators();

        Awaitility.await().atMost(20, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(service.getStores()).containsOnlyKeys(tc0));

        ArgumentCaptor<TopicName> lookupCaptor = ArgumentCaptor.forClass(TopicName.class);
        verify(lookupSpy, atLeast(0)).getBroker(lookupCaptor.capture());
        List<String> coordinatorLookups = lookupCaptor.getAllValues().stream()
                .map(TopicName::toString)
                .filter(topic -> topic.contains("transaction_coordinator_assign"))
                .collect(Collectors.toList());
        assertThat(coordinatorLookups).containsExactly(
                SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition(0).toString());
    }
}
