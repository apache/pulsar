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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.namespace.OwnedBundle;
import org.apache.pulsar.broker.service.Producer;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.TransactionTestBase;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.ServiceUrlProvider;
import org.apache.pulsar.client.api.transaction.TransactionCoordinatorClientException.CoordinatorNotFoundException;
import org.apache.pulsar.client.impl.PulsarClientImpl;
import org.apache.pulsar.common.naming.NamespaceBundle;
import org.apache.pulsar.common.naming.SystemTopicNames;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.transaction.coordinator.TransactionCoordinatorID;
import org.apache.pulsar.transaction.coordinator.impl.MLTransactionLogImpl;
import org.awaitility.Awaitility;
import org.testng.Assert;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class TransactionMetaStoreAssignmentTest extends TransactionTestBase {

    @Override
    @BeforeMethod(alwaysRun = true)
    protected void setup() throws Exception {
        setUpBase(3, 16, null, 0);
        pulsarClient.close();
    }

    @Test
    public void testTransactionMetaStoreAssignAndFailover() throws Exception {

        pulsarClient = buildClient();

        checkTransactionCoordinatorNum(16);

        pulsarClient.close();
        PulsarService crashedMetaStore = null;
        for (int i = pulsarServiceList.size() - 1; i >= 0; i--) {
            if (pulsarServiceList.get(i).getTransactionMetadataStoreService().getStores().size() > 0) {
                crashedMetaStore = pulsarServiceList.get(i);
                break;
            }
        }

        Assert.assertNotNull(crashedMetaStore);
        pulsarServiceList.remove(crashedMetaStore);
        crashedMetaStore.close();

        pulsarClient.close();
        pulsarClient = buildClient();
        Awaitility.await().atMost(5, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    int transactionMetaStoreCount2 = pulsarServiceList.stream()
                            .mapToInt(pulsarService -> pulsarService.getTransactionMetadataStoreService()
                                    .getStores().size()).sum();
                    Assert.assertEquals(transactionMetaStoreCount2, 16);
                });
        pulsarClient.close();
    }

    @Test
    public void testTransactionMetaStoreUnload() throws Exception {

        pulsarClient = buildClient();
        checkTransactionCoordinatorNum(16);

        // close pulsar client will not init tc again
        pulsarClient.close();

        admin.topics().unload(SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.toString());

        for (int i = 0; i < 16; i++) {
            final int f = i;
            pulsarServiceList.forEach((pulsarService) -> pulsarService
                    .getTransactionMetadataStoreService()
                    .removeTransactionMetadataStore(TransactionCoordinatorID.get(f)));
        }
        checkTransactionCoordinatorNum(0);
        pulsarClient = buildClient();
        checkTransactionCoordinatorNum(16);

        pulsarClient.close();

    }

    @Test
    public void testCoordinatorRecoveredAfterTargetedBundleTransfer() throws Exception {
        pulsarClient = buildClient();
        checkTransactionCoordinatorNum(16);

        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(0);
        final PulsarService source = pulsarServiceList.stream()
                .filter(broker -> broker.getTransactionMetadataStoreService().getStores().containsKey(tcId))
                .findFirst().orElseThrow();
        final PulsarService destination = pulsarServiceList.stream()
                .filter(broker -> broker != source)
                .findFirst().orElseThrow();

        // The assign topic is created after the brokers start, so their startup scans do not see it. Give any
        // recovery attempt that is already in flight time to settle before moving the bundle.
        Awaitility.await().pollDelay(5, TimeUnit.SECONDS).until(() -> true);

        pulsarClient.close();
        pulsarClient = null;

        final var assignTopic = SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition((int) tcId.getId());
        final String bundle = admin.lookups().getBundleRange(assignTopic.toString());
        admin.namespaces().unloadNamespaceBundle(assignTopic.getNamespace(), bundle, destination.getBrokerId());

        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(admin.lookups().lookupTopic(assignTopic.toString()))
                    .isEqualTo(destination.getBrokerServiceUrl());
            assertThat(destination.getNamespaceService().isServiceUnitOwned(assignTopic)).isTrue();
            assertThat(source.getTransactionMetadataStoreService().getStores()).doesNotContainKey(tcId);
        });

        // No transaction client reconnects: the new owner has to recover the coordinator by itself.
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(destination.getTransactionMetadataStoreService().getStores()).containsKey(tcId));
    }

    @Test
    public void testCoordinatorRecoveryDoesNotReopenLogAfterBundleMoves() throws Exception {
        pulsarClient = buildClient();
        checkTransactionCoordinatorNum(16);

        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(0);
        final PulsarService source = pulsarServiceList.stream()
                .filter(broker -> broker.getTransactionMetadataStoreService().getStores().containsKey(tcId))
                .findFirst().orElseThrow();
        final PulsarService destination = pulsarServiceList.stream()
                .filter(broker -> broker != source)
                .findFirst().orElseThrow();

        pulsarClient.close();
        pulsarClient = null;

        // Remove the store so that the next recovery opens the transaction log again.
        source.getTransactionMetadataStoreService().removeTransactionMetadataStore(tcId).get();

        final CompletableFuture<Void> openReached = new CompletableFuture<>();
        final CompletableFuture<Void> openingReached = new CompletableFuture<>();
        final CompletableFuture<Void> resumeOpen = new CompletableFuture<>();
        source.getTransactionMetadataStoreService().setLoadBeforeOpenHook(id -> {
            if (id.equals(tcId)) {
                openReached.complete(null);
                return resumeOpen;
            }
            return CompletableFuture.completedFuture(null);
        });
        source.getTransactionMetadataStoreService().setLoadOpeningHook(id -> {
            if (id.equals(tcId)) {
                openingReached.complete(null);
            }
        });

        // Pause the recovery after the ownership check and before the transaction log is opened.
        source.getTransactionMetadataStoreService().handleTcClientConnect(tcId);
        openReached.get(10, TimeUnit.SECONDS);

        final var assignTopic = SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition((int) tcId.getId());
        final String bundle = admin.lookups().getBundleRange(assignTopic.toString());
        final CompletableFuture<Void> unloadFuture = admin.namespaces().unloadNamespaceBundleAsync(
                assignTopic.getNamespace(), bundle, destination.getBrokerId());

        // The old owner disables the bundle before its awaited unload completes.
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(source.getNamespaceService().isServiceUnitOwned(assignTopic)).isFalse());

        resumeOpen.complete(null);

        // The awaited unload must not complete before the paused open is settled.
        unloadFuture.get(30, TimeUnit.SECONDS);

        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            try {
                admin.lookups().lookupTopic(assignTopic.toString());
            } catch (Exception ignore) {
                // the destination may not have acquired the assignment yet
            }
            assertThat(destination.getNamespaceService().isServiceUnitOwned(assignTopic)).isTrue();
            assertThat(destination.getTransactionMetadataStoreService().getStores()).containsKey(tcId);
        });
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(source.getTransactionMetadataStoreService().getStores()).doesNotContainKey(tcId));
        Assert.assertFalse(openingReached.isDone(),
                "The old owner must not start opening the transaction log after the bundle handover");
    }

    @Test
    public void testStartupRecoveryRetriesCoordinatorListRead() throws Exception {
        pulsarClient = buildClient();
        checkTransactionCoordinatorNum(16);

        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(0);
        final PulsarService source = pulsarServiceList.stream()
                .filter(broker -> broker.getTransactionMetadataStoreService().getStores().containsKey(tcId))
                .findFirst().orElseThrow();
        pulsarClient.close();
        pulsarClient = null;

        source.getTransactionMetadataStoreService().removeTransactionMetadataStore(tcId).get();

        final AtomicBoolean failed = new AtomicBoolean();
        source.getTransactionMetadataStoreService().setCoordinatorMetadataLoader(() -> {
            if (failed.compareAndSet(false, true)) {
                return FutureUtil.failedFuture(new RuntimeException("injected coordinator list failure"));
            }
            return source.getBrokerService().fetchPartitionedTopicMetadataAsync(
                    SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN);
        });

        // No new ownership event and no transaction client: the startup enumeration has to retry by itself.
        source.getTransactionMetadataStoreService().recoverAssignedTransactionCoordinators();

        Awaitility.await().atMost(20, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(source.getTransactionMetadataStoreService().getStores()).containsKey(tcId));
    }

    @Test
    public void testStartupRecoveryKeepsRetryingCoordinatorListRead() throws Exception {
        pulsarClient = buildClient();
        checkTransactionCoordinatorNum(16);

        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(0);
        final PulsarService source = pulsarServiceList.stream()
                .filter(broker -> broker.getTransactionMetadataStoreService().getStores().containsKey(tcId))
                .findFirst().orElseThrow();
        pulsarClient.close();
        pulsarClient = null;

        source.getTransactionMetadataStoreService().removeTransactionMetadataStore(tcId).get();

        final AtomicInteger failures = new AtomicInteger();
        source.getTransactionMetadataStoreService().setCoordinatorMetadataLoader(() -> {
            if (failures.incrementAndGet() <= 6) {
                return FutureUtil.failedFuture(new RuntimeException("injected coordinator list failure"));
            }
            return source.getBrokerService().fetchPartitionedTopicMetadataAsync(
                    SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN);
        });

        source.getTransactionMetadataStoreService().recoverAssignedTransactionCoordinators();

        Awaitility.await().atMost(40, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(failures.get()).isGreaterThanOrEqualTo(7);
            assertThat(source.getTransactionMetadataStoreService().getStores()).containsKey(tcId);
        });
    }

    @Test
    public void testBundleTakeoverRetriesCoordinatorListRead() throws Exception {
        pulsarClient = buildClient();
        checkTransactionCoordinatorNum(16);

        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(0);
        final PulsarService source = pulsarServiceList.stream()
                .filter(broker -> broker.getTransactionMetadataStoreService().getStores().containsKey(tcId))
                .findFirst().orElseThrow();
        final PulsarService destination = pulsarServiceList.stream()
                .filter(broker -> broker != source)
                .findFirst().orElseThrow();
        pulsarClient.close();
        pulsarClient = null;

        final AtomicBoolean failed = new AtomicBoolean();
        destination.getTransactionMetadataStoreService().setBundleCoordinatorMetadataLoader(() -> {
            if (failed.compareAndSet(false, true)) {
                return FutureUtil.failedFuture(new RuntimeException("injected coordinator list failure"));
            }
            return destination.getBrokerService().fetchPartitionedTopicMetadataAsync(
                    SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN);
        });

        final var assignTopic = SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition((int) tcId.getId());
        final String bundle = admin.lookups().getBundleRange(assignTopic.toString());
        admin.namespaces().unloadNamespaceBundle(assignTopic.getNamespace(), bundle, destination.getBrokerId());

        // No transaction client reconnects: the takeover callback has to retry the failed enumeration itself.
        Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
            try {
                admin.lookups().lookupTopic(assignTopic.toString());
            } catch (Exception ignore) {
                // the destination may not have acquired the assignment yet
            }
            assertThat(destination.getNamespaceService().isServiceUnitOwned(assignTopic)).isTrue();
            assertThat(destination.getTransactionMetadataStoreService().getStores()).containsKey(tcId);
        });
    }

    @Test
    public void testReplayFailureDoesNotBlockBundleHandoff() throws Exception {
        pulsarClient = buildClient();
        checkTransactionCoordinatorNum(16);

        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(0);
        final PulsarService source = pulsarServiceList.stream()
                .filter(broker -> broker.getTransactionMetadataStoreService().getStores().containsKey(tcId))
                .findFirst().orElseThrow();
        final PulsarService destination = pulsarServiceList.stream()
                .filter(broker -> broker != source)
                .findFirst().orElseThrow();

        pulsarClient.close();
        pulsarClient = null;
        source.getTransactionMetadataStoreService().newTransaction(tcId, 30000, null).get();
        source.getTransactionMetadataStoreService().removeTransactionMetadataStore(tcId).get();

        final AtomicInteger failedReads = new AtomicInteger();
        final AtomicReference<Thread> replayThread = new AtomicReference<>();
        MLTransactionLogImpl.setReplayReadFailureInjector(() -> {
            replayThread.compareAndSet(null, Thread.currentThread());
            failedReads.incrementAndGet();
            return true;
        });
        try {
            // The coordinator replay keeps failing reads, as it did before the unload.
            source.getTransactionMetadataStoreService().handleTcClientConnect(tcId);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(failedReads.get()).isGreaterThanOrEqualTo(2));

            final var assignTopic = SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition((int) tcId.getId());
            final String bundle = admin.lookups().getBundleRange(assignTopic.toString());
            final CompletableFuture<Void> unloadFuture = admin.namespaces().unloadNamespaceBundleAsync(
                    assignTopic.getNamespace(), bundle, destination.getBrokerId());

            // The unload has to cancel the stuck replay instead of waiting for it forever.
            unloadFuture.get(30, TimeUnit.SECONDS);
            MLTransactionLogImpl.setReplayReadFailureInjector(null);

            Awaitility.await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> {
                try {
                    admin.lookups().lookupTopic(assignTopic.toString());
                } catch (Exception ignore) {
                    // the destination may not have acquired the assignment yet
                }
                assertThat(destination.getNamespaceService().isServiceUnitOwned(assignTopic)).isTrue();
                assertThat(destination.getTransactionMetadataStoreService().getStores()).containsKey(tcId);
                assertThat(source.getTransactionMetadataStoreService().getStores()).doesNotContainKey(tcId);
            });
            Assert.assertNotNull(replayThread.get());
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(replayThread.get().isAlive()).isFalse());
        } finally {
            MLTransactionLogImpl.setReplayReadFailureInjector(null);
        }
    }

    @Test
    public void testTopicCloseFailureStillWaitsCoordinatorCleanup() throws Exception {
        pulsarClient = buildClient();
        checkTransactionCoordinatorNum(16);

        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(0);
        final PulsarService source = pulsarServiceList.stream()
                .filter(broker -> broker.getTransactionMetadataStoreService().getStores().containsKey(tcId))
                .findFirst().orElseThrow();
        final var assignTopic = SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition((int) tcId.getId());
        final NamespaceBundle bundle = source.getNamespaceService().getBundle(assignTopic);

        // Find a system topic in the same bundle as the coordinator assignment.
        TopicName failingTopicName = null;
        for (int i = 0; i < 1000; i++) {
            final TopicName candidate = TopicName.get("persistent://pulsar/system/failing-close-" + i);
            if (source.getNamespaceService().getBundle(candidate).equals(bundle)) {
                failingTopicName = candidate;
                break;
            }
        }
        Assert.assertNotNull(failingTopicName);
        admin.topics().createNonPartitionedTopic(failingTopicName.toString());
        pulsarClient.newProducer().topic(failingTopicName.toString()).create().close();
        final PersistentTopic topic = (PersistentTopic) source.getBrokerService()
                .getTopicReference(failingTopicName.toString()).orElseThrow();
        final Producer failingProducer = mock(Producer.class);
        final CompletableFuture<Void> disconnectFailure =
                CompletableFuture.failedFuture(new RuntimeException("injected disconnect failure"));
        final CountDownLatch disconnectCalled = new CountDownLatch(1);
        doAnswer(invocation -> {
            disconnectCalled.countDown();
            return disconnectFailure;
        }).when(failingProducer).disconnect(any());
        topic.getProducers().put("failing-producer", failingProducer);

        pulsarClient.close();
        pulsarClient = null;

        final CompletableFuture<Void> openReached = new CompletableFuture<>();
        final CompletableFuture<Void> resumeOpen = new CompletableFuture<>();
        source.getTransactionMetadataStoreService().setLoadBeforeOpenHook(id -> {
            if (id.equals(tcId)) {
                openReached.complete(null);
                return resumeOpen;
            }
            return CompletableFuture.completedFuture(null);
        });
        final OwnedBundle originalOwnership =
                source.getNamespaceService().getOwnershipCache().getOwnedBundle(bundle);
        Assert.assertNotNull(originalOwnership);
        try {
            source.getTransactionMetadataStoreService().removeTransactionMetadataStore(tcId).get();
            source.getTransactionMetadataStoreService().handleTcClientConnect(tcId);
            openReached.get(10, TimeUnit.SECONDS);

            final CompletableFuture<Void> unloadFuture = source.getNamespaceService()
                    .unloadNamespaceBundle(bundle, 30, TimeUnit.SECONDS, false);
            Assert.assertTrue(disconnectCalled.await(10, TimeUnit.SECONDS));
            Thread.sleep(200);
            Assert.assertFalse(unloadFuture.isDone(),
                    "a failed topic close must not skip the coordinator cleanup wait");
            Assert.assertSame(originalOwnership,
                    source.getNamespaceService().getOwnershipCache().getOwnedBundle(bundle),
                    "the old broker must retain the same ownership generation until the coordinator cleanup finishes");

            resumeOpen.complete(null);
            unloadFuture.get(30, TimeUnit.SECONDS);
            Awaitility.await().untilAsserted(() -> assertThat(source.getNamespaceService().getOwnershipCache()
                    .getOwnedBundle(bundle)).isNotSameAs(originalOwnership));
        } finally {
            resumeOpen.complete(null);
            source.getTransactionMetadataStoreService().setLoadBeforeOpenHook(null);
            topic.getProducers().remove("failing-producer");
            try {
                topic.close(true, true).get(10, TimeUnit.SECONDS);
            } catch (Exception ignore) {
                // the failed unload may already have closed the topic
            }
        }
    }

    @Test
    public void testBundleUnloadIsBoundedWhenCoordinatorOpenStalls() throws Exception {
        pulsarClient = buildClient();
        checkTransactionCoordinatorNum(16);

        final TransactionCoordinatorID tcId = TransactionCoordinatorID.get(0);
        final PulsarService source = pulsarServiceList.stream()
                .filter(broker -> broker.getTransactionMetadataStoreService().getStores().containsKey(tcId))
                .findFirst().orElseThrow();
        final var assignTopic = SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition((int) tcId.getId());
        final NamespaceBundle bundle = source.getNamespaceService().getBundle(assignTopic);
        final OwnedBundle originalOwnership =
                source.getNamespaceService().getOwnershipCache().getOwnedBundle(bundle);
        Assert.assertNotNull(originalOwnership);

        final CompletableFuture<Void> openReached = new CompletableFuture<>();
        final CompletableFuture<Void> resumeOpen = new CompletableFuture<>();
        source.getTransactionMetadataStoreService().setLoadBeforeOpenHook(id -> {
            if (id.equals(tcId)) {
                openReached.complete(null);
                return resumeOpen;
            }
            return CompletableFuture.completedFuture(null);
        });
        try {
            pulsarClient.close();
            pulsarClient = null;
            source.getTransactionMetadataStoreService().removeTransactionMetadataStore(tcId).get();
            source.getTransactionMetadataStoreService().handleTcClientConnect(tcId);
            openReached.get(10, TimeUnit.SECONDS);

            final CompletableFuture<Void> unloadFuture = source.getNamespaceService()
                    .unloadNamespaceBundle(bundle, 5, TimeUnit.SECONDS, false);
            unloadFuture.get(15, TimeUnit.SECONDS);
            Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                    assertThat(source.getNamespaceService().getOwnershipCache().getOwnedBundle(bundle))
                            .isNotSameAs(originalOwnership));
        } finally {
            resumeOpen.complete(null);
            source.getTransactionMetadataStoreService().setLoadBeforeOpenHook(null);
        }
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(source.getTransactionMetadataStoreService().getStores()).doesNotContainKey(tcId));
    }

    @Test
    public void testScalableHandshakeRequiresElectedLeader() throws Exception {
        PulsarService leader = awaitTcZeroLeader();
        PulsarService bundleOwner = pulsarServiceList.stream().filter(broker -> broker != leader).findFirst()
                .orElseThrow();
        var assignTopic = SystemTopicNames.TRANSACTION_COORDINATOR_ASSIGN.getPartition(0);
        if (!admin.lookups().lookupTopic(assignTopic.toString()).equals(bundleOwner.getBrokerServiceUrl())) {
            String bundle = admin.lookups().getBundleRange(assignTopic.toString());
            admin.namespaces().unloadNamespaceBundle(assignTopic.getNamespace(), bundle, bundleOwner.getBrokerId());
        }
        Awaitility.await().untilAsserted(() -> {
            assertThat(admin.lookups().lookupTopic(assignTopic.toString()))
                    .isEqualTo(bundleOwner.getBrokerServiceUrl());
            assertThat(bundleOwner.getNamespaceService().isServiceUnitOwned(assignTopic)).isTrue();
        });
        assertThat(bundleOwner.getTransactionCoordinatorV5().isLeaderFor(0)).isFalse();

        PulsarClientImpl client = (PulsarClientImpl) leader.getClient();
        connectToTcZero(client, leader, true);
        connectToTcZero(client, bundleOwner, false);
        assertThatThrownBy(() -> connectToTcZero(client, bundleOwner, true))
                .as("v5 handshake on the assign-topic bundle owner")
                .hasCauseInstanceOf(CoordinatorNotFoundException.class);

        leader.getTransactionCoordinatorV5().close();
        assertThatThrownBy(() -> connectToTcZero(client, leader, true))
                .hasCauseInstanceOf(CoordinatorNotFoundException.class);
        PulsarService nextLeader = awaitTcZeroLeader();
        assertThat(nextLeader).isNotSameAs(leader);
        connectToTcZero(client, nextLeader, true);
    }

    private PulsarService awaitTcZeroLeader() {
        return Awaitility.await().until(() -> pulsarServiceList.stream()
                .filter(broker -> broker.getTransactionCoordinatorV5().isLeaderFor(0))
                .findFirst().orElse(null), Objects::nonNull);
    }

    private static void connectToTcZero(PulsarClientImpl client, PulsarService broker, boolean scalable)
            throws Exception {
        var address = InetSocketAddress.createUnresolved(broker.getAdvertisedAddress(),
                broker.getBrokerListenPort().orElseThrow());
        var cnx = client.getCnxPool().getConnection(address).get(10, TimeUnit.SECONDS);
        long requestId = client.newRequestId();
        cnx.sendScalableSessionRequest(Commands.newTcClientConnectRequest(0, requestId, scalable), requestId)
                .get(10, TimeUnit.SECONDS);
    }

    private void checkTransactionCoordinatorNum(int number) {
        Awaitility.await()
                .untilAsserted(() -> {
                    int transactionMetaStoreCount = pulsarServiceList.stream()
                            .mapToInt(pulsarService -> pulsarService.getTransactionMetadataStoreService()
                                    .getStores().size()).sum();
                    Assert.assertEquals(transactionMetaStoreCount, number);
                });
    }

    @SuppressWarnings({"try", "deprecation"})
    private PulsarClient buildClient() throws Exception {
        return PulsarClient.builder()
                .serviceUrlProvider(new ServiceUrlProvider() {
                    final AtomicInteger atomicInteger = new AtomicInteger();
                    @Override
                    public void initialize(PulsarClient client) {

                    }

                    @Override
                    public String getServiceUrl() {
                        return pulsarServiceList.get(atomicInteger.getAndIncrement()
                                % pulsarServiceList.size()).getBrokerServiceUrl();
                    }
                })
                .statsInterval(0, TimeUnit.SECONDS)
                .enableTransaction(true)
                .build();
    }
    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }
}
